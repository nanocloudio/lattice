//! Moving a range's span to another group: a split's right half onto a
//! partition of its own, a merge's left range into its right neighbour.
//! One mechanism for both; `range_supervisor` pumps it.
//!
//! The stores do the work (`span_move.rs`): this decides which command
//! comes next, and everything it decides from is committed. Two records in
//! partition 0, `[KS_LIFECYCLE_OP]"map"` and `"move"`, hold the live map
//! and the move; the stores hold how far the copy has come. So there is
//! nothing to lose here: after a restart the same records lead to the same
//! next command, and a command sent twice changes nothing.
//!
//! ```text
//!   Copying   target: import          the span is refused to clients there
//!             source → target: pass 1 the source serves and takes writes
//!             source: fence           writes refused, retryably; reads go on
//!             source → target: pass 2 the two are equal
//!   CutOver   one transaction: the phase AND the new map. The move is made.
//!             source: moved           it refuses the span from here on
//!             target: open            it serves, and stamps what it takes
//!                                     above all the source has stamped
//!             the map is published
//!             source: drop            the records that left, in batches
//!   Done
//! ```
//!
//! The order is the safety: the target never serves before the source has
//! stopped, and the source keeps its records until the move is committed.
//! Anything that goes wrong before `CutOver` ends in `Aborting`: the fence
//! falls, what was copied is dropped, and the source serves as before. From
//! `CutOver` on there is no way back, and every command is sent until it is
//! taken.
//!
//! Each transaction names the revision of the `"move"` record it was
//! decided from, so one that arrives late changes nothing. Its answer is
//! not believed either way: the records are read again.

use crate::kv_call::{KvCall, Retry, BODY_AT};
use crate::range_lifecycle::partition_map::{encode_range_map_update, OrderedRangeMap};
use crate::range_lifecycle::{
    apply_to_map, LifecycleOperation, MergePhase, Phase as MapPhase, SplitPhase, TargetPlacement,
    MAX_KEY_BOUND_LEN,
};
use crate::span_wire::{
    page_end, seq_of, Reader, Writer, GATE_CANCEL, GATE_DROP, GATE_FENCE, GATE_IMPORT, GATE_LIFT,
    GATE_MOVED, GATE_OPEN, KEY_MAX, KS_LIFECYCLE_OP, PART_BYTES_MAX, PART_OP_MAX, PASS_FENCED,
    PASS_OPEN,
};
use crate::types::{
    KV_OP_PART, KV_OP_PUT, KV_OP_RANGE_META, KV_OP_SPAN_GATE, KV_OP_SPAN_READ, KV_OP_SPAN_WRITE,
    KV_OP_TARGETED, KV_OP_TXN, KV_RESULT_CAS_FAILED, KV_RESULT_EXISTS, KV_RESULT_KVS,
    KV_RESULT_MISSING_CHUNK, KV_RESULT_OK, KV_RESULT_TXN, PROTO_INTERNAL_LIFECYCLE,
    TXN_CMP_MOD_EQUAL,
};

/// The largest body one command carries inside its `KV_OP_TARGETED`
/// wrapper: a consensus command (2,040 bytes) less its tag and head.
const COMMAND_MAX: usize = 1990;
/// Bytes of one page of the copy, when its records are small. One larger
/// record is a page of its own, written in parts.
const PAGE_MAX: u16 = (COMMAND_MAX - 16) as u16;
/// This mover's `KV_OP_PART` stream.
const PART_STREAM: u64 = 1;
/// How often a command of the copy is tried before the move is given up.
const COPY_TRIES: Retry = Retry::Times(100);
/// The wait before a step that was refused is taken again.
const PAUSE_MS: u64 = 500;
/// The wait before a declared move that was given up is tried again.
const AGAIN_MS: u64 = 30_000;
/// A map's frame (the `range_map` param's bound).
pub const MAP_FRAME_MAX: usize = 2048;

const KEY_MAP: &[u8] = b"map";
const KEY_MOVE: &[u8] = b"move";
const KEY_BOOT: &[u8] = b"boot";

/// Which way a span moves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// `[key, end)` of the range that holds `key`, to a partition of its own.
    Split = 1,
    /// The range that ends at `key`, into the one that starts there.
    Merge = 2,
}

/// Where a move stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    /// No move yet.
    None = 0,
    Copying = 1,
    CutOver = 2,
    Done = 3,
    Aborting = 4,
    Aborted = 5,
}

impl Phase {
    const fn from_u8(b: u8) -> Option<Self> {
        match b {
            0 => Some(Self::None),
            1 => Some(Self::Copying),
            2 => Some(Self::CutOver),
            3 => Some(Self::Done),
            4 => Some(Self::Aborting),
            5 => Some(Self::Aborted),
            _ => None,
        }
    }

    /// Nothing is under way.
    const fn over(self) -> bool {
        matches!(self, Self::None | Self::Done | Self::Aborted)
    }
}

/// A key bound.
#[derive(Clone, Copy)]
struct Bound {
    buf: [u8; MAX_KEY_BOUND_LEN],
    len: usize,
}

impl Bound {
    const EMPTY: Self = Self {
        buf: [0; MAX_KEY_BOUND_LEN],
        len: 0,
    };

    fn of(k: &[u8]) -> Option<Self> {
        let mut b = Self::EMPTY;
        let mut w = Writer::new(&mut b.buf);
        w.bytes(k)?;
        b.len = w.at;
        Some(b)
    }

    fn bytes(&self) -> &[u8] {
        self.buf.get(..self.len).unwrap_or(&[])
    }
}

/// The `"move"` record:
/// `[phase:u8][kind:u8][serial:u64][source:u16][target:u16]`
/// `[start_len:u16][start][end_len:u16][end]`.
#[derive(Clone, Copy)]
struct Record {
    phase: Phase,
    kind: Kind,
    /// Larger than every earlier move's, whatever became of it: the stores
    /// refuse the steps of an older one.
    serial: u64,
    /// The partitions the span leaves and joins.
    source: u16,
    target: u16,
    start: Bound,
    /// Empty: unbounded.
    end: Bound,
}

impl Record {
    const NONE: Self = Self {
        phase: Phase::None,
        kind: Kind::Split,
        serial: 0,
        source: 0,
        target: 0,
        start: Bound::EMPTY,
        end: Bound::EMPTY,
    };

    fn encode(&self, w: &mut Writer<'_>) -> Option<()> {
        w.bytes(&[self.phase as u8, self.kind as u8])?;
        w.bytes(&self.serial.to_le_bytes())?;
        w.bytes(&self.source.to_le_bytes())?;
        w.bytes(&self.target.to_le_bytes())?;
        w.key(self.start.bytes())?;
        w.key(self.end.bytes())
    }

    fn decode(src: &[u8]) -> Option<Self> {
        let mut r = Reader::new(src);
        Some(Self {
            phase: Phase::from_u8(r.u8()?)?,
            kind: match r.u8()? {
                1 => Kind::Split,
                2 => Kind::Merge,
                _ => return None,
            },
            serial: r.u64()?,
            source: r.u16()?,
            target: r.u16()?,
            start: Bound::of(r.key()?)?,
            end: Bound::of(r.key()?)?,
        })
    }

    /// The boundary the move makes or removes.
    fn key(&self) -> &[u8] {
        match self.kind {
            Kind::Split => self.start.bytes(),
            Kind::Merge => self.end.bytes(),
        }
    }
}

/// A move asked for.
#[derive(Clone, Copy)]
struct Want {
    kind: Kind,
    key: Bound,
    /// A split's new partition.
    target: u16,
    not_before: u64,
    /// Declared in the graph: tried again when it was given up.
    declared: bool,
}

/// What is committed next.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Commit {
    /// The wanted move, and the live map when no record holds it yet.
    Begin,
    /// The move under way, at another phase (with the new map at CutOver).
    Phase(Phase),
    /// The staged map alone.
    Map,
}

/// The command that is sent next, or is in flight.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Do {
    /// Commit something, and read nothing before it has: a store that has
    /// just started may still be applying its log, and its answers would be
    /// from before the restart.
    Boot,
    Load,
    Rest,
    Commit(Commit),
    Import,
    Read,
    Write,
    Fence,
    Moved,
    Open,
    Drop,
    Lift,
    Cancel,
    CancelDrop,
}

/// Something the operator should see, once per event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event {
    Phase(Phase),
    /// The move cannot be made of this map, or the map no longer fits a
    /// command.
    Refused,
    /// The move is given up; the code that ended it.
    GaveUp(u8),
    /// A command that must succeed did not; it is sent again.
    Retrying(u8),
}

pub struct Mover {
    call: KvCall<{ BODY_AT + 3 + COMMAND_MAX }>,
    /// The live map: the param's until a record holds one.
    map: OrderedRangeMap,
    /// The map is in a record.
    map_stored: bool,
    /// A map to commit ([`Self::replace_map`]).
    staged: [u8; MAP_FRAME_MAX],
    staged_len: usize,
    record: Record,
    /// The `"move"` record's revision (0: there is none).
    revision: u64,
    want: Option<Want>,
    todo: Do,
    pause_until: u64,
    /// The copy: the page in hand, its place, and where the next one starts.
    page: [u8; PART_OP_MAX],
    page_len: usize,
    pass: u32,
    n: u32,
    part: u8,
    after: [u8; KEY_MAX],
    after_len: usize,
    publish: bool,
    event: Option<Event>,
    pub copied: u64,
    pub dropped: u64,
    pub errors: u64,
    /// What the source answered `Moved`. Asked for again after a restart, so
    /// kept nowhere else.
    source_ts: u64,
}

impl Mover {
    /// `id_base`: [`KvCall::new`]'s.
    pub const fn new(id_base: u64) -> Self {
        Self {
            call: KvCall::new(id_base),
            map: OrderedRangeMap::new(1),
            map_stored: false,
            staged: [0; MAP_FRAME_MAX],
            staged_len: 0,
            record: Record::NONE,
            revision: 0,
            want: None,
            todo: Do::Boot,
            pause_until: 0,
            page: [0; PART_OP_MAX],
            page_len: 0,
            pass: 0,
            n: 0,
            part: 0,
            after: [0; KEY_MAX],
            after_len: 0,
            publish: false,
            event: None,
            copied: 0,
            dropped: 0,
            errors: 0,
            source_ts: 0,
        }
    }

    /// The map to start from, until a record says otherwise. `false`: it is
    /// not a valid map.
    pub fn set_map(&mut self, frame: &[u8]) -> bool {
        self.map.apply_full_update(frame).is_some()
    }

    pub fn map(&self) -> &OrderedRangeMap {
        &self.map
    }

    /// Ask for a move. One that the map already shows is made: nothing is
    /// done. `false`: another is asked for or under way, or the key is no
    /// bound.
    pub fn ask(
        &mut self,
        kind: Kind,
        key: &[u8],
        target: u16,
        not_before: u64,
        declared: bool,
    ) -> bool {
        let Some(key) = Bound::of(key) else {
            return false;
        };
        if self.want.is_some() || !self.record.phase.over() || key.len == 0 {
            return false;
        }
        self.want = Some(Want {
            kind,
            key,
            target,
            not_before,
            declared,
        });
        true
    }

    /// Commit `frame` as the live map, then publish it. `false`: not now (a
    /// move is under way, or one is being committed already), or never (it
    /// is no map).
    pub fn replace_map(&mut self, frame: &[u8]) -> bool {
        if !self.at_rest() || self.staged_len != 0 {
            return false;
        }
        let mut w = Writer::new(&mut self.staged);
        if w.bytes(frame).is_none() {
            return false;
        }
        self.staged_len = w.at;
        self.todo = Do::Commit(Commit::Map);
        true
    }

    /// The records are read, and no move is under way or asked for.
    pub fn at_rest(&self) -> bool {
        self.todo == Do::Rest && self.want.is_none()
    }

    pub fn phase(&self) -> Phase {
        self.record.phase
    }

    /// The live map's frame, while routers have yet to be given it. Call
    /// [`Self::published`] once it is written.
    pub fn to_publish(&self, out: &mut [u8]) -> Option<usize> {
        if !self.publish {
            return None;
        }
        encode_range_map_update(self.map.ranges(), out)
    }

    pub fn published(&mut self) {
        self.publish = false;
    }

    pub fn take_event(&mut self) -> Option<Event> {
        self.event.take()
    }

    /// The request in flight, for the module to pump
    /// (`kv_call::pump`); tell [`Self::failed`] when it gives up.
    pub fn call(&mut self) -> &mut KvCall<{ BODY_AT + 3 + COMMAND_MAX }> {
        &mut self.call
    }

    /// When [`Self::step`] or the request in flight next has something to
    /// do, on the clock it is given: the request's write or retry, the end of
    /// a pause before the next command, or when a wanted move may begin.
    /// `written` is false when the channel refused the request's last write
    /// (its drain wakes the caller). `None` while nothing waits on the clock.
    pub fn next_due_ms(&self, written: bool) -> Option<u64> {
        if !self.call.idle() {
            return self.call.due_ms(written);
        }
        if self.todo != Do::Rest {
            return Some(self.pause_until);
        }
        self.want.map(|w| w.not_before.max(self.pause_until))
    }

    /// Put the next command in flight, when none is and one is due.
    pub fn step(&mut self, now_ms: u64) {
        if !self.call.idle() || now_ms < self.pause_until {
            return;
        }
        if self.todo == Do::Rest {
            self.rest(now_ms);
        }
        if self.todo != Do::Rest && self.send(now_ms).is_none() {
            // Only a commit can fail to be built: its map, or its record,
            // does not fit one.
            self.event = Some(Event::Refused);
            match self.todo {
                Do::Commit(Commit::Phase(Phase::CutOver)) => self.give_up(0),
                _ => {
                    self.want = None;
                    self.staged_len = 0;
                    self.todo = Do::Rest;
                }
            }
        }
    }

    fn rest(&mut self, now_ms: u64) {
        let Some(want) = self.want else {
            return;
        };
        let there = self
            .map
            .ranges()
            .iter()
            .any(|d| d.start_key() == want.key.bytes());
        if there == (want.kind == Kind::Split) {
            self.want = None;
        } else if now_ms >= want.not_before {
            self.todo = Do::Commit(Commit::Begin);
        }
    }

    // ── Building commands ─────────────────────────────────────────────

    fn send(&mut self, now_ms: u64) -> Option<()> {
        let rec = self.record;
        let (gate, retry) = match self.todo {
            Do::Import => (GATE_IMPORT, COPY_TRIES),
            Do::Fence => (GATE_FENCE, Retry::Forever),
            Do::Moved => (GATE_MOVED, Retry::Forever),
            Do::Open => (GATE_OPEN, Retry::Forever),
            Do::Drop | Do::CancelDrop => (GATE_DROP, Retry::Forever),
            Do::Lift => (GATE_LIFT, Retry::Forever),
            Do::Cancel => (GATE_CANCEL, Retry::Forever),
            _ => return self.send_other(now_ms),
        };
        let partition = match self.todo {
            Do::Fence | Do::Moved | Do::Drop | Do::Lift => rec.source,
            _ => rec.target,
        };
        let mut w = Writer::new(self.call.body_mut());
        w.bytes(&[0; 3])?;
        w.bytes(&[gate])?;
        w.bytes(&rec.serial.to_le_bytes())?;
        w.key(rec.start.bytes())?;
        w.key(rec.end.bytes())?;
        let ts = if self.todo == Do::Open {
            self.source_ts
        } else {
            0
        };
        w.bytes(&ts.to_le_bytes())?;
        let len = w.at;
        self.start(partition, KV_OP_SPAN_GATE, len, retry, now_ms)
    }

    fn send_other(&mut self, now_ms: u64) -> Option<()> {
        let rec = self.record;
        let (partition, op, retry) = match self.todo {
            Do::Boot => (0, KV_OP_PUT, Retry::Forever),
            Do::Load => (0, KV_OP_RANGE_META, Retry::Forever),
            Do::Commit(_) => (0, KV_OP_TXN, Retry::Forever),
            Do::Read => (rec.source, KV_OP_SPAN_READ, COPY_TRIES),
            Do::Write if self.parts() == 1 => (rec.target, KV_OP_SPAN_WRITE, COPY_TRIES),
            Do::Write => (rec.target, KV_OP_PART, COPY_TRIES),
            _ => return None,
        };
        if let Do::Commit(what) = self.todo {
            let len = self.commit_body(what)?;
            return self.start(partition, op, len, retry, now_ms);
        }
        let parts = self.parts();
        let mut w = Writer::new(self.call.body_mut());
        w.bytes(&[0; 3])?;
        match self.todo {
            Do::Boot => put_body(&mut w, KEY_BOOT, |_| Some(()))?,
            Do::Load => {
                // Both records, at one revision.
                own_key(&mut w, b"m")?;
                own_key(&mut w, b"n")?;
                // At the latest revision, no limit, plain, unsorted, no
                // revision bounds.
                w.bytes(&[0; 8 + 4 + 1 + 2 + 32])?;
            }
            Do::Read => {
                w.bytes(&rec.serial.to_le_bytes())?;
                w.bytes(&[u8::from(self.pass == PASS_FENCED)])?;
                w.key(rec.start.bytes())?;
                w.key(rec.end.bytes())?;
                w.key(self.after.get(..self.after_len)?)?;
                w.bytes(&PAGE_MAX.to_le_bytes())?;
            }
            _ => {
                let whole = self.page.get(..self.page_len)?;
                if parts == 1 {
                    w.bytes(whole)?;
                } else {
                    let at = usize::from(self.part) * PART_BYTES_MAX;
                    let end = whole.len().min(at + PART_BYTES_MAX);
                    w.bytes(&PART_STREAM.to_le_bytes())?;
                    w.bytes(&seq_of(self.pass, self.n).to_le_bytes())?;
                    w.bytes(&[self.part, parts, KV_OP_SPAN_WRITE])?;
                    w.bytes(whole.get(at..end)?)?;
                }
            }
        }
        let len = w.at;
        self.start(partition, op, len, retry, now_ms)
    }

    /// How many commands the page in hand takes.
    fn parts(&self) -> u8 {
        if self.page_len <= COMMAND_MAX {
            1
        } else {
            self.page_len.div_ceil(PART_BYTES_MAX) as u8
        }
    }

    /// `[partition:u16][op:u8]` in front of the `len` bytes staged.
    fn start(
        &mut self,
        partition: u16,
        op: u8,
        len: usize,
        retry: Retry,
        now_ms: u64,
    ) -> Option<()> {
        let [p0, p1] = partition.to_le_bytes();
        let mut w = Writer::new(self.call.body_mut());
        w.bytes(&[p0, p1, op])?;
        self.call
            .start(
                PROTO_INTERNAL_LIFECYCLE,
                0,
                KV_OP_TARGETED,
                len,
                retry,
                now_ms,
            )
            .then_some(())
    }

    /// A transaction on the `"move"` record's revision: the record, and the
    /// map when it changes or has no record yet.
    fn commit_body(&mut self, what: Commit) -> Option<usize> {
        let mut rec = self.record;
        let mut frame = [0u8; MAP_FRAME_MAX];
        let mut frame_len = 0usize;
        match what {
            Commit::Begin => {
                rec = self.begin()?;
                // The cut-over must fit too, and is larger: a move that
                // could not be committed is refused before it starts.
                let next = map_after(&self.map, &rec)?;
                frame_len = encode_range_map_update(next.ranges(), &mut frame)?;
                let mut probe = [0u8; COMMAND_MAX + 3];
                commit_into(&mut probe, self.revision, &rec, frame.get(..frame_len)?)?;
                frame_len = if self.map_stored {
                    0
                } else {
                    encode_range_map_update(self.map.ranges(), &mut frame)?
                };
            }
            Commit::Phase(p) => {
                rec.phase = p;
                if p == Phase::CutOver {
                    let next = map_after(&self.map, &rec)?;
                    frame_len = encode_range_map_update(next.ranges(), &mut frame)?;
                }
            }
            Commit::Map => {
                let mut w = Writer::new(&mut frame);
                w.bytes(self.staged.get(..self.staged_len)?)?;
                frame_len = w.at;
            }
        }
        let map = frame.get(..frame_len)?;
        commit_into(self.call.body_mut(), self.revision, &rec, map)
    }

    /// The wanted move's record.
    fn begin(&self) -> Option<Record> {
        let want = self.want?;
        let key = want.key.bytes();
        let ranges = self.map.ranges();
        let at = self.map.lookup_index(key)?;
        let (from, target) = match want.kind {
            Kind::Split => (ranges.get(at)?, want.target),
            Kind::Merge => (
                ranges.get(at.checked_sub(1)?)?,
                ranges.get(at)?.binding.partition_id,
            ),
        };
        let source = from.binding.partition_id;
        let start = match want.kind {
            Kind::Split => want.key,
            Kind::Merge => Bound::of(from.start_key())?,
        };
        (source != target).then_some(Record {
            phase: Phase::Copying,
            kind: want.kind,
            serial: self.record.serial.checked_add(1)?,
            source,
            target,
            start,
            end: Bound::of(from.end_key())?,
        })
    }

    // ── Answers ───────────────────────────────────────────────────────

    /// A `MSG_KV_RESPONSE` payload off the module's channel.
    pub fn answered(&mut self, payload: &[u8], now_ms: u64) {
        let Some(a) = self.call.answer(payload, now_ms) else {
            return;
        };
        let (code, ok) = (a.result, a.result == KV_RESULT_OK);
        let more = ok && a.body.first().is_some_and(|b| *b != 0);
        let todo = self.todo;
        match todo {
            Do::Rest => {}
            Do::Boot if ok => self.todo = Do::Load,
            Do::Load if code == KV_RESULT_KVS && self.loaded(a.body).is_some() => {
                self.decide(now_ms);
            }
            // Applied, or refused for its revision: what is so now is read.
            Do::Commit(_) if code == KV_RESULT_TXN => {
                self.staged_len = 0;
                self.todo = Do::Load;
            }
            Do::Boot | Do::Load | Do::Commit(_) => self.retry(code, now_ms),
            Do::Import if ok && self.imported(a.body).is_some() => {}
            Do::Fence if ok => {
                if self.pass != PASS_FENCED {
                    self.pass = PASS_FENCED;
                    self.n = 1;
                    self.after_len = 0;
                }
                self.todo = Do::Read;
            }
            Do::Read if ok && self.take_page(a.body).is_some() => {
                self.part = 0;
                self.todo = Do::Write;
            }
            // The store that answered does not hold the fence yet.
            Do::Read if code == KV_RESULT_CAS_FAILED => {
                self.todo = Do::Fence;
                self.pause_until = now_ms.saturating_add(PAUSE_MS);
            }
            Do::Write if ok && self.part + 1 < self.parts() => self.part += 1,
            Do::Write if code == KV_RESULT_MISSING_CHUNK || more => self.part = 0,
            Do::Write if ok => self.page_taken(),
            // Where the import stands is asked again.
            Do::Write if code == KV_RESULT_CAS_FAILED => {
                self.todo = Do::Import;
                self.pause_until = now_ms.saturating_add(PAUSE_MS);
            }
            Do::Import | Do::Fence | Do::Read | Do::Write => self.give_up(code),
            Do::Moved if ok && self.moved(a.body).is_some() => self.todo = Do::Open,
            Do::Open if ok => {
                self.publish = true;
                self.todo = Do::Drop;
            }
            Do::Drop if more => self.dropped += 1,
            Do::Drop if ok => self.todo = Do::Commit(Commit::Phase(Phase::Done)),
            Do::Lift if ok => self.todo = Do::Cancel,
            Do::Cancel | Do::CancelDrop if more => self.todo = Do::CancelDrop,
            // Busy with another move: this one never began there.
            Do::Cancel | Do::CancelDrop if ok || code == KV_RESULT_EXISTS => {
                self.todo = Do::Commit(Commit::Phase(Phase::Aborted));
            }
            Do::Moved | Do::Open | Do::Drop | Do::Lift | Do::Cancel | Do::CancelDrop => {
                self.retry(code, now_ms);
            }
        }
    }

    /// The request in flight was given up (only the copy's ever are).
    pub fn failed(&mut self) {
        self.give_up(0);
    }

    fn retry(&mut self, code: u8, now_ms: u64) {
        self.errors += 1;
        self.event = Some(Event::Retrying(code));
        self.pause_until = now_ms.saturating_add(PAUSE_MS);
    }

    fn give_up(&mut self, code: u8) {
        self.errors += 1;
        self.event = Some(Event::GaveUp(code));
        self.todo = Do::Commit(Commit::Phase(Phase::Aborting));
    }

    /// The two records out of a `KV_RESULT_KVS` body.
    fn loaded(&mut self, body: &[u8]) -> Option<()> {
        let mut r = Reader::new(body);
        r.bytes(8 + 1)?;
        let (mut record, mut revision) = (Record::NONE, 0);
        for _ in 0..r.u16()? {
            let key = r.key()?;
            let len = r.u32()?;
            let value = r.bytes(len as usize)?;
            r.u64()?;
            let changed = r.u64()?;
            r.bytes(16)?;
            match key.get(4..)? {
                KEY_MAP => {
                    self.map.apply_full_update(value)?;
                    self.map_stored = true;
                }
                KEY_MOVE => {
                    record = Record::decode(value)?;
                    revision = changed;
                }
                _ => {}
            }
        }
        if record.phase != self.record.phase || record.serial != self.record.serial {
            self.event = Some(Event::Phase(record.phase));
        }
        self.record = record;
        self.revision = revision;
        Some(())
    }

    /// What the records call for.
    fn decide(&mut self, now_ms: u64) {
        match self.record.phase {
            // The new map waits for the target to serve.
            Phase::CutOver => self.todo = Do::Moved,
            phase => {
                self.publish = true;
                self.todo = match phase {
                    Phase::Copying => Do::Import,
                    Phase::Aborting => Do::Lift,
                    _ => Do::Rest,
                };
            }
        }
        if let (Phase::Aborted, Some(want)) = (self.record.phase, &mut self.want) {
            if want.kind == self.record.kind && want.key.bytes() == self.record.key() {
                want.not_before = now_ms.saturating_add(AGAIN_MS);
                if !want.declared {
                    self.want = None;
                }
            }
        }
    }

    /// The source's last timestamp, from the gate's answer.
    fn moved(&mut self, body: &[u8]) -> Option<()> {
        self.source_ts = u64::from_le_bytes(*body.last_chunk()?);
        Some(())
    }

    /// Where the import stands, from the gate's answer.
    fn imported(&mut self, body: &[u8]) -> Option<()> {
        let mut r = Reader::new(body);
        r.u8()?;
        let (seq, done) = (r.u64()?, r.u8()? != 0);
        let mut w = Writer::new(&mut self.after);
        w.bytes(r.key()?)?;
        self.after_len = w.at;
        (self.pass, self.n) = ((seq >> 32) as u32, seq as u32);
        self.todo = match (self.pass, done) {
            (0, _) => {
                (self.pass, self.n, self.after_len) = (PASS_OPEN, 1, 0);
                Do::Read
            }
            (PASS_OPEN, true) => Do::Fence,
            (_, true) => Do::Commit(Commit::Phase(Phase::CutOver)),
            (pass, false) => {
                self.n = self.n.checked_add(1)?;
                if pass == PASS_OPEN {
                    Do::Read
                } else {
                    Do::Fence
                }
            }
        };
        Some(())
    }

    /// A page into hand, as the body of its `SPAN_WRITE`.
    fn take_page(&mut self, body: &[u8]) -> Option<()> {
        page_end(body, &mut [0u8; KEY_MAX])?;
        let mut w = Writer::new(&mut self.page);
        w.bytes(&self.record.serial.to_le_bytes())?;
        w.bytes(&seq_of(self.pass, self.n).to_le_bytes())?;
        w.bytes(body)?;
        self.page_len = w.at;
        Some(())
    }

    /// The page in hand is committed at the target.
    fn page_taken(&mut self) {
        let page = self.page.get(16..self.page_len).unwrap_or(&[]);
        let count = page.get(17..19).and_then(|b| Reader::new(b).u16());
        self.copied += u64::from(count.unwrap_or(0));
        // `take_page` has read it whole: it has an end.
        let (len, last) = page_end(page, &mut self.after).unwrap_or((0, false));
        self.after_len = len;
        self.todo = match (last, self.pass) {
            (false, _) => {
                self.n = self.n.saturating_add(1);
                Do::Read
            }
            (true, PASS_OPEN) => Do::Fence,
            (true, _) => Do::Commit(Commit::Phase(Phase::CutOver)),
        };
    }
}

/// `[key_len:u16]` then one of this module's own keys.
fn own_key(w: &mut Writer<'_>, name: &[u8]) -> Option<()> {
    w.bytes(&(4 + name.len() as u16).to_le_bytes())?;
    w.bytes(&KS_LIFECYCLE_OP.to_be_bytes())?;
    w.bytes(name)
}

/// A `KV_OP_PUT` body of the value `f` writes: no flags, no expiry.
fn put_body(
    w: &mut Writer<'_>,
    name: &[u8],
    f: impl FnOnce(&mut Writer<'_>) -> Option<()>,
) -> Option<()> {
    own_key(w, name)?;
    let at = w.at;
    w.bytes(&[0; 4])?;
    f(w)?;
    let end = w.at;
    let len = (end - at - 4) as u32;
    w.at = at;
    w.bytes(&len.to_le_bytes())?;
    w.at = end;
    w.bytes(&[0; 1 + 8])
}

/// One put inside a transaction: `[op:u8][body_len:u16][body]`.
fn put_op(
    w: &mut Writer<'_>,
    name: &[u8],
    f: impl Fn(&mut Writer<'_>) -> Option<()>,
) -> Option<()> {
    w.bytes(&[KV_OP_PUT])?;
    let at = w.at;
    w.bytes(&[0; 2])?;
    put_body(w, name, f)?;
    let end = w.at;
    w.at = at;
    w.bytes(&((end - at - 2) as u16).to_le_bytes())?;
    w.at = end;
    Some(())
}

/// The `KV_OP_TXN` body: if the `"move"` record is still at `revision`,
/// put `rec`, and `map` unless it is empty. Behind room for the
/// `KV_OP_TARGETED` head.
fn commit_into(out: &mut [u8], revision: u64, rec: &Record, map: &[u8]) -> Option<usize> {
    let mut w = Writer::new(out);
    w.bytes(&[0; 3])?;
    w.bytes(&[1, 0, TXN_CMP_MOD_EQUAL])?;
    own_key(&mut w, KEY_MOVE)?;
    w.bytes(&revision.to_le_bytes())?;
    let with_map = !map.is_empty();
    w.bytes(&[1 + u8::from(with_map), 0])?;
    put_op(&mut w, KEY_MOVE, |w| rec.encode(w))?;
    if with_map {
        put_op(&mut w, KEY_MAP, |w| w.bytes(map))?;
    }
    w.bytes(&[0, 0])?;
    Some(w.at)
}

/// The map once `rec`'s move is made.
fn map_after(map: &OrderedRangeMap, rec: &Record) -> Option<OrderedRangeMap> {
    let ranges = map.ranges();
    let at = map.lookup_index(rec.start.bytes())?;
    let from = ranges.get(at)?;
    let placed = |id, partition_id, partition_incarnation| TargetPlacement {
        range_id: id,
        partition_id,
        partition_incarnation,
    };
    let (phase, targets, count, key, generation) = match rec.kind {
        Kind::Split => (
            MapPhase::Split(SplitPhase::DescriptorsPublished),
            [
                placed(
                    child_id(&from.range_id, rec.serial, 1),
                    rec.source,
                    from.binding.partition_incarnation,
                ),
                placed(child_id(&from.range_id, rec.serial, 2), rec.target, 1),
            ],
            2,
            rec.start.bytes(),
            from.generation,
        ),
        Kind::Merge => {
            let into = ranges.get(at + 1)?;
            let t = placed(
                into.range_id,
                into.binding.partition_id,
                into.binding.partition_incarnation,
            );
            (
                MapPhase::Merge(MergePhase::DescriptorsReplaced),
                [t, t],
                1,
                &[][..],
                from.generation.max(into.generation),
            )
        }
    };
    let op = LifecycleOperation::new(
        child_id(&from.range_id, rec.serial, 0),
        phase,
        &[from.range_id],
        targets.get(..count)?,
        key,
        0,
        from.generation,
        generation.checked_add(1)?,
        from.binding.placement_epoch,
        from.binding.partition_incarnation,
        0,
    )?;
    apply_to_map(map, &op, phase).ok()
}

/// An id of move `serial`'s own: a half of the range it splits (`part` 1,
/// 2), or the operation (0). FNV-1a, once per half of the id.
fn child_id(parent: &[u8; 16], serial: u64, part: u8) -> [u8; 16] {
    let mut h = 0xcbf2_9ce4_8422_2325u64 ^ u64::from(part);
    let mut half = || {
        for b in parent.iter().chain(serial.to_le_bytes().iter()) {
            h = (h ^ u64::from(*b)).wrapping_mul(0x100_0000_01b3);
        }
        // Never all zero: that is no id.
        (h | 1).to_le_bytes()
    };
    let mut id = [0u8; 16];
    let (a, b) = (half(), half());
    for (d, s) in id.iter_mut().zip(a.iter().chain(b.iter())) {
        *d = *s;
    }
    id
}
