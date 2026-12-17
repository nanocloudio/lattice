//! The command log — a state worker's own write-ahead log when nothing
//! orders its commands (no consensus in front of it: lattice's store
//! serving fluxor's store contracts, `kv_state_worker_store`).
//!
//! Where consensus orders a worker, clustor's WAL is the one
//! authoritative log and the disk store is a materialization rebuilt from
//! it. A worker nothing orders has no such log, so it keeps this one:
//! every op that is not a pure read is appended and made durable before it
//! is answered, with the clock it ran under. Each record has an INDEX, one
//! more than the record before it: the worker's position, exactly as a
//! consensus log's is, and what the disk store's manifest says its runs
//! hold everything through. On restart the records past that index replay
//! on top of the recovered runs, each recomputing the revision it was first
//! assigned.
//!
//! ## Files
//!
//! Segments `FileKind::Log` with increasing ids. A segment starts with a
//! header naming the index of its first record; the rest follow in order:
//!
//! ```text
//! header  [magic:u32 = "LCLG"][version:u16 = 1][start:u64][prev_end:u64][crc:u32]
//! record  [len:u32][crc:u32][payload]
//! payload [commit_ts:u64][now_ms:u64][tenant:u32][database:u32][keyspace:u32]
//!         [consistency:u8][op:u8][room:u32][body]
//! zeros   to SPARE_BYTES at least, as the file was made
//! ```
//!
//! (little-endian; each crc is `crc32` of what precedes it in the header,
//! or of the payload.) `prev_end` is where the segment before this one
//! ends: its length when it was rotated out, or where a replay found its
//! torn tail (the append a crash interrupted, never answered — storage
//! cannot cut it off, so the next segment states where it stops). A
//! record that does not hold before that end is corruption; in the last
//! segment it is the torn tail, and the log ends there.
//!
//! ## Rotation, replay, reclamation
//!
//! A new segment opens at the first record after a flush froze the
//! memtable, or once the current one passes [`SEGMENT_BYTES`]. Once that
//! flush publishes index `D`, every segment whose records are all at or
//! below `D` is no longer needed ([`CommandLog::reclaim`]). An op that
//! changes nothing is still a record, so the index moves where the
//! revision does not: a store taking only such ops still publishes (a
//! manifest alone) and still lets its segments go. Whoever maintains the
//! store flushes when the log asks for it ([`CommandLog::wants_flush`]).
//!
//! ## The spare, and a full device
//!
//! An op is applied before its record is taken, and a record taken is
//! finished: nothing may be left half logged because the device ran out of
//! room under it, with every later command waiting behind. So a record is
//! taken only when the bytes it needs are already the log's. Each segment
//! is made ahead of the record that opens it, as the SPARE: the next id's
//! file, [`SPARE_BYTES`] of zeros long — a header and the largest record —
//! fenced, and its name published. Opening it writes over those zeros, which
//! takes no room. A record past the newest segment's own zeros is taken only
//! while a spare stands behind it, and goes there if the device has no room
//! for it where it was.
//!
//! What a full device refuses is therefore only the making of a spare:
//! `append` answers [`StorageError::NoSpace`] and has taken nothing, the
//! caller undoes the op and answers that there is no room, and each later
//! append goes on with the same spare until there is.
//!
//! The spare is the newest file and its header is zeros, so a recovery
//! passes over it, and makes it anew.
//!
//! ## Asking again
//!
//! No storage call waits on the device: any of them may answer `Again`
//! (see `run_storage.rs`). The log is therefore a step machine. An append
//! STAGES its record whole — header, fixed fields and body, in the log's
//! own buffer — and then writes it with one storage write (and, when
//! durable, fences it); a rotation is a fence of the segment being closed
//! and the new one's header, ahead of its first record. Whichever action
//! the device cannot take now stands, and [`CommandLog::settle`] (or the
//! next append) asks it again — the storage continues the bytes it already
//! took. [`LogError::Pending`] says the record is the log's and is not yet
//! where it was asked to be: the op it records must not be answered until
//! `settle` says so. While a record is pending the log takes no other.
//!
//! Mounted beside `kv_store` (reached as `super::kv_store::disk_store`).

use super::kv_store::disk_store::run_storage::{FileKind, RunStorage, StorageError};
use super::kv_store::disk_store::{crc32, crc32_finish, crc32_update, CRC32_INIT};

pub const SEGMENT_MAGIC: u32 = u32::from_le_bytes(*b"LCLG");
pub const SEGMENT_VERSION: u16 = 1;
pub const HEADER_LEN: usize = 26;
/// `[len:u32][crc:u32]` before each payload.
pub const RECORD_HEAD: usize = 8;
/// A payload's fixed fields before the op's body.
pub const PAYLOAD_FIXED: usize = 8 + 8 + 4 + 4 + 4 + 1 + 1 + 4;
/// The largest body an op carries: a channel frame's (a `u16` length).
pub const BODY_MAX: usize = 65536;
/// The largest payload.
pub const PAYLOAD_MAX: usize = PAYLOAD_FIXED + BODY_MAX;
/// A segment past this size is closed at the next op.
pub const SEGMENT_BYTES: u64 = 16 << 20;
/// Segments held at once (the ones not yet reclaimed).
pub const SEGMENTS: usize = 64;

/// Segments held that ask for a flush: what a restart replays, and the
/// room the log takes, stay bounded by them.
pub const FLUSH_SEGMENTS: usize = 4;

/// Why the log refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogError {
    /// The storage refused. `NoSpace`, which only `append` answers, passes
    /// when the device has room again (see the module docs); after anything
    /// else the store must not answer another op.
    Storage(StorageError),
    /// A segment other than the last does not read whole, or the segments
    /// do not reach back to what the store holds.
    Corrupt,
    /// [`SEGMENTS`] are held: the record is not taken until a flush
    /// publishes and [`CommandLog::reclaim`] drops some.
    Full,
    /// An op larger than [`BODY_MAX`].
    TooLarge,
    /// The record is taken (staged) but not yet written, or not yet
    /// durable when asked to be: [`CommandLog::settle`] on a later step
    /// finishes it. Not a failure — the op it records waits for it.
    Pending,
    /// A record is pending, or the spare this one needs is being made: it is
    /// not taken. Settle, then ask again.
    Busy,
}

impl From<StorageError> for LogError {
    fn from(e: StorageError) -> Self {
        LogError::Storage(e)
    }
}

/// What the log is doing for the record in flight (`CommandLog::stage`).
const IDLE: u8 = 0;
/// Rotation: fencing the segment being closed.
const ROT_SYNC: u8 = 1;
/// Rotation: its header.
const ROT_HEADER: u8 = 2;
/// The staged record: its one write.
const REC_WRITE: u8 = 3;
/// The staged record: its fence (a durable append).
const REC_FENCE: u8 = 4;
/// `sync`: fencing the newest segment's records.
const SYNC_FENCE: u8 = 5;

/// Where the spare stands (`CommandLog::spare`): not begun …
const SPARE_NONE: u8 = 0;
/// … fencing the newest segment first (the device keeps one descriptor for
/// the log, and turning it to another file may leave no record unfenced);
const SPARE_SYNC: u8 = 1;
const SPARE_CREATE: u8 = 2;
/// … removing what an earlier attempt, or a spare from before a restart,
/// left at its id;
const SPARE_DROP: u8 = 3;
const SPARE_FILL: u8 = 4;
const SPARE_FENCE: u8 = 5;
/// … publishing its NAME, so no record — and no answer resting on one —
/// lands in a segment a power cut could lose whole by name;
const SPARE_NAME: u8 = 6;
/// … and made.
const SPARE_READY: u8 = 7;

/// A whole staged record: its head and payload.
pub const STAGED_MAX: usize = RECORD_HEAD + PAYLOAD_MAX;

/// What every segment holds from when it is made: its header and the
/// largest record.
pub const SPARE_BYTES: usize = HEADER_LEN + STAGED_MAX;

/// One logged op, as it ran.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Record<'a> {
    pub commit_ts: u64,
    pub now_ms: u64,
    pub identity: (u32, u32, u32),
    pub consistency: u8,
    pub op: u8,
    /// The room its answer had: an op the engine refused for want of
    /// room replays refused.
    pub room: u32,
    pub body: &'a [u8],
}

fn rd32(b: &[u8], at: usize) -> Option<u32> {
    Some(u32::from_le_bytes(b.get(at..at + 4)?.try_into().ok()?))
}

fn rd64(b: &[u8], at: usize) -> Option<u64> {
    Some(u64::from_le_bytes(b.get(at..at + 8)?.try_into().ok()?))
}

/// `src` into `dst` from `*at`, advancing it (as much as fits).
fn put(dst: &mut [u8], at: &mut usize, src: &[u8]) {
    for (x, y) in dst.iter_mut().skip(*at).zip(src) {
        *x = *y;
    }
    *at += src.len();
}

fn header(start: u64, prev_end: u64) -> [u8; HEADER_LEN] {
    let mut h = [0u8; HEADER_LEN];
    let mut at = 0usize;
    put(&mut h, &mut at, &SEGMENT_MAGIC.to_le_bytes());
    put(&mut h, &mut at, &SEGMENT_VERSION.to_le_bytes());
    put(&mut h, &mut at, &start.to_le_bytes());
    put(&mut h, &mut at, &prev_end.to_le_bytes());
    let crc = crc32(h.get(..HEADER_CRC_AT).unwrap_or(&[]));
    put(&mut h, &mut at, &crc.to_le_bytes());
    h
}

const HEADER_CRC_AT: usize = HEADER_LEN - 4;

/// A payload's fixed fields.
fn fixed(r: &Record<'_>) -> [u8; PAYLOAD_FIXED] {
    let mut f = [0u8; PAYLOAD_FIXED];
    let (t, d, k) = r.identity;
    let mut at = 0usize;
    put(&mut f, &mut at, &r.commit_ts.to_le_bytes());
    put(&mut f, &mut at, &r.now_ms.to_le_bytes());
    put(&mut f, &mut at, &t.to_le_bytes());
    put(&mut f, &mut at, &d.to_le_bytes());
    put(&mut f, &mut at, &k.to_le_bytes());
    put(&mut f, &mut at, &[r.consistency, r.op]);
    put(&mut f, &mut at, &r.room.to_le_bytes());
    f
}

/// One held segment.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Segment {
    pub id: u32,
    /// Its first record's index.
    pub start: u64,
    /// Where the segment before it ends.
    pub prev_end: u64,
}

const NO_SEGMENT: Segment = Segment {
    id: 0,
    start: 0,
    prev_end: 0,
};

/// The segment being written, and the ones before it still needed.
pub struct CommandLog {
    /// Held segments, oldest first.
    segs: [Segment; SEGMENTS],
    count: usize,
    /// Bytes in the newest segment.
    len: u64,
    /// The index the next record taken gets.
    next: u64,
    /// What the store held when the log was recovered: the segments may
    /// begin, or skip ahead, no further than just past it.
    base: u64,
    /// The newest segment is open for appends (a replayed one never is:
    /// its tail may be torn).
    open: bool,
    /// The newest segment holds records not yet made durable (appended
    /// with `durable` false — a bulk load's, synced at its end).
    dirty: bool,
    /// The action in flight (`IDLE` when none).
    stage: u8,
    /// The staged record is to be made durable.
    rec_durable: bool,
    /// The segment a rotation in flight opens.
    rot: Segment,
    /// The file at the next id, made ahead (`SPARE_NONE`…`SPARE_READY`).
    spare: u8,
    /// The staged record's length in `staged`.
    staged_len: usize,
    /// The staged record; a spare's zeros while one is being made, when no
    /// record is staged.
    staged: [u8; SPARE_BYTES],
    /// Recovery's listing, kept across asks: `listed` entries, once
    /// `have_list` (the zeroed log has none).
    ids: [u32; SEGMENTS],
    listed: usize,
    have_list: bool,
    /// Segment headers recovery has read (of the sorted listing).
    hdr_at: usize,
}

impl Default for CommandLog {
    fn default() -> Self {
        Self::new()
    }
}

impl CommandLog {
    pub const fn new() -> Self {
        CommandLog {
            segs: [NO_SEGMENT; SEGMENTS],
            count: 0,
            len: 0,
            next: 1,
            base: 0,
            open: false,
            dirty: false,
            stage: IDLE,
            rec_durable: false,
            rot: NO_SEGMENT,
            spare: SPARE_NONE,
            staged_len: 0,
            staged: [0u8; SPARE_BYTES],
            ids: [0u32; SEGMENTS],
            listed: 0,
            have_list: false,
            hdr_at: 0,
        }
    }

    /// The segments held, oldest first.
    pub fn segments(&self) -> &[Segment] {
        self.segs.get(..self.count).unwrap_or(&[])
    }

    /// The index of the last record taken (one `append` answered `Ok` or
    /// `Pending`): where the store stands once its op has run.
    pub fn last_index(&self) -> u64 {
        self.next - 1
    }

    /// Enough segments are held that the store should flush, so they can
    /// go.
    pub fn wants_flush(&self) -> bool {
        self.count >= FLUSH_SEGMENTS
    }

    fn next_id(&self) -> u32 {
        self.segments()
            .last()
            .map_or(1, |s| s.id.wrapping_add(1).max(1))
    }

    /// Is a record (or a rotation, or a sync) part-way? While it is, the
    /// op it records is not to be answered, and the log takes no other
    /// record ([`LogError::Busy`]).
    pub fn pending(&self) -> bool {
        self.stage != IDLE
    }

    /// Ask the action in flight again: `Ok` once nothing is pending (the
    /// staged record written, and fenced when asked to be),
    /// `Err(Pending)` while the device still cannot take it. Any other error
    /// is the storage's, and the record is lost with it.
    pub fn settle<S: RunStorage>(&mut self, s: &mut S) -> Result<(), LogError> {
        loop {
            let newest = self.newest_id().unwrap_or(0);
            let step = match self.stage {
                IDLE => return Ok(()),
                ROT_HEADER => {
                    let h = header(self.rot.start, self.rot.prev_end);
                    s.write_at(FileKind::Log, self.rot.id, 0, &h)
                }
                REC_WRITE => s.write_at(
                    FileKind::Log,
                    newest,
                    self.len,
                    self.staged.get(..self.staged_len).unwrap_or(&[]),
                ),
                _ => s.fsync(FileKind::Log, newest),
            };
            match step {
                Ok(()) => self.advance(),
                Err(StorageError::Again) => return Err(LogError::Pending),
                Err(StorageError::NoSpace) if self.stage == REC_WRITE && self.has_spare() => {
                    self.begin_rotate();
                }
                // Over bytes the log already had: a device that needs room
                // for those too takes them once it has some.
                Err(StorageError::NoSpace) => return Err(LogError::Pending),
                Err(e) => {
                    // Nothing is appended after a torn tail.
                    self.open = false;
                    self.staged_len = 0;
                    self.stage = IDLE;
                    return Err(LogError::Storage(e));
                }
            }
        }
    }

    fn has_spare(&self) -> bool {
        self.spare == SPARE_READY
    }

    /// Make the spare, or go on making it: `Ok` once it stands. Only while
    /// no record is in flight.
    fn make_spare<S: RunStorage>(&mut self, s: &mut S) -> Result<(), LogError> {
        let id = self.next_id();
        loop {
            let (step, next) = match self.spare {
                SPARE_READY => return Ok(()),
                SPARE_NONE => (Ok(()), SPARE_SYNC),
                SPARE_SYNC => {
                    let fenced = match self.newest_id() {
                        Some(newest) if self.dirty => s.fsync(FileKind::Log, newest),
                        _ => Ok(()),
                    };
                    self.dirty &= fenced.is_err();
                    (fenced, SPARE_CREATE)
                }
                SPARE_CREATE => match s.create(FileKind::Log, id) {
                    Err(StorageError::AlreadyExists) => (Ok(()), SPARE_DROP),
                    r => (r, SPARE_FILL),
                },
                SPARE_DROP => match s.delete(FileKind::Log, id) {
                    Err(StorageError::NotFound) => (Ok(()), SPARE_CREATE),
                    r => (r, SPARE_CREATE),
                },
                SPARE_FILL => {
                    self.staged.fill(0);
                    (s.write_at(FileKind::Log, id, 0, &self.staged), SPARE_FENCE)
                }
                SPARE_FENCE => (s.fsync(FileKind::Log, id), SPARE_NAME),
                _ => (s.fsync_name(FileKind::Log, id), SPARE_READY),
            };
            match step {
                Ok(()) => self.spare = next,
                Err(StorageError::Again) => return Err(LogError::Busy),
                Err(e) => return Err(LogError::Storage(e)),
            }
        }
    }

    /// The action in flight has landed: on to the next.
    fn advance(&mut self) {
        self.stage = match self.stage {
            ROT_SYNC => {
                self.dirty = false;
                ROT_HEADER
            }
            ROT_HEADER => {
                if let Some(slot) = self.segs.get_mut(self.count) {
                    *slot = self.rot;
                }
                self.count += 1;
                self.len = HEADER_LEN as u64;
                self.open = true;
                self.spare = SPARE_NONE;
                REC_WRITE
            }
            REC_WRITE => {
                self.len += self.staged_len as u64;
                self.staged_len = 0;
                if self.rec_durable {
                    REC_FENCE
                } else {
                    self.dirty = true;
                    IDLE
                }
            }
            REC_FENCE | SYNC_FENCE => {
                self.dirty = false;
                IDLE
            }
            _ => IDLE,
        };
    }

    fn newest_id(&self) -> Option<u32> {
        self.segments().last().map(|seg| seg.id)
    }

    /// Open the spare as the segment whose first record is the staged one.
    fn begin_rotate(&mut self) {
        self.rot = Segment {
            id: self.next_id(),
            // The staged record has taken its index already.
            start: self.next - 1,
            // Its length, or where a replay found its torn tail.
            prev_end: if self.count == 0 { 0 } else { self.len },
        };
        // The segment being closed is made durable first: nothing after it
        // may be durable while it is not.
        self.stage = if self.dirty { ROT_SYNC } else { ROT_HEADER };
    }

    /// Make every record appended so far durable: `Ok` once it is,
    /// `Err(Pending)` while the fence is outstanding (settle).
    pub fn sync<S: RunStorage>(&mut self, s: &mut S) -> Result<(), LogError> {
        if self.stage != IDLE {
            // Whatever is in flight finishes first; a durable record's own
            // fence covers everything before it.
            self.settle(s)?;
        }
        if !self.dirty || self.newest_id().is_none() {
            return Ok(());
        }
        self.stage = SYNC_FENCE;
        self.settle(s)
    }

    /// Append `r` as the next index ([`CommandLog::last_index`] names it
    /// after) and — `durable` — make it, and everything before it, durable;
    /// otherwise it is durable at the next [`CommandLog::sync`], durable
    /// append or rotation: ops answered together are appended so and synced
    /// once. `frozen` is the index the last flush froze the memtable at
    /// (`DiskState::last_freeze`).
    ///
    /// `Err(Pending)`: the record is taken — staged in the log — and the
    /// device has not finished with it; the op must not be answered until
    /// [`CommandLog::settle`] answers `Ok`. Any other error: it is NOT
    /// taken, and the op must be undone.
    pub fn append<S: RunStorage>(
        &mut self,
        s: &mut S,
        r: &Record<'_>,
        frozen: u64,
        durable: bool,
    ) -> Result<(), LogError> {
        if self.stage != IDLE {
            return Err(LogError::Busy);
        }
        if r.body.len() > BODY_MAX {
            return Err(LogError::TooLarge);
        }
        let len = (RECORD_HEAD + PAYLOAD_FIXED + r.body.len()) as u64;
        let rotate = self
            .segments()
            .last()
            .is_none_or(|seg| !self.open || frozen >= seg.start || self.len >= SEGMENT_BYTES);
        // One being made is finished first: turning to another file part-way
        // would leave its bytes unfenced.
        let begun = !matches!(self.spare, SPARE_NONE | SPARE_READY);
        if rotate || begun || self.len + len > SPARE_BYTES as u64 {
            if self.count == SEGMENTS {
                return Err(LogError::Full);
            }
            self.make_spare(s)?;
        }
        // Stage the record whole: from here it is the log's, and every
        // ask of its append is the same bytes.
        let f = fixed(r);
        let crc = crc32_finish(crc32_update(crc32_update(CRC32_INIT, &f), r.body));
        let mut at = 0usize;
        put(
            &mut self.staged,
            &mut at,
            &((PAYLOAD_FIXED + r.body.len()) as u32).to_le_bytes(),
        );
        put(&mut self.staged, &mut at, &crc.to_le_bytes());
        put(&mut self.staged, &mut at, &f);
        put(&mut self.staged, &mut at, r.body);
        self.staged_len = at;
        self.rec_durable = durable;
        self.next += 1;
        if rotate {
            self.begin_rotate();
        } else {
            self.stage = REC_WRITE;
        }
        let done = self.settle(s);
        if !matches!(done, Ok(()) | Err(LogError::Pending)) {
            self.next -= 1;
        }
        done
    }

    /// A replay ended at `end`: the next segment states that the one it
    /// ended in stops there (see the module docs), and the next record
    /// takes the index after the last one replayed — or after what the
    /// store held, when that is further: the runs may hold an op whose
    /// record a crash tore.
    pub fn replayed(&mut self, end: &Replay) {
        self.len = end.at;
        self.open = false;
        self.next = end.index.max(self.base + 1);
    }

    /// The store's runs hold everything through index `durable`: drop the
    /// segments that hold nothing later, one per ask. `Ok(true)` when none
    /// is left to drop, `Ok(false)` to ask again on a later step. An error
    /// costs the store nothing: the segment is kept, and asked again
    /// whenever the caller likes.
    pub fn reclaim<S: RunStorage>(
        &mut self,
        s: &mut S,
        durable: u64,
    ) -> Result<bool, StorageError> {
        let keep = self.covering(durable).unwrap_or(0);
        if keep == 0 {
            return Ok(true);
        }
        let id = self.segs.first().map_or(0, |seg| seg.id);
        match s.delete(FileKind::Log, id) {
            Ok(()) | Err(StorageError::NotFound) => {
                self.drop_oldest();
                Ok(keep == 1)
            }
            Err(StorageError::Again) => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// The segment a replay past index `durable` starts in: the last one
    /// whose first record is at most the next.
    fn covering(&self, durable: u64) -> Option<usize> {
        self.segments()
            .iter()
            .rposition(|seg| seg.start <= durable.saturating_add(1))
    }

    fn drop_oldest(&mut self) {
        for i in 1..self.count {
            let moved = self.segs.get(i).copied().unwrap_or(NO_SEGMENT);
            if let Some(slot) = self.segs.get_mut(i - 1) {
                *slot = moved;
            }
        }
        self.count = self.count.saturating_sub(1);
    }

    /// Recovery: find the segments on storage, for a store whose runs hold
    /// everything through index `durable`, and answer where the replay of
    /// what follows starts ([`Replay::next`] until it ends, then
    /// [`CommandLog::replayed`]).
    ///
    /// `Err(Storage(Again))`: the device deferred a listing or a read; ask
    /// again — the listing is kept and continues, the reads are made again.
    pub fn recover<S: RunStorage>(&mut self, s: &mut S, durable: u64) -> Result<Replay, LogError> {
        let r = self.recover_listed(s, durable);
        if r != Err(LogError::Storage(StorageError::Again)) {
            self.have_list = false;
        }
        r
    }

    fn recover_listed<S: RunStorage>(
        &mut self,
        s: &mut S,
        durable: u64,
    ) -> Result<Replay, LogError> {
        // The listing continues into the same buffer when the FS answers
        // part-way (`Again`), and is not walked again once it is whole.
        if !self.have_list {
            match s.list(FileKind::Log, &mut self.ids) {
                Ok(n) => {
                    let n = n.min(SEGMENTS);
                    // Insertion sort: a handful of ids, and `sort_unstable`
                    // brings a panic path a module image cannot link.
                    let ids = self.ids.get_mut(..n).unwrap_or(&mut []);
                    for i in 1..ids.len() {
                        let mut j = i;
                        while j > 0 && ids.get(j - 1) > ids.get(j) {
                            ids.swap(j - 1, j);
                            j -= 1;
                        }
                    }
                    self.listed = n;
                    self.have_list = true;
                    self.count = 0;
                    self.hdr_at = 0;
                }
                Err(StorageError::Overflow) => return Err(LogError::Full),
                Err(e) => return Err(LogError::Storage(e)),
            }
        }
        let n = self.listed;
        let ids = self.ids;
        let ids = ids.get(..n).unwrap_or(&[]);
        let newest = ids.last().copied().unwrap_or(0);
        // Each header is read once: one the device defers is asked again
        // from where the reading stands (`hdr_at`).
        while let Some(&id) = ids.get(self.hdr_at) {
            let mut h = [0u8; HEADER_LEN];
            let got = read_full(s, id, 0, &mut h)?;
            self.hdr_at += 1;
            let ok = got == HEADER_LEN
                && rd32(&h, 0) == Some(SEGMENT_MAGIC)
                && h.get(4..6) == Some(&SEGMENT_VERSION.to_le_bytes()[..])
                && rd32(&h, HEADER_CRC_AT) == Some(crc32(h.get(..HEADER_CRC_AT).unwrap_or(&[])));
            if !ok {
                // The spare, or a segment whose header never became durable
                // and so holds no record. The next spare takes its id.
                if id == newest {
                    continue;
                }
                return Err(LogError::Corrupt);
            }
            if let Some(slot) = self.segs.get_mut(self.count) {
                *slot = Segment {
                    id,
                    start: rd64(&h, 6).unwrap_or(0),
                    prev_end: rd64(&h, 14).unwrap_or(0),
                };
            }
            self.count += 1;
        }
        self.open = false;
        self.len = 0;
        self.stage = IDLE;
        self.spare = SPARE_NONE;
        self.staged_len = 0;
        self.dirty = false;
        self.base = durable;
        self.next = durable + 1;
        let seg = match self.covering(durable) {
            Some(seg) => seg,
            // No log: the runs are the whole store.
            None if self.count == 0 => 0,
            // Every segment starts past what the runs hold: the ops
            // between are gone.
            None => return Err(LogError::Corrupt),
        };
        Ok(Replay {
            seg,
            at: HEADER_LEN as u64,
            index: self
                .segs
                .get(..self.count)
                .and_then(|s| s.get(seg))
                .map_or(durable + 1, |s| s.start),
        })
    }
}

/// A replay's position: which held segment, where in it, and the index of
/// the record there.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Replay {
    seg: usize,
    at: u64,
    index: u64,
}

impl Replay {
    /// The next record into `buf` ([`PAYLOAD_MAX`] bytes), with its index:
    /// `Ok(None)` at the log's end (the last segment's end, or its torn
    /// tail). The first few may be ones the store already holds (an index
    /// at or below what `recover` was given): the caller passes over them.
    pub fn next<'b, S: RunStorage>(
        &mut self,
        log: &CommandLog,
        s: &S,
        buf: &'b mut [u8],
    ) -> Result<Option<(u64, Record<'b>)>, LogError> {
        loop {
            let segs = log.segments();
            let Some(&Segment { id, .. }) = segs.get(self.seg) else {
                return Ok(None);
            };
            // Where this segment stops, when a later one says.
            let after = segs.get(self.seg + 1);
            let end = after.map(|next| next.prev_end);
            if let Some(next) = after.filter(|next| self.at >= next.prev_end) {
                // The segments follow on, but for records the store held
                // and a crash tore out of the log.
                let torn = next.start > self.index && next.start <= log.base + 1;
                if next.start != self.index && !torn {
                    return Err(LogError::Corrupt);
                }
                self.seg += 1;
                self.at = HEADER_LEN as u64;
                self.index = next.start;
                continue;
            }
            let mut head = [0u8; RECORD_HEAD];
            let got = read_full(s, id, self.at, &mut head)?;
            let len = rd32(&head, 0).unwrap_or(0) as usize;
            let whole = got == RECORD_HEAD
                && (PAYLOAD_FIXED..=PAYLOAD_MAX).contains(&len)
                && len <= buf.len()
                && end.is_none_or(|e| self.at + (RECORD_HEAD + len) as u64 <= e)
                && read_full(
                    s,
                    id,
                    self.at + RECORD_HEAD as u64,
                    buf.get_mut(..len).unwrap_or(&mut []),
                )? == len
                && rd32(&head, 4) == Some(crc32(buf.get(..len).unwrap_or(&[])));
            if !whole {
                // The last segment's torn tail ends the log; anywhere
                // else a record that does not hold is corruption.
                return if end.is_none() {
                    Ok(None)
                } else {
                    Err(LogError::Corrupt)
                };
            }
            self.at += (RECORD_HEAD + len) as u64;
            let index = self.index;
            self.index += 1;
            let whole_buf: &'b [u8] = buf;
            let p = whole_buf.get(..len).unwrap_or(&[]);
            return Ok(Some((
                index,
                Record {
                    commit_ts: rd64(p, 0).unwrap_or(0),
                    now_ms: rd64(p, 8).unwrap_or(0),
                    identity: (
                        rd32(p, 16).unwrap_or(0),
                        rd32(p, 20).unwrap_or(0),
                        rd32(p, 24).unwrap_or(0),
                    ),
                    consistency: p.get(28).copied().unwrap_or(0),
                    op: p.get(29).copied().unwrap_or(0),
                    room: rd32(p, 30).unwrap_or(0),
                    body: p.get(PAYLOAD_FIXED..).unwrap_or(&[]),
                },
            )));
        }
    }
}

/// Read `out.len()` bytes at `at`, looping over short reads: the count
/// read (short only at the file's end).
fn read_full<S: RunStorage>(s: &S, id: u32, at: u64, out: &mut [u8]) -> Result<usize, LogError> {
    let mut got = 0usize;
    while got < out.len() {
        let n = s.read_at(
            FileKind::Log,
            id,
            at + got as u64,
            out.get_mut(got..).unwrap_or(&mut []),
        )?;
        if n == 0 {
            break;
        }
        got += n;
    }
    Ok(got)
}
