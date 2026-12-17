//! Moving a key span between two stores, through their logs.
//!
//! A child module of `kv_store.rs`: the store's half of a split or a merge
//! (`range_move.rs` is the half that drives it). Every step is an ordinary
//! command in the log of the store it changes, so a replica, a restart and
//! a snapshot all hold exactly as much of a move as was committed, and
//! nothing is decided by a clock.
//!
//! ## The gate
//!
//! A store refuses the spans it does not serve. Its gate table lists them:
//!
//! - **import**: the span is being copied in. Clients are refused
//!   (`KV_RESULT_DIRTY_EPOCH`: no published map sends them here).
//! - **fenced**: the span is about to leave. Writes are refused
//!   (`KV_RESULT_QUOTA`: the same write succeeds once the move ends, here
//!   or there); reads are still served. Because the fence is an entry in
//!   this store's log, every write is before it, and in the copy, or after
//!   it, and refused, whichever router sent it and however long it was on
//!   the way.
//! - **moved**: the span left. Reads and writes are refused
//!   (`KV_RESULT_DIRTY_EPOCH`) for as long as it has not come back: a write
//!   can arrive arbitrarily late.
//!
//! A refusal has no effect on the store, and is decided from the table and
//! the command alone, so every replica decides it alike.
//!
//! Each move has a serial, larger than every earlier one's. A store takes
//! no step of a move older than the last it saw, nor reopens one it closed,
//! so a command delivered late, or twice, changes nothing.
//!
//! ## The copy
//!
//! [`KV_OP_SPAN_READ`] answers a page: the span's live records after a key,
//! in order, whatever their tenant, database and keyspace. A page stands
//! for an INTERVAL — after the last page's last key, through its own — and
//! [`KV_OP_SPAN_WRITE`] makes the target's interval hold exactly the page's
//! records: what the source no longer has is deleted there too. The target
//! keeps how far it has come in the same command that stores the records.
//! The span is copied twice: once while the source still takes writes, and
//! once after its fence, when the source no longer changes; the second pass
//! is what makes the two equal.
//!
//! A record keeps its value, version, lease, flags, commit timestamp and
//! the time it has left to live (each store counts its own clock). It takes
//! the target's own revisions, which are first raised past the source's: a
//! revision a client read from the source must never name a later write.
//!
//! A feed of the span may have been told by the source that all below some
//! timestamp is written. The source's last step answers one above any it can
//! have told, and the target's takes it: every later write there is stamped
//! above it.
//!
//! A large value's chunks are not in its record. A span that holds one is
//! not copied: the read answers `KV_RESULT_MANIFEST`.

use super::types::{
    KV_OP_PART, KV_OP_SPAN_WRITE, KV_OP_TXN_RECORDS, KV_RESULT_CAS_FAILED, KV_RESULT_DIRTY_EPOCH,
    KV_RESULT_MANIFEST, KV_RESULT_MISSING_CHUNK, KV_RESULT_TOO_LARGE, KV_RESULT_TXN_PENDING,
};
use super::*;

#[path = "span_wire.rs"]
pub mod span_wire;
pub use span_wire::*;

const _: () = assert!(
    KEY_MAX == MAX_KEY_LEN && VALUE_MAX == MAX_VALUE_LEN && IDENTITY_LEN == IDENT_LEN,
    "a page holds what the store holds"
);

/// The gate table and the import's progress: the store's own records.
pub const KS_SPAN_GATE: u32 = 0x800D_0004;
/// Parts of ops too large for one command ([`apply_part`]).
pub const KS_PART: u32 = 0x800D_0005;
const GATE_KEY: &[u8] = b"gate";
const IMPORT_KEY: &[u8] = b"import";

/// Bytes of the gate table: every entry's bounds. A move that does not fit
/// is refused before it starts.
const GATE_TABLE_MAX: usize = 2048;
/// Entries of the gate table.
const GATE_ENTRIES_MAX: usize = 32;
/// Longest bound of a span (`partition_map::MAX_KEY_BOUND_LEN`).
const BOUND_MAX: usize = 256;
/// Records one page carries.
const PAGE_RECORDS_MAX: u16 = 64;
/// Records one command deletes: stale ones of an interval, or a batch of a
/// span that left.
const DROP_MAX: u16 = 32;
/// Bytes of keys one command deletes (one key of any length, at least).
const DROP_KEYS: usize = MAX_KEY_LEN + 2;

/// What the walk needs of a provider, beyond one identity's records.
pub trait StoredWalk {
    /// Every live record whose stored key (`identity ++ user key`) is at or
    /// after `from`, in stored-key order, until `f` answers `false`:
    /// `f(identity, user_key, value, meta)`. `false` on a provider fault.
    fn walk_stored<F: FnMut(&[u8], &[u8], &[u8], &RecMeta) -> bool>(
        &mut self,
        from: &[u8],
        now_ms: u64,
        f: F,
    ) -> bool;
    /// Whether this store has gate entries, remembered across commands:
    /// [`GATES_UNKNOWN`], [`GATES_NONE`] or [`GATES_SOME`]. `None` when the
    /// provider keeps no such memory (a look is cheap there).
    fn gates_memo(&mut self) -> Option<&mut u8>;
}

/// Not known: look.
pub const GATES_UNKNOWN: u8 = 0;
pub const GATES_NONE: u8 = 1;
pub const GATES_SOME: u8 = 2;

impl StoredWalk for KvStore {
    fn walk_stored<F: FnMut(&[u8], &[u8], &[u8], &RecMeta) -> bool>(
        &mut self,
        from: &[u8],
        now_ms: u64,
        mut f: F,
    ) -> bool {
        let mut order = [0u16; MAX_KEYS];
        let mut n = 0usize;
        for (i, r) in self.records.iter().enumerate() {
            if r.used && !is_expired(r, now_ms) && r.key_bytes() >= from {
                if let Some(o) = order.get_mut(n) {
                    *o = i as u16;
                    n += 1;
                }
            }
        }
        let Some(order) = order.get_mut(..n) else {
            return false;
        };
        sort_slots_by_key(&self.records, order);
        for &slot in order.iter() {
            let Some(r) = self.records.get(usize::from(slot)) else {
                return false;
            };
            let Some((ident, user)) = r.key_bytes().split_at_checked(IDENT_LEN) else {
                return false;
            };
            let meta = RecMeta {
                create_revision: r.create_revision,
                mod_revision: r.mod_revision,
                version: r.version,
                lease_id: r.lease_id,
                expiry_ms: r.expiry_ms,
                commit_ts: r.commit_ts,
                flags: r.flags,
            };
            if !f(ident, user, r.value_bytes(), &meta) {
                break;
            }
        }
        true
    }

    fn gates_memo(&mut self) -> Option<&mut u8> {
        None
    }
}

impl<S: RunStorage> StoredWalk for DiskMaterializer<'_, S> {
    fn walk_stored<F: FnMut(&[u8], &[u8], &[u8], &RecMeta) -> bool>(
        &mut self,
        from: &[u8],
        now_ms: u64,
        mut f: F,
    ) -> bool {
        // The encoded form keeps the order of the stored one (the identity
        // rides in front, fixed width, and the escaping preserves order).
        let mut sb = [0u8; disk_store::MAX_ENCODED_KEY];
        let Some(sn) = encoded(from, &mut sb) else {
            return false;
        };
        let span = disk_store::state_store::KeySpan {
            start: sb.get(..sn).unwrap_or(&[]),
            end: &[],
        };
        let mut resume = 0u64;
        let mut sbuf = [0u8; DISK_SCAN_BUF];
        loop {
            let Ok(p) = self.store.scan_at(span, 0, resume, 64, &mut sbuf) else {
                self.fault = true;
                return false;
            };
            let mut r = Reader::new(&sbuf);
            for _ in 0..p.entries {
                let (Some(klen), Some(vlen)) = (r.u16(), r.u32()) else {
                    return false;
                };
                let (Some(key), Some(val)) = (r.bytes(usize::from(klen)), r.bytes(vlen as usize))
                else {
                    return false;
                };
                resume += 1;
                let mut ubuf = [0u8; MAX_KEY_LEN];
                let decoded = internal_key::decode(key, &mut ubuf);
                let (Some(dec), Some(meta), Some(value)) =
                    (decoded, decode_disk_meta(val), val.get(DISK_META_LEN..))
                else {
                    self.fault = true;
                    return false;
                };
                if meta.expiry_ms != 0 && now_ms >= meta.expiry_ms {
                    continue;
                }
                let ident = ident_bytes(dec.tenant, dec.database, dec.keyspace);
                let user = ubuf.get(..dec.user_key_len).unwrap_or(&[]);
                if !f(&ident, user, value, &meta) {
                    return true;
                }
            }
            match p.progress {
                Progress::Done => return true,
                Progress::InProgress { .. } if p.entries == 0 => {
                    self.fault = true;
                    return false;
                }
                Progress::InProgress { .. } => {}
            }
        }
    }

    fn gates_memo(&mut self) -> Option<&mut u8> {
        Some(&mut self.store.state.span_gates)
    }
}

/// A stored key as the disk provider's seek key.
fn encoded(stored: &[u8], out: &mut [u8]) -> Option<usize> {
    if stored.is_empty() {
        return Some(0);
    }
    let (ident, user) = stored.split_at_checked(IDENT_LEN)?;
    let (t, d, k) = ident_parts(ident)?;
    internal_key::encode_prefix(out, t, d, k, user)
}

fn ident_parts(ident: &[u8]) -> Option<(u32, u32, u32)> {
    let [a, b, c, d, e, f, g, h, i, j, k, l] = *ident else {
        return None;
    };
    Some((
        u32::from_be_bytes([a, b, c, d]),
        u32::from_be_bytes([e, f, g, h]),
        u32::from_be_bytes([i, j, k, l]),
    ))
}

// ── The gate table ────────────────────────────────────────────────────

const ENTRY_IMPORT: u8 = 1;
const ENTRY_FENCED: u8 = 2;
const ENTRY_MOVED: u8 = 3;

#[derive(Clone, Copy)]
struct Entry<'a> {
    kind: u8,
    start: &'a [u8],
    /// Empty: unbounded.
    end: &'a [u8],
}

const NO_GATE: Entry<'static> = Entry {
    kind: 0,
    start: &[],
    end: &[],
};

/// Is `end` (a bound, empty when unbounded) at or past `other`?
fn end_covers(end: &[u8], other: &[u8]) -> bool {
    end.is_empty() || (!other.is_empty() && end >= other)
}

/// Is `key` below `end`?
fn below(key: &[u8], end: &[u8]) -> bool {
    end.is_empty() || key < end
}

/// The table: `[serial:u64][closed:u8][count:u8]` then per entry
/// `[kind:u8][start_len:u16][start][end_len:u16][end]`.
struct Gates<'a> {
    /// The last move this store took a step of.
    serial: u64,
    /// Its part here is over.
    closed: bool,
    entries: [Entry<'a>; GATE_ENTRIES_MAX],
    n: usize,
}

impl<'a> Gates<'a> {
    const fn empty() -> Self {
        Self {
            serial: 0,
            closed: true,
            entries: [NO_GATE; GATE_ENTRIES_MAX],
            n: 0,
        }
    }

    fn parse(src: &'a [u8]) -> Option<Self> {
        let mut r = Reader::new(src);
        let mut g = Self::empty();
        g.serial = r.u64()?;
        g.closed = r.u8()? != 0;
        for _ in 0..r.u8()? {
            g.push(Entry {
                kind: r.u8()?,
                start: r.key()?,
                end: r.key()?,
            })?;
        }
        Some(g)
    }

    fn push(&mut self, e: Entry<'a>) -> Option<()> {
        *self.entries.get_mut(self.n)? = e;
        self.n += 1;
        Some(())
    }

    fn live(&self) -> &[Entry<'a>] {
        self.entries.get(..self.n).unwrap_or(&[])
    }

    fn find(&self, kind: u8) -> Option<Entry<'a>> {
        self.live().iter().find(|e| e.kind == kind).copied()
    }

    fn encode(&self, out: &mut [u8]) -> Option<usize> {
        let mut w = Writer::new(out);
        w.bytes(&self.serial.to_le_bytes())?;
        w.bytes(&[u8::from(self.closed), self.n as u8])?;
        for e in self.live() {
            w.bytes(&[e.kind])?;
            w.key(e.start)?;
            w.key(e.end)?;
        }
        Some(w.at)
    }

    /// Drop every entry of `kind`.
    fn without(&self, kind: u8) -> Self {
        let mut g = Self::empty();
        g.serial = self.serial;
        g.closed = self.closed;
        for e in self.live() {
            if e.kind != kind {
                let _ = g.push(*e);
            }
        }
        g
    }

    /// The table with `[start, end)` no longer among the moved spans.
    fn reclaimed(&self, start: &'a [u8], end: &'a [u8]) -> Option<Self> {
        let mut g = Self::empty();
        g.serial = self.serial;
        g.closed = self.closed;
        for e in self.live() {
            let apart = !below(e.start, end) || !below(start, e.end);
            if e.kind != ENTRY_MOVED || apart {
                g.push(*e)?;
                continue;
            }
            if e.start < start {
                g.push(Entry { end: start, ..*e })?;
            }
            if !end_covers(end, e.end) {
                g.push(Entry { start: end, ..*e })?;
            }
        }
        Some(g)
    }

    /// The table with `[start, end)` moved away, joined to the moved spans
    /// it touches.
    fn moved(&self, start: &'a [u8], end: &'a [u8]) -> Option<Self> {
        let mut g = Self::empty();
        g.serial = self.serial;
        g.closed = self.closed;
        let mut joined = Entry {
            kind: ENTRY_MOVED,
            start,
            end,
        };
        // The moved spans are disjoint and apart, so one pass that widens
        // the new one can only meet each of them once.
        for e in self.live() {
            let touches = (joined.end.is_empty() || e.start <= joined.end)
                && (e.end.is_empty() || joined.start <= e.end);
            if e.kind != ENTRY_MOVED || !touches {
                g.push(*e)?;
                continue;
            }
            if e.start < joined.start {
                joined.start = e.start;
            }
            if end_covers(e.end, joined.end) {
                joined.end = e.end;
            }
        }
        g.push(joined)?;
        Some(g)
    }
}

/// The table's bytes into `buf`: their length, 0 when the store has none.
/// `None` on a fault.
fn load_gates<M: Materializer>(store: &mut M, buf: &mut [u8; GATE_TABLE_MAX]) -> Option<usize> {
    in_store_space(store, KS_SPAN_GATE, |s| {
        match s.get_live(GATE_KEY, 0, buf) {
            GetOutcome::Found { value_len, .. } => Some(value_len),
            GetOutcome::Absent => Some(0),
            GetOutcome::TooBig | GetOutcome::Fault => None,
        }
    })
}

fn parse_gates(src: &[u8]) -> Option<Gates<'_>> {
    if src.is_empty() {
        return Some(Gates::empty());
    }
    Gates::parse(src)
}

fn store_gates<M: Materializer>(store: &mut M, g: &Gates<'_>) -> Option<()> {
    let mut b = [0u8; GATE_TABLE_MAX];
    let n = g.encode(&mut b)?;
    if let Some(memo) = store.gates_memo() {
        *memo = GATES_UNKNOWN;
    }
    in_store_space(store, KS_SPAN_GATE, |s| {
        s.put_meta(GATE_KEY, b.get(..n).unwrap_or(&[]))
    })
    .then_some(())
}

/// How an op meets a key or a span.
#[derive(Clone, Copy)]
enum Touch<'a> {
    Key(&'a [u8]),
    /// `[start, end)`, an empty end unbounded.
    Span(&'a [u8], &'a [u8]),
    /// Every key the store holds.
    All,
}

/// The gate's answer to an op: the refusal to give, if it must be refused.
/// Asked once, before the op has any effect.
pub fn refusal<M: Materializer>(store: &mut M, op: u8, body: &[u8]) -> Option<u8> {
    if store.gates_memo().is_some_and(|m| *m == GATES_NONE) {
        return None;
    }
    let mut buf = [0u8; GATE_TABLE_MAX];
    let Some(n) = load_gates(store, &mut buf) else {
        return Some(KV_RESULT_INTERNAL);
    };
    let Some(gates) = parse_gates(buf.get(..n).unwrap_or(&[])) else {
        return Some(KV_RESULT_INTERNAL);
    };
    if let Some(memo) = store.gates_memo() {
        *memo = if gates.n == 0 { GATES_NONE } else { GATES_SOME };
    }
    if gates.n == 0 {
        return None;
    }
    let mut refused = None;
    touched(op, body, 0, &mut |t, writes| {
        for e in gates.live() {
            let hit = match t {
                // The supervisor's records are no range's.
                Touch::Key(k) => k >= e.start && below(k, e.end) && !supervisors(k),
                Touch::Span(s, end) => {
                    below(s, e.end) && below(e.start, end) && !(supervisors(s) && supervisors(end))
                }
                // Of a span that left there is nothing to lose.
                Touch::All => e.kind != ENTRY_MOVED,
            };
            if !hit {
                continue;
            }
            match e.kind {
                ENTRY_FENCED if writes => refused = refused.or(Some(KV_RESULT_QUOTA)),
                ENTRY_FENCED => {}
                // The caller's route is the thing that is wrong.
                _ => refused = Some(KV_RESULT_DIRTY_EPOCH),
            }
        }
    });
    refused
}

/// Call `f(touch, writes)` for every key and span `op` names. A malformed
/// body names what could be read of it: the op itself refuses it.
fn touched<F: FnMut(Touch<'_>, bool)>(op: u8, body: &[u8], depth: usize, f: &mut F) -> Option<()> {
    let mut r = Reader::new(body);
    match op {
        KV_OP_GET | KV_OP_STRLEN => f(Touch::Key(r.key()?), false),
        KV_OP_GET_AT => {
            r.u64()?;
            f(Touch::Key(r.key()?), false);
        }
        KV_OP_PUT | KV_OP_PUT_MANIFEST | KV_OP_INCR | KV_OP_DECR | KV_OP_APPEND | KV_OP_PREPEND
        | KV_OP_CAS => f(Touch::Key(r.key()?), true),
        KV_OP_DELETE | KV_OP_MGET | KV_OP_EXISTS => {
            for _ in 0..r.u16()? {
                f(Touch::Key(r.key()?), op == KV_OP_DELETE);
            }
        }
        KV_OP_MSET => {
            for _ in 0..r.u16()? {
                f(Touch::Key(r.key()?), true);
                let n = r.u32()?;
                r.bytes(n as usize)?;
            }
        }
        KV_OP_TXN => txn_touched(&mut r, depth, f)?,
        KV_OP_TXN_PREPARE => {
            r.bytes(16 + 16 + 8 + 4)?;
            txn_touched(&mut r, depth, f)?;
        }
        // An intent under a fence is still resolved here (the fence waits for
        // it). Of a key this store does not serve it knows nothing, and may
        // not say that its intent is gone: the transaction's record would be
        // deleted on that word (`txn.rs`, "When a record goes").
        KV_OP_TXN_RESOLVE => {
            r.bytes(16 + 16 + 4 + 1 + 8)?;
            for _ in 0..r.u16()? {
                f(Touch::Key(r.key()?), false);
            }
        }
        KV_OP_TXN_RECORD => {
            let mut key = [0u8; KEYSPACE_PREFIX_LEN + 16];
            let mut w = Writer::new(&mut key);
            w.bytes(&KS_TXN_RECORD.to_be_bytes())?;
            // A `TransactionRecord`: `[tag:u16][len:u16][txn_id:16]…`.
            r.bytes(4)?;
            w.bytes(r.bytes(16)?)?;
            f(Touch::Key(&key), true);
        }
        KV_OP_IDEMPOTENT if depth == 0 => {
            r.u64()?;
            let inner = r.u8()?;
            touched(inner, r.left, depth + 1, f)?;
        }
        KV_OP_RANGE_SCAN | KV_OP_SCAN_VERSIONS | KV_OP_TXN_RECORDS => {
            f(Touch::Span(r.key()?, r.key()?), false)
        }
        KV_OP_SNAPSHOT_VERSIONS => {
            r.u64()?;
            f(Touch::Span(r.key()?, r.key()?), false);
        }
        KV_OP_RANGE_META => etcd_touched(&mut r, false, f)?,
        KV_OP_DELETE_META => etcd_touched(&mut r, true, f)?,
        KV_OP_ETCD_TXN => etcd_txn_touched(&mut r, depth, f)?,
        KV_OP_FLUSH | KV_OP_LEASE_REVOKE => f(Touch::All, true),
        // The rest name no client key.
        _ => {}
    }
    Some(())
}

fn txn_touched<F: FnMut(Touch<'_>, bool)>(
    r: &mut Reader<'_>,
    depth: usize,
    f: &mut F,
) -> Option<()> {
    if depth > 1 {
        return None;
    }
    for _ in 0..r.u16()? {
        r.u8()?;
        f(Touch::Key(r.key()?), false);
        r.u64()?;
    }
    for _branch in 0..2 {
        for _ in 0..r.u16()? {
            let op = r.u8()?;
            let sub = r.key()?;
            // Its ops are single-key ones; a nested transaction is not.
            if op != KV_OP_TXN && op != KV_OP_ETCD_TXN && op != KV_OP_IDEMPOTENT {
                touched(op, sub, depth + 1, f)?;
            }
        }
    }
    Some(())
}

/// A key and its range end as etcd states them: no end, the one key; `\0`,
/// everything from the key on.
fn etcd_touched<F: FnMut(Touch<'_>, bool)>(
    r: &mut Reader<'_>,
    writes: bool,
    f: &mut F,
) -> Option<()> {
    let start = r.key()?;
    f(
        match r.key()? {
            [] => Touch::Key(start),
            [0] => Touch::Span(start, &[]),
            end => Touch::Span(start, end),
        },
        writes,
    );
    Some(())
}

fn etcd_txn_touched<F: FnMut(Touch<'_>, bool)>(
    r: &mut Reader<'_>,
    depth: usize,
    f: &mut F,
) -> Option<()> {
    if depth > types::ETCD_TXN_DEPTH_MAX {
        return None;
    }
    for _ in 0..r.u8()? {
        r.bytes(2)?;
        etcd_touched(r, false, f)?;
        r.u64()?;
        let n = r.u32()?;
        r.bytes(n as usize)?;
    }
    for _branch in 0..2 {
        for _ in 0..r.u8()? {
            let kind = r.u8()?;
            let n = r.u32()?;
            let mut sub = Reader::new(r.bytes(n as usize)?);
            match kind {
                types::ETCD_OP_RANGE => etcd_touched(&mut sub, false, f)?,
                types::ETCD_OP_DELETE => etcd_touched(&mut sub, true, f)?,
                types::ETCD_OP_TXN => etcd_txn_touched(&mut sub, depth + 1, f)?,
                _ => f(Touch::Key(sub.key()?), true),
            }
        }
    }
    Some(())
}

// ── Walking a span ────────────────────────────────────────────────────

/// Which records a walk meets.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Walk {
    /// The ones that go with a moving span: its records, and the
    /// exactly-once records. Those name no key, so every one goes with
    /// every move, and stays behind too: a request tried again after the
    /// move must still be known.
    Moving,
    /// Exactly the keys in the bounds.
    Bare,
}

/// Is `ident` one of the store's own keyspaces (its chunks, origins, fence,
/// holds, gates and parts)?
fn own_space(ident: &[u8]) -> bool {
    matches!(
        ident_parts(ident),
        Some((_, _, ks)) if matches!(ks >> 16, 0x8008 | 0x800C | 0x800D)
    )
}

/// A user key that belongs to the store it is in, not to the range that
/// covers it: a transaction's intents sit beside the keys they shadow (a
/// fence waits for them to go), and the supervisor's records in partition 0.
fn stays(user: &[u8]) -> bool {
    user.starts_with(&KS_TXN_INTENT.to_be_bytes()) || supervisors(user)
}

fn supervisors(user: &[u8]) -> bool {
    user.starts_with(&KS_LIFECYCLE_OP.to_be_bytes())
}

fn exactly_once(user: &[u8]) -> bool {
    user.starts_with(&KS_IDEMPOTENCY.to_be_bytes())
}

/// Where a walk goes when it meets a key outside what it wants.
enum Skip {
    /// To this user key, in the same identity.
    To,
    ToExactlyOnce,
    NextIdentity,
}

/// Every record of `[start, end)` under every identity, after the stored
/// key `after` (empty: from the first), in stored-key order, until `f`
/// answers `false`: `f(identity, user_key, value, meta)`. `None` on a fault;
/// else whether the walk ran out (rather than being stopped).
fn walk_span<M, F>(
    store: &mut M,
    what: Walk,
    (start, end): (&[u8], &[u8]),
    after: &[u8],
    now_ms: u64,
    mut f: F,
) -> Option<bool>
where
    M: Materializer,
    F: FnMut(&[u8], &[u8], &[u8], &RecMeta) -> bool,
{
    // The stored key to go on from, itself included.
    let mut pos = [0u8; MAX_KEY_LEN + 1];
    let mut pos_len;
    {
        let mut w = Writer::new(&mut pos);
        if after.is_empty() {
            w.bytes(&[0u8; IDENT_LEN])?;
            w.bytes(start)?;
        } else {
            w.bytes(after)?;
            w.bytes(&[0])?;
        }
        pos_len = w.at;
    }
    let once = KS_IDEMPOTENCY.to_be_bytes();
    loop {
        let mut skip = None;
        let mut stopped = false;
        let mut ident = [0u8; IDENT_LEN];
        let walked = store.walk_stored(pos.get(..pos_len)?, now_ms, |id, user, value, meta| {
            if what == Walk::Moving && own_space(id) {
                skip = Some(Skip::NextIdentity);
            } else if user >= start && below(user, end) {
                if what == Walk::Moving && stays(user) {
                    return true;
                }
                stopped = !f(id, user, value, meta);
                return !stopped;
            } else if what == Walk::Moving && exactly_once(user) {
                stopped = !f(id, user, value, meta);
                return !stopped;
            } else {
                let to_once = what == Walk::Moving && user < &once[..];
                skip = Some(if user < start && !(to_once && once[..] < *start) {
                    Skip::To
                } else if to_once {
                    Skip::ToExactlyOnce
                } else {
                    Skip::NextIdentity
                });
            }
            for (d, s) in ident.iter_mut().zip(id) {
                *d = *s;
            }
            false
        });
        if !walked {
            return None;
        }
        let Some(skip) = skip else {
            return Some(!stopped);
        };
        let mut w = Writer::new(&mut pos);
        match skip {
            Skip::To => {
                w.bytes(&ident)?;
                w.bytes(start)?;
            }
            Skip::ToExactlyOnce => {
                w.bytes(&ident)?;
                w.bytes(&once)?;
            }
            Skip::NextIdentity => match ident_successor(&ident) {
                Some(next) => w.bytes(&next)?,
                None => return Some(true),
            },
        }
        pos_len = w.at;
    }
}

// ── The import's progress ─────────────────────────────────────────────

/// How far an import has come: `[seq:u64][done:u8][cursor…]`.
struct Copied {
    /// The last page applied.
    seq: u64,
    /// That page was its pass's last.
    done: bool,
    cursor: [u8; MAX_KEY_LEN],
    cursor_len: usize,
}

impl Copied {
    const fn none() -> Self {
        Self {
            seq: 0,
            done: false,
            cursor: [0; MAX_KEY_LEN],
            cursor_len: 0,
        }
    }

    fn cursor(&self) -> &[u8] {
        self.cursor.get(..self.cursor_len).unwrap_or(&[])
    }
}

fn load_progress<M: Materializer>(store: &mut M) -> Option<Copied> {
    let mut b = [0u8; 9 + MAX_KEY_LEN];
    let n = in_store_space(store, KS_SPAN_GATE, |s| {
        match s.get_live(IMPORT_KEY, 0, &mut b) {
            GetOutcome::Found { value_len, .. } => Some(value_len),
            GetOutcome::Absent => Some(0),
            _ => None,
        }
    })?;
    let mut p = Copied::none();
    if n == 0 {
        return Some(p);
    }
    let mut r = Reader::new(b.get(..n)?);
    p.seq = r.u64()?;
    p.done = r.u8()? != 0;
    let mut w = Writer::new(&mut p.cursor);
    w.bytes(r.left)?;
    p.cursor_len = w.at;
    Some(p)
}

fn store_progress<M: Materializer>(
    store: &mut M,
    seq: u64,
    done: bool,
    cursor: &[u8],
) -> Option<()> {
    let mut b = [0u8; 9 + MAX_KEY_LEN];
    let mut w = Writer::new(&mut b);
    w.bytes(&seq.to_le_bytes())?;
    w.bytes(&[u8::from(done)])?;
    w.bytes(cursor)?;
    let n = w.at;
    in_store_space(store, KS_SPAN_GATE, |s| {
        s.put_meta(IMPORT_KEY, b.get(..n).unwrap_or(&[]))
    })
    .then_some(())
}

// ── The ops ───────────────────────────────────────────────────────────

const BAD: (u8, usize) = (KV_RESULT_INTERNAL, 0);

/// A move's step this store must not take: an older move's, one out of
/// order, or one of a move whose part here is over.
const STALE: (u8, usize) = (KV_RESULT_CAS_FAILED, 0);

/// [`KV_OP_SPAN_GATE`].
pub(super) fn apply_span_gate<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    gate_step(store, body, out, now_ms).unwrap_or(BAD)
}

fn gate_step<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> Option<(u8, usize)> {
    let mut r = Reader::new(body);
    let (action, serial) = (r.u8()?, r.u64()?);
    let (start, end, source_ts) = (r.key()?, r.key()?, r.u64()?);
    if serial == 0 || start.len() > BOUND_MAX || end.len() > BOUND_MAX || !below(start, end) {
        return None;
    }
    let mut buf = [0u8; GATE_TABLE_MAX];
    let n = load_gates(store, &mut buf)?;
    let mut g = parse_gates(buf.get(..n)?)?;
    if serial < g.serial {
        return Some(STALE);
    }
    let fresh = serial > g.serial;
    if fresh && !g.closed {
        // Another move is in progress here.
        return Some((KV_RESULT_EXISTS, 0));
    }
    let is_ours = |e: Option<Entry<'_>>| e.is_some_and(|e| e.start == start && e.end == end);
    // This move's part here ended with the span served elsewhere.
    let gone = !fresh
        && g.closed
        && g.live()
            .iter()
            .any(|e| e.kind == ENTRY_MOVED && e.start <= start && end_covers(e.end, end));
    let mut more = false;
    match action {
        GATE_IMPORT | GATE_FENCE if !fresh => {
            let kind = if action == GATE_IMPORT {
                ENTRY_IMPORT
            } else {
                ENTRY_FENCED
            };
            // Asked again: it stands. Closed since: it does not come back.
            if !is_ours(g.find(kind)) {
                return Some(STALE);
            }
        }
        GATE_IMPORT => {
            let Some(mut next) = g.reclaimed(start, end) else {
                return Some((KV_RESULT_TOO_LARGE, 0));
            };
            next.serial = serial;
            next.closed = false;
            let entry = Entry {
                kind: ENTRY_IMPORT,
                start,
                end,
            };
            if next.push(entry).is_none() || next.encode(&mut [0u8; GATE_TABLE_MAX]).is_none() {
                return Some((KV_RESULT_TOO_LARGE, 0));
            }
            store_gates(store, &next)?;
            store_progress(store, 0, true, &[])?;
        }
        GATE_FENCE => {
            if let Some(len) = intent_in(store, start, end, None, out, now_ms)? {
                return Some((KV_RESULT_TXN_PENDING, len));
            }
            g.serial = serial;
            g.closed = false;
            let entry = Entry {
                kind: ENTRY_FENCED,
                start,
                end,
            };
            if g.push(entry).is_none() || g.encode(&mut [0u8; GATE_TABLE_MAX]).is_none() {
                return Some((KV_RESULT_TOO_LARGE, 0));
            }
            store_gates(store, &g)?;
        }
        GATE_MOVED if fresh || (g.closed && !gone) => return Some(STALE),
        GATE_MOVED => {
            if !g.closed {
                if !is_ours(g.find(ENTRY_FENCED)) {
                    return Some(STALE);
                }
                let mut next = g.without(ENTRY_FENCED).moved(start, end)?;
                next.closed = true;
                store_gates(store, &next)?;
            }
        }
        GATE_OPEN | GATE_LIFT if gone => return Some(STALE),
        GATE_OPEN if fresh => return Some(STALE),
        GATE_OPEN => {
            if !g.closed {
                let p = load_progress(store)?;
                if !is_ours(g.find(ENTRY_IMPORT)) || !p.done || (p.seq >> 32) as u32 != PASS_FENCED
                {
                    return Some(STALE);
                }
                let mut next = g.without(ENTRY_IMPORT);
                next.closed = true;
                store_gates(store, &next)?;
                // Read back by the host as this store's own frontier.
                store.set_commit_ts(store.commit_ts().max(source_ts));
            }
        }
        GATE_LIFT => {
            if fresh || !g.closed {
                let mut next = g.without(ENTRY_FENCED);
                next.serial = serial;
                next.closed = true;
                store_gates(store, &next)?;
            }
        }
        GATE_CANCEL => {
            more = gone;
            if fresh || !g.closed {
                let mut next = if is_ours(g.find(ENTRY_IMPORT)) {
                    more = true;
                    g.without(ENTRY_IMPORT).moved(start, end)?
                } else {
                    g.without(ENTRY_IMPORT)
                };
                next.serial = serial;
                next.closed = true;
                store_gates(store, &next)?;
            }
        }
        GATE_DROP => {
            if !gone {
                return Some(STALE);
            }
            more = drop_records(store, (start, end), &[], now_ms, |_, _| true)?;
        }
        _ => return None,
    }
    // This move's import, when it is the one this store has.
    let p = if matches!(action, GATE_IMPORT) {
        load_progress(store)?
    } else {
        Copied::none()
    };
    let mut w = Writer::new(out);
    w.bytes(&[u8::from(more)])?;
    w.bytes(&p.seq.to_le_bytes())?;
    w.bytes(&[u8::from(p.done)])?;
    w.key(p.cursor())?;
    w.bytes(&store.commit_ts().to_le_bytes())?;
    Some((KV_RESULT_OK, w.at))
}

/// The first intent (of `txn`, if one is named) on a key of `[start, end)`,
/// if there is one, as the answer a read it blocks gives (its length; 0 for an intent
/// that does not decode): the router drives that transaction to its
/// outcome, so a fence does not wait for a coordinator that died.
pub(super) fn intent_in<M: Materializer>(
    store: &mut M,
    start: &[u8],
    end: &[u8],
    txn: Option<u128>,
    out: &mut [u8],
    now_ms: u64,
) -> Option<Option<usize>> {
    let mut sb = [0u8; KEYSPACE_PREFIX_LEN + BOUND_MAX];
    let mut eb = [0u8; KEYSPACE_PREFIX_LEN + BOUND_MAX];
    let mut w = Writer::new(&mut sb);
    w.bytes(&KS_TXN_INTENT.to_be_bytes())?;
    w.bytes(start)?;
    let sn = w.at;
    let mut w = Writer::new(&mut eb);
    if end.is_empty() {
        w.bytes(&(KS_TXN_INTENT + 1).to_be_bytes())?;
    } else {
        w.bytes(&KS_TXN_INTENT.to_be_bytes())?;
        w.bytes(end)?;
    }
    let en = w.at;
    let span = (sb.get(..sn)?, eb.get(..en)?);
    let mut found = None;
    walk_span(store, Walk::Bare, span, &[], now_ms, |id, key, value, _| {
        let by = value
            .get(..txn::INTENT_WIRE_LEN)
            .and_then(txn::IntentRecord::decode);
        if txn.is_some_and(|t| by.is_none_or(|by| by.transaction_id != t)) {
            return true;
        }
        let key = key.get(KEYSPACE_PREFIX_LEN..).unwrap_or(&[]);
        let said = by.zip(ident_parts(id));
        found = Some(match said.map(|(by, id)| pending_body(out, &by, id, key)) {
            Some((KV_RESULT_TXN_PENDING, len)) => len,
            _ => 0,
        });
        false
    })?;
    Some(found)
}

/// Delete up to [`DROP_MAX`] records of the span after `after` that `stale`
/// says to: whether some may remain. Exactly-once records are kept.
fn drop_records<M, F>(
    store: &mut M,
    span: (&[u8], &[u8]),
    after: &[u8],
    now_ms: u64,
    mut stale: F,
) -> Option<bool>
where
    M: Materializer,
    F: FnMut(&[u8], &[u8]) -> bool,
{
    // The keys first, then the deletes: a walk cannot outlive a change.
    let mut keys = [0u8; DROP_KEYS];
    let mut n = 0u16;
    let mut w = Writer::new(&mut keys);
    let mut more = false;
    walk_span(
        store,
        Walk::Moving,
        span,
        after,
        now_ms,
        |id, user, _, _| {
            if exactly_once(user) || !stale(id, user) {
                return true;
            }
            let fits = w.at + 2 + id.len() + user.len() <= DROP_KEYS;
            if n == DROP_MAX || !fits {
                more = true;
                return false;
            }
            let _ = w.bytes(&((id.len() + user.len()) as u16).to_le_bytes());
            let _ = w.bytes(id);
            let _ = w.bytes(user);
            n += 1;
            true
        },
    )?;
    let mut r = Reader::new(&keys);
    let (t, d, k) = store.key_identity();
    for _ in 0..n {
        let (ident, user) = r.key()?.split_at_checked(IDENT_LEN)?;
        let (it, id, ik) = ident_parts(ident)?;
        store.set_key_identity(it, id, ik);
        let gone = store.remove(user, now_ms);
        store.set_key_identity(t, d, k);
        gone?;
    }
    if n > 0 {
        store.bump_revision();
    }
    silence(store);
    Some(more)
}

/// A moved record is no client's write: no watcher is told of it.
fn silence<M: Materializer>(store: &mut M) {
    if let Some(j) = store.journal() {
        j.clear();
    }
}

/// [`KV_OP_TXN_RECORDS`]. The cursor counts the records already answered, so
/// deleting some between two pages makes the walk step over as many.
pub(super) fn apply_txn_records<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    txn_records(store, body, out, now_ms).unwrap_or(BAD)
}

fn txn_records<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> Option<(u8, usize)> {
    let q = super::parse_range_scan_body(body)?;
    let (head, records) = out.split_at_mut_checked(10)?;
    let mut w = Writer::new(records);
    let (mut met, mut count) = (0u64, 0u16);
    let span = (q.start, q.end);
    let all = walk_span(store, Walk::Bare, span, &[], now_ms, |id, key, value, _| {
        if met < q.cursor {
            met += 1;
            return true;
        }
        let need = 2 + key.len() + 4 + id.len() + value.len();
        if count == q.limit || w.at + need > w.buf.len() {
            return false;
        }
        let _ = w.key(key);
        let _ = w.bytes(&((id.len() + value.len()) as u32).to_le_bytes());
        let _ = w.bytes(id);
        let _ = w.bytes(value);
        count += 1;
        true
    })?;
    if !all && count == 0 {
        return None;
    }
    let next = if all { 0 } else { q.cursor + u64::from(count) };
    let at = w.at;
    let mut h = Writer::new(head);
    h.bytes(&next.to_le_bytes())?;
    h.bytes(&count.to_le_bytes())?;
    Some((KV_RESULT_RANGE, 10 + at))
}

/// [`KV_OP_SPAN_READ`]: body `[serial:u64][fenced:u8][start_len:u16][start]`
/// `[end_len:u16][end][after_len:u16][after][max:u16]`. `after` is the
/// stored key (identity and user key) the last page ended on; `max` bounds
/// the page's bytes, though a page always carries one record. With `fenced`
/// the page is answered only by a store that holds this move's fence, so a
/// replica that has not applied it yet cannot answer the second pass.
///
/// Answered `KV_RESULT_OK` with a page ([`PAGE_HEAD`], then records).
pub(super) fn apply_span_read<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    span_read(store, body, out, now_ms).unwrap_or(BAD)
}

fn span_read<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> Option<(u8, usize)> {
    let mut r = Reader::new(body);
    let (serial, fenced) = (r.u64()?, r.u8()? != 0);
    let (start, end) = (r.key()?, r.key()?);
    let (after, max) = (r.key()?, usize::from(r.u16()?));
    if fenced {
        let mut buf = [0u8; GATE_TABLE_MAX];
        let n = load_gates(store, &mut buf)?;
        let g = parse_gates(buf.get(..n)?)?;
        let held = g
            .find(ENTRY_FENCED)
            .is_some_and(|e| e.start == start && e.end == end);
        if g.serial != serial || !held {
            return Some(STALE);
        }
    }
    let revision = store.revision();
    let (head, records) = out.split_at_mut_checked(PAGE_HEAD)?;
    let mut w = Writer::new(records);
    let mut count = 0u16;
    let mut refused = None;
    let all = walk_span(
        store,
        Walk::Moving,
        (start, end),
        after,
        now_ms,
        |id, user, value, meta| {
            if meta.flags & RECORD_MANIFEST != 0 {
                refused = Some(KV_RESULT_MANIFEST);
                return false;
            }
            let need = PAGE_RECORD_FIXED + user.len() + value.len();
            let room = count < PAGE_RECORDS_MAX && PAGE_HEAD + w.at + need <= max;
            if count > 0 && !room {
                return false;
            }
            if w.at + need > w.buf.len() {
                refused = Some(KV_RESULT_TOO_LARGE);
                return false;
            }
            let _ = put_record(&mut w, id, user, value, meta);
            count += 1;
            true
        },
    )?;
    if let Some(code) = refused {
        // A full answer buffer is only a refusal for the page's first.
        if code == KV_RESULT_MANIFEST || count == 0 {
            return Some((code, 0));
        }
    }
    let at = w.at;
    let mut h = Writer::new(head);
    h.bytes(&revision.to_le_bytes())?;
    h.bytes(&now_ms.to_le_bytes())?;
    h.bytes(&[u8::from(all)])?;
    h.bytes(&count.to_le_bytes())?;
    Some((KV_RESULT_OK, PAGE_HEAD + at))
}

fn put_record(
    w: &mut Writer<'_>,
    ident: &[u8],
    user: &[u8],
    value: &[u8],
    meta: &RecMeta,
) -> Option<()> {
    w.bytes(ident)?;
    w.key(user)?;
    w.bytes(&(value.len() as u32).to_le_bytes())?;
    w.bytes(value)?;
    w.bytes(&meta.version.to_le_bytes())?;
    w.bytes(&meta.lease_id.to_le_bytes())?;
    w.bytes(&meta.expiry_ms.to_le_bytes())?;
    w.bytes(&meta.commit_ts.to_le_bytes())?;
    w.bytes(&[meta.flags])
}

/// [`KV_OP_SPAN_WRITE`]: body `[serial:u64][seq:u64][page…]`, `seq` from
/// [`seq_of`]. Takes the page that follows the last one it took; one it has
/// taken is answered and changes nothing. Answered `KV_RESULT_OK` with
/// `[more:u8]`: non-zero when the interval still holds records the page
/// does not, and the same page must be sent again.
pub(super) fn apply_span_write<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    span_write(store, body, out, now_ms).unwrap_or(BAD)
}

fn span_write<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> Option<(u8, usize)> {
    let more = out.first_mut()?;
    *more = 0;
    let mut r = Reader::new(body);
    let (serial, seq) = (r.u64()?, r.u64()?);
    let page = r.left;
    let src_revision = r.u64()?;
    let src_clock = r.u64()?;
    r.u8()?;
    let count = r.u16()?;
    let records = r.left;

    let mut buf = [0u8; GATE_TABLE_MAX];
    let n = load_gates(store, &mut buf)?;
    let g = parse_gates(buf.get(..n)?)?;
    let Some(span) = g.find(ENTRY_IMPORT) else {
        return Some(STALE);
    };
    if g.serial != serial {
        return Some(STALE);
    }
    let p = load_progress(store)?;
    if seq <= p.seq {
        return Some((KV_RESULT_OK, 1));
    }
    let (pass, page_no) = ((seq >> 32) as u32, seq as u32);
    let next_of_pass = seq == p.seq + 1 && !p.done;
    let next_pass = p.done && page_no == 1 && u64::from(pass) == (p.seq >> 32) + 1;
    if !next_of_pass && !next_pass {
        return Some(STALE);
    }
    let mut cursor = [0u8; MAX_KEY_LEN];
    let (cursor_len, last) = page_end(page, &mut cursor)?;
    let upto = cursor.get(..cursor_len)?;
    let after = if next_pass { &[][..] } else { p.cursor() };

    // Before anything is written: all of it is past the source's revisions.
    store.raise_revision(src_revision);
    // What the target has in the interval and the page does not.
    let bounds = (span.start, span.end);
    let stale = drop_records(store, bounds, after, now_ms, |id, user| {
        let past = !last && (id, user) > upto.split_at_checked(IDENT_LEN).unwrap_or((&[], &[]));
        !past && !page_has(records, count, id, user)
    })?;
    if stale {
        *more = 1;
        return Some((KV_RESULT_OK, 1));
    }
    if store.free_slots() < usize::from(count) + 1 && absent(store, records, count, now_ms)? {
        return Some((KV_RESULT_QUOTA, 0));
    }

    let rev = store.op_revision();
    let mut r = Reader::new(records);
    let mut have = [0u8; MAX_VALUE_LEN];
    let (t, d, k) = store.key_identity();
    for _ in 0..count {
        let rec = take_record(&mut r)?;
        let (it, id, ik) = ident_parts(rec.ident)?;
        store.set_key_identity(it, id, ik);
        // The time it has left, on this store's clock.
        let expiry_ms = match rec.expiry_ms {
            0 => 0,
            e => now_ms.saturating_add(e.saturating_sub(src_clock)).max(1),
        };
        let meta = RecMeta {
            create_revision: rev,
            mod_revision: rev,
            version: rec.version.max(1),
            lease_id: rec.lease,
            expiry_ms,
            commit_ts: rec.commit_ts,
            flags: rec.flags,
        };
        let held = match store.get_live(rec.user, now_ms, &mut have) {
            GetOutcome::Absent => false,
            GetOutcome::Found { .. } if exactly_once(rec.user) => true,
            // The same record, already here: only its time is restated.
            GetOutcome::Found { value_len, meta: m } => {
                have.get(..value_len) == Some(rec.value)
                    && (m.version, m.lease_id, m.commit_ts, m.flags)
                        == (meta.version, meta.lease_id, meta.commit_ts, meta.flags)
                    && (m.expiry_ms == 0) == (expiry_ms == 0)
                    && m.expiry_ms.abs_diff(expiry_ms) < EXPIRY_SLACK_MS
            }
            GetOutcome::TooBig | GetOutcome::Fault => return None,
        };
        if !held && !store.import_exact(rec.user, rec.value, &meta) {
            return None;
        }
    }
    store.set_key_identity(t, d, k);
    store_progress(store, seq, last, upto)?;
    silence(store);
    Some((KV_RESULT_OK, 1))
}

/// Two clocks read on two nodes do not agree to the millisecond: a deadline
/// this close is the same one, and the record is not written again for it.
const EXPIRY_SLACK_MS: u64 = 1_000;

fn page_has(records: &[u8], count: u16, ident: &[u8], user: &[u8]) -> bool {
    let mut r = Reader::new(records);
    for _ in 0..count {
        let Some(rec) = take_record(&mut r) else {
            return false;
        };
        if rec.ident == ident && rec.user == user {
            return true;
        }
    }
    false
}

/// Would the page's new keys outgrow the room left?
fn absent<M: Materializer>(store: &mut M, records: &[u8], count: u16, now_ms: u64) -> Option<bool> {
    let mut r = Reader::new(records);
    let mut new = 1usize;
    let (t, d, k) = store.key_identity();
    let mut have = [0u8; MAX_VALUE_LEN];
    for _ in 0..count {
        let rec = take_record(&mut r)?;
        let (it, id, ik) = ident_parts(rec.ident)?;
        store.set_key_identity(it, id, ik);
        if let GetOutcome::Absent = store.get_live(rec.user, now_ms, &mut have) {
            new += 1;
        }
    }
    store.set_key_identity(t, d, k);
    Some(new > store.free_slots())
}

/// [`KV_OP_PART`]: one part of an op whose body is larger than a command.
/// Body [`PART_HEAD`] then at most [`PART_BYTES_MAX`] bytes. Parts are sent
/// in order, each once the last is answered; every one but the last is kept
/// (`KV_RESULT_OK`), and the last applies the whole and answers as the op
/// does. `KV_RESULT_MISSING_CHUNK`: the parts before it are not here (it
/// was applied already, or another op of the stream took their place); the
/// sender starts again from the first, which an op that may apply twice
/// allows. `stream` is the sender's own.
pub(super) fn apply_part<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    part(store, body, out, now_ms).unwrap_or(BAD)
}

fn part<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> Option<(u8, usize)> {
    let mut r = Reader::new(body);
    let stream = r.u64()?;
    let seq = r.u64()?;
    let (idx, count, inner) = (r.u8()?, r.u8()?, r.u8()?);
    let bytes = r.left;
    let allowed = matches!(inner, KV_OP_SPAN_WRITE | KV_OP_RESTORE);
    if !allowed || count == 0 || count > PARTS_MAX || idx >= count || bytes.len() > PART_BYTES_MAX {
        return None;
    }
    let slot = |i: u8| {
        let [a, b, c, d, e, f, g, h] = stream.to_be_bytes();
        [a, b, c, d, e, f, g, h, i]
    };
    let mut kept = [0u8; PART_HEAD + PART_BYTES_MAX];
    if idx + 1 < count {
        let mut w = Writer::new(&mut kept);
        w.bytes(body)?;
        let n = w.at;
        return in_chunk_space(store, KS_PART, |s| {
            s.put_meta(&slot(idx), kept.get(..n).unwrap_or(&[]))
        })
        .then_some((KV_RESULT_OK, 0));
    }
    let mut whole = [0u8; PART_OP_MAX];
    let mut w = Writer::new(&mut whole);
    for i in 0..idx {
        let got = in_chunk_space(store, KS_PART, |s| s.get_live(&slot(i), 0, &mut kept));
        let n = match got {
            GetOutcome::Found { value_len, .. } => value_len,
            GetOutcome::Absent => return Some((KV_RESULT_MISSING_CHUNK, 0)),
            GetOutcome::TooBig | GetOutcome::Fault => return None,
        };
        let mut p = Reader::new(kept.get(..n)?);
        let same = p.u64()? == stream
            && p.u64()? == seq
            && (p.u8()?, p.u8()?, p.u8()?) == (i, count, inner);
        if !same {
            return Some((KV_RESULT_MISSING_CHUNK, 0));
        }
        w.bytes(p.left)?;
    }
    w.bytes(bytes)?;
    let n = w.at;
    let answer = apply_mat(store, inner, whole.get(..n)?, out, now_ms);
    if answer.0 == KV_RESULT_OK {
        for i in 0..idx {
            if !in_chunk_space(store, KS_PART, |s| s.remove_meta(&slot(i))) {
                return None;
            }
        }
    }
    Some(answer)
}

/// `write_bound` of this module's ops: every record a page places, the
/// deletes of one batch, the table and the progress.
pub(super) fn write_bound(op: u8, body: &[u8]) -> Option<usize> {
    match op {
        KV_OP_PART => {
            let mut r = Reader::new(body.get(16..)?);
            let (idx, count) = (r.u8()?, r.u8()?);
            // The last part's op is known only once it is whole: its page
            // is bounded, whatever it is.
            let op = usize::from(PAGE_RECORDS_MAX) + usize::from(DROP_MAX) + 2;
            Some(if idx + 1 < count {
                1
            } else {
                op + usize::from(count)
            })
        }
        KV_OP_SPAN_WRITE => {
            let n = body
                .get(16 + PAGE_HEAD - 2..16 + PAGE_HEAD)
                .map(|b| Reader::new(b).u16())??;
            Some(usize::from(n) + usize::from(DROP_MAX) + 1)
        }
        _ => Some(usize::from(DROP_MAX) + 2),
    }
}
