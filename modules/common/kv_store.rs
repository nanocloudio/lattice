//! Pure-logic KV state machine — the worker brain, extracted so it
//! compiles into both the no_std PIC module (`modules/app/kv_state_worker/`)
//! and the host-side integration tests (`tests/integration_kv.rs`).
//!
//! Mirrors `clustor/modules/common/replica_facade.rs` in spirit: no
//! syscalls, no `*const SyscallTable`, no channel I/O — just typed
//! body parsing, the deterministic state machine, and typed result
//! body generation.

#[path = "kv_chunks.rs"]
pub mod kv_chunks;

#[path = "types.rs"]
pub mod types;

#[path = "disk_store.rs"]
pub mod disk_store;

#[path = "db_context.rs"]
pub mod db_context;

#[path = "span_move.rs"]
pub mod span_move;

use disk_store::internal_key::{self, ValueKind};
#[path = "txn.rs"]
pub mod txn;

use disk_store::run_storage::RunStorage;
use disk_store::state_store::{KvStateStore, Progress, StoreError};
use disk_store::{
    AppliedMeta, DiskStore, ImageEntry, ImageHeader, BATCH_FORMAT_VERSION, BATCH_HDR_LEN,
    BATCH_MAGIC, IMAGE_FLAG_MEMORY, IMAGE_HDR_LEN, RECORD_FIXED,
};
use types::KV_OP_CHUNK_SWEEP;
use types::{
    DELETE_META_FLAG_MANIFESTS, KV_OP_GET_CHUNK, KV_OP_PUT_CHUNK, KV_OP_PUT_MANIFEST,
    KV_RESULT_BAD_CHUNK, KV_RESULT_MANIFEST, KV_RESULT_MISSING_CHUNK, RANGE_META_FLAG_MANIFESTS,
    VERSIONS_FLAG_MANIFESTS,
};
use types::{KVS_MORE_LIMIT, KVS_MORE_PARTIAL};
use types::{
    KV_ARRAY_ELEMENT_NULL, KV_OP_APPEND, KV_OP_CAS, KV_OP_DECR, KV_OP_DELETE, KV_OP_DELETE_META,
    KV_OP_EXISTS, KV_OP_FLUSH, KV_OP_GET, KV_OP_GET_AT, KV_OP_IDEMPOTENT, KV_OP_IDEMPOTENT_LOOKUP,
    KV_OP_INCR, KV_OP_MGET, KV_OP_MSET, KV_OP_PREPEND, KV_OP_PUT, KV_OP_RANGE, KV_OP_RANGE_META,
    KV_OP_RANGE_SCAN, KV_OP_SCAN, KV_OP_SCAN_AT, KV_OP_SCAN_VERSIONS, KV_OP_SNAPSHOT_VERSIONS,
    KV_OP_STRLEN, KV_OP_TXN, KV_OP_TXN_PREPARE, KV_OP_TXN_RECORD, KV_OP_TXN_RESOLVE,
    KV_RESULT_ARRAY, KV_RESULT_CAS_FAILED, KV_RESULT_COMPACTED, KV_RESULT_FUTURE_REV,
    KV_RESULT_IDEMPOTENT_LOOKUP, KV_RESULT_INTEGER, KV_RESULT_INTERNAL, KV_RESULT_KVS,
    KV_RESULT_NOT_FOUND, KV_RESULT_OK, KV_RESULT_PAUSED, KV_RESULT_QUOTA, KV_RESULT_RANGE,
    KV_RESULT_SCAN_CURSOR, KV_RESULT_TXN, KV_RESULT_TXN_PENDING, KV_RESULT_VERSIONS,
    KV_RESULT_WRONG_TYPE, PUT_FLAG2_MANIFESTS, PUT_FLAG_GET, PUT_FLAG_IGNORE_LEASE,
    PUT_FLAG_IGNORE_VALUE, PUT_FLAG_KEEPTTL, PUT_FLAG_LEASE, PUT_FLAG_NX, PUT_FLAG_PREV_META,
    PUT_FLAG_XX, TXN_CMP_MOD_EQUAL, TXN_CMP_MOD_GREATER, TXN_CMP_MOD_LESS, TXN_CMP_MOD_NOT_EQUAL,
    VERSIONS_FLAG_META, VERSION_KIND_DELETE, VERSION_KIND_PUT,
};
use types::{
    KV_OP_COMPACT, KV_OP_ETCD_TXN, KV_OP_HASH_KV, KV_OP_LEASE_KEYS, KV_OP_LEASE_REVOKE,
    KV_OP_RESTORE, KV_OP_RETAIN, KV_RESULT_DUPLICATE, KV_RESULT_ETCD_TXN, KV_RESULT_EXISTS,
    KV_RESULT_UNSUPPORTED,
};
use types::{KV_RESULT_DIRTY_EPOCH, KV_RESULT_RESERVED, KV_RESULT_TOO_LARGE};

// ── Capacities ────────────────────────────────────────────────────────

/// What an image says of one of the memory store's records besides its key
/// and value, ahead of the value:
/// `[create:8][mod:8][version:8][lease:8][expiry:8][commit_ts:8][flags:1]`.
const IMAGE_ATTRS: usize = 49;
/// The room one [`KvStore::image_step`] call needs: the header and the
/// largest record.
pub const IMAGE_STEP_MIN: usize =
    IMAGE_HDR_LEN + RECORD_FIXED + IMAGE_ATTRS + MAX_KEY_LEN + MAX_VALUE_LEN;

pub const MAX_KEYS: usize = 1024;
/// Longest physical key: the 12-byte identity prefix, a keyspace, and the
/// longest key a model writes — a document index entry at the document
/// id bound (`IDENT_LEN + 4 + models::DOCUMENT_KEY_MAX_LEN`; a
/// contract test holds the two together). A buffer capacity: what one
/// replicated write carries is the consensus entry's bound.
pub const MAX_KEY_LEN: usize = 2584;
pub const MAX_VALUE_LEN: usize = 4096;
/// Longest key a command may name: a longer one is absent to every read,
/// and refused (`KV_RESULT_TOO_LARGE`) by every write.
pub const MAX_COMMAND_KEY: usize = MAX_KEY_LEN - IDENT_LEN;
/// Bytes of before-images one op of the memory store may need to be undone
/// ([`UndoLog`]): a transaction over more than this is refused whole.
pub const UNDO_BYTES: usize = 512 * 1024;

/// Bytes of watch events one command may journal.
pub const JOURNAL_BYTES: usize = 16384;
use types::{JOURNAL_PREV, JOURNAL_PREV_MANIFEST};

// ── Event journal ─────────────────────────────────────────────────────

/// The watch events one command produced, in the order it produced
/// them, as the store saw them: each key's metadata after the write and
/// the version it replaced (etcd's `prev_kv`). The hosting worker frames
/// `MSG_WATCH_EVENT`s from it. A provider journals only while its
/// [`Materializer::journal`] answers one.
///
/// Entry: `[op:1][klen:2][key][vlen:2][value][create:8][version:8]
/// [lease:8][prev:1]`, then when `prev` is not 0
/// `[pvlen:2][pvalue][pcreate:8][pmod:8][pversion:8][please:8]` —
/// [`JOURNAL_PREV_MANIFEST`] when the replaced value is a large value's
/// manifest.
/// `op` is `KV_OP_PUT` or `KV_OP_DELETE`; a `create` of 0 on a put means
/// the write created the key (its create revision is the event's).
#[repr(C)]
pub struct EventJournal {
    pub buf: [u8; JOURNAL_BYTES],
    pub len: usize,
    /// An event did not fit: the journal is incomplete for this command.
    pub overflow: bool,
}

impl EventJournal {
    pub fn clear(&mut self) {
        self.len = 0;
        self.overflow = false;
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "one journal entry: every argument is one of its fields"
    )]
    fn push(
        &mut self,
        op: u8,
        key: &[u8],
        value: &[u8],
        create: u64,
        version: u64,
        lease: u64,
        prev: Option<(&[u8], &RecMeta)>,
    ) {
        let need =
            1 + 2 + key.len() + 2 + value.len() + 25 + prev.map_or(0, |(v, _)| 2 + v.len() + 32);
        let at = self.len;
        if self.overflow
            || key.len() > u16::MAX as usize
            || value.len() > u16::MAX as usize
            || at + need > JOURNAL_BYTES
        {
            self.overflow = true;
            return;
        }
        let b = &mut self.buf[at..at + need];
        let mut p = 0usize;
        let mut put = |bytes: &[u8]| {
            b[p..p + bytes.len()].copy_from_slice(bytes);
            p += bytes.len();
        };
        put(&[op]);
        put(&(key.len() as u16).to_le_bytes());
        put(key);
        put(&(value.len() as u16).to_le_bytes());
        put(value);
        put(&create.to_le_bytes());
        put(&version.to_le_bytes());
        put(&lease.to_le_bytes());
        match prev {
            Some((v, m)) => {
                put(&[if m.flags & RECORD_MANIFEST != 0 {
                    JOURNAL_PREV_MANIFEST
                } else {
                    JOURNAL_PREV
                }]);
                put(&(v.len() as u16).to_le_bytes());
                put(v);
                put(&m.create_revision.to_le_bytes());
                put(&m.mod_revision.to_le_bytes());
                put(&m.version.to_le_bytes());
                put(&m.lease_id.to_le_bytes());
            }
            None => put(&[0]),
        }
        self.len = at + need;
    }
}

// ── Key log ───────────────────────────────────────────────────────────

/// Bytes of keys one command may stage in its [`KeyLog`].
pub const KEYLOG_BYTES: usize = 32 * 1024;
/// A key-log entry's bytes besides its key: `[rev u64][hint u8][kl u8]`.
pub const KEYLOG_ENTRY_FIXED: usize = 10;
/// A key-log entry's hint: what the write did to the key, as far as the
/// store saw (`storage.namespace`'s change kinds).
pub const KEY_CREATED: u8 = 0;
pub const KEY_MODIFIED: u8 = 1;
pub const KEY_DELETED: u8 = 2;

/// The keys one command changed, key-only, staged while it applies and
/// handed whole to the store provider's change log once the command
/// stands (or dropped with it when it is undone). Unlike the watch journal
/// it holds no values, and it is fed by the materializer itself — every
/// create, overwrite and removal of a record in either store notes its key
/// (the store's own bookkeeping records, and a live record's expiry, lease
/// or flags rewritten in place, are not changes of its content) — so no
/// op the interpreter grows can bypass it.
///
/// A command whose keys do not fit, or that clears the keyspace whole
/// (`FLUSH`), is marked [`overflow`](Self::overflow): its key list is not
/// whole, and the provider takes it as a gap rather than a list.
///
/// Only the keyspace the provider serves is noted ([`want`](Self::want)):
/// another keyspace's writes are not its changes.
pub struct KeyLog {
    pub buf: [u8; KEYLOG_BYTES],
    pub len: usize,
    /// A key did not fit, or the keyspace was cleared whole: the list is
    /// not this command's every change.
    pub overflow: bool,
    /// Whether keys are noted at all (a store provider is served here).
    pub on: bool,
    /// The keyspace noted: `(tenant, database, keyspace)`.
    pub want: (u32, u32, u32),
}

impl KeyLog {
    pub fn clear(&mut self) {
        self.len = 0;
        self.overflow = false;
    }

    /// Note that a write at `rev` did `hint` to `key` in `identity`.
    pub fn note(&mut self, identity: (u32, u32, u32), rev: u64, hint: u8, key: &[u8]) {
        if !self.on || identity != self.want || self.overflow {
            return;
        }
        let at = self.len;
        let end = at + KEYLOG_ENTRY_FIXED + key.len();
        if key.len() > u8::MAX as usize || end > KEYLOG_BYTES {
            self.overflow = true;
            return;
        }
        self.buf[at..at + 8].copy_from_slice(&rev.to_le_bytes());
        self.buf[at + 8] = hint;
        self.buf[at + 9] = key.len() as u8;
        self.buf[at + KEYLOG_ENTRY_FIXED..end].copy_from_slice(key);
        self.len = end;
    }

    /// Note that `identity`'s keyspace was changed whole (`FLUSH`).
    pub fn whole(&mut self, identity: (u32, u32, u32)) {
        if self.on && identity == self.want {
            self.overflow = true;
        }
    }

    /// The staged entries, in the order they were noted: `(rev, hint, key)`.
    pub fn entries(&self) -> KeyLogEntries<'_> {
        KeyLogEntries {
            buf: &self.buf[..self.len],
            at: 0,
        }
    }
}

/// [`KeyLog::entries`].
pub struct KeyLogEntries<'a> {
    buf: &'a [u8],
    at: usize,
}

impl<'a> Iterator for KeyLogEntries<'a> {
    type Item = (u64, u8, &'a [u8]);

    fn next(&mut self) -> Option<(u64, u8, &'a [u8])> {
        let at = self.at;
        let head = self.buf.get(at..at + KEYLOG_ENTRY_FIXED)?;
        let rev = u64::from_le_bytes([
            head[0], head[1], head[2], head[3], head[4], head[5], head[6], head[7],
        ]);
        let kl = head[9] as usize;
        let key = self
            .buf
            .get(at + KEYLOG_ENTRY_FIXED..at + KEYLOG_ENTRY_FIXED + kl)?;
        self.at = at + KEYLOG_ENTRY_FIXED + kl;
        Some((rev, head[8], key))
    }
}

/// Remove `key`, journaling the version it deletes when the provider
/// journals.
fn remove_noted<M: Materializer>(store: &mut M, key: &[u8], now_ms: u64) -> Option<bool> {
    let mut prev = [0u8; MAX_VALUE_LEN];
    let found = match store.get_live(key, now_ms, &mut prev) {
        GetOutcome::Found { value_len, meta } => Some((value_len, meta)),
        GetOutcome::Absent => None,
        GetOutcome::TooBig | GetOutcome::Fault => return None,
    };
    let r = store.remove(key, now_ms);
    if let (Some(true), Some((n, m))) = (r, found) {
        // A deleted manifest releases its value's chunks.
        if let Some(root) = manifest_root(&prev[..n], &m) {
            if !release_root(store, &root, now_ms) {
                return None;
            }
        }
        if let Some(j) = store.journal() {
            j.push(KV_OP_DELETE, key, &[], 0, 0, 0, Some((&prev[..n], &m)));
        }
    }
    r
}

// ── Record ────────────────────────────────────────────────────────────

/// Record flag: the value is a large value's manifest
/// (`kv_chunks::Manifest`), written only by `KV_OP_PUT_MANIFEST` — never
/// inferred from the bytes.
pub const RECORD_MANIFEST: u8 = types::RECORD_FLAG_MANIFEST;

#[repr(C)]
#[derive(Clone, Copy)]
pub struct KvRecord {
    pub used: bool,
    /// [`RECORD_MANIFEST`]: the value is a large value's manifest.
    pub flags: u8,
    pub _pad: [u8; 2],
    pub key_len: u16,
    pub value_len: u32,
    pub create_revision: u64,
    pub mod_revision: u64,
    pub version: u64,
    pub lease_id: u64,
    pub expiry_ms: u64,
    /// MVCC commit timestamp of the write that last touched this
    /// record; `0` = no established timestamp authority.
    pub commit_ts: u64,
    pub key: [u8; MAX_KEY_LEN],
    pub value: [u8; MAX_VALUE_LEN],
}

impl KvRecord {
    pub const fn empty() -> Self {
        Self {
            used: false,
            flags: 0,
            _pad: [0; 2],
            key_len: 0,
            value_len: 0,
            create_revision: 0,
            mod_revision: 0,
            version: 0,
            lease_id: 0,
            expiry_ms: 0,
            commit_ts: 0,
            key: [0; MAX_KEY_LEN],
            value: [0; MAX_VALUE_LEN],
        }
    }

    pub fn key_bytes(&self) -> &[u8] {
        &self.key[..self.key_len as usize]
    }

    fn set_key(&mut self, key: &[u8]) {
        self.used = true;
        self.key_len = key.len() as u16;
        self.key[..key.len()].copy_from_slice(key);
    }

    fn set_value(&mut self, value: &[u8]) {
        self.value_len = value.len() as u32;
        self.value[..value.len()].copy_from_slice(value);
    }

    fn meta(&self) -> RecMeta {
        RecMeta {
            create_revision: self.create_revision,
            mod_revision: self.mod_revision,
            version: self.version,
            lease_id: self.lease_id,
            expiry_ms: self.expiry_ms,
            commit_ts: self.commit_ts,
            flags: self.flags,
        }
    }

    fn set_meta(&mut self, m: &RecMeta) {
        self.create_revision = m.create_revision;
        self.mod_revision = m.mod_revision;
        self.version = m.version;
        self.lease_id = m.lease_id;
        self.expiry_ms = m.expiry_ms;
        self.commit_ts = m.commit_ts;
        self.flags = m.flags;
    }

    /// Everything of the record but its key and value.
    fn attrs(&self) -> [u8; IMAGE_ATTRS] {
        let words = [
            self.create_revision,
            self.mod_revision,
            self.version,
            self.lease_id,
            self.expiry_ms,
            self.commit_ts,
        ];
        let mut out = [0u8; IMAGE_ATTRS];
        for (d, w) in out.chunks_exact_mut(8).zip(words) {
            d.copy_from_slice(&w.to_le_bytes());
        }
        out[IMAGE_ATTRS - 1] = self.flags;
        out
    }

    fn take_attrs(&mut self, attrs: &[u8]) {
        let word = |i: usize| {
            let mut b = [0u8; 8];
            for (d, s) in b.iter_mut().zip(attrs.iter().skip(i * 8)) {
                *d = *s;
            }
            u64::from_le_bytes(b)
        };
        self.create_revision = word(0);
        self.mod_revision = word(1);
        self.version = word(2);
        self.lease_id = word(3);
        self.expiry_ms = word(4);
        self.commit_ts = word(5);
        self.flags = attrs.get(IMAGE_ATTRS - 1).copied().unwrap_or(0);
    }

    pub fn value_bytes(&self) -> &[u8] {
        &self.value[..self.value_len as usize]
    }
}

// ── FNV-1a 64-bit hash ────────────────────────────────────────────────

pub fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in bytes {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

// ── Undo log ──────────────────────────────────────────────────────────

/// What the op in flight changed in the memory store: the record each key it
/// wrote had before. A refused op puts them back, newest first, so a refusal
/// never leaves part of an op behind.
#[repr(C)]
pub struct UndoLog {
    /// Changes are noted: an op is in flight that may be refused after a
    /// write.
    on: bool,
    len: usize,
    revision: u64,
    compact_rev: u64,
    buf: [u8; UNDO_BYTES],
}

/// An entry's bytes after its key and value: the record's attributes, then
/// `[key_len:u16][value_len:u32][present:u8]`.
const UNDO_FIXED: usize = IMAGE_ATTRS + 2 + 4 + 1;

// ── Canonical key identity ────────────────────────────────────────────
//
// Tenant identity is part of the canonical key: the engine carries a
// `(tenant, database, keyspace)` triple set per command by the worker
// (`Materializer::set_key_identity`); both providers fold it into the
// physical key so two tenants sharing a user key never collide. The
// wire and disk encodings agree byte-for-byte with
// `internal_key`'s 12-byte prefix `[tenant:4 BE][database:4 BE]
// [keyspace:4 BE]`, so the disk provider simply passes the triple to
// `internal_key::encode`, and the memory provider prepends the same 12
// bytes to its stored key. The default `(0, 0, 0)` is the single-tenant
// layout: a store serving one tenant keys everything under it.

/// Width of the canonical identity prefix — `internal_key`'s.
pub const IDENT_LEN: usize = internal_key::IDENTITY_PREFIX_LEN;

/// The 12 canonical-prefix bytes for a `(tenant, database, keyspace)`.
pub fn ident_bytes(tenant: u32, database: u32, keyspace: u32) -> [u8; IDENT_LEN] {
    let mut b = [0u8; IDENT_LEN];
    b[0..4].copy_from_slice(&tenant.to_be_bytes());
    b[4..8].copy_from_slice(&database.to_be_bytes());
    b[8..12].copy_from_slice(&keyspace.to_be_bytes());
    b
}

/// The next prefix above `prefix` — the exclusive upper bound of one
/// tenant's key span, for scans with no user-supplied end. `None` when
/// the prefix is all-`0xFF` (no successor; treat as unbounded above,
/// which for a real identity never happens).
fn ident_successor(prefix: &[u8; IDENT_LEN]) -> Option<[u8; IDENT_LEN]> {
    let mut s = *prefix;
    let mut i = IDENT_LEN;
    while i > 0 {
        i -= 1;
        if s[i] == 0xFF {
            s[i] = 0;
        } else {
            s[i] += 1;
            return Some(s);
        }
    }
    None
}

// ── KvStore ───────────────────────────────────────────────────────────

#[repr(C)]
pub struct KvStore {
    pub revision: u64,
    pub used_count: u32,
    /// Canonical identity prefix for the command in flight, set
    /// per command by the worker. Zeroed = the single-tenant `(0, 0, 0)`
    /// layout. Not part of the snapshot: it is per-command
    /// state, re-established before every apply, never persisted.
    pub key_identity: [u8; IDENT_LEN],
    /// MVCC commit timestamp for the command in flight.
    /// Same per-command discipline as `key_identity`: set before every
    /// apply from the committed command head, never persisted.
    pub pending_commit_ts: u64,
    /// A write batch (etcd's Txn, one revision): 0 none, 1 open, 2 open
    /// and its revision taken. Per-command state, never persisted.
    pub batch: u8,
    /// Whether this command journals its watch events into `events`.
    /// Per-command state, never persisted.
    pub journaling: bool,
    pub events: EventJournal,
    /// The keys the commands in flight changed, for a store provider's
    /// change log. Never persisted.
    pub keylog: KeyLog,
    /// The revision a Compact retired history below. The memory provider
    /// holds no history, so it only answers repeat and future compacts.
    pub compact_rev: u64,
    /// An op is in flight ([`Materializer::op_begin`]), at this committed
    /// clock. Per-command state, never persisted.
    in_op: bool,
    now_ms: u64,
    /// Why the op in flight could not write (0: no such reason).
    refusal: u8,
    undo: UndoLog,
    pub records: [KvRecord; MAX_KEYS],
}

impl KvStore {
    /// Initialise an existing storage struct. For the PIC build the
    /// kernel has zeroed the state arena; for the host build we get
    /// here via `Box::<KvStore>::new_zeroed()` + `assume_init`.
    pub fn init(&mut self) {
        self.revision = 0;
        self.used_count = 0;
        self.key_identity = [0u8; IDENT_LEN];
        self.pending_commit_ts = 0;
        self.batch = 0;
        self.journaling = false;
        self.events.clear();
        self.keylog.clear();
        self.keylog.on = false;
        self.compact_rev = 0;
        self.in_op = false;
        self.now_ms = 0;
        self.refusal = 0;
        self.undo.on = false;
        self.undo.len = 0;
        let mut i = 0;
        while i < MAX_KEYS {
            self.records[i] = KvRecord::empty();
            i += 1;
        }
    }

    /// Compose the physical key for the current identity: the 12-byte
    /// prefix followed by `user_key`. `None` if it would exceed a slot
    /// (the prefix costs 12 of `MAX_KEY_LEN`). The default identity
    /// yields `[0; 12] ++ user_key`, which is what the memory provider
    /// stores for every single-tenant key.
    fn compose_key<'b>(&self, user_key: &[u8], buf: &'b mut [u8; MAX_KEY_LEN]) -> Option<&'b [u8]> {
        let total = IDENT_LEN + user_key.len();
        if total > MAX_KEY_LEN {
            return None;
        }
        buf[..IDENT_LEN].copy_from_slice(&self.key_identity);
        buf[IDENT_LEN..total].copy_from_slice(user_key);
        Some(&buf[..total])
    }

    // Linear-probed lookup. Returns `Ok(slot)` if the key is present,
    // `Err(slot)` if it isn't (slot is the first free slot to insert
    // into, or the slot at which probing wrapped without finding one).
    pub fn lookup(&self, key: &[u8]) -> Result<usize, usize> {
        let hash = fnv1a64(key);
        let mut idx = (hash as usize) % MAX_KEYS;
        let start = idx;
        let mut first_free: Option<usize> = None;
        loop {
            let slot = &self.records[idx];
            if !slot.used {
                if first_free.is_none() {
                    first_free = Some(idx);
                }
                return Err(first_free.unwrap_or(idx));
            }
            if slot.key_bytes() == key {
                return Ok(idx);
            }
            idx = (idx + 1) % MAX_KEYS;
            if idx == start {
                return Err(first_free.unwrap_or(start));
            }
        }
    }

    pub fn lookup_present(&self, key: &[u8]) -> Option<usize> {
        self.lookup(key).ok()
    }

    /// Look up a slot by USER key under the current identity — the
    /// composed-key counterpart of [`lookup_present`] for callers that
    /// hold a user key rather than the physical `[identity][user_key]`
    /// the store keys on. With the default identity this is
    /// `[0; 12] ++ user_key`.
    pub fn user_lookup_present(&self, user_key: &[u8]) -> Option<usize> {
        let mut kbuf = [0u8; MAX_KEY_LEN];
        let ck = self.compose_key(user_key, &mut kbuf)?;
        self.lookup_present(ck)
    }

    /// The revision a write takes: a new one, or — inside a batch whose
    /// revision is already taken — the batch's.
    pub fn advance_revision(&mut self) -> u64 {
        if self.batch != 2 {
            self.revision = self.revision.wrapping_add(1);
            if self.batch == 1 {
                self.batch = 2;
            }
        }
        self.revision
    }

    /// Delete the record at `slot_idx` for the op in flight: `false` when it
    /// holds none, or the op changes more than one may.
    pub fn delete_at(&mut self, slot_idx: usize) -> bool {
        let Some(r) = self.records.get(slot_idx).filter(|r| r.used) else {
            return false;
        };
        let mut key = [0u8; MAX_KEY_LEN];
        let n = r.key_len as usize;
        key[..n].copy_from_slice(r.key_bytes());
        self.undo_note(&key[..n]) && self.release_slot(slot_idx)
    }

    /// Note what `key` holds, for [`Self::roll_back`]. `false` when the op
    /// has changed more than the log holds: it is refused.
    fn undo_note(&mut self, key: &[u8]) -> bool {
        if !self.undo.on {
            return true;
        }
        let found = self.lookup_present(key);
        let KvStore { records, undo, .. } = self;
        let old = found.and_then(|i| records.get(i));
        let value = old.map_or(&[][..], KvRecord::value_bytes);
        let need = key.len() + value.len() + UNDO_FIXED;
        let Some(d) = undo.buf.get_mut(undo.len..undo.len + need) else {
            self.refusal = KV_RESULT_TOO_LARGE;
            return false;
        };
        let mut p = 0usize;
        let mut put = |b: &[u8]| {
            d[p..p + b.len()].copy_from_slice(b);
            p += b.len();
        };
        put(key);
        put(value);
        put(&old.map_or([0; IMAGE_ATTRS], KvRecord::attrs));
        put(&(key.len() as u16).to_le_bytes());
        put(&(value.len() as u32).to_le_bytes());
        put(&[u8::from(old.is_some())]);
        undo.len += need;
        true
    }

    /// Put back everything the op in flight changed.
    fn roll_back(&mut self) {
        self.undo.on = false;
        while let Some(tail) = self.undo.len.checked_sub(7) {
            let mut t = [0u8; 7];
            t.copy_from_slice(&self.undo.buf[tail..tail + 7]);
            let klen = usize::from(u16::from_le_bytes([t[0], t[1]]));
            let vlen = u32::from_le_bytes([t[2], t[3], t[4], t[5]]) as usize;
            let at = tail - IMAGE_ATTRS - vlen - klen;
            let mut key = [0u8; MAX_KEY_LEN];
            key[..klen].copy_from_slice(&self.undo.buf[at..at + klen]);
            let slot = self.lookup(&key[..klen]);
            if t[6] == 0 {
                if let Ok(i) = slot {
                    self.release_slot(i);
                }
            } else {
                // The key's own slot, or one its removal left free.
                let (Ok(i) | Err(i)) = slot;
                self.used_count += u32::from(slot.is_err());
                let KvStore { records, undo, .. } = self;
                let r = &mut records[i];
                r.set_key(&key[..klen]);
                r.set_value(&undo.buf[at + klen..at + klen + vlen]);
                r.take_attrs(&undo.buf[at + klen + vlen..tail]);
            }
            self.undo.len = at;
        }
        self.revision = self.undo.revision;
        self.compact_rev = self.undo.compact_rev;
    }

    /// Write `user`'s record whole, as `meta` states it, creating it or
    /// replacing the one there. `false` when it cannot be, the reason in
    /// `refusal`.
    fn store_record(&mut self, user: &[u8], value: &[u8], meta: &RecMeta) -> bool {
        let mut kbuf = [0u8; MAX_KEY_LEN];
        let key = match self.compose_key(user, &mut kbuf) {
            Some(k) if value.len() <= MAX_VALUE_LEN => k,
            _ => {
                self.refusal = KV_RESULT_TOO_LARGE;
                return false;
            }
        };
        if !self.undo_note(key) {
            return false;
        }
        let mut slot = self.lookup(key);
        if slot.is_err() && self.used_count as usize >= MAX_KEYS {
            // Full. What has expired on the committed clock is absent to
            // every replica, whichever of them has reclaimed it: it makes
            // room here, or the write is refused on all of them alike.
            self.reap_all(self.now_ms);
            slot = self.lookup(key);
        }
        let i = match slot {
            Ok(i) => i,
            Err(i) if !self.records[i].used => {
                self.records[i].set_key(key);
                self.used_count += 1;
                i
            }
            Err(_) => {
                self.refusal = KV_RESULT_QUOTA;
                return false;
            }
        };
        let r = &mut self.records[i];
        r.set_value(value);
        r.set_meta(meta);
        true
    }

    /// Release every record past its deadline at `now_ms`.
    fn reap_all(&mut self, now_ms: u64) {
        let _ = self.reap_expired(now_ms, 0, 2 * MAX_KEYS);
    }

    /// Empty the slot at `slot_idx` and compact any probe-chain records
    /// that may have skipped over it.
    fn release_slot(&mut self, slot_idx: usize) -> bool {
        if !self.records[slot_idx].used {
            return false;
        }
        self.records[slot_idx].used = false;
        self.used_count = self.used_count.saturating_sub(1);
        // A key probed past the slot must be reachable without it: each
        // record of the chain behind goes to the first free slot from its
        // home.
        let mut hole = slot_idx;
        let mut j = (slot_idx + 1) % MAX_KEYS;
        while j != slot_idx && self.records[j].used {
            let home = fnv1a64(self.records[j].key_bytes()) as usize % MAX_KEYS;
            // Does its probe, from `home` to `j`, pass the hole?
            if (j + MAX_KEYS - home) % MAX_KEYS >= (j + MAX_KEYS - hole) % MAX_KEYS {
                self.records.copy_within(j..j + 1, hole);
                self.records[j].used = false;
                hole = j;
            }
            j = (j + 1) % MAX_KEYS;
        }
        true
    }

    /// Release the record the expiry queue named, if the committed
    /// clock has already put it past its deadline. Returns how many
    /// slots were freed (0 or 1 in the ordinary case; more only if two
    /// live keys collide on the same hash).
    ///
    /// `key_hash` is `fnv1a64(key)` — the same value the slot lookup
    /// uses — so this walks the probe chain the record must be on
    /// rather than scanning an unrelated slice of the table. That is
    /// what makes a single expiry event actually reclaim the single
    /// record it was raised for.
    ///
    /// Reclamation only, on the same terms as [`Self::reap_expired`]:
    /// the record is already absent from every read on every replica,
    /// so freeing it allocates no revision and emits no event.
    pub fn reap_expired_hash(&mut self, now_ms: u64, key_hash: u64) -> u32 {
        let mut released = 0u32;
        let mut idx = (key_hash as usize) % MAX_KEYS;
        let mut visited = 0usize;
        while visited < MAX_KEYS {
            let r = &self.records[idx];
            if !r.used {
                // The probe chain ends at the first free slot: no key
                // hashing here can live beyond it.
                break;
            }
            let klen = r.key_len as usize;
            if fnv1a64(&r.key[..klen]) == key_hash && is_expired(r, now_ms) {
                if self.release_slot(idx) {
                    released += 1;
                }
                // `release_slot` rehashes the chain behind this slot, so
                // re-examine `idx` rather than stepping over whatever
                // moved into it.
            } else {
                idx = (idx + 1) % MAX_KEYS;
            }
            visited += 1;
        }
        released
    }

    /// Release slots whose absolute deadline has already passed under
    /// `now_ms`, visiting at most `budget` slots from `cursor`. Returns
    /// `(next_cursor, released)`.
    ///
    /// Reclamation only. A record past its deadline is already absent
    /// from every read on every replica, so releasing it allocates no
    /// revision, writes no tombstone, and emits no mutation event —
    /// which is what allows the sweep to run at a different moment on
    /// each replica without the observable states diverging.
    pub fn reap_expired(&mut self, now_ms: u64, cursor: usize, budget: usize) -> (usize, u32) {
        let mut idx = cursor % MAX_KEYS;
        let mut released = 0u32;
        let mut visited = 0usize;
        while visited < budget {
            if self.records[idx].used && is_expired(&self.records[idx], now_ms) {
                if self.release_slot(idx) {
                    released += 1;
                }
                // `release_slot` rehashes the probe chain behind this slot,
                // so the slot is re-examined on the next pass rather
                // than advancing over a record that moved into it.
            } else {
                idx = (idx + 1) % MAX_KEYS;
            }
            visited += 1;
        }
        (idx, released)
    }

    /// Begin an image of the whole store at `meta` — what the state machine
    /// stands at — for [`Self::image_step`] to write. The store holds one
    /// version of a key, so no write may be applied until the image is
    /// finished.
    pub fn image_begin(&self, enc: &mut ImageEncoder, meta: &AppliedMeta) {
        *enc = ImageEncoder {
            header: ImageHeader {
                flags: IMAGE_FLAG_MEMORY,
                range_generation: 0,
                highest_revision: self.revision,
                compact_revision: self.compact_rev,
                compaction_floor: 0,
                meta: *meta,
            },
            header_sent: false,
            slot: 0,
            emitted: 0,
        };
    }

    /// The image's next bytes (the format `disk_store.rs` documents) into
    /// `out`, as many whole records as fit: `(bytes, finished)`. `None`
    /// when not even one fits: `out` must hold [`IMAGE_STEP_MIN`].
    pub fn image_step(&self, enc: &mut ImageEncoder, out: &mut [u8]) -> Option<(usize, bool)> {
        let mut p = 0usize;
        if !enc.header_sent {
            out.get_mut(..IMAGE_HDR_LEN)?
                .copy_from_slice(&enc.header.encode());
            p = IMAGE_HDR_LEN;
            enc.header_sent = true;
        }
        while let Some(r) = self.records.get(enc.slot) {
            if r.used {
                let key = r.key_bytes();
                let value = r.value_bytes();
                let vlen = IMAGE_ATTRS + value.len();
                let Some(d) = out.get_mut(p..p + RECORD_FIXED + key.len() + vlen) else {
                    return (p > 0).then_some((p, false));
                };
                d[0..2].copy_from_slice(&(key.len() as u16).to_le_bytes());
                d[2..6].copy_from_slice(&(vlen as u32).to_le_bytes());
                let at = RECORD_FIXED + key.len();
                d[RECORD_FIXED..at].copy_from_slice(key);
                d[at..at + IMAGE_ATTRS].copy_from_slice(&r.attrs());
                d[at + IMAGE_ATTRS..].copy_from_slice(value);
                p += RECORD_FIXED + key.len() + vlen;
                enc.emitted += 1;
            }
            enc.slot += 1;
        }
        let Some(d) = out.get_mut(p..p + disk_store::IMAGE_END_LEN) else {
            return (p > 0).then_some((p, false));
        };
        d.copy_from_slice(&disk_store::image_end(enc.emitted));
        Some((p + disk_store::IMAGE_END_LEN, true))
    }

    /// Begin installing an image: the store is emptied.
    pub fn install_begin(&mut self, ins: &mut ImageInstaller) {
        self.init();
        *ins = ImageInstaller::new();
    }

    /// Take the image's next bytes, split anywhere. `Ok(Some(meta))` once
    /// the `last` of them completed it: the store is then the one the image
    /// was made from, at `meta`. Any `Err` leaves the store EMPTY — part of
    /// an image must never be mistaken for a good one.
    pub fn install_chunk(
        &mut self,
        ins: &mut ImageInstaller,
        data: &[u8],
        last: bool,
    ) -> Result<Option<AppliedMeta>, StoreError> {
        let mut at = 0usize;
        while at < data.len() {
            match self.install_entry(ins, data, &mut at) {
                Some(true) => {}
                Some(false) => break,
                None => {
                    self.install_begin(ins);
                    return Err(StoreError::Malformed);
                }
            }
        }
        if !last {
            return Ok(None);
        }
        if !ins.complete {
            self.install_begin(ins);
            return Err(StoreError::Malformed);
        }
        self.revision = ins.header.highest_revision;
        self.compact_rev = ins.header.compact_revision;
        Ok(Some(ins.header.meta))
    }

    /// Take the header or one entry from `data` at `at`: `Some(false)` when
    /// it straddles the chunk's end, `None` when the image is malformed.
    fn install_entry(
        &mut self,
        ins: &mut ImageInstaller,
        data: &[u8],
        at: &mut usize,
    ) -> Option<bool> {
        if ins.complete {
            return None; // bytes past the end
        }
        if !ins.header_done {
            if !ins.stage(data, at, IMAGE_HDR_LEN) {
                return Some(false);
            }
            ins.header = ImageHeader::decode(&ins.staged)?;
            if ins.header.flags != IMAGE_FLAG_MEMORY {
                return None;
            }
            ins.header_done = true;
            ins.staged_len = 0;
            return Some(true);
        }
        if !ins.stage(data, at, RECORD_FIXED) {
            return Some(false);
        }
        let mut fixed = [0u8; RECORD_FIXED];
        for (d, b) in fixed.iter_mut().zip(ins.staged.iter()) {
            *d = *b;
        }
        let (klen, vlen) = match disk_store::image_entry(&fixed) {
            ImageEntry::Record(k, v) => (k, v.checked_sub(IMAGE_ATTRS)?),
            ImageEntry::End(n) => {
                ins.complete = n == ins.entries;
                return ins.complete.then_some(true);
            }
        };
        if klen > MAX_KEY_LEN || vlen > MAX_VALUE_LEN {
            return None;
        }
        let len = RECORD_FIXED + klen + IMAGE_ATTRS + vlen;
        if !ins.stage(data, at, len) {
            return Some(false);
        }
        let rec = ins.staged.get(RECORD_FIXED..len)?;
        let (key, rest) = rec.split_at_checked(klen)?;
        let (attrs, value) = rest.split_at_checked(IMAGE_ATTRS)?;
        // A key already present is a duplicate. Through the normal probe
        // path, so the table's invariants are rebuilt rather than assumed.
        let slot = self.lookup(key).err()?;
        let r = self.records.get_mut(slot).filter(|r| !r.used)?;
        r.set_key(key);
        r.set_value(value);
        r.take_attrs(attrs);
        self.used_count += 1;
        ins.entries += 1;
        ins.staged_len = 0;
        Some(true)
    }

    /// `(deadline_ms, key_hash)` for the record in `slot`, if it holds
    /// one with an absolute expiry deadline.
    ///
    /// Slot-addressed rather than a closure walk so the caller can
    /// rebuild the expiry queue INCREMENTALLY, a budget at a time,
    /// resuming where it left off. The queue that schedules reclamation
    /// lives in `ttl_scheduler`'s arena and is in no snapshot, so after
    /// a restore it knows about none of these records; re-registering
    /// them is what puts it back in agreement with the store.
    pub fn expiring_at(&self, slot: usize) -> Option<(u64, u64)> {
        if slot >= MAX_KEYS {
            return None;
        }
        let r = &self.records[slot];
        if !r.used || r.expiry_ms == 0 {
            return None;
        }
        Some((r.expiry_ms, fnv1a64(&r.key[..r.key_len as usize])))
    }
}

/// An image of a [`KvStore`] being written ([`KvStore::image_begin`]).
#[repr(C)]
#[derive(Clone, Copy)]
pub struct ImageEncoder {
    header: ImageHeader,
    header_sent: bool,
    /// The table slot the next step starts at.
    slot: usize,
    emitted: u32,
}

impl ImageEncoder {
    pub const fn new() -> Self {
        Self {
            header: ImageHeader::EMPTY,
            header_sent: false,
            slot: 0,
            emitted: 0,
        }
    }
}

impl Default for ImageEncoder {
    fn default() -> Self {
        Self::new()
    }
}

/// An image being installed into a [`KvStore`]
/// ([`KvStore::install_begin`]): `staged` holds the header or the one entry
/// that straddles the chunks so far.
#[repr(C)]
pub struct ImageInstaller {
    header: ImageHeader,
    header_done: bool,
    complete: bool,
    entries: u32,
    staged_len: usize,
    staged: [u8; IMAGE_STEP_MIN],
}

impl ImageInstaller {
    pub const fn new() -> Self {
        Self {
            header: ImageHeader::EMPTY,
            header_done: false,
            complete: false,
            entries: 0,
            staged_len: 0,
            staged: [0; IMAGE_STEP_MIN],
        }
    }

    /// Copy from `data` at `at` until `want` bytes are staged: whether
    /// they are.
    fn stage(&mut self, data: &[u8], at: &mut usize, want: usize) -> bool {
        let room = self.staged.iter_mut().take(want).skip(self.staged_len);
        let mut took = 0usize;
        for (d, b) in room.zip(data.iter().skip(*at)) {
            *d = *b;
            took += 1;
        }
        self.staged_len += took;
        *at += took;
        self.staged_len >= want
    }
}

impl Default for ImageInstaller {
    fn default() -> Self {
        Self::new()
    }
}

/// Order `order`'s slot indices by their records' keys (heapsort: in
/// place, no allocation, `n log n` whatever the input).
fn sort_slots_by_key(records: &[KvRecord], order: &mut [u16]) {
    let n = order.len();
    let mut i = n / 2;
    while i > 0 {
        i -= 1;
        sift_slot(records, order, i, n);
    }
    let mut end = n;
    while end > 1 {
        end -= 1;
        order.swap(0, end);
        sift_slot(records, order, 0, end);
    }
}

fn sift_slot(records: &[KvRecord], order: &mut [u16], mut root: usize, end: usize) {
    let key = |s: u16| {
        let r = &records[s as usize];
        &r.key[..r.key_len as usize]
    };
    loop {
        let mut child = 2 * root + 1;
        if child >= end {
            return;
        }
        if child + 1 < end && key(order[child]) < key(order[child + 1]) {
            child += 1;
        }
        if key(order[root]) >= key(order[child]) {
            return;
        }
        order.swap(root, child);
        root = child;
    }
}

// ── Body readers ──────────────────────────────────────────────────────

fn read_key<'a>(body: &'a [u8], offset: &mut usize) -> Option<&'a [u8]> {
    if body.len() < *offset + 2 {
        return None;
    }
    let klen = u16::from_le_bytes([body[*offset], body[*offset + 1]]) as usize;
    *offset += 2;
    if body.len() < *offset + klen {
        return None;
    }
    let key = &body[*offset..*offset + klen];
    *offset += klen;
    Some(key)
}

fn read_value<'a>(body: &'a [u8], offset: &mut usize) -> Option<&'a [u8]> {
    if body.len() < *offset + 4 {
        return None;
    }
    let vlen = u32::from_le_bytes([
        body[*offset],
        body[*offset + 1],
        body[*offset + 2],
        body[*offset + 3],
    ]) as usize;
    *offset += 4;
    if body.len() < *offset + vlen {
        return None;
    }
    let value = &body[*offset..*offset + vlen];
    *offset += vlen;
    Some(value)
}

fn read_i64(body: &[u8], offset: &mut usize) -> Option<i64> {
    if body.len() < *offset + 8 {
        return None;
    }
    let mut buf = [0u8; 8];
    buf.copy_from_slice(&body[*offset..*offset + 8]);
    *offset += 8;
    Some(i64::from_le_bytes(buf))
}

fn read_u64(body: &[u8], offset: &mut usize) -> Option<u64> {
    if body.len() < *offset + 8 {
        return None;
    }
    let mut buf = [0u8; 8];
    buf.copy_from_slice(&body[*offset..*offset + 8]);
    *offset += 8;
    Some(u64::from_le_bytes(buf))
}

fn read_u16(body: &[u8], offset: &mut usize) -> Option<u16> {
    if body.len() < *offset + 2 {
        return None;
    }
    let v = u16::from_le_bytes([body[*offset], body[*offset + 1]]);
    *offset += 2;
    Some(v)
}

fn read_u8(body: &[u8], offset: &mut usize) -> Option<u8> {
    if body.len() < *offset + 1 {
        return None;
    }
    let v = body[*offset];
    *offset += 1;
    Some(v)
}

/// Recover `(key_hash, ttl_ms)` from a `KV_OP_PUT` body: the identity
/// under which the expiry queue tracks the record, and the relative TTL
/// the command carried (`0` = no expiry).
///
/// `ident` is the command's canonical identity prefix. The hash
/// covers `ident ++ key`, exactly as the stored record's key does, for
/// two reasons: two tenants writing the same user key must not
/// register, cancel and reclaim each OTHER's entries, and the hash is
/// what an expiry event hands back to the store to find the record it
/// named — a hash taken over anything but the canonical key would land
/// on the wrong probe chain.
///
/// The queue entry it feeds is a reclamation hint. The record's own
/// absolute `expiry_ms` is the authority for visibility, so a hint that
/// is late, early, or absent changes when a slot is released and
/// nothing else.
pub fn put_ttl_registration(body: &[u8], ident: &[u8; IDENT_LEN]) -> Option<(u64, u64)> {
    let mut off = 0;
    let key = read_key(body, &mut off)?;
    read_value(body, &mut off)?;
    read_u8(body, &mut off)?;
    let ttl_ms = read_u64(body, &mut off).unwrap_or(0);
    Some((canonical_key_hash(ident, key), ttl_ms))
}

/// `fnv1a64` over the canonical key — the identity prefix followed by
/// the user key — computed without materialising the concatenation.
/// This is the SAME value as `fnv1a64(stored_key)` for the record the
/// command writes, which is what lets an expiry event name a slot.
pub fn canonical_key_hash(ident: &[u8; IDENT_LEN], key: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in ident.iter().chain(key.iter()) {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

// ── Decimal int parse/format for INCR/DECR ────────────────────────────

fn parse_decimal_i64(bytes: &[u8]) -> Option<i64> {
    if bytes.is_empty() {
        return None;
    }
    let (neg, rest) = if bytes[0] == b'-' {
        (true, &bytes[1..])
    } else if bytes[0] == b'+' {
        (false, &bytes[1..])
    } else {
        (false, bytes)
    };
    if rest.is_empty() {
        return None;
    }
    // Taken as it is signed: the least value has no positive twin.
    let mut acc: i64 = 0;
    for &b in rest {
        if !b.is_ascii_digit() {
            return None;
        }
        let d = i64::from(b - b'0');
        acc = acc.checked_mul(10)?;
        acc = if neg {
            acc.checked_sub(d)?
        } else {
            acc.checked_add(d)?
        };
    }
    Some(acc)
}

/// A number as memcached reads one: digits alone, within 64 bits.
fn parse_decimal_u64(bytes: &[u8]) -> Option<u64> {
    if bytes.is_empty() {
        return None;
    }
    let mut acc = 0u64;
    for &b in bytes {
        if !b.is_ascii_digit() {
            return None;
        }
        acc = acc.checked_mul(10)?.checked_add(u64::from(b - b'0'))?;
    }
    Some(acc)
}

fn format_decimal_i64(n: i64, out: &mut [u8]) -> usize {
    if n < 0 {
        out[0] = b'-';
        return 1 + format_decimal_u64(n.unsigned_abs(), &mut out[1..]);
    }
    format_decimal_u64(n as u64, out)
}

fn format_decimal_u64(mut v: u64, out: &mut [u8]) -> usize {
    let mut buf = [0u8; 20];
    let mut idx = buf.len();
    loop {
        idx -= 1;
        buf[idx] = b'0' + (v % 10) as u8;
        v /= 10;
        if v == 0 {
            break;
        }
    }
    let digits = buf.len() - idx;
    out[..digits].copy_from_slice(&buf[idx..]);
    digits
}

// ── Materializer: the physical provider beneath the interpreter ──────
//
// ONE semantic engine (`apply_mat`
// below is the single command interpreter), with replaceable physical
// materialization providers selected at graph construction. The
// interpreter performs every materialization read/write through this
// small trait; the two implementations are the bounded in-memory hash
// table (`KvStore`) and the
// ordered disk provider (`DiskMaterializer` over `disk_store.rs`).
// The trait carries no command semantics — comparisons, flag
// evaluation, revision policy and result encoding all live in the
// interpreter, so command meaning cannot drift between providers.

/// Per-record etcd-style bookkeeping shared by both providers. On the
/// memory provider these are `KvRecord` fields; on the disk provider
/// they are persisted in the fixed `DISK_META_LEN`-byte prefix of the
/// value payload (layout below).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecMeta {
    pub create_revision: u64,
    pub mod_revision: u64,
    pub version: u64,
    pub lease_id: u64,
    pub expiry_ms: u64,
    /// MVCC commit timestamp of the write that produced this version
    ///. `0` = written without an established timestamp
    /// authority. Distinct from `mod_revision`: the revision is the
    /// per-partition apply order, the commit timestamp is the
    /// cluster-wide MVCC domain that survives topology changes.
    pub commit_ts: u64,
    /// [`RECORD_MANIFEST`] when the value is a large value's manifest.
    pub flags: u8,
}

/// What a write states of its record, besides the value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Attrs {
    /// Absolute deadline on the committed clock (0: none).
    pub expiry_ms: u64,
    pub lease_id: u64,
    pub flags: u8,
}

impl Attrs {
    pub const NONE: Attrs = Attrs {
        expiry_ms: 0,
        lease_id: 0,
        flags: 0,
    };

    /// What a write that says nothing of them leaves: the deadline and the
    /// lease of the record it replaces. Not its flags: a value is written
    /// afresh, and the write says what it is.
    fn kept(old: Option<&RecMeta>) -> Attrs {
        old.map_or(Attrs::NONE, |m| Attrs {
            expiry_ms: m.expiry_ms,
            lease_id: m.lease_id,
            flags: 0,
        })
    }
}

/// The metadata of a write at `rev` over `old` (the live record it
/// replaces).
fn written(old: Option<&RecMeta>, attrs: Attrs, rev: u64, commit_ts: u64) -> RecMeta {
    RecMeta {
        create_revision: old.map_or(rev, |m| m.create_revision),
        mod_revision: rev,
        version: old.map_or(1, |m| m.version.saturating_add(1)),
        lease_id: attrs.lease_id,
        expiry_ms: attrs.expiry_ms,
        commit_ts,
        flags: attrs.flags,
    }
}

/// What became of the op ([`Materializer::op_end`]).
pub enum OpEnd {
    /// It stands, and its answer with it.
    Stands,
    /// Nothing of it does. The code says why when the store knows better
    /// than the op, which could only say that a write failed.
    Refused(Option<u8>),
    /// It met a full memtable, which has been emptied: apply it again.
    Again,
}

/// Outcome of a live (expiry-filtered) point lookup.
pub enum GetOutcome {
    /// Key absent (or expired) — reads report not-found.
    Absent,
    /// Present: the value was copied into the caller's buffer.
    Found { value_len: usize, meta: RecMeta },
    /// Value larger than the caller's buffer (caller fails closed).
    TooBig,
    /// Provider fault (disk only) — caller fails closed with
    /// `KV_RESULT_INTERNAL`, never an empty result.
    Fault,
}

/// Outcome of a historical (as-of-revision) point lookup.
///
/// Deliberately a SEPARATE enum from [`GetOutcome`] rather than a new
/// variant on it: `Compacted` is reachable only on the historical path,
/// and keeping it out of `GetOutcome` means none of the fifteen latest-
/// read call sites can accidentally treat "I cannot answer" as "absent".
pub enum HistOutcome {
    /// Not present at that revision — never written yet, or the winning
    /// version at-or-below it is a tombstone.
    Absent,
    /// Present at that revision; value copied into the caller's buffer.
    Found { value_len: usize, meta: RecMeta },
    /// The provider does not retain that revision, so it CANNOT answer.
    /// Never downgrade this to `Absent` or to a latest read — that
    /// would be a wrong answer to a historical question.
    Compacted,
    /// Value larger than the caller's buffer (caller fails closed).
    TooBig,
    /// Provider fault — caller fails closed with `KV_RESULT_INTERNAL`.
    Fault,
}

/// Physical record store surface used by the interpreter. Every
/// method is bounded; mutation methods that assign revisions do so
/// with the provider's engine-revision counter so both providers
/// stamp identical `create_revision`/`mod_revision`/`version` values
/// for identical command streams.
///
/// A write claims ONE fresh revision, or — inside a batch
/// ([`begin_batch`](Materializer::begin_batch)) whose revision is taken —
/// the batch's. A single command may so claim several (MSET one per pair,
/// TXN one per op that writes).
///
/// Every op runs between [`op_begin`](Materializer::op_begin) and
/// [`op_end`](Materializer::op_end): one that is refused leaves nothing of
/// itself behind.
pub trait Materializer: span_move::StoredWalk {
    /// Bind the canonical identity `(tenant, database, keyspace)`
    /// for the command about to be applied. Every physical key this
    /// materializer reads or writes until the next call is scoped to it,
    /// so two tenants sharing a user key never collide. The default no-op
    /// keeps the single-tenant `(0, 0, 0)` layout for any provider that
    /// does not model identity.
    fn set_key_identity(&mut self, _tenant: u32, _database: u32, _keyspace: u32) {}
    /// The identity bound by [`set_key_identity`](Self::set_key_identity).
    fn key_identity(&self) -> (u32, u32, u32) {
        (0, 0, 0)
    }
    /// Bind the MVCC commit timestamp for the command about to be
    /// applied. Every version the materializer writes
    /// until the next call carries it. Same per-command discipline as
    /// [`set_key_identity`](Self::set_key_identity); the transaction
    /// resolve path re-binds it per staged op from the resolve record.
    /// Default no-op keeps timestamp-less providers valid.
    fn set_commit_ts(&mut self, _ts: u64) {}
    /// The timestamp bound by [`set_commit_ts`](Self::set_commit_ts). Read
    /// back after a command, it says how far one that wrote for another
    /// transaction moved it.
    fn commit_ts(&self) -> u64 {
        0
    }
    /// The journal this command's watch events go to, when the host
    /// keeps one ([`EventJournal`]). Default: none.
    fn journal(&mut self) -> Option<&mut EventJournal> {
        None
    }
    /// The key log this command's changed keys are staged in, when the host
    /// keeps one ([`KeyLog`]). Default: none.
    fn keylog(&mut self) -> Option<&mut KeyLog> {
        None
    }
    /// Note one changed key in the key log, if any: the write at `rev` did
    /// `hint` to `key` in the bound identity.
    fn note_key(&mut self, rev: u64, hint: u8, key: &[u8]) {
        let identity = self.key_identity();
        if let Some(k) = self.keylog() {
            k.note(identity, rev, hint, key);
        }
    }
    /// Note that the bound identity's keyspace is being changed whole.
    fn note_whole(&mut self) {
        let identity = self.key_identity();
        if let Some(k) = self.keylog() {
            k.whole(identity);
        }
    }
    /// Begin an op at the committed clock `now_ms`.
    fn op_begin(&mut self, op: u8, now_ms: u64);
    /// End it: a `refused` one is undone whole.
    fn op_end(&mut self, refused: bool) -> OpEnd;
    /// Is an op in flight?
    fn in_op(&self) -> bool;
    /// Current engine revision (returned in `MSG_KV_APPLIED`).
    fn revision(&self) -> u64;
    /// Claim a revision without writing a record.
    fn bump_revision(&mut self);
    /// Open a write batch: every write until [`end_batch`](Self::end_batch)
    /// takes ONE revision (the first write's), as etcd's Txn commits.
    fn begin_batch(&mut self);
    /// Close the write batch.
    fn end_batch(&mut self);
    /// Live point lookup: newest version, expired records reported
    /// `Absent`. Changes nothing: a read runs on whichever replica answers
    /// it, and is in no log.
    fn get_live(&mut self, key: &[u8], now_ms: u64, val_out: &mut [u8]) -> GetOutcome;
    /// Write `key`, over the live record `old` (`None`: it is absent), as
    /// `attrs` states it. `false` when it was refused, the op's end
    /// ([`op_end`](Self::op_end)) saying why.
    fn write(&mut self, key: &[u8], value: &[u8], old: Option<&RecMeta>, attrs: Attrs) -> bool;
    /// Write one of the store's own bookkeeping records (large values'
    /// chunks and their references) as part of the op in progress: at the
    /// revision it takes (batch-aware — every such write of one op shares
    /// it). One op never both writes and removes a bookkeeping key: a disk
    /// store holds one version per key and revision.
    fn put_meta(&mut self, key: &[u8], value: &[u8]) -> bool;
    /// Remove a bookkeeping record the same way.
    fn remove_meta(&mut self, key: &[u8]) -> bool;
    /// Write an ABSENT `key` exactly as a restore states it
    /// ([`KV_OP_RESTORE`]): `value` with `meta`'s create and mod revision,
    /// version, lease and flags, as the version at `meta.mod_revision` —
    /// claiming no revision and leaving the engine revision where it is
    /// ([`raise_revision`](Self::raise_revision) moves it). `false` =
    /// capacity/fault.
    fn import_exact(&mut self, key: &[u8], value: &[u8], meta: &RecMeta) -> bool;
    /// Raise the engine revision to at least `rev`, writing nothing (a
    /// restore's: every later write takes a revision above it).
    fn raise_revision(&mut self, rev: u64);
    /// Is a write batch open ([`begin_batch`](Self::begin_batch))?
    fn batch_open(&self) -> bool;
    /// The revision the op in progress writes at: the batch's, once taken,
    /// else the next.
    fn op_revision(&self) -> u64;
    /// Remove a live record, at the revision the op writes at. DELETE of an
    /// expired key reports `false`: the key is logically gone, and the
    /// count must be a function of logical state, never of whether a
    /// physical reap happened to run first. `None`: refused.
    fn remove(&mut self, key: &[u8], now_ms: u64) -> Option<bool>;
    /// The SCAN/RANGE op. Cursor semantics are provider-defined
    /// (opaque to clients per the redis SCAN contract): the memory
    /// provider walks hash slots, the disk provider walks the sorted
    /// key space by visible ordinal.
    fn scan_op(&mut self, body: &[u8], out: &mut [u8], now_ms: u64) -> (u8, usize);
    /// The RANGE_SCAN op: a half-open `[start, end)` walk that emits
    /// key AND value pairs. Same provider-defined cursor discipline as
    /// [`scan_op`](Self::scan_op) — complete and resumable, order not
    /// promised — and the same `(result_code, len)` shape, with a
    /// `KV_RESULT_RANGE` body.
    fn range_scan_op(&mut self, body: &[u8], out: &mut [u8], now_ms: u64) -> (u8, usize);
    /// Walk the live keys of `[start, end)` (an empty `end` is unbounded
    /// above) as of `at_rev` (0 = the current revision), calling
    /// `f(user_key, value, meta)` for each until it returns `false`.
    /// Ascending key order on every provider: what a bounded walk takes is
    /// a function of the store's contents alone. Returns `KV_RESULT_OK`, or `KV_RESULT_COMPACTED` when `at_rev` is below what the provider
    /// retains, or `KV_RESULT_INTERNAL` on a fault. The shared
    /// [`KV_OP_RANGE_META`] op is built on it.
    fn walk_live_meta<F: FnMut(&[u8], &[u8], &RecMeta) -> bool>(
        &mut self,
        start: &[u8],
        end: &[u8],
        at_rev: u64,
        now_ms: u64,
        f: F,
    ) -> u8;
    /// The SCAN_VERSIONS op: every version in a span whose revision
    /// falls in `(from, to]`, tombstones included. Same
    /// `(result_code, len)` shape, with a `KV_RESULT_VERSIONS` body,
    /// or `(KV_RESULT_COMPACTED, 0)` when the provider does not retain
    /// the window.
    ///
    /// This is the one op where the two providers differ in CAPABILITY
    /// rather than only in cost: the memory provider holds no version
    /// history at all and can answer only the empty window. It says
    /// `Compacted` for anything else rather than returning the current
    /// state under a historical label — the same fail-closed rule
    /// `get_as_of` follows.
    fn scan_versions_op(&mut self, body: &[u8], out: &mut [u8]) -> (u8, usize);
    /// The SNAPSHOT_VERSIONS op: live rows as-of a
    /// revision, emitted in the [`KV_RESULT_VERSIONS`] entry format so
    /// each row carries its `mod_revision` and MVCC `commit_ts`.
    /// `(KV_RESULT_COMPACTED, 0)` when the provider does not retain
    /// the requested revision — the same fail-closed rule as
    /// [`get_as_of`](Self::get_as_of).
    fn snapshot_versions_op(&mut self, body: &[u8], out: &mut [u8], now_ms: u64) -> (u8, usize);
    /// FLUSHDB: drop every record and bump the revision once.
    fn flush_all(&mut self) -> bool;

    /// Records the provider can still take as NEW keys at the committed
    /// clock. A chunk upload, the chunk sweep ([`SWEEP_ROOM`]) and a restore
    /// ask it before they write. The disk store has no fixed number.
    fn free_slots(&mut self) -> usize {
        usize::MAX
    }

    // ── Historical (MVCC as-of) reads ───────────────────────────────
    //
    // These are the two methods where the providers are allowed to
    // DIFFER in capability, and the only place the engine tolerates a
    // provider answering "I can't". They still may not differ in
    // MEANING: where both can answer they must answer identically, and
    // where one cannot it must say `Compacted` rather than substitute
    // a latest read. `tests/contract_state_store.rs` asserts exactly
    // that pair of properties.

    /// Lowest MVCC revision this provider can still answer a read at.
    /// A request strictly below it is `Compacted`.
    ///
    /// - Disk provider: the committed GC floor — everything above
    ///   it is retained history.
    /// - Memory provider: its CURRENT revision. It materializes only
    ///   current values, so the only "history" it holds is the present.
    fn read_horizon(&self) -> u64;

    /// The revision at or below which a record's ABSENCE proves nothing,
    /// because floor-respecting compaction may already have reclaimed it.
    /// This is NOT [`read_horizon`](Self::read_horizon): that is the MVCC
    /// history depth (the memory provider reports its current revision for
    /// it), whereas this is the garbage-collection reclaim floor.
    ///
    /// - Memory provider: `0`. It holds one live version per key and runs
    ///   no floor-driven reclamation, so a live record — an idempotency
    ///   identity among them — is present until overwritten or deleted;
    ///   absence therefore always means "never written".
    /// - Disk provider: the committed GC floor it was last handed.
    ///
    /// Used by `txn::interpret_lookup` to separate `DidNotHappen` from
    /// `Indeterminate`.
    fn reclaim_floor(&self) -> u64 {
        0
    }

    /// The revision a Compact ([`KV_OP_COMPACT`]) last retired history
    /// below (0 = none).
    fn compact_revision(&self) -> u64;

    /// Retire history below `rev`: reads under it are refused from now.
    fn set_compact_revision(&mut self, rev: u64);

    /// Point read of `key` as of `revision` (`0` = latest, and then
    /// byte-identical to [`get_live`](Self::get_live)). Expiry-filtered
    /// with the same rule as the latest path.
    fn get_as_of(
        &mut self,
        key: &[u8],
        revision: u64,
        now_ms: u64,
        val_out: &mut [u8],
    ) -> HistOutcome;

    /// The SCAN walk as of `revision` (`0` = latest, and then
    /// byte-identical to [`scan_op`](Self::scan_op)). Returns the same
    /// `(result_code, len)` shape as `scan_op`, or
    /// `(KV_RESULT_COMPACTED, 0)` when the provider cannot answer.
    fn scan_as_of(
        &mut self,
        revision: u64,
        cursor: u64,
        limit: u16,
        out: &mut [u8],
        now_ms: u64,
    ) -> (u8, usize);
}

// ── Apply ─────────────────────────────────────────────────────────────

/// Apply one op to the (memory) store. Reads typed body, writes typed
/// result body into `out_body`, returns `(result_code, body_byte_count)`.
///
/// Thin wrapper over [`apply_mat`] with the memory provider: the worker's
/// memory path and the host tests apply to a [`KvStore`] directly.
///
/// `now_ms` is the wall-clock millisecond reading (monotonic is fine
/// in production; tests typically pass `0` to disable TTL filtering
/// and pass increasing values to exercise expiry). Records whose
/// absolute `expiry_ms` deadline has passed are treated as
/// `KV_RESULT_NOT_FOUND` by reads and lazily reclaimed on the next
/// write/lookup that touches their slot.
pub fn apply(
    store: &mut KvStore,
    op: u8,
    body: &[u8],
    out_body: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    apply_mat(store, op, body, out_body, now_ms)
}

/// The read policy a command is served under (the
/// `RequestContext`). Only the two fields that change what a read
/// SEES are carried; everything else in the context is the router's
/// and the anchor's business, not the state machine's.
///
/// `Consistency::Snapshot` is the one policy that redirects a read
/// away from latest: it names an explicit MVCC timestamp and the
/// engine must serve at it or refuse. Every other policy differs only
/// in what fence had to be satisfied BEFORE the command reached the
/// worker, which is settled upstream — by the time a command is here
/// those all read latest.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadPolicy {
    /// `db_context::Consistency` byte.
    pub consistency: u8,
    /// `db_context::RequestContext::read_timestamp`; `0` = latest.
    pub read_timestamp: u64,
}

impl ReadPolicy {
    /// Serve at latest — the policy every non-Snapshot request gets.
    pub const LATEST: ReadPolicy = ReadPolicy {
        consistency: db_context::Consistency::Linearizable as u8,
        read_timestamp: 0,
    };

    /// Build a Snapshot policy at `read_timestamp`.
    pub const fn snapshot(read_timestamp: u64) -> Self {
        Self {
            consistency: db_context::Consistency::Snapshot as u8,
            read_timestamp,
        }
    }

    /// The MVCC revision reads must be served at: the context's
    /// `read_timestamp` under `Consistency::Snapshot`, `0` (latest)
    /// under every other policy. A Snapshot request with a zero
    /// timestamp means "snapshot of now" and is also latest.
    pub const fn read_at(&self) -> u64 {
        if self.consistency == db_context::Consistency::Snapshot as u8 {
            self.read_timestamp
        } else {
            0
        }
    }
}

/// THE semantic engine over any materialization provider, at the
/// default (latest) read policy. Identical `(result_code,
/// result_body)` bytes on every provider for identical command
/// streams — the differential guarantee `tests/integration_kv_disk.rs`
/// asserts.
pub fn apply_mat<M: Materializer>(
    store: &mut M,
    op: u8,
    body: &[u8],
    out_body: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    apply_mat_ctx(store, op, body, out_body, now_ms, ReadPolicy::LATEST)
}

/// THE semantic engine, with the request's read policy.
///
/// There are two ways a caller expresses "read at revision R", and
/// they exist because two different callers can express two different
/// things:
///
/// - **The native ops** `KV_OP_GET_AT` / `KV_OP_SCAN_AT` carry the
///   revision in their op body. They are Snapshot reads BY
///   CONSTRUCTION, so an adapter that has no way to populate a
///   `RequestContext` — every compatibility protocol, since the
///   context is the native surface — can still ask a historical
///   question. This is the path etcd's `Range{revision > 0}` takes.
/// - **The request context**: `Consistency::Snapshot` plus a non-zero
///   `read_timestamp` makes ordinary `GET`/`SCAN`/`RANGE` historical,
///   which is how the native database surface expresses it
///   without a second op code per read.
///
/// Both land on the same two provider methods, so there is exactly one
/// definition of what a historical read means.
pub fn apply_mat_ctx<M: Materializer>(
    store: &mut M,
    op: u8,
    body: &[u8],
    out_body: &mut [u8],
    now_ms: u64,
    policy: ReadPolicy,
) -> (u8, usize) {
    if let Some(code) = span_move::refusal(store, op, body) {
        return (code, 0);
    }
    if store.in_op() {
        // Part of the op in flight, which stands or falls whole.
        return dispatch(store, op, body, out_body, now_ms, policy);
    }
    let identity = store.key_identity();
    let events = store.journal().map_or((0, false), |j| (j.len, j.overflow));
    let keys = store.keylog().map_or((0, false), |k| (k.len, k.overflow));
    loop {
        store.op_begin(op, now_ms);
        let (code, len) = dispatch(store, op, body, out_body, now_ms, policy);
        let end = store.op_end(refused(code, len));
        // An op that gave up part-way may have left either bound elsewhere.
        store.set_key_identity(identity.0, identity.1, identity.2);
        if matches!(end, OpEnd::Stands) {
            return (code, len);
        }
        if let Some(j) = store.journal() {
            (j.len, j.overflow) = events;
        }
        if let Some(k) = store.keylog() {
            (k.len, k.overflow) = keys;
        }
        match end {
            OpEnd::Refused(Some(why)) if code == KV_RESULT_INTERNAL => return (why, 0),
            OpEnd::Again => {}
            _ => return (code, len),
        }
    }
}

/// Does an answer say the op did nothing? Such an op leaves nothing behind.
/// (A manifest's bytes come back as `KV_RESULT_MANIFEST` too; refused, it
/// has none.)
const fn refused(code: u8, len: usize) -> bool {
    match code {
        KV_RESULT_MANIFEST => len == 0,
        KV_RESULT_NOT_FOUND
        | KV_RESULT_EXISTS
        | KV_RESULT_WRONG_TYPE
        | KV_RESULT_CAS_FAILED
        | KV_RESULT_QUOTA
        | KV_RESULT_DIRTY_EPOCH
        | KV_RESULT_COMPACTED
        | KV_RESULT_TXN_PENDING
        | KV_RESULT_FUTURE_REV
        | KV_RESULT_DUPLICATE
        | KV_RESULT_TOO_LARGE
        | KV_RESULT_BAD_CHUNK
        | KV_RESULT_MISSING_CHUNK
        | KV_RESULT_RESERVED
        | KV_RESULT_UNSUPPORTED
        | KV_RESULT_INTERNAL => true,
        _ => false,
    }
}

/// Is a refusal one a single-key op gives for what it found, having written
/// nothing — an answer of its own within a transaction, where any other
/// (no room, a fault, a malformed op) refuses the transaction whole?
const fn refused_for_state(code: u8) -> bool {
    matches!(
        code,
        KV_RESULT_NOT_FOUND
            | KV_RESULT_WRONG_TYPE
            | KV_RESULT_CAS_FAILED
            | KV_RESULT_COMPACTED
            | KV_RESULT_TXN_PENDING
            | KV_RESULT_FUTURE_REV
            | KV_RESULT_MANIFEST
            | KV_RESULT_BAD_CHUNK
            | KV_RESULT_MISSING_CHUNK
    )
}

fn dispatch<M: Materializer>(
    store: &mut M,
    op: u8,
    body: &[u8],
    out_body: &mut [u8],
    now_ms: u64,
    policy: ReadPolicy,
) -> (u8, usize) {
    // Snapshot policy redirects the plain read ops onto the historical
    // path. Writes are unaffected: a mutation is ordered by consensus,
    // never by a read timestamp.
    let at = policy.read_at();
    if at != 0 {
        match op {
            KV_OP_GET => return apply_get_revision(store, body, out_body, now_ms, at),
            KV_OP_SCAN | KV_OP_RANGE => {
                let mut off = 0;
                let cursor = read_u64(body, &mut off).unwrap_or(0);
                let limit = read_u16(body, &mut off).unwrap_or(64);
                return store.scan_as_of(at, cursor, limit, out_body, now_ms);
            }
            _ => {}
        }
    }
    match op {
        KV_OP_GET => apply_get(store, body, out_body, now_ms),
        // Ops that may keep large values' references run as one batch:
        // their bookkeeping takes the write's own revision.
        KV_OP_PUT => batched(store, |s| apply_put(s, body, out_body, now_ms, false)),
        KV_OP_PUT_MANIFEST => batched(store, |s| apply_put(s, body, out_body, now_ms, true)),
        KV_OP_PUT_CHUNK | KV_OP_CHUNK_SWEEP if store.batch_open() => {
            // A chunk op is an op of its own: inside another's batch it
            // could write a key that op already wrote.
            (KV_RESULT_INTERNAL, 0)
        }
        KV_OP_PUT_CHUNK => batched(store, |s| apply_put_chunk(s, body, out_body, now_ms)),
        KV_OP_GET_CHUNK => apply_get_chunk(store, body, out_body, now_ms),
        KV_OP_CHUNK_SWEEP => batched(store, |s| apply_chunk_sweep(s, body, out_body, now_ms)),
        KV_OP_DELETE => batched(store, |s| apply_delete(s, body, out_body, now_ms)),
        types::KV_OP_SPAN_GATE => batched(store, |s| {
            span_move::apply_span_gate(s, body, out_body, now_ms)
        }),
        types::KV_OP_SPAN_READ => span_move::apply_span_read(store, body, out_body, now_ms),
        types::KV_OP_SPAN_WRITE => batched(store, |s| {
            span_move::apply_span_write(s, body, out_body, now_ms)
        }),
        types::KV_OP_PART => batched(store, |s| span_move::apply_part(s, body, out_body, now_ms)),
        KV_OP_INCR => apply_incr_or_decr(store, body, out_body, true, now_ms),
        KV_OP_DECR => apply_incr_or_decr(store, body, out_body, false, now_ms),
        KV_OP_APPEND => apply_append(store, body, out_body, now_ms),
        KV_OP_PREPEND => apply_prepend(store, body, out_body, now_ms),
        KV_OP_EXISTS => apply_exists(store, body, out_body, now_ms),
        KV_OP_STRLEN => apply_strlen(store, body, out_body, now_ms),
        KV_OP_MGET => apply_mget(store, body, out_body, now_ms),
        KV_OP_MSET => apply_mset(store, body, out_body, now_ms),
        KV_OP_SCAN | KV_OP_RANGE => apply_scan(store, body, out_body, now_ms),
        KV_OP_RANGE_SCAN => store.range_scan_op(body, out_body, now_ms),
        KV_OP_RANGE_META => apply_range_meta(store, body, out_body, now_ms),
        KV_OP_DELETE_META => batched(store, |s| apply_delete_meta(s, body, out_body, now_ms)),
        KV_OP_LEASE_REVOKE => batched(store, |s| apply_lease_keys(s, body, out_body, now_ms, true)),
        KV_OP_COMPACT => apply_compact(store, body, now_ms),
        KV_OP_RETAIN => batched(store, |s| apply_retain(s, body, out_body, now_ms)),
        KV_OP_RESTORE => batched(store, |s| apply_restore(s, body, out_body, now_ms)),
        KV_OP_HASH_KV => apply_hash_kv(store, body, out_body, now_ms),
        KV_OP_LEASE_KEYS => apply_lease_keys(store, body, out_body, now_ms, false),
        KV_OP_ETCD_TXN => {
            // One revision for the whole transaction, nested ones included.
            store.begin_batch();
            let r = apply_etcd_txn(store, body, out_body, now_ms, 0);
            store.end_batch();
            r
        }
        KV_OP_SCAN_VERSIONS => {
            let settles = parse_scan_versions_body(body)
                .is_some_and(|w| w.flags & types::VERSIONS_FLAG_SETTLE != 0);
            match settles.then(|| oldest_intent(store, out_body, now_ms)) {
                Some(Some(Some(len))) => (KV_RESULT_TXN_PENDING, len),
                Some(None) => (KV_RESULT_INTERNAL, 0),
                _ => store.scan_versions_op(body, out_body),
            }
        }
        KV_OP_SNAPSHOT_VERSIONS => store.snapshot_versions_op(body, out_body, now_ms),
        KV_OP_GET_AT => apply_get_at(store, body, out_body, now_ms),
        KV_OP_SCAN_AT => apply_scan_at(store, body, out_body, now_ms),
        KV_OP_CAS => batched(store, |s| apply_cas(s, body, out_body, now_ms)),
        KV_OP_TXN => apply_txn(store, body, out_body, now_ms),
        KV_OP_TXN_PREPARE => apply_txn_prepare(store, body, out_body, now_ms),
        KV_OP_TXN_RESOLVE => apply_txn_resolve(store, body, out_body, now_ms),
        KV_OP_TXN_RECORD => apply_txn_record(store, body, out_body, now_ms),
        types::KV_OP_TXN_RECORDS => span_move::apply_txn_records(store, body, out_body, now_ms),
        KV_OP_IDEMPOTENT => apply_idempotent(store, body, out_body, now_ms),
        KV_OP_IDEMPOTENT_LOOKUP => apply_idempotent_lookup(store, body, out_body, now_ms),
        KV_OP_FLUSH => {
            // A staged write is its transaction's to drop: flushed, half of
            // one that commits would be lost.
            match intent_here(store, out_body, now_ms) {
                Some(None) => {}
                Some(Some(len)) => return (KV_RESULT_TXN_PENDING, len),
                None => return (KV_RESULT_INTERNAL, 0),
            }
            store.note_whole();
            if store.flush_all() {
                (KV_RESULT_OK, 0)
            } else {
                (KV_RESULT_INTERNAL, 0)
            }
        }
        // An op this store does not implement: one from a newer peer
        // (version skew), or one no store applies. Typed, so the skew is
        // read as skew and never as a fault.
        _ => (KV_RESULT_UNSUPPORTED, 0),
    }
}

/// Whether [`apply_mat_ctx`] implements `op` — exactly the ops it does
/// not answer [`KV_RESULT_UNSUPPORTED`]. A caller that must not log, admit
/// or account an op the store cannot apply asks this first.
pub const fn implements(op: u8) -> bool {
    matches!(
        op,
        KV_OP_GET
            | KV_OP_PUT
            | types::KV_OP_PUT_MANIFEST
            | types::KV_OP_PUT_CHUNK
            | types::KV_OP_GET_CHUNK
            | KV_OP_CHUNK_SWEEP
            | KV_OP_DELETE
            | KV_OP_INCR
            | KV_OP_DECR
            | KV_OP_APPEND
            | KV_OP_PREPEND
            | KV_OP_EXISTS
            | KV_OP_STRLEN
            | KV_OP_MGET
            | KV_OP_MSET
            | KV_OP_SCAN
            | KV_OP_RANGE
            | KV_OP_RANGE_SCAN
            | KV_OP_RANGE_META
            | KV_OP_DELETE_META
            | KV_OP_LEASE_REVOKE
            | KV_OP_COMPACT
            | KV_OP_RESTORE
            | KV_OP_RETAIN
            | KV_OP_HASH_KV
            | KV_OP_LEASE_KEYS
            | KV_OP_ETCD_TXN
            | KV_OP_SCAN_VERSIONS
            | KV_OP_SNAPSHOT_VERSIONS
            | KV_OP_GET_AT
            | KV_OP_SCAN_AT
            | KV_OP_CAS
            | KV_OP_TXN
            | KV_OP_TXN_PREPARE
            | KV_OP_TXN_RESOLVE
            | KV_OP_TXN_RECORD
            | types::KV_OP_TXN_RECORDS
            | KV_OP_IDEMPOTENT
            | KV_OP_IDEMPOTENT_LOOKUP
            | KV_OP_FLUSH
            | types::KV_OP_SPAN_GATE
            | types::KV_OP_SPAN_READ
            | types::KV_OP_SPAN_WRITE
            | types::KV_OP_PART
    )
}

/// `true` iff the record carries an absolute deadline that has passed.
/// Records with `expiry_ms == 0` never expire.
fn is_expired(record: &KvRecord, now_ms: u64) -> bool {
    record.expiry_ms != 0 && now_ms >= record.expiry_ms
}

// ── Memory materializer (the historical KvStore behaviour) ───────────

impl Materializer for KvStore {
    fn set_key_identity(&mut self, tenant: u32, database: u32, keyspace: u32) {
        self.key_identity = ident_bytes(tenant, database, keyspace);
    }

    fn key_identity(&self) -> (u32, u32, u32) {
        let b = &self.key_identity;
        let rd = |i: usize| u32::from_be_bytes([b[i], b[i + 1], b[i + 2], b[i + 3]]);
        (rd(0), rd(4), rd(8))
    }

    fn journal(&mut self) -> Option<&mut EventJournal> {
        if self.journaling {
            Some(&mut self.events)
        } else {
            None
        }
    }

    fn keylog(&mut self) -> Option<&mut KeyLog> {
        Some(&mut self.keylog)
    }

    fn compact_revision(&self) -> u64 {
        self.compact_rev
    }

    fn set_compact_revision(&mut self, rev: u64) {
        self.compact_rev = rev;
    }

    fn set_commit_ts(&mut self, ts: u64) {
        self.pending_commit_ts = ts;
    }

    fn commit_ts(&self) -> u64 {
        self.pending_commit_ts
    }

    fn op_begin(&mut self, op: u8, now_ms: u64) {
        self.in_op = true;
        self.now_ms = now_ms;
        self.refusal = 0;
        self.batch = 0;
        // An op that only removes checks itself before it starts, and
        // nothing can refuse it then: it takes no before-images.
        self.undo.on = !matches!(
            op,
            KV_OP_DELETE | KV_OP_DELETE_META | KV_OP_LEASE_REVOKE | KV_OP_CHUNK_SWEEP | KV_OP_FLUSH
        );
        self.undo.len = 0;
        self.undo.revision = self.revision;
        self.undo.compact_rev = self.compact_rev;
    }

    fn op_end(&mut self, refused: bool) -> OpEnd {
        self.in_op = false;
        self.batch = 0;
        if !refused {
            self.undo.on = false;
            return OpEnd::Stands;
        }
        if self.undo.on {
            self.roll_back();
        }
        OpEnd::Refused((self.refusal != 0).then_some(self.refusal))
    }

    fn in_op(&self) -> bool {
        self.in_op
    }

    fn revision(&self) -> u64 {
        self.revision
    }

    fn bump_revision(&mut self) {
        self.advance_revision();
    }

    fn begin_batch(&mut self) {
        self.batch = 1;
    }

    fn end_batch(&mut self) {
        self.batch = 0;
    }

    fn get_live(&mut self, key: &[u8], now_ms: u64, val_out: &mut [u8]) -> GetOutcome {
        let Some(idx) = self
            .user_lookup_present(key)
            .filter(|&i| !is_expired(&self.records[i], now_ms))
        else {
            return GetOutcome::Absent;
        };
        let r = &self.records[idx];
        let n = r.value_len as usize;
        if n > val_out.len() {
            return GetOutcome::TooBig;
        }
        val_out[..n].copy_from_slice(r.value_bytes());
        GetOutcome::Found {
            value_len: n,
            meta: r.meta(),
        }
    }

    fn write(&mut self, key: &[u8], value: &[u8], old: Option<&RecMeta>, attrs: Attrs) -> bool {
        let rev = self.op_revision();
        let meta = written(old, attrs, rev, self.pending_commit_ts);
        if !self.store_record(key, value, &meta) {
            return false;
        }
        self.advance_revision();
        let hint = if old.is_some() {
            KEY_MODIFIED
        } else {
            KEY_CREATED
        };
        self.note_key(rev, hint, key);
        true
    }

    fn put_meta(&mut self, key: &[u8], value: &[u8]) -> bool {
        let meta = written(None, Attrs::NONE, self.op_revision(), 0);
        if !self.store_record(key, value, &meta) {
            return false;
        }
        self.advance_revision();
        true
    }

    fn remove_meta(&mut self, key: &[u8]) -> bool {
        match self.user_lookup_present(key) {
            Some(idx) => {
                if !self.delete_at(idx) {
                    return false;
                }
                self.advance_revision();
                true
            }
            None => true,
        }
    }

    fn import_exact(&mut self, key: &[u8], value: &[u8], meta: &RecMeta) -> bool {
        if !self.store_record(key, value, meta) {
            return false;
        }
        self.note_key(meta.mod_revision, KEY_CREATED, key);
        true
    }

    fn raise_revision(&mut self, rev: u64) {
        self.revision = self.revision.max(rev);
    }

    fn batch_open(&self) -> bool {
        self.batch != 0
    }

    fn op_revision(&self) -> u64 {
        if self.batch == 2 {
            self.revision
        } else {
            self.revision.wrapping_add(1)
        }
    }

    fn remove(&mut self, key: &[u8], now_ms: u64) -> Option<bool> {
        let Some(idx) = self
            .user_lookup_present(key)
            .filter(|&i| !is_expired(&self.records[i], now_ms))
        else {
            return Some(false);
        };
        if !self.delete_at(idx) {
            return None;
        }
        let rev = self.advance_revision();
        self.note_key(rev, KEY_DELETED, key);
        Some(true)
    }

    fn scan_op(&mut self, body: &[u8], out: &mut [u8], now_ms: u64) -> (u8, usize) {
        let mut off = 0;
        let cursor = read_u64(body, &mut off).unwrap_or(0);
        let limit = read_u16(body, &mut off).unwrap_or(64);
        self.scan_slots(cursor, limit, out, now_ms)
    }

    fn range_scan_op(&mut self, body: &[u8], out: &mut [u8], now_ms: u64) -> (u8, usize) {
        let Some(q) = parse_range_scan_body(body) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        self.range_slots(&q, out, now_ms)
    }

    fn walk_live_meta<F: FnMut(&[u8], &[u8], &RecMeta) -> bool>(
        &mut self,
        start: &[u8],
        end: &[u8],
        at_rev: u64,
        now_ms: u64,
        mut f: F,
    ) -> u8 {
        // Only the present is held: a past revision is compacted.
        if at_rev != 0 && at_rev < self.revision {
            return KV_RESULT_COMPACTED;
        }
        let mut order = [0u16; MAX_KEYS];
        let mut n = 0usize;
        for (idx, r) in self.records.iter().enumerate() {
            let user = r.key_bytes().strip_prefix(&self.key_identity[..]);
            let spanned = user.is_some_and(|k| k >= start && (end.is_empty() || k < end));
            if r.used && spanned && !is_expired(r, now_ms) {
                order[n] = idx as u16;
                n += 1;
            }
        }
        sort_slots_by_key(&self.records, &mut order[..n]);
        for &idx in &order[..n] {
            let record = &self.records[usize::from(idx)];
            let key = record.key_bytes().get(IDENT_LEN..).unwrap_or(&[]);
            let meta = record.meta();
            if !f(key, record.value_bytes(), &meta) {
                break;
            }
        }
        KV_RESULT_OK
    }

    fn scan_versions_op(&mut self, body: &[u8], out: &mut [u8]) -> (u8, usize) {
        let Some(w) = parse_scan_versions_body(body) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        // The empty window is the one honest answer this provider has:
        // nothing happened in it, and that is true without any history.
        // Every other window is a question about the past, which a
        // provider that materializes only current values cannot answer.
        if w.from >= normalize_to(w.to, self.revision) {
            if out.len() < 10 {
                return (KV_RESULT_INTERNAL, 0);
            }
            out[0..10].fill(0);
            return (KV_RESULT_VERSIONS, 10);
        }
        (KV_RESULT_COMPACTED, 0)
    }

    fn snapshot_versions_op(&mut self, body: &[u8], out: &mut [u8], now_ms: u64) -> (u8, usize) {
        // The memory provider materializes only current values, so it
        // can answer the snapshot question only AT the present — the
        // same fail-closed capability rule as `get_as_of`.
        let Some((at_rev, q)) = parse_snapshot_versions_body(body) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        if at_rev != 0 && at_rev < self.revision {
            return (KV_RESULT_COMPACTED, 0);
        }
        if out.len() < 10 {
            return (KV_RESULT_INTERNAL, 0);
        }
        let (start, end, cursor, limit) = (q.start, q.end, q.cursor, q.limit);
        let mut out_off = 10usize;
        // Linear non-wrapping slot cursor — the exactly-once walk
        // discipline of `range_slots`, which this mirrors.
        let mut idx = cursor as usize;
        let mut emitted: u16 = 0;
        let mut new_cursor: u64 = 0;
        while idx < MAX_KEYS {
            let record = &self.records[idx];
            if record.used && !is_expired(record, now_ms) {
                let key = match record.key_bytes().strip_prefix(&self.key_identity[..]) {
                    Some(k) => k,
                    None => {
                        idx += 1;
                        continue;
                    }
                };
                let in_span = key >= start && (end.is_empty() || key < end);
                if in_span && !is_txn_state(key) {
                    let val = record.value_bytes();
                    let need = 8 + 8 + 1 + 2 + key.len() + 4 + val.len();
                    if out_off + need > out.len() {
                        new_cursor = idx as u64;
                        break;
                    }
                    out[out_off..out_off + 8].copy_from_slice(&record.mod_revision.to_le_bytes());
                    out_off += 8;
                    out[out_off..out_off + 8].copy_from_slice(&record.commit_ts.to_le_bytes());
                    out_off += 8;
                    out[out_off] = VERSION_KIND_PUT;
                    out_off += 1;
                    out[out_off..out_off + 2].copy_from_slice(&(key.len() as u16).to_le_bytes());
                    out_off += 2;
                    out[out_off..out_off + key.len()].copy_from_slice(key);
                    out_off += key.len();
                    out[out_off..out_off + 4].copy_from_slice(&(val.len() as u32).to_le_bytes());
                    out_off += 4;
                    out[out_off..out_off + val.len()].copy_from_slice(val);
                    out_off += val.len();
                    emitted += 1;
                    if emitted >= limit {
                        new_cursor = (idx + 1) as u64;
                        if new_cursor as usize >= MAX_KEYS {
                            new_cursor = 0;
                        }
                        break;
                    }
                }
            }
            idx += 1;
        }
        out[0..8].copy_from_slice(&new_cursor.to_le_bytes());
        out[8..10].copy_from_slice(&emitted.to_le_bytes());
        (KV_RESULT_VERSIONS, out_off)
    }

    fn flush_all(&mut self) -> bool {
        // THIS identity's keys only. A release moves records behind the
        // slot into it, never before it: one pass meets every record.
        let mut i = 0;
        while i < MAX_KEYS {
            let r = &self.records[i];
            if r.used && r.key_bytes().starts_with(&self.key_identity[..]) {
                self.release_slot(i);
            } else {
                i += 1;
            }
        }
        self.advance_revision();
        true
    }

    fn free_slots(&mut self) -> usize {
        self.reap_all(self.now_ms);
        MAX_KEYS.saturating_sub(self.used_count as usize)
    }

    /// The memory provider holds ONLY current values, so the oldest
    /// revision it can speak for is the one it is at right now.
    fn read_horizon(&self) -> u64 {
        self.revision
    }

    /// Historical point read. Answerable only when the requested
    /// revision is at-or-above the current one — i.e. when "as of R" and
    /// "latest" are the same state. For anything older this provider
    /// has nothing retained and says `Compacted` rather than serving
    /// the present under a past label. That refusal IS the contract:
    /// a memory composition is honestly history-free, not quietly wrong.
    fn get_as_of(
        &mut self,
        key: &[u8],
        revision: u64,
        now_ms: u64,
        val_out: &mut [u8],
    ) -> HistOutcome {
        if revision != 0 && revision < self.read_horizon() {
            return HistOutcome::Compacted;
        }
        match self.get_live(key, now_ms, val_out) {
            GetOutcome::Absent => HistOutcome::Absent,
            GetOutcome::Found { value_len, meta } => HistOutcome::Found { value_len, meta },
            GetOutcome::TooBig => HistOutcome::TooBig,
            GetOutcome::Fault => HistOutcome::Fault,
        }
    }

    fn scan_as_of(
        &mut self,
        revision: u64,
        cursor: u64,
        limit: u16,
        out: &mut [u8],
        now_ms: u64,
    ) -> (u8, usize) {
        if revision != 0 && revision < self.read_horizon() {
            return (KV_RESULT_COMPACTED, 0);
        }
        self.scan_slots(cursor, limit, out, now_ms)
    }
}

impl KvStore {
    /// The hash-slot walk behind both `scan_op` and `scan_as_of`.
    fn scan_slots(&mut self, cursor: u64, limit: u16, out: &mut [u8], now_ms: u64) -> (u8, usize) {
        if out.len() < 10 {
            return (KV_RESULT_INTERNAL, 0);
        }
        let mut out_off = 0;
        let cursor_at = out_off;
        out_off += 8;
        let count_at = out_off;
        out_off += 2;

        // One sweep of the slots, from the cursor's to the last: a page
        // ends at `limit` keys, or where the answer is full — at the slot
        // whose key did not fit, so the next page starts with it — and
        // the cursor is where the next page starts (0: the sweep is
        // done). Never wrapping past the last slot: slots below the
        // cursor are earlier pages', and walking them again would answer
        // their keys twice.
        let mut idx = cursor as usize;
        let mut emitted: u16 = 0;
        let mut new_cursor: u64 = 0;

        while idx < MAX_KEYS {
            let record = &self.records[idx];
            if record.used && !is_expired(record, now_ms) {
                let stored = record.key_bytes();
                // This walk visits every slot, so it must skip keys
                // that are not this identity's and hand back the USER
                // key (prefix stripped) — never another tenant's data,
                // never the internal prefix.
                if let Some(key) = stored.strip_prefix(&self.key_identity[..]) {
                    if out_off + 4 + key.len() > out.len() {
                        // `idx` > 0 here: a page holds at least one key.
                        new_cursor = idx as u64;
                        break;
                    }
                    let len = key.len() as u32;
                    out[out_off..out_off + 4].copy_from_slice(&len.to_le_bytes());
                    out_off += 4;
                    out[out_off..out_off + key.len()].copy_from_slice(key);
                    out_off += key.len();
                    emitted += 1;
                    if emitted >= limit {
                        new_cursor = if idx + 1 < MAX_KEYS {
                            (idx + 1) as u64
                        } else {
                            0
                        };
                        break;
                    }
                }
            }
            idx += 1;
        }

        out[cursor_at..cursor_at + 8].copy_from_slice(&new_cursor.to_le_bytes());
        out[count_at..count_at + 2].copy_from_slice(&emitted.to_le_bytes());
        (KV_RESULT_SCAN_CURSOR, out_off)
    }

    /// The hash-slot walk behind `range_scan_op`, filtered to
    /// `[start, end)` and emitting values alongside keys.
    ///
    /// The memory provider is a hash table, so it cannot seek to
    /// `start` — it visits every slot and discards the ones outside the
    /// span. That is a COST difference from the ordered provider, not a
    /// semantic one: both emit exactly the live keys of the span, once
    /// each, across a cursor loop. The slot index remains the cursor,
    /// which is what keeps the walk resumable even though nothing about
    /// it is sorted.
    fn range_slots(&mut self, q: &RangeQuery<'_>, out: &mut [u8], now_ms: u64) -> (u8, usize) {
        let (start, end, cursor, limit) = (q.start, q.end, q.cursor, q.limit);
        if out.len() < 10 {
            return (KV_RESULT_INTERNAL, 0);
        }
        let mut out_off = 10usize;
        // The cursor is a LINEAR slot index, and the walk deliberately
        // does not wrap. `scan_op`'s cursor does wrap, because Redis
        // SCAN is explicitly allowed to return a key more than once —
        // but this op promises exactly-once, and a wrapping cursor
        // cannot: a page that resumed at slot N and ran back round to N
        // would re-emit everything below N. Refusing to wrap costs
        // nothing (the table is a fixed array) and makes the guarantee
        // structural rather than something the caller must dedupe.
        let mut idx = cursor as usize;
        let mut emitted: u16 = 0;
        let mut new_cursor: u64 = 0;

        while idx < MAX_KEYS {
            let record = &self.records[idx];
            if record.used && !is_expired(record, now_ms) {
                // Strip the identity prefix and compare in USER-key
                // space. A key under a different identity strips to
                // `None` and is skipped — another tenant's row is not in
                // any span this identity can name.
                let key = match record.key_bytes().strip_prefix(&self.key_identity[..]) {
                    Some(k) => k,
                    None => {
                        idx += 1;
                        continue;
                    }
                };
                // Half-open: `start` inclusive, `end` exclusive. An
                // empty bound is unbounded on that side — an empty
                // `end` must NOT be read as "everything is >= it",
                // which is why the emptiness check comes first.
                let in_span = key >= start && (end.is_empty() || key < end);
                if in_span {
                    let val = record.value_bytes();
                    let need = 2 + key.len() + 4 + val.len();
                    if out_off + need > out.len() {
                        // Page is byte-bound rather than limit-bound.
                        // Resume AT this slot, not after it — this
                        // entry has not been emitted.
                        new_cursor = idx as u64;
                        break;
                    }
                    out[out_off..out_off + 2].copy_from_slice(&(key.len() as u16).to_le_bytes());
                    out_off += 2;
                    out[out_off..out_off + key.len()].copy_from_slice(key);
                    out_off += key.len();
                    out[out_off..out_off + 4].copy_from_slice(&(val.len() as u32).to_le_bytes());
                    out_off += 4;
                    out[out_off..out_off + val.len()].copy_from_slice(val);
                    out_off += val.len();
                    emitted += 1;
                    if emitted >= limit {
                        new_cursor = (idx + 1) as u64;
                        break;
                    }
                }
            }
            idx += 1;
        }

        // Running off the end of the table IS exhaustion, and a cursor
        // of `MAX_KEYS` would be indistinguishable from more work. The
        // walk above leaves `new_cursor` at 0 in that case because it
        // is only ever set on an early break.
        if new_cursor as usize >= MAX_KEYS {
            new_cursor = 0;
        }
        out[0..8].copy_from_slice(&new_cursor.to_le_bytes());
        out[8..10].copy_from_slice(&emitted.to_le_bytes());
        (KV_RESULT_RANGE, out_off)
    }
}

// ── Disk materializer (ordered disk provider) ────────────────────────

/// Version of the disk record-metadata prefix layout below. Bump on
/// ANY layout change — the prefix is persisted inside every disk
/// value payload, so a change is a persistent-format break.
pub const DISK_META_FORMAT: u16 = 1;

/// Fixed metadata prefix stored at the head of every disk value
/// payload (little-endian):
///
/// ```text
/// [format:u16 = DISK_META_FORMAT][flags:u8][rsvd:u8 × 3 = 0]
/// [create_revision:u64][mod_revision:u64][version:u64]
/// [lease_id:u64][expiry_ms:u64][commit_ts:u64]           (54 bytes)
/// ```
///
/// The user value follows immediately. `disk_store::MAX_VALUE_LEN`
/// budgets for `MAX_VALUE_LEN + DISK_META_LEN` so a full-size user
/// value still fits. A payload shorter than this prefix, or one whose
/// format field is unknown, is a storage fault (fail closed).
pub const DISK_META_LEN: usize = 54;

fn encode_disk_meta(out: &mut [u8], meta: &RecMeta) {
    out[0..2].copy_from_slice(&DISK_META_FORMAT.to_le_bytes());
    out[2] = meta.flags;
    out[3..6].copy_from_slice(&[0; 3]);
    out[6..14].copy_from_slice(&meta.create_revision.to_le_bytes());
    out[14..22].copy_from_slice(&meta.mod_revision.to_le_bytes());
    out[22..30].copy_from_slice(&meta.version.to_le_bytes());
    out[30..38].copy_from_slice(&meta.lease_id.to_le_bytes());
    out[38..46].copy_from_slice(&meta.expiry_ms.to_le_bytes());
    out[46..54].copy_from_slice(&meta.commit_ts.to_le_bytes());
}

fn decode_disk_meta(src: &[u8]) -> Option<RecMeta> {
    if src.len() < DISK_META_LEN {
        return None;
    }
    let mut off = 0usize;
    let format = u16::from_le_bytes([src[0], src[1]]);
    if format != DISK_META_FORMAT {
        return None;
    }
    let flags = src[2];
    off += 6; // format, flags, rsvd
    let rd = |o: &mut usize| {
        let mut b = [0u8; 8];
        b.copy_from_slice(&src[*o..*o + 8]);
        *o += 8;
        u64::from_le_bytes(b)
    };
    Some(RecMeta {
        create_revision: rd(&mut off),
        mod_revision: rd(&mut off),
        version: rd(&mut off),
        lease_id: rd(&mut off),
        expiry_ms: rd(&mut off),
        commit_ts: rd(&mut off),
        flags,
    })
}

/// Worst-case one-op committed batch (header + record framing + a
/// full encoded key + a full meta-prefixed value).
const DISK_BATCH_MAX: usize =
    BATCH_HDR_LEN + RECORD_FIXED + disk_store::MAX_ENCODED_KEY + disk_store::MAX_VALUE_LEN;

/// Scan staging buffer: at least one worst-case provider scan entry.
const DISK_SCAN_BUF: usize = RECORD_FIXED + disk_store::MAX_ENCODED_KEY + disk_store::MAX_VALUE_LEN;

/// Bytes a `KV_RESULT_VERSIONS` entry is guaranteed to be SMALLER than
/// the raw record it is transcoded from. Raw: `[klen:2][vlen:4][key]
/// [value]` where the encoded key carries the 12-byte identity, the
/// 2-byte terminator and the 9-byte version suffix around the user key
/// (escaping only lengthens it). Entry: 23 fixed bytes + user key +
/// user value. So raw − entry ≥ 6 + 23 − 23 = 6 for a bare tombstone,
/// and ≥ 60 for a put, whose value also drops `DISK_META_LEN`. The
/// minimum is what the paging arithmetic may rely on.
const VERSIONS_TRANSCODE_SLACK: usize = 6;

/// Internal read-latest outcome (pre-expiry-filter).
enum ReadLatest {
    Absent,
    /// Payload length (meta prefix + value) and the decoded meta; the
    /// payload bytes are in the caller's buffer.
    Found(usize, RecMeta),
    Fault,
}

/// Compaction-step safety valve: `disk_store` bounds live records at
/// `(MAX_RUNS + 1) * MEMTABLE_MAX_ENTRIES` = 8704, i.e. at most 68
/// `COMPACT_STEP_RECORDS`-sized steps; anything past this is a
/// provider bug and fails closed rather than spinning.
const DISK_COMPACT_STEP_CAP: u32 = 512;

/// Disk materialization provider: the ordered disk state-store
/// (`disk_store.rs`) beneath the single semantic engine. All engine
/// keys are encoded with tenant/database/keyspace = 0/0/0 (single
/// implicit namespace for now) and `mvcc_timestamp` = the committed
/// engine revision that produced the version.
///
/// `fault` latches on any storage fault: every subsequent op fails
/// closed with `KV_RESULT_INTERNAL` until the hosting module
/// quarantines/recovers — an error is never downgraded to an
/// empty/absent result.
///
/// ## After a restart
///
/// A manifest is published at a position between two ops and says which
/// (`AppliedMeta`), so the log's next entry applies to exactly the store it
/// first applied to. An op is never published in part: one that finds the
/// memtable full is undone before room is made for it. The one op that may
/// write more than a memtable holds, `FLUSH`, only removes: begun again, it
/// goes on from what it had removed.
pub struct DiskMaterializer<'a, S: RunStorage> {
    pub store: DiskStore<'a, S>,
    /// Engine revision mirror (seed from `DiskState::highest_revision`
    /// after `recover()`/install; read back after each command).
    pub revision: u64,
    /// Advisory: the provider wants a flush cycle (memtable at the
    /// high-water mark). The hosting module drives `store.flush()` at
    /// a step boundary.
    pub flush_wanted: bool,
    /// Latched storage fault — fail closed on everything.
    pub fault: bool,
    /// MVCC commit timestamp for the command in flight;
    /// stamped into every version this command writes. Per-command
    /// state like `key_identity`, never persisted on its own.
    pub pending_commit_ts: u64,
    /// The op found no room in the memtable, and none could be made for it
    /// now: a flush is on its way, or the device deferred a call. Nothing is
    /// wrong, and nothing of the op stands: the host applies it again once
    /// the store has moved.
    pub backpressure: bool,
    /// The revision this command's reply is AS-OF, when that differs
    /// from the engine revision: a version scan pins its window ceiling
    /// at open and answers every page of the window against it, so the
    /// reply must name that ceiling, not whatever has landed since. `0`
    /// = no override (report the engine revision).
    pub reply_revision: u64,
    /// Canonical identity `(tenant, database, keyspace)` for the
    /// command in flight. Fed straight to `internal_key::encode`, so
    /// every physical key this materializer writes and every scan bound
    /// it builds is scoped to it. Default `(0, 0, 0)` is the historical
    /// single-tenant layout.
    pub key_identity: (u32, u32, u32),
    /// A write batch (etcd's Txn): 0 none, 1 open, 2 open and its revision
    /// taken.
    pub batch: u8,
    /// Where this command's watch events are journaled, when the host
    /// keeps a journal.
    pub events: Option<&'a mut EventJournal>,
    /// Where this command's changed keys are staged, when the host serves a
    /// store provider.
    pub keylog: Option<&'a mut KeyLog>,
    /// Where the op in flight began, to undo it to.
    mark: Option<(disk_store::ApplyMark, u64)>,
    /// The op met a full memtable.
    full: bool,
    /// Why the op could not write (0: no such reason).
    refusal: u8,
}

impl<'a, S: RunStorage> DiskMaterializer<'a, S> {
    pub fn new(store: DiskStore<'a, S>, revision: u64) -> Self {
        // One command, one memo. Clearing here means the memo can never
        // outlive the command that filled it.
        store.state.memo_clear();
        Self {
            store,
            revision,
            flush_wanted: false,
            fault: false,
            backpressure: false,
            reply_revision: 0,
            key_identity: (0, 0, 0),
            pending_commit_ts: 0,
            batch: 0,
            events: None,
            keylog: None,
            mark: None,
            full: false,
            refusal: 0,
        }
    }

    /// The revision a write takes (see `KvStore::advance_revision`): a new
    /// one, or inside a batch whose revision is taken, the batch's.
    fn batch_ts(&self) -> u64 {
        if self.batch == 2 {
            self.revision
        } else {
            self.revision.wrapping_add(1)
        }
    }

    /// The op wrote at `ts`.
    fn claim(&mut self, ts: u64) {
        self.revision = ts;
        if self.batch == 1 {
            self.batch = 2;
        }
    }

    /// Write one record whole, as `meta` states it.
    fn put_record(&mut self, key: &[u8], value: &[u8], meta: &RecMeta) -> bool {
        if key.len() > MAX_COMMAND_KEY || value.len() > MAX_VALUE_LEN {
            self.refusal = KV_RESULT_TOO_LARGE;
            return false;
        }
        let mut payload = [0u8; disk_store::MAX_VALUE_LEN];
        encode_disk_meta(&mut payload, meta);
        let n = DISK_META_LEN + value.len();
        payload[DISK_META_LEN..n].copy_from_slice(value);
        self.put_version(key, meta.mod_revision, ValueKind::Value, &payload[..n])
    }

    /// The identity span `[prefix, successor)` for scans this identity
    /// must not walk past: `(12-byte prefix, Some(12-byte successor))`,
    /// or `None` for the successor when the prefix is all-`0xFF`.
    fn ident_span(&self) -> ([u8; IDENT_LEN], Option<[u8; IDENT_LEN]>) {
        let (t, d, k) = self.key_identity;
        let lo = ident_bytes(t, d, k);
        let hi = ident_successor(&lo);
        (lo, hi)
    }

    /// Empty the memtable: flush it; if the run set is full, drive a
    /// same-floor compaction to completion (bounded by the provider's fixed
    /// capacities — see `DISK_COMPACT_STEP_CAP`) and flush again. `false`
    /// latches `fault` or `backpressure`.
    fn make_room(&mut self) -> bool {
        // A chunked flush already drains this memtable, on its own steps:
        // the op waits for it, rather than write the whole memtable inside
        // one step.
        if self.store.flush_in_progress() {
            self.backpressure = true;
            return false;
        }
        // Driven only as far as it goes without waiting on the device: a
        // storage action the device cannot take now, or a fence still
        // pending, is backpressure too — the flush (or merge) stays in
        // flight and the maintenance steps finish it. Never a spin: the
        // device moves only between steps.
        match self.store.flush_drive() {
            Ok(()) => true,
            Err(StoreError::Backpressure) if self.store.flush_in_progress() => {
                self.backpressure = true;
                false
            }
            Err(StoreError::Backpressure) => {
                // The run set is full: merge. A compaction already under
                // way (maintenance's, at a committed floor) is the one
                // driven to its end — one at another floor would abort it.
                let (floor, mut cursor) = self
                    .store
                    .state
                    .compaction_in_flight()
                    .unwrap_or((self.store.state.compaction_floor, 0));
                let mut steps = 0u32;
                loop {
                    match self.store.merge(floor, cursor) {
                        Ok(Progress::Done) => break,
                        Ok(Progress::InProgress { cursor: c }) => {
                            if self.store.state.io_wait {
                                // A fence the device has not made durable
                                // yet: the merge finishes on later steps.
                                self.backpressure = true;
                                return false;
                            }
                            cursor = c;
                            steps += 1;
                            if steps > DISK_COMPACT_STEP_CAP {
                                self.fault = true;
                                return false;
                            }
                        }
                        Err(StoreError::Backpressure) if self.store.state.io_wait => {
                            self.backpressure = true;
                            return false;
                        }
                        Err(_) => {
                            self.fault = true;
                            return false;
                        }
                    }
                }
                match self.store.flush_drive() {
                    Ok(()) => true,
                    Err(StoreError::Backpressure) if self.store.state.io_wait => {
                        self.backpressure = true;
                        false
                    }
                    Err(_) => {
                        self.fault = true;
                        false
                    }
                }
            }
            Err(_) => {
                self.fault = true;
                false
            }
        }
    }

    /// Materialize one version through the committed-batch contract. A full
    /// memtable ends the op ([`Materializer::op_end`] undoes it, makes room
    /// and has it begun again), unless it is one that may stand in part.
    fn put_version(&mut self, user_key: &[u8], ts: u64, kind: ValueKind, payload: &[u8]) -> bool {
        if self.fault {
            return false;
        }
        let mut kbuf = [0u8; disk_store::MAX_ENCODED_KEY];
        let (it, id, ik) = self.key_identity;
        let Some(klen) = internal_key::encode(&mut kbuf, it, id, ik, user_key, ts, kind) else {
            self.refusal = KV_RESULT_TOO_LARGE;
            return false;
        };
        let mut b = [0u8; DISK_BATCH_MAX];
        b[0..4].copy_from_slice(&BATCH_MAGIC.to_le_bytes());
        b[4..6].copy_from_slice(&BATCH_FORMAT_VERSION.to_le_bytes());
        b[6..8].copy_from_slice(&1u16.to_le_bytes());
        let mut p = BATCH_HDR_LEN;
        b[p..p + 2].copy_from_slice(&(klen as u16).to_le_bytes());
        b[p + 2..p + 6].copy_from_slice(&(payload.len() as u32).to_le_bytes());
        p += RECORD_FIXED;
        b[p..p + klen].copy_from_slice(&kbuf[..klen]);
        p += klen;
        b[p..p + payload.len()].copy_from_slice(payload);
        p += payload.len();
        let mut retried = false;
        loop {
            match self.store.apply(&b[..p]) {
                Ok(r) => {
                    self.store.state.memo_clear();
                    if r.flush_wanted {
                        self.flush_wanted = true;
                    }
                    return true;
                }
                Err(StoreError::Backpressure) if self.store.state.apply_excluded() => {
                    self.backpressure = true;
                    return false;
                }
                Err(StoreError::Backpressure) if !self.store.state.op_partial() => {
                    self.full = true;
                    return false;
                }
                Err(StoreError::Backpressure) if !retried => {
                    if !self.make_room() {
                        return false;
                    }
                    retried = true;
                }
                Err(_) => {
                    self.fault = true;
                    return false;
                }
            }
        }
    }

    /// Newest version of `user_key` — expiry NOT yet filtered. Copies the
    /// whole payload (meta prefix + value) into `payload_out` (sized
    /// `disk_store::MAX_VALUE_LEN`).
    fn read_latest(&mut self, user_key: &[u8], payload_out: &mut [u8]) -> ReadLatest {
        if self.fault {
            return ReadLatest::Fault;
        }
        let mut pbuf = [0u8; disk_store::MAX_ENCODED_KEY];
        let (it, id, ik) = self.key_identity;
        let Some(plen) = internal_key::encode_prefix(&mut pbuf, it, id, ik, user_key) else {
            // Longer than any key stored: no record has it.
            return ReadLatest::Absent;
        };
        match self.store.state.memo_get(&pbuf[..plen], payload_out) {
            Some(Some(n)) => {
                return match decode_disk_meta(&payload_out[..n.min(DISK_META_LEN)]) {
                    Some(meta) if n >= DISK_META_LEN => ReadLatest::Found(n, meta),
                    _ => ReadLatest::Fault,
                };
            }
            Some(None) => return ReadLatest::Absent,
            None => {}
        }
        match self.store.get_at(&pbuf[..plen], 0, payload_out) {
            Ok(n) => match decode_disk_meta(&payload_out[..n.min(DISK_META_LEN)]) {
                Some(meta) if n >= DISK_META_LEN => {
                    self.store
                        .state
                        .memo_put(&pbuf[..plen], Some(&payload_out[..n]));
                    ReadLatest::Found(n, meta)
                }
                _ => {
                    self.fault = true;
                    ReadLatest::Fault
                }
            },
            Err(StoreError::NotFound) => {
                self.store.state.memo_put(&pbuf[..plen], None);
                ReadLatest::Absent
            }
            Err(_) => {
                self.fault = true;
                ReadLatest::Fault
            }
        }
    }
}

impl<S: RunStorage> Materializer for DiskMaterializer<'_, S> {
    fn set_key_identity(&mut self, tenant: u32, database: u32, keyspace: u32) {
        self.key_identity = (tenant, database, keyspace);
    }

    fn key_identity(&self) -> (u32, u32, u32) {
        self.key_identity
    }

    fn journal(&mut self) -> Option<&mut EventJournal> {
        self.events.as_deref_mut()
    }

    fn keylog(&mut self) -> Option<&mut KeyLog> {
        self.keylog.as_deref_mut()
    }

    fn compact_revision(&self) -> u64 {
        self.store.state.compact_revision
    }

    fn set_compact_revision(&mut self, rev: u64) {
        self.store.state.compact_revision = rev;
    }

    fn set_commit_ts(&mut self, ts: u64) {
        self.pending_commit_ts = ts;
    }

    fn commit_ts(&self) -> u64 {
        self.pending_commit_ts
    }

    fn op_begin(&mut self, _op: u8, _now_ms: u64) {
        self.mark = Some((self.store.state.apply_mark(), self.revision));
        self.full = false;
        self.refusal = 0;
        self.batch = 0;
        self.store.state.memo_clear();
    }

    fn op_end(&mut self, refused: bool) -> OpEnd {
        self.batch = 0;
        let Some((mark, revision)) = self.mark.take() else {
            return OpEnd::Stands;
        };
        if !refused && !self.full {
            return OpEnd::Stands;
        }
        // Whether the op began on an empty memtable: what does not fit one
        // will not fit it later either.
        let alone = self.full && self.store.state.began_empty(&mark);
        if !self.store.state.stands_at(&mark) && !self.store.state.undo_to(&mark) {
            self.fault = true;
        }
        self.revision = revision;
        if self.fault || self.backpressure {
            OpEnd::Refused(None)
        } else if alone {
            OpEnd::Refused(Some(KV_RESULT_TOO_LARGE))
        } else if self.full {
            if self.make_room() {
                OpEnd::Again
            } else {
                OpEnd::Refused(None)
            }
        } else {
            OpEnd::Refused((self.refusal != 0).then_some(self.refusal))
        }
    }

    fn in_op(&self) -> bool {
        self.mark.is_some()
    }

    fn revision(&self) -> u64 {
        self.revision
    }

    fn bump_revision(&mut self) {
        self.claim(self.batch_ts());
    }

    fn begin_batch(&mut self) {
        self.batch = 1;
    }

    fn end_batch(&mut self) {
        self.batch = 0;
    }

    fn get_live(&mut self, key: &[u8], now_ms: u64, val_out: &mut [u8]) -> GetOutcome {
        let mut payload = [0u8; disk_store::MAX_VALUE_LEN];
        match self.read_latest(key, &mut payload) {
            ReadLatest::Absent => GetOutcome::Absent,
            ReadLatest::Fault => GetOutcome::Fault,
            ReadLatest::Found(n, meta) => {
                if meta.expiry_ms != 0 && now_ms >= meta.expiry_ms {
                    // Expired: absent to every reader. No physical
                    // reap — the version is shadowed by the next write
                    // and reclaimed by floor-respecting compaction.
                    return GetOutcome::Absent;
                }
                let vlen = n - DISK_META_LEN;
                if vlen > val_out.len() {
                    return GetOutcome::TooBig;
                }
                val_out[..vlen].copy_from_slice(&payload[DISK_META_LEN..n]);
                GetOutcome::Found {
                    value_len: vlen,
                    meta,
                }
            }
        }
    }

    fn write(&mut self, key: &[u8], value: &[u8], old: Option<&RecMeta>, attrs: Attrs) -> bool {
        let ts = self.batch_ts();
        let meta = written(old, attrs, ts, self.pending_commit_ts);
        if !self.put_record(key, value, &meta) {
            return false;
        }
        self.claim(ts);
        let hint = if old.is_some() {
            KEY_MODIFIED
        } else {
            KEY_CREATED
        };
        self.note_key(ts, hint, key);
        true
    }

    fn put_meta(&mut self, key: &[u8], value: &[u8]) -> bool {
        let ts = self.batch_ts();
        if !self.put_record(key, value, &written(None, Attrs::NONE, ts, 0)) {
            return false;
        }
        self.claim(ts);
        true
    }

    fn remove_meta(&mut self, key: &[u8]) -> bool {
        let mut payload = [0u8; disk_store::MAX_VALUE_LEN];
        match self.read_latest(key, &mut payload) {
            ReadLatest::Absent => true,
            ReadLatest::Fault => false,
            ReadLatest::Found(..) => {
                let ts = self.batch_ts();
                if !self.put_version(key, ts, ValueKind::PointTombstone, &[]) {
                    return false;
                }
                self.claim(ts);
                true
            }
        }
    }

    fn import_exact(&mut self, key: &[u8], value: &[u8], meta: &RecMeta) -> bool {
        if !self.put_record(key, value, meta) {
            return false;
        }
        self.note_key(meta.mod_revision, KEY_CREATED, key);
        true
    }

    fn raise_revision(&mut self, rev: u64) {
        self.revision = self.revision.max(rev);
    }

    fn batch_open(&self) -> bool {
        self.batch != 0
    }

    fn op_revision(&self) -> u64 {
        self.batch_ts()
    }

    fn remove(&mut self, key: &[u8], now_ms: u64) -> Option<bool> {
        let mut payload = [0u8; disk_store::MAX_VALUE_LEN];
        match self.read_latest(key, &mut payload) {
            ReadLatest::Absent => Some(false),
            ReadLatest::Fault => None,
            ReadLatest::Found(_, meta) if meta.expiry_ms != 0 && now_ms >= meta.expiry_ms => {
                Some(false) // expired = logically gone already
            }
            ReadLatest::Found(_, _) => {
                // A timestamped delete carries its commit timestamp as
                // the tombstone's 8-byte payload — the
                // one version kind with no meta prefix to hold it. An
                // untimestamped delete stays empty, byte-identical to
                // the historical layout.
                let ts = self.batch_ts();
                let cts = self.pending_commit_ts;
                let payload_bytes = cts.to_le_bytes();
                let tomb: &[u8] = if cts != 0 { &payload_bytes } else { &[] };
                if self.put_version(key, ts, ValueKind::PointTombstone, tomb) {
                    self.claim(ts);
                    self.note_key(ts, KEY_DELETED, key);
                    Some(true)
                } else {
                    None
                }
            }
        }
    }

    fn scan_op(&mut self, body: &[u8], out: &mut [u8], now_ms: u64) -> (u8, usize) {
        let mut off = 0;
        let cursor = read_u64(body, &mut off).unwrap_or(0);
        let limit = read_u16(body, &mut off).unwrap_or(64);
        self.scan_from(0, cursor, limit, out, now_ms)
    }

    fn range_scan_op(&mut self, body: &[u8], out: &mut [u8], now_ms: u64) -> (u8, usize) {
        let Some(q) = parse_range_scan_body(body) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        self.range_from(&q, out, now_ms)
    }

    fn walk_live_meta<F: FnMut(&[u8], &[u8], &RecMeta) -> bool>(
        &mut self,
        start: &[u8],
        end: &[u8],
        at_rev: u64,
        now_ms: u64,
        mut f: F,
    ) -> u8 {
        let (it, id, ik) = self.key_identity;
        let (_, ident_hi) = self.ident_span();
        let mut startbuf = [0u8; disk_store::MAX_ENCODED_KEY];
        let mut endbuf = [0u8; disk_store::MAX_ENCODED_KEY];
        let Some(slen) = internal_key::encode_prefix(&mut startbuf, it, id, ik, start) else {
            return KV_RESULT_INTERNAL;
        };
        // An empty `end` is unbounded above WITHIN this identity (see
        // `range_from`).
        let elen = if end.is_empty() {
            match ident_hi {
                Some(hi) => {
                    endbuf[..IDENT_LEN].copy_from_slice(&hi);
                    IDENT_LEN
                }
                None => 0,
            }
        } else {
            match internal_key::encode_prefix(&mut endbuf, it, id, ik, end) {
                Some(n) => n,
                None => return KV_RESULT_INTERNAL,
            }
        };
        let span = disk_store::state_store::KeySpan {
            start: &startbuf[..slen],
            end: &endbuf[..elen],
        };
        let mut resume = 0u64;
        let mut sbuf = [0u8; DISK_SCAN_BUF];
        loop {
            let p = match self.store.scan_at(span, at_rev, resume, 64, &mut sbuf) {
                Ok(p) => p,
                Err(disk_store::state_store::StoreError::Compacted) => return KV_RESULT_COMPACTED,
                Err(_) => {
                    self.fault = true;
                    return KV_RESULT_INTERNAL;
                }
            };
            let mut at_off = 0usize;
            for _ in 0..p.entries {
                let klen = u16::from_le_bytes([sbuf[at_off], sbuf[at_off + 1]]) as usize;
                let vlen = u32::from_le_bytes([
                    sbuf[at_off + 2],
                    sbuf[at_off + 3],
                    sbuf[at_off + 4],
                    sbuf[at_off + 5],
                ]) as usize;
                at_off += 6;
                let key = &sbuf[at_off..at_off + klen];
                let val = &sbuf[at_off + klen..at_off + klen + vlen];
                at_off += klen + vlen;
                resume += 1;
                let mut ubuf = [0u8; MAX_KEY_LEN];
                let Some(dec) = internal_key::decode(key, &mut ubuf) else {
                    self.fault = true;
                    return KV_RESULT_INTERNAL;
                };
                let Some(meta) = decode_disk_meta(val) else {
                    self.fault = true;
                    return KV_RESULT_INTERNAL;
                };
                if meta.expiry_ms != 0 && now_ms >= meta.expiry_ms {
                    continue;
                }
                if !f(&ubuf[..dec.user_key_len], &val[DISK_META_LEN..], &meta) {
                    return KV_RESULT_OK;
                }
            }
            match p.progress {
                Progress::Done => return KV_RESULT_OK,
                Progress::InProgress { .. } => {
                    if p.entries == 0 {
                        self.fault = true;
                        return KV_RESULT_INTERNAL;
                    }
                }
            }
        }
    }

    fn scan_versions_op(&mut self, body: &[u8], out: &mut [u8]) -> (u8, usize) {
        let Some(w) = parse_scan_versions_body(body) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        if out.len() < 10 {
            return (KV_RESULT_INTERNAL, 0);
        }
        let (it, id, ik) = self.key_identity;
        let (_, ident_hi) = self.ident_span();
        let mut startbuf = [0u8; disk_store::MAX_ENCODED_KEY];
        let mut endbuf = [0u8; disk_store::MAX_ENCODED_KEY];
        let Some(slen) = internal_key::encode_prefix(&mut startbuf, it, id, ik, w.start) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        // An empty end is unbounded WITHIN this identity, capped at the
        // next identity's prefix so the walk cannot cross into another
        // tenant. If there is no successor (all-`0xFF`) it stays
        // unbounded, which for a real identity never arises.
        let elen = if w.end.is_empty() {
            match ident_hi {
                Some(hi) => {
                    endbuf[..IDENT_LEN].copy_from_slice(&hi);
                    IDENT_LEN
                }
                None => 0,
            }
        } else {
            match internal_key::encode_prefix(&mut endbuf, it, id, ik, w.end) {
                Some(n) => n,
                None => return (KV_RESULT_INTERNAL, 0),
            }
        };
        let span = disk_store::state_store::KeySpan {
            start: &startbuf[..slen],
            end: &endbuf[..elen],
        };
        // `to = 0`, or past the present, means "up to now": what is
        // written after the window opened is no part of it, or a later
        // page would count its ordinals over different records. "Now" is
        // PINNED at the
        // window's open to the highest revision materialized: the walk
        // may pause across steps with writes landing in between, and a
        // window whose ceiling moved with them would count its ordinals
        // against a different set of records on every call. While the
        // provider's scan memo holds the window — a re-drive of a
        // paused page, or the next page — an unversioned request
        // resolves to the ceiling it was opened with. The pin is memo-
        // scoped, so a caller that will retry or page past the walk's
        // completion must name the ceiling explicitly; it is reported
        // as the reply's revision for exactly that. A first page opens
        // a new window at "now" unless it is its own paused re-drive.
        let hi = if w.to != 0 && w.to <= self.revision {
            w.to
        } else if let Some(pinned) = self.store.state.scan_window_ceiling(span, w.from, w.cursor) {
            pinned
        } else {
            self.revision
        };
        self.reply_revision = hi;
        let page_key = disk_store::ScanPageKey {
            from: w.from,
            hi,
            ordinal: w.cursor,
            limit: w.limit,
            shape: w.flags,
        };

        let mut out_off = 10usize;
        let mut emitted: u16 = 0;
        let mut resume = w.cursor;
        let mut done = false;
        // A re-drive of a paused request takes back the prefix of the
        // page already transcoded before the pause and continues it; a
        // retry of a request already answered (the reply lost to a
        // timeout upstream) is answered again from the parked page,
        // without moving the walk.
        if let Some((parked, n, complete, next_cursor)) =
            self.store
                .state
                .scan_page_take(span, &page_key, &mut out[10..])
        {
            if complete {
                out[0..8].copy_from_slice(&next_cursor.to_le_bytes());
                out[8..10].copy_from_slice(&parked.to_le_bytes());
                return (KV_RESULT_VERSIONS, 10 + n);
            }
            emitted = parked;
            out_off += n;
            resume = w.cursor + u64::from(parked);
        }
        // The page is capped at what can be parked across a pause, so
        // parking can never refuse. Each store request is sized to the
        // room left in the page, so a record the store hands over
        // always fits; one that would not is pulled but STASHED in the
        // provider (`scan.pending_*`) with the ordinal held at the
        // page's, so the next call yields it first and the cursor never
        // runs ahead of the caller. A transcoded
        // entry is at least `VERSIONS_TRANSCODE_SLACK` bytes smaller
        // than its raw record, so that much is added to the room
        // without risk. When the room is smaller than one raw record
        // the page closes — unless it is still empty, in which case
        // the record is fetched whole and refused only if it truly
        // does not fit (a reply buffer below the entry ceiling: a
        // caller-sizing error, not a paging state).
        let cap = out.len().min(10 + disk_store::SCAN_PAGE_MAX);
        let mut sbuf = [0u8; DISK_SCAN_BUF];
        let mut whole = false;
        'outer: while !done && emitted < w.limit {
            let room = if whole {
                DISK_SCAN_BUF
            } else {
                (cap - out_off + VERSIONS_TRANSCODE_SLACK).min(DISK_SCAN_BUF)
            };
            // A whole-buffer fetch is for exactly ONE record: the page
            // has no room for a second, and a pulled record must land.
            let take = if whole {
                1
            } else {
                usize::from(w.limit - emitted)
            };
            let p =
                match self
                    .store
                    .scan_versions(span, w.from, hi, resume, take, &mut sbuf[..room])
                {
                    Ok(p) => p,
                    Err(disk_store::state_store::StoreError::Compacted) => {
                        return (KV_RESULT_COMPACTED, 0)
                    }
                    Err(disk_store::state_store::StoreError::OutputTooSmall) if out_off > 10 => {
                        // The next record does not fit this page; the
                        // provider stashed it against the held ordinal,
                        // and the next page starts with it. This page
                        // closes here.
                        break 'outer;
                    }
                    Err(disk_store::state_store::StoreError::OutputTooSmall) if !whole => {
                        whole = true;
                        continue 'outer;
                    }
                    Err(_) => {
                        self.fault = true;
                        return (KV_RESULT_INTERNAL, 0);
                    }
                };
            whole = false;
            let mut at = 0usize;
            for _ in 0..p.entries {
                let klen = u16::from_le_bytes([sbuf[at], sbuf[at + 1]]) as usize;
                let vlen =
                    u32::from_le_bytes([sbuf[at + 2], sbuf[at + 3], sbuf[at + 4], sbuf[at + 5]])
                        as usize;
                at += 6;
                let key = &sbuf[at..at + klen];
                let val = &sbuf[at + klen..at + klen + vlen];
                at += klen + vlen;
                resume += 1;
                let mut ubuf = [0u8; MAX_KEY_LEN];
                let Some(dec) = internal_key::decode(key, &mut ubuf) else {
                    self.fault = true;
                    return (KV_RESULT_INTERNAL, 0);
                };
                // Expiry is deliberately NOT filtered here. A version is
                // a historical fact: the write happened at its revision
                // regardless of whether the record has since expired,
                // and dropping it would make a resumed stream disagree
                // with the continuous one that delivered it live.
                let is_tomb = dec.kind == internal_key::ValueKind::PointTombstone;
                let (kind, commit_ts, uval, rec_meta) = if is_tomb {
                    // A timestamped tombstone carries its commit
                    // timestamp as an 8-byte payload;
                    // the emitted delete version has no user value
                    // either way.
                    let cts = if val.len() == 8 {
                        u64::from_le_bytes([
                            val[0], val[1], val[2], val[3], val[4], val[5], val[6], val[7],
                        ])
                    } else {
                        0
                    };
                    (VERSION_KIND_DELETE, cts, &[][..], None)
                } else {
                    match decode_disk_meta(val) {
                        Some(meta) => (
                            VERSION_KIND_PUT,
                            meta.commit_ts,
                            &val[DISK_META_LEN..],
                            Some(meta),
                        ),
                        None => {
                            self.fault = true;
                            return (KV_RESULT_INTERNAL, 0);
                        }
                    }
                };
                let ulen = dec.user_key_len;
                // With META, a put's entry grows by its 24-byte metadata:
                // well inside a put's transcode slack (raw − entry ≥ 60).
                let meta_len = if w.meta && rec_meta.is_some() { 24 } else { 0 };
                let rec_flags = rec_meta.map_or(0, |m| m.flags);
                if rec_flags & RECORD_MANIFEST != 0 && !w.manifests {
                    // A manifest's bytes are not its value: a reader that
                    // does not read manifests is refused. The record was
                    // pulled, so the walk's position is forgotten.
                    self.store.state.scan_reset();
                    return (KV_RESULT_MANIFEST, 0);
                }
                let flags_len = usize::from(w.manifests);
                let need = 8 + 8 + 1 + 2 + ulen + 4 + uval.len() + meta_len + flags_len;
                if out_off + need > cap {
                    // Only reachable for a page that cannot hold even
                    // one record (a caller buffer smaller than the
                    // entry ceiling). The record has been pulled, so the
                    // store's position is a record ahead of any cursor
                    // the caller holds: forget it, and refuse.
                    self.store.state.scan_reset();
                    return (KV_RESULT_INTERNAL, 0);
                }
                out[out_off..out_off + 8].copy_from_slice(&dec.mvcc_timestamp.to_le_bytes());
                out_off += 8;
                out[out_off..out_off + 8].copy_from_slice(&commit_ts.to_le_bytes());
                out_off += 8;
                out[out_off] = kind;
                out_off += 1;
                out[out_off..out_off + 2].copy_from_slice(&(ulen as u16).to_le_bytes());
                out_off += 2;
                out[out_off..out_off + ulen].copy_from_slice(&ubuf[..ulen]);
                out_off += ulen;
                out[out_off..out_off + 4].copy_from_slice(&(uval.len() as u32).to_le_bytes());
                out_off += 4;
                out[out_off..out_off + uval.len()].copy_from_slice(uval);
                out_off += uval.len();
                if let (true, Some(m)) = (meta_len != 0, rec_meta) {
                    for v in [m.create_revision, m.version, m.lease_id] {
                        out[out_off..out_off + 8].copy_from_slice(&v.to_le_bytes());
                        out_off += 8;
                    }
                }
                if w.manifests {
                    out[out_off] = rec_flags;
                    out_off += 1;
                }
                emitted += 1;
                if emitted >= w.limit {
                    break 'outer;
                }
            }
            match p.progress {
                Progress::Done => done = true,
                Progress::InProgress { .. } if p.paused => {
                    // Step budget spent mid-page. Park what has been
                    // transcoded so far under this request's cursor and
                    // hand the command back to the host unanswered; it
                    // re-drives the same command next step, the parked
                    // prefix is taken back above, and the provider
                    // continues from where it stood.
                    self.store.state.scan_page_park(
                        &page_key,
                        emitted,
                        &out[10..out_off],
                        false,
                        0,
                    );
                    return (KV_RESULT_PAUSED, 0);
                }
                Progress::InProgress { .. } => {
                    if p.entries == 0 {
                        self.fault = true;
                        return (KV_RESULT_INTERNAL, 0);
                    }
                }
            }
        }
        let new_cursor: u64 = if done { 0 } else { resume };
        out[0..8].copy_from_slice(&new_cursor.to_le_bytes());
        out[8..10].copy_from_slice(&emitted.to_le_bytes());
        self.store
            .state
            .scan_page_park(&page_key, emitted, &out[10..out_off], true, new_cursor);
        (KV_RESULT_VERSIONS, out_off)
    }

    fn snapshot_versions_op(&mut self, body: &[u8], out: &mut [u8], now_ms: u64) -> (u8, usize) {
        let Some((at_rev, q)) = parse_snapshot_versions_body(body) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        if out.len() < 10 {
            return (KV_RESULT_INTERNAL, 0);
        }
        // 0 is latest; an explicit revision is answered from retained
        // history or refused COMPACTED by the store.
        let (it, id, ik) = self.key_identity;
        let (_, ident_hi) = self.ident_span();
        let mut startbuf = [0u8; disk_store::MAX_ENCODED_KEY];
        let mut endbuf = [0u8; disk_store::MAX_ENCODED_KEY];
        let Some(slen) = internal_key::encode_prefix(&mut startbuf, it, id, ik, q.start) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        let elen = if q.end.is_empty() {
            match ident_hi {
                Some(hi) => {
                    endbuf[..IDENT_LEN].copy_from_slice(&hi);
                    IDENT_LEN
                }
                None => 0,
            }
        } else {
            match internal_key::encode_prefix(&mut endbuf, it, id, ik, q.end) {
                Some(n) => n,
                None => return (KV_RESULT_INTERNAL, 0),
            }
        };
        let span = disk_store::state_store::KeySpan {
            start: &startbuf[..slen],
            end: &endbuf[..elen],
        };

        let mut out_off = 10usize;
        let mut emitted: u16 = 0;
        let mut resume = q.cursor;
        let mut done = false;
        let mut sbuf = [0u8; DISK_SCAN_BUF];
        'outer: while !done && emitted < q.limit {
            let p = match self.store.scan_at(
                span,
                at_rev,
                resume,
                usize::from(q.limit - emitted),
                &mut sbuf,
            ) {
                Ok(p) => p,
                Err(disk_store::state_store::StoreError::Compacted) => {
                    return (KV_RESULT_COMPACTED, 0)
                }
                Err(_) => {
                    self.fault = true;
                    return (KV_RESULT_INTERNAL, 0);
                }
            };
            let mut at_b = 0usize;
            for _ in 0..p.entries {
                let klen = u16::from_le_bytes([sbuf[at_b], sbuf[at_b + 1]]) as usize;
                let vlen = u32::from_le_bytes([
                    sbuf[at_b + 2],
                    sbuf[at_b + 3],
                    sbuf[at_b + 4],
                    sbuf[at_b + 5],
                ]) as usize;
                at_b += 6;
                let key = &sbuf[at_b..at_b + klen];
                let val = &sbuf[at_b + klen..at_b + klen + vlen];
                at_b += klen + vlen;
                resume += 1;
                let mut ubuf = [0u8; MAX_KEY_LEN];
                let Some(dec) = internal_key::decode(key, &mut ubuf) else {
                    self.fault = true;
                    return (KV_RESULT_INTERNAL, 0);
                };
                let Some(meta) = decode_disk_meta(val) else {
                    self.fault = true;
                    return (KV_RESULT_INTERNAL, 0);
                };
                if meta.expiry_ms != 0 && now_ms >= meta.expiry_ms {
                    continue; // expired — invisible, ordinal consumed
                }
                let uval = &val[DISK_META_LEN..];
                let ulen = dec.user_key_len;
                if is_txn_state(ubuf.get(..ulen).unwrap_or(&[])) {
                    continue; // no client's write, ordinal consumed
                }
                let need = 8 + 8 + 1 + 2 + ulen + 4 + uval.len();
                if out_off + need > out.len() {
                    resume -= 1; // not emitted — do not consume the ordinal
                    break 'outer;
                }
                out[out_off..out_off + 8].copy_from_slice(&meta.mod_revision.to_le_bytes());
                out_off += 8;
                out[out_off..out_off + 8].copy_from_slice(&meta.commit_ts.to_le_bytes());
                out_off += 8;
                out[out_off] = VERSION_KIND_PUT;
                out_off += 1;
                out[out_off..out_off + 2].copy_from_slice(&(ulen as u16).to_le_bytes());
                out_off += 2;
                out[out_off..out_off + ulen].copy_from_slice(&ubuf[..ulen]);
                out_off += ulen;
                out[out_off..out_off + 4].copy_from_slice(&(uval.len() as u32).to_le_bytes());
                out_off += 4;
                out[out_off..out_off + uval.len()].copy_from_slice(uval);
                out_off += uval.len();
                emitted += 1;
                if emitted >= q.limit {
                    break 'outer;
                }
            }
            match p.progress {
                Progress::Done => done = true,
                Progress::InProgress { .. } => {
                    if p.entries == 0 {
                        self.fault = true;
                        return (KV_RESULT_INTERNAL, 0);
                    }
                }
            }
        }
        let new_cursor: u64 = if done { 0 } else { resume };
        out[0..8].copy_from_slice(&new_cursor.to_le_bytes());
        out[8..10].copy_from_slice(&emitted.to_le_bytes());
        (KV_RESULT_VERSIONS, out_off)
    }

    fn flush_all(&mut self) -> bool {
        if self.fault {
            return false;
        }
        // A tombstone over every key of THIS identity, all at one revision.
        // There may be more of them than a memtable holds, so this op alone
        // makes room as it goes: what a wait finds done is done, and the op
        // begun again tombstones what is left.
        self.store.state.mark_partial();
        let ts = self.batch_ts();
        // As the single-key delete: a timestamped tombstone carries its
        // commit timestamp, without which the change feed's consumers would
        // take it for older than the value it deletes.
        let cts_bytes = self.pending_commit_ts.to_le_bytes();
        let tomb: &[u8] = if self.pending_commit_ts != 0 {
            &cts_bytes
        } else {
            &[]
        };
        let (ident_lo, ident_hi) = self.ident_span();
        let hibuf = ident_hi.unwrap_or([0u8; IDENT_LEN]);
        let end: &[u8] = if ident_hi.is_some() { &hibuf } else { &[] };
        // Where the next page starts: past every version of the last key.
        let mut from = [0xFFu8; disk_store::MAX_ENCODED_KEY];
        from[..IDENT_LEN].copy_from_slice(&ident_lo);
        let mut from_len = IDENT_LEN;
        let mut sbuf = [0u8; DISK_SCAN_BUF];
        loop {
            let span = disk_store::state_store::KeySpan {
                start: &from[..from_len],
                end,
            };
            let p = match self.store.scan_at(span, 0, 0, usize::MAX, &mut sbuf) {
                Ok(p) if p.entries > 0 || matches!(p.progress, Progress::Done) => p,
                _ => {
                    self.fault = true;
                    return false;
                }
            };
            let mut at = 0usize;
            for _ in 0..p.entries {
                let klen = u16::from_le_bytes([sbuf[at], sbuf[at + 1]]) as usize;
                let vlen =
                    u32::from_le_bytes([sbuf[at + 2], sbuf[at + 3], sbuf[at + 4], sbuf[at + 5]])
                        as usize;
                at += 6;
                let key = &sbuf[at..at + klen];
                at += klen + vlen;
                let mut ubuf = [0u8; MAX_KEY_LEN];
                let Some(dec) = internal_key::decode(key, &mut ubuf) else {
                    self.fault = true;
                    return false;
                };
                let plen = klen - internal_key::VERSION_SUFFIX_LEN;
                from[..plen].copy_from_slice(&key[..plen]);
                from[plen..klen].fill(0xFF);
                from_len = klen;
                let user = &ubuf[..dec.user_key_len];
                if !self.put_version(user, ts, ValueKind::PointTombstone, tomb) {
                    return false;
                }
            }
            if matches!(p.progress, Progress::Done) {
                break;
            }
        }
        self.claim(ts);
        true
    }

    /// The disk provider retains every version above the committed GC
    /// floor it was last handed (the floor is trusted, never
    /// computed here).
    fn read_horizon(&self) -> u64 {
        self.store.state.compaction_floor
    }

    /// The committed GC floor: below it, floor-respecting compaction may
    /// have reclaimed a record, so its absence is `Indeterminate`.
    fn reclaim_floor(&self) -> u64 {
        self.store.state.compaction_floor
    }

    fn get_as_of(
        &mut self,
        key: &[u8],
        revision: u64,
        now_ms: u64,
        val_out: &mut [u8],
    ) -> HistOutcome {
        if revision == 0 {
            // Latest — take the exact `get_live` path so KV_OP_GET_AT
            // at revision 0 is byte-identical to KV_OP_GET.
            return match self.get_live(key, now_ms, val_out) {
                GetOutcome::Absent => HistOutcome::Absent,
                GetOutcome::Found { value_len, meta } => HistOutcome::Found { value_len, meta },
                GetOutcome::TooBig => HistOutcome::TooBig,
                GetOutcome::Fault => HistOutcome::Fault,
            };
        }
        if self.fault {
            return HistOutcome::Fault;
        }
        if revision < self.read_horizon() {
            return HistOutcome::Compacted;
        }
        let mut pbuf = [0u8; disk_store::MAX_ENCODED_KEY];
        let (it, id, ik) = self.key_identity;
        let Some(plen) = internal_key::encode_prefix(&mut pbuf, it, id, ik, key) else {
            // Longer than any key stored: no record has it.
            return HistOutcome::Absent;
        };
        let mut payload = [0u8; disk_store::MAX_VALUE_LEN];
        match self.store.get_at(&pbuf[..plen], revision, &mut payload) {
            Ok(n) => {
                let Some(meta) = decode_disk_meta(&payload[..n.min(DISK_META_LEN)]) else {
                    self.fault = true;
                    return HistOutcome::Fault;
                };
                if n < DISK_META_LEN {
                    self.fault = true;
                    return HistOutcome::Fault;
                }
                if meta.expiry_ms != 0 && now_ms >= meta.expiry_ms {
                    return HistOutcome::Absent;
                }
                let vlen = n - DISK_META_LEN;
                if vlen > val_out.len() {
                    return HistOutcome::TooBig;
                }
                val_out[..vlen].copy_from_slice(&payload[DISK_META_LEN..n]);
                HistOutcome::Found {
                    value_len: vlen,
                    meta,
                }
            }
            Err(StoreError::NotFound) => HistOutcome::Absent,
            // The floor can advance between the check above and here
            // (it does not advance mid-command, but the provider is the
            // authority either way) — carry its refusal through.
            Err(StoreError::Compacted) => HistOutcome::Compacted,
            Err(_) => {
                self.fault = true;
                HistOutcome::Fault
            }
        }
    }

    fn scan_as_of(
        &mut self,
        revision: u64,
        cursor: u64,
        limit: u16,
        out: &mut [u8],
        now_ms: u64,
    ) -> (u8, usize) {
        if revision != 0 && revision < self.read_horizon() {
            return (KV_RESULT_COMPACTED, 0);
        }
        self.scan_from(revision, cursor, limit, out, now_ms)
    }
}

impl<S: RunStorage> DiskMaterializer<'_, S> {
    /// The merged ordered walk behind both `scan_op` and `scan_as_of`.
    /// `at_rev` is the MVCC revision to serve at (`0` = latest).
    fn scan_from(
        &mut self,
        at_rev: u64,
        cursor: u64,
        limit: u16,
        out: &mut [u8],
        now_ms: u64,
    ) -> (u8, usize) {
        if out.len() < 10 {
            return (KV_RESULT_INTERNAL, 0);
        }
        let mut out_off = 10usize;
        let mut emitted: u16 = 0;
        // Provider ordinal of the next visible entry to inspect. The
        // cursor is provider-defined and opaque to clients, exactly as
        // the memory provider's slot cursor is.
        let mut resume = cursor;
        let mut done = false;
        // The full SCAN is bounded to this identity's span, not the
        // whole store — otherwise a Redis SCAN would walk every tenant.
        let (ident_lo, ident_hi) = self.ident_span();
        let hibuf = ident_hi.unwrap_or([0u8; IDENT_LEN]);
        let span = disk_store::state_store::KeySpan {
            start: &ident_lo[..],
            end: if ident_hi.is_some() { &hibuf[..] } else { b"" },
        };
        let mut sbuf = [0u8; DISK_SCAN_BUF];
        'outer: while !done && emitted < limit {
            let p = match self.store.scan_at(
                span,
                at_rev,
                resume,
                usize::from(limit - emitted),
                &mut sbuf,
            ) {
                Ok(p) => p,
                Err(_) => {
                    self.fault = true;
                    return (KV_RESULT_INTERNAL, 0);
                }
            };
            let mut at = 0usize;
            for _ in 0..p.entries {
                let klen = u16::from_le_bytes([sbuf[at], sbuf[at + 1]]) as usize;
                let vlen =
                    u32::from_le_bytes([sbuf[at + 2], sbuf[at + 3], sbuf[at + 4], sbuf[at + 5]])
                        as usize;
                at += 6;
                let key = &sbuf[at..at + klen];
                let val = &sbuf[at + klen..at + klen + vlen];
                at += klen + vlen;
                resume += 1;
                let mut ubuf = [0u8; MAX_KEY_LEN];
                let Some(dec) = internal_key::decode(key, &mut ubuf) else {
                    self.fault = true;
                    return (KV_RESULT_INTERNAL, 0);
                };
                let Some(meta) = decode_disk_meta(val) else {
                    self.fault = true;
                    return (KV_RESULT_INTERNAL, 0);
                };
                if meta.expiry_ms != 0 && now_ms >= meta.expiry_ms {
                    continue; // expired — invisible, ordinal consumed
                }
                let ulen = dec.user_key_len;
                if out_off + 4 + ulen > out.len() {
                    // The answer is full: the next page starts with this
                    // key, never past it.
                    resume -= 1;
                    break 'outer;
                }
                out[out_off..out_off + 4].copy_from_slice(&(ulen as u32).to_le_bytes());
                out_off += 4;
                out[out_off..out_off + ulen].copy_from_slice(&ubuf[..ulen]);
                out_off += ulen;
                emitted += 1;
                if emitted >= limit {
                    break 'outer;
                }
            }
            match p.progress {
                Progress::Done => done = true,
                Progress::InProgress { .. } => {
                    if p.entries == 0 {
                        // No forward progress possible (an entry larger
                        // than the staging buffer would be a provider
                        // bound violation) — fail closed, never spin.
                        self.fault = true;
                        return (KV_RESULT_INTERNAL, 0);
                    }
                }
            }
        }
        let new_cursor: u64 = if done { 0 } else { resume };
        out[0..8].copy_from_slice(&new_cursor.to_le_bytes());
        out[8..10].copy_from_slice(&emitted.to_le_bytes());
        (KV_RESULT_SCAN_CURSOR, out_off)
    }

    /// The merged ordered walk behind `range_scan_op`: `[start, end)`
    /// over user keys, emitting key AND value.
    ///
    /// Unlike the memory provider this genuinely SEEKS — `span.start`
    /// is handed to the merge iterator, which positions each run by its
    /// sparse block index instead of reading from the beginning. That
    /// is the property a relational table scan needs: cost proportional
    /// to the table, not to the database.
    ///
    /// Both bounds are encoded through `internal_key::encode_prefix`,
    /// which is what makes the half-open comparison meaningful. The
    /// prefix of `end` sorts strictly BELOW every version of `end`
    /// itself (the version suffix follows the terminator), so comparing
    /// encoded keys against it excludes `end` exactly as an exclusive
    /// bound must.
    fn range_from(&mut self, q: &RangeQuery<'_>, out: &mut [u8], now_ms: u64) -> (u8, usize) {
        let (start, end, cursor, limit) = (q.start, q.end, q.cursor, q.limit);
        if out.len() < 10 {
            return (KV_RESULT_INTERNAL, 0);
        }
        let (it, id, ik) = self.key_identity;
        let (_, ident_hi) = self.ident_span();
        let mut startbuf = [0u8; disk_store::MAX_ENCODED_KEY];
        let mut endbuf = [0u8; disk_store::MAX_ENCODED_KEY];
        let Some(slen) = internal_key::encode_prefix(&mut startbuf, it, id, ik, start) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        // An empty `end` is unbounded above WITHIN this identity, capped
        // at the next identity's prefix so the scan cannot cross into
        // another tenant — NOT the encoding of the empty key,
        // which would be a bound below every real key and yield nothing.
        let elen = if end.is_empty() {
            match ident_hi {
                Some(hi) => {
                    endbuf[..IDENT_LEN].copy_from_slice(&hi);
                    IDENT_LEN
                }
                None => 0,
            }
        } else {
            match internal_key::encode_prefix(&mut endbuf, it, id, ik, end) {
                Some(n) => n,
                None => return (KV_RESULT_INTERNAL, 0),
            }
        };
        let span = disk_store::state_store::KeySpan {
            start: &startbuf[..slen],
            end: &endbuf[..elen],
        };

        let mut out_off = 10usize;
        let mut emitted: u16 = 0;
        let mut resume = cursor;
        let mut done = false;
        let mut sbuf = [0u8; DISK_SCAN_BUF];
        'outer: while !done && emitted < limit {
            let p =
                match self
                    .store
                    .scan_at(span, 0, resume, usize::from(limit - emitted), &mut sbuf)
                {
                    Ok(p) => p,
                    Err(disk_store::state_store::StoreError::Compacted) => {
                        return (KV_RESULT_COMPACTED, 0)
                    }
                    Err(_) => {
                        self.fault = true;
                        return (KV_RESULT_INTERNAL, 0);
                    }
                };
            let mut at = 0usize;
            for _ in 0..p.entries {
                let klen = u16::from_le_bytes([sbuf[at], sbuf[at + 1]]) as usize;
                let vlen =
                    u32::from_le_bytes([sbuf[at + 2], sbuf[at + 3], sbuf[at + 4], sbuf[at + 5]])
                        as usize;
                at += 6;
                let key = &sbuf[at..at + klen];
                let val = &sbuf[at + klen..at + klen + vlen];
                at += klen + vlen;
                resume += 1;
                let mut ubuf = [0u8; MAX_KEY_LEN];
                let Some(dec) = internal_key::decode(key, &mut ubuf) else {
                    self.fault = true;
                    return (KV_RESULT_INTERNAL, 0);
                };
                let Some(meta) = decode_disk_meta(val) else {
                    self.fault = true;
                    return (KV_RESULT_INTERNAL, 0);
                };
                if meta.expiry_ms != 0 && now_ms >= meta.expiry_ms {
                    continue; // expired — invisible, ordinal consumed
                }
                let uval = &val[DISK_META_LEN..];
                let ulen = dec.user_key_len;
                let need = 2 + ulen + 4 + uval.len();
                if out_off + need > out.len() {
                    // Byte-bound: this entry is NOT emitted, so back the
                    // ordinal off by one or the next page would skip it.
                    resume -= 1;
                    break 'outer;
                }
                out[out_off..out_off + 2].copy_from_slice(&(ulen as u16).to_le_bytes());
                out_off += 2;
                out[out_off..out_off + ulen].copy_from_slice(&ubuf[..ulen]);
                out_off += ulen;
                out[out_off..out_off + 4].copy_from_slice(&(uval.len() as u32).to_le_bytes());
                out_off += 4;
                out[out_off..out_off + uval.len()].copy_from_slice(uval);
                out_off += uval.len();
                emitted += 1;
                if emitted >= limit {
                    break 'outer;
                }
            }
            match p.progress {
                Progress::Done => done = true,
                Progress::InProgress { .. } => {
                    if p.entries == 0 {
                        self.fault = true;
                        return (KV_RESULT_INTERNAL, 0);
                    }
                }
            }
        }
        let new_cursor: u64 = if done { 0 } else { resume };
        out[0..8].copy_from_slice(&new_cursor.to_le_bytes());
        out[8..10].copy_from_slice(&emitted.to_le_bytes());
        (KV_RESULT_RANGE, out_off)
    }
}

/// Parse a [`KV_OP_SNAPSHOT_VERSIONS`] body into
/// `(at_rev, RangeQuery)`. Same refusal rule as the range-scan parser.
fn parse_snapshot_versions_body(body: &[u8]) -> Option<(u64, RangeQuery<'_>)> {
    let mut off = 0usize;
    let at_rev = read_u64(body, &mut off)?;
    let start = read_key(body, &mut off)?;
    let end = read_key(body, &mut off)?;
    let cursor = read_u64(body, &mut off)?;
    let limit = read_u16(body, &mut off)?;
    Some((
        at_rev,
        RangeQuery {
            start,
            end,
            cursor,
            limit,
        },
    ))
}

/// Parse a [`KV_OP_RANGE_SCAN`] body into `(start, end, cursor, limit)`.
///
/// A malformed body is `None` rather than a defaulted span: guessing
/// the bounds of a range scan would silently widen it, and a scan that
/// returns more than it was asked for is worse than one that refuses.
pub(crate) fn parse_range_scan_body(body: &[u8]) -> Option<RangeQuery<'_>> {
    let mut off = 0usize;
    let start = read_key(body, &mut off)?;
    let end = read_key(body, &mut off)?;
    let cursor = read_u64(body, &mut off)?;
    let limit = read_u16(body, &mut off)?;
    Some(RangeQuery {
        start,
        end,
        cursor,
        limit,
    })
}

/// A decoded [`KV_OP_RANGE_SCAN`] request: the half-open span and where
/// to resume. Bundled rather than passed positionally because the four
/// fields travel together through every layer of the walk, and splitting
/// them across an argument list is where a start/end transposition hides.
pub(crate) struct RangeQuery<'a> {
    pub(crate) start: &'a [u8],
    pub(crate) end: &'a [u8],
    pub(crate) cursor: u64,
    pub(crate) limit: u16,
}

/// Parse a [`KV_OP_SCAN_VERSIONS`] body into
/// `(start, end, from_rev, to_rev, cursor, limit)`. Same refuse-rather-
/// than-default rule as `parse_range_scan_body`, and for a sharper
/// reason: a defaulted `from` of 0 would ask for the whole retained
/// history instead of the window the caller meant.
fn parse_scan_versions_body(body: &[u8]) -> Option<VersionWindow<'_>> {
    let mut off = 0usize;
    let start = read_key(body, &mut off)?;
    let end = read_key(body, &mut off)?;
    let from = read_u64(body, &mut off)?;
    let to = read_u64(body, &mut off)?;
    let cursor = read_u64(body, &mut off)?;
    let limit = read_u16(body, &mut off)?;
    let flags = read_u8(body, &mut off).unwrap_or(0);
    Some(VersionWindow {
        start,
        end,
        from,
        to,
        cursor,
        limit,
        meta: flags & VERSIONS_FLAG_META != 0,
        manifests: flags & VERSIONS_FLAG_MANIFESTS != 0,
        flags,
    })
}

/// Whether a [`KV_OP_SCAN_VERSIONS`] answered as of `revision` was asked for
/// a window ending there, rather than for everything up to now.
pub fn versions_window_bounded(body: &[u8], revision: u64) -> bool {
    parse_scan_versions_body(body).is_some_and(|w| w.to != 0 && w.to == revision)
}

/// A decoded [`KV_OP_SCAN_VERSIONS`] request: the key span, the
/// revision window, and where to resume.
struct VersionWindow<'a> {
    start: &'a [u8],
    end: &'a [u8],
    /// Exclusive lower bound.
    from: u64,
    /// Inclusive upper bound; `0`, or past the present, means "up to now".
    to: u64,
    cursor: u64,
    limit: u16,
    /// PUT entries carry their metadata ([`VERSIONS_FLAG_META`]).
    meta: bool,
    /// Every entry ends with its record's flags
    /// ([`VERSIONS_FLAG_MANIFESTS`]); without it a manifest is refused.
    manifests: bool,
    /// The request's flags byte: its entries' shape.
    flags: u8,
}

/// Resolve a window's upper bound: `0` (or a revision yet to come) means
/// "up to now", matching the
/// `revision = 0 means latest` convention every other historical op
/// uses. A watcher resuming without a known ceiling wants everything
/// that has happened since it left, and that is what 0 asks for.
fn normalize_to(to: u64, current: u64) -> u64 {
    if to == 0 || to > current {
        current
    } else {
        to
    }
}

/// A parsed [`KV_OP_RANGE_META`] body.
struct RangeMetaQ<'a> {
    start: &'a [u8],
    end: &'a [u8],
    at_rev: u64,
    limit: u32,
    flags: u8,
    target: u8,
    order: u8,
    min_mod: u64,
    max_mod: u64,
    min_create: u64,
    max_create: u64,
}

fn parse_range_meta_body(body: &[u8]) -> Option<RangeMetaQ<'_>> {
    let mut off = 0usize;
    let start = read_key(body, &mut off)?;
    let end = read_key(body, &mut off)?;
    let at_rev = read_u64(body, &mut off)?;
    let limit = u32::from_le_bytes(body.get(off..off + 4)?.try_into().ok()?);
    off += 4;
    let flags = read_u8(body, &mut off)?;
    let target = read_u8(body, &mut off)?;
    let order = read_u8(body, &mut off)?;
    Some(RangeMetaQ {
        start,
        end,
        at_rev,
        limit,
        flags,
        target,
        order,
        min_mod: read_u64(body, &mut off)?,
        max_mod: read_u64(body, &mut off)?,
        min_create: read_u64(body, &mut off)?,
        max_create: read_u64(body, &mut off)?,
    })
}

/// The order a [`KV_OP_RANGE_META`] sorts by: `target` first (0 key,
/// 1 version, 2 create, 3 mod, 4 value), then the key.
fn range_meta_cmp(
    target: u8,
    a: (&[u8], &[u8], &RecMeta),
    b: (&[u8], &[u8], &RecMeta),
) -> core::cmp::Ordering {
    let primary = match target {
        1 => a.2.version.cmp(&b.2.version),
        2 => a.2.create_revision.cmp(&b.2.create_revision),
        3 => a.2.mod_revision.cmp(&b.2.mod_revision),
        4 => a.1.cmp(b.1),
        _ => core::cmp::Ordering::Equal,
    };
    primary.then(a.0.cmp(b.0))
}

/// One [`KV_RESULT_KVS`] entry at `out[*at..]`; false when it does not fit.
fn range_meta_put(
    out: &mut [u8],
    at: &mut usize,
    key: &[u8],
    val: &[u8],
    meta: &RecMeta,
    keys_only: bool,
) -> bool {
    range_meta_put_as(out, at, key, val, meta, keys_only, false)
}

/// [`range_meta_put`], with the record's flags after the entry when the
/// reader asked for them (it reads manifests).
fn range_meta_put_as(
    out: &mut [u8],
    at: &mut usize,
    key: &[u8],
    val: &[u8],
    meta: &RecMeta,
    keys_only: bool,
    with_flags: bool,
) -> bool {
    let val = if keys_only { &[][..] } else { val };
    let need = 2 + key.len() + 4 + val.len() + 32 + usize::from(with_flags);
    if *at + need > out.len() {
        return false;
    }
    let mut p = *at;
    out[p..p + 2].copy_from_slice(&(key.len() as u16).to_le_bytes());
    p += 2;
    out[p..p + key.len()].copy_from_slice(key);
    p += key.len();
    out[p..p + 4].copy_from_slice(&(val.len() as u32).to_le_bytes());
    p += 4;
    out[p..p + val.len()].copy_from_slice(val);
    p += val.len();
    for v in [
        meta.create_revision,
        meta.mod_revision,
        meta.version,
        meta.lease_id,
    ] {
        out[p..p + 8].copy_from_slice(&v.to_le_bytes());
        p += 8;
    }
    if with_flags {
        out[p] = meta.flags;
        p += 1;
    }
    *at = p;
    true
}

/// [`KV_OP_RANGE_META`]: count every match, then emit them in the asked
/// order — one streaming pass when that is how a store walks (ascending
/// keys), else by repeated selection (each pass
/// finds the next entry after the last one emitted; cheap over the
/// memory provider's table, and bounded on any provider by the answer's
/// buffer).
fn apply_range_meta<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    let Some(q) = parse_range_meta_body(body) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    if out.len() < 11 {
        return (KV_RESULT_INTERNAL, 0);
    }
    if q.at_rev != 0 && q.at_rev > store.revision() {
        return (KV_RESULT_FUTURE_REV, 0);
    }
    // etcd's spans: no end = the one key; `\0` = every key from start.
    let mut succ = [0u8; MAX_KEY_LEN + 1];
    let (start, end): (&[u8], &[u8]) = if q.end.is_empty() {
        let n = q.start.len();
        if n >= succ.len() {
            return (KV_RESULT_INTERNAL, 0);
        }
        succ[..n].copy_from_slice(q.start);
        succ[n] = 0;
        (q.start, &succ[..n + 1])
    } else if q.end == [0] {
        (q.start, &[])
    } else {
        (q.start, q.end)
    };
    let passes = |m: &RecMeta| {
        (q.min_mod == 0 || m.mod_revision >= q.min_mod)
            && (q.max_mod == 0 || m.mod_revision <= q.max_mod)
            && (q.min_create == 0 || m.create_revision >= q.min_create)
            && (q.max_create == 0 || m.create_revision <= q.max_create)
    };
    let mut total = 0u64;
    let r = store.walk_live_meta(start, end, q.at_rev, now_ms, |_, _, m| {
        if passes(m) {
            total += 1;
        }
        true
    });
    if r != KV_RESULT_OK {
        return (r, 0);
    }
    let keys_only = q.flags & 1 != 0;
    let count_only = q.flags & 2 != 0;
    // A reader that reads manifests gets each entry's flags; one that
    // does not is refused a manifest's bytes (keys and counts are fine).
    let manifests = q.flags & RANGE_META_FLAG_MANIFESTS != 0;
    let mut refused = false;
    let limit = if q.limit == 0 {
        u64::MAX
    } else {
        u64::from(q.limit)
    };
    let mut at = 11usize;
    let mut emitted = 0u64;
    let desc = q.order == 2;
    if !count_only && q.target == 0 && !desc {
        let r = store.walk_live_meta(start, end, q.at_rev, now_ms, |k, v, m| {
            if !passes(m) {
                return true;
            }
            if m.flags & RECORD_MANIFEST != 0 && !manifests && !keys_only {
                refused = true;
                return false;
            }
            if emitted >= limit || !range_meta_put_as(out, &mut at, k, v, m, keys_only, manifests) {
                return false;
            }
            emitted += 1;
            true
        });
        if r != KV_RESULT_OK {
            return (r, 0);
        }
    } else if !count_only {
        let mut last_key = [0u8; MAX_KEY_LEN];
        let mut last_val = [0u8; MAX_VALUE_LEN];
        let mut last: Option<(usize, usize, RecMeta)> = None;
        let mut best_key = [0u8; MAX_KEY_LEN];
        let mut best_val = [0u8; MAX_VALUE_LEN];
        while emitted < limit {
            let mut best: Option<(usize, usize, RecMeta)> = None;
            let r = store.walk_live_meta(start, end, q.at_rev, now_ms, |k, v, m| {
                if !passes(m) || k.len() > MAX_KEY_LEN || v.len() > MAX_VALUE_LEN {
                    return true;
                }
                // Refused as above; and a large value's bytes are not its
                // value, so it cannot be sorted by them.
                if m.flags & RECORD_MANIFEST != 0 && ((!manifests && !keys_only) || q.target == 4) {
                    refused = true;
                    return false;
                }
                let e = (k, v, m);
                let fwd = |o: core::cmp::Ordering| if desc { o.reverse() } else { o };
                if let Some((kl, vl, lm)) = last {
                    let after = fwd(range_meta_cmp(
                        q.target,
                        e,
                        (&last_key[..kl], &last_val[..vl], &lm),
                    ));
                    if after != core::cmp::Ordering::Greater {
                        return true;
                    }
                }
                let better = match best {
                    None => true,
                    Some((kl, vl, bm)) => {
                        fwd(range_meta_cmp(
                            q.target,
                            e,
                            (&best_key[..kl], &best_val[..vl], &bm),
                        )) == core::cmp::Ordering::Less
                    }
                };
                if better {
                    best_key[..k.len()].copy_from_slice(k);
                    best_val[..v.len()].copy_from_slice(v);
                    best = Some((k.len(), v.len(), *m));
                }
                true
            });
            if r != KV_RESULT_OK {
                return (r, 0);
            }
            let Some((kl, vl, bm)) = best else {
                break;
            };
            if refused {
                break;
            }
            if !range_meta_put_as(
                out,
                &mut at,
                &best_key[..kl],
                &best_val[..vl],
                &bm,
                keys_only,
                manifests,
            ) {
                break;
            }
            emitted += 1;
            last_key[..kl].copy_from_slice(&best_key[..kl]);
            last_val[..vl].copy_from_slice(&best_val[..vl]);
            last = Some((kl, vl, bm));
        }
    }
    if refused {
        return (KV_RESULT_MANIFEST, 0);
    }
    // Cut by the limit, or by the answer's space before the limit.
    let more = if count_only || emitted >= total {
        0
    } else if emitted < total.min(limit) {
        KVS_MORE_PARTIAL
    } else {
        KVS_MORE_LIMIT
    };
    out[0..8].copy_from_slice(&total.to_le_bytes());
    out[8] = more;
    out[9..11].copy_from_slice(&(emitted as u16).to_le_bytes());
    (KV_RESULT_KVS, at)
}

fn apply_get<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    let mut off = 0;
    let Some(key) = read_key(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    // A key under an undecided cross-range intent has no answer yet. Name
    // the deciding authority and refuse retryably rather than serve the
    // pre-intent value (a stale read) or absent (an invented delete). See
    // `KV_RESULT_TXN_PENDING`.
    let mut scratch = [0u8; MAX_VALUE_LEN];
    match shadow_on(store, key, now_ms, &mut scratch) {
        Ok(None | Some(Shadow::Aborted(_))) => {}
        Ok(Some(Shadow::Undecided(by))) => return pending_here(store, out, &by, key),
        Ok(Some(Shadow::Committed { by, staged, .. })) => {
            return match staged_value(&scratch[staged]) {
                Some(Some(v)) if v.len() <= out.len() => {
                    out[..v.len()].copy_from_slice(v);
                    (KV_RESULT_OK, v.len())
                }
                Some(Some(_)) => (KV_RESULT_INTERNAL, 0),
                Some(None) => (KV_RESULT_NOT_FOUND, 0),
                None => pending_here(store, out, &by, key),
            };
        }
        Err(()) => return (KV_RESULT_INTERNAL, 0),
    }
    match store.get_live(key, now_ms, &mut scratch) {
        GetOutcome::Absent => (KV_RESULT_NOT_FOUND, 0),
        GetOutcome::Found { value_len: n, meta } => {
            if n > out.len() {
                return (KV_RESULT_INTERNAL, 0);
            }
            out[..n].copy_from_slice(&scratch[..n]);
            // A manifest is answered as one: the reader fetches its
            // chunks, and a reader that does not is not misled.
            let code = if meta.flags & RECORD_MANIFEST != 0 {
                KV_RESULT_MANIFEST
            } else {
                KV_RESULT_OK
            };
            (code, n)
        }
        GetOutcome::TooBig | GetOutcome::Fault => (KV_RESULT_INTERNAL, 0),
    }
}

/// `KV_OP_GET_AT` — body `[revision:u64 LE][key_len:u16 LE][key…]`.
fn apply_get_at<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    let mut off = 0;
    let Some(revision) = read_u64(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    apply_get_revision(store, &body[off..], out, now_ms, revision)
}

/// The historical point read itself, shared by `KV_OP_GET_AT` (which
/// parses the revision out of its body) and by a `Consistency::
/// Snapshot` `KV_OP_GET` (which takes it from the request context).
/// `body` is the `[key_len:u16 LE][key…]` shape in both cases.
fn apply_get_revision<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
    revision: u64,
) -> (u8, usize) {
    let mut off = 0;
    let Some(key) = read_key(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    let mut scratch = [0u8; MAX_VALUE_LEN];
    match store.get_as_of(key, revision, now_ms, &mut scratch) {
        HistOutcome::Absent => (KV_RESULT_NOT_FOUND, 0),
        HistOutcome::Found { value_len: n, meta } => {
            if n > out.len() {
                return (KV_RESULT_INTERNAL, 0);
            }
            out[..n].copy_from_slice(&scratch[..n]);
            let code = if meta.flags & RECORD_MANIFEST != 0 {
                KV_RESULT_MANIFEST
            } else {
                KV_RESULT_OK
            };
            (code, n)
        }
        // The whole point of the slice: an honest refusal, never a
        // wrong value and never a bare NOT_FOUND (which a client would
        // read as "the key did not exist then").
        HistOutcome::Compacted => (KV_RESULT_COMPACTED, 0),
        HistOutcome::TooBig | HistOutcome::Fault => (KV_RESULT_INTERNAL, 0),
    }
}

/// `KV_OP_SCAN_AT` — body `[revision:u64 LE][cursor:u64 LE][limit:u16 LE]`.
fn apply_scan_at<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    let mut off = 0;
    let Some(revision) = read_u64(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    let cursor = read_u64(body, &mut off).unwrap_or(0);
    let limit = read_u16(body, &mut off).unwrap_or(64);
    store.scan_as_of(revision, cursor, limit, out, now_ms)
}

/// KV_OP_PUT, and (`manifest`) KV_OP_PUT_MANIFEST: the same write, of a
/// value that is a large value's manifest — checked, its root chunk
/// required, and the record flagged.
fn apply_put<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
    manifest: bool,
) -> (u8, usize) {
    let mut off = 0;
    let Some(key) = read_key(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    let Some(value) = read_value(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    let Some(flags) = read_u8(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    let ttl_ms = read_u64(body, &mut off).unwrap_or(0);
    let lease = if flags & PUT_FLAG_LEASE != 0 {
        let Some(l) = read_u64(body, &mut off) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        Some(l)
    } else {
        None
    };
    let reads_manifests = read_u8(body, &mut off).unwrap_or(0) & PUT_FLAG2_MANIFESTS != 0;
    let prev_meta = flags & PUT_FLAG_PREV_META != 0;
    let ignore_value = flags & PUT_FLAG_IGNORE_VALUE != 0;
    let ignore_lease = flags & PUT_FLAG_IGNORE_LEASE != 0;

    let nx = (flags & PUT_FLAG_NX) != 0;
    let xx = (flags & PUT_FLAG_XX) != 0;
    let get = (flags & PUT_FLAG_GET) != 0;
    let keepttl = (flags & PUT_FLAG_KEEPTTL) != 0;

    // The live lookup treats an expired record as absent before NX/XX
    // evaluation, so callers never overwrite a TTL'd entry through XX.
    let mut prev = [0u8; MAX_VALUE_LEN];
    let existing = match store.get_live(key, now_ms, &mut prev) {
        GetOutcome::Absent => None,
        GetOutcome::Found { value_len, meta } => Some((value_len, meta)),
        GetOutcome::TooBig | GetOutcome::Fault => return (KV_RESULT_INTERNAL, 0),
    };
    let exists = existing.is_some();
    let was_manifest = existing.is_some_and(|(_, m)| m.flags & RECORD_MANIFEST != 0);
    // A manifest's bytes are never handed back as a value, unless the
    // reader reads manifests.
    if was_manifest && (get || prev_meta) && !reads_manifests {
        return (KV_RESULT_MANIFEST, 0);
    }
    if manifest {
        let Some(m) = kv_chunks::Manifest::parse(value) else {
            return (KV_RESULT_BAD_CHUNK, 0);
        };
        if ignore_value {
            return (KV_RESULT_BAD_CHUNK, 0);
        }
        match chunk_stored(store, &m.root, now_ms) {
            Some(true) => {}
            Some(false) => return (KV_RESULT_MISSING_CHUNK, 0),
            None => return (KV_RESULT_INTERNAL, 0),
        }
    }

    // The value found (Redis's GET option): `[present:u8][value]`, so an
    // empty value is not read as none. A manifest goes back bare.
    let mut prev_value_len = 0usize;
    if get && !prev_meta {
        let mark = usize::from(!was_manifest);
        let value = existing.map_or(&[][..], |(n, _)| &prev[..n]);
        prev_value_len = mark + value.len();
        let Some(o) = out.get_mut(..prev_value_len) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        o[..mark].fill(u8::from(exists));
        o[mark..].copy_from_slice(value);
    }

    if nx && exists {
        // Not written; GET still answers the value that stands.
        let result = if prev_value_len > 0 && was_manifest {
            KV_RESULT_MANIFEST
        } else {
            KV_RESULT_CAS_FAILED
        };
        return (result, prev_value_len);
    }
    if xx && !exists {
        return (KV_RESULT_CAS_FAILED, 0);
    }
    // etcd's ignore_value / ignore_lease need something to keep.
    if (ignore_value || ignore_lease) && !exists {
        return (KV_RESULT_NOT_FOUND, 0);
    }
    // The previous KeyValue (etcd's prev_kv): `[present:u8]` + an entry.
    let mut prev_meta_len = 0usize;
    if prev_meta {
        if out.is_empty() {
            return (KV_RESULT_INTERNAL, 0);
        }
        out[0] = u8::from(exists);
        prev_meta_len = 1;
        if let Some((n, m)) = existing {
            let mut at = 1usize;
            if !range_meta_put_as(out, &mut at, key, &prev[..n], &m, false, reads_manifests) {
                return (KV_RESULT_INTERNAL, 0);
            }
            prev_meta_len = at;
        }
    }
    // ignore_value: the stored value is written again (a new version).
    let mut kept = [0u8; MAX_VALUE_LEN];
    let value: &[u8] = match existing {
        Some((n, _)) if ignore_value => {
            kept[..n].copy_from_slice(&prev[..n]);
            &kept[..n]
        }
        _ => value,
    };

    let old = existing.map(|(_, m)| m);
    // Expiry policy:
    //   KEEPTTL + existing key  → retain prior deadline
    //   ttl_ms > 0              → absolute deadline = now_ms + ttl_ms
    //   ttl_ms == 0 (and no KEEPTTL) → clear (sticky-set with no TTL)
    let expiry_ms = match old {
        Some(m) if keepttl => m.expiry_ms,
        _ if ttl_ms > 0 => now_ms.saturating_add(ttl_ms),
        _ => 0,
    };
    // The lease the key carries now: the put's, or the one it had.
    let kept_lease = old.map_or(0, |m| m.lease_id);
    let lease_id = match lease {
        Some(l) if !ignore_lease => l,
        _ => kept_lease,
    };
    // A manifest when this write put one, or kept one's value.
    let flags = if manifest || (ignore_value && was_manifest) {
        RECORD_MANIFEST
    } else {
        0
    };
    let attrs = Attrs {
        expiry_ms,
        lease_id,
        flags,
    };
    if !store.write(key, value, old.as_ref(), attrs) {
        return (KV_RESULT_INTERNAL, 0);
    }
    // References: the new manifest holds its root; the one it replaced
    // (unless the value was kept) releases its own.
    if manifest {
        let Some(m) = kv_chunks::Manifest::parse(value) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        if !incref_chunk(store, &m.root, now_ms) {
            return (KV_RESULT_INTERNAL, 0);
        }
    }
    if let Some((n, m)) = existing.filter(|_| !ignore_value) {
        if let Some(root) = manifest_root(&prev[..n], &m) {
            if !release_root(store, &root, now_ms) {
                return (KV_RESULT_INTERNAL, 0);
            }
        }
    }
    if let Some(j) = store.journal() {
        let (create, version) = existing.map_or((0, 1), |(_, m)| {
            (m.create_revision, m.version.saturating_add(1))
        });
        let prev_kv = existing.map(|(n, m)| (&prev[..n], m));
        // A manifest's event says so: its value is the manifest, which a
        // watcher resolves (or refuses), never renders as the value.
        j.push(
            if manifest {
                KV_OP_PUT_MANIFEST
            } else {
                KV_OP_PUT
            },
            key,
            value,
            create,
            version,
            lease_id,
            prev_kv.as_ref().map(|(v, m)| (*v, m)),
        );
    }
    if prev_meta {
        return (KV_RESULT_OK, prev_meta_len);
    }

    if get && was_manifest {
        // The previous value was a manifest, which this reader reads.
        return (KV_RESULT_MANIFEST, prev_value_len);
    }
    (KV_RESULT_OK, prev_value_len)
}

// ── Large values: chunks ──────────────────────────────────────────────

/// Run `f` with the store bound to the command's tenant and database in
/// the chunk keyspace `ks`, then restore the command's identity.
fn in_chunk_space<M: Materializer, R>(store: &mut M, ks: u32, f: impl FnOnce(&mut M) -> R) -> R {
    let (t, d, k) = store.key_identity();
    store.set_key_identity(t, d, ks);
    let r = f(store);
    store.set_key_identity(t, d, k);
    r
}

/// Is the chunk `hash` stored? `None` on a provider fault.
fn chunk_stored<M: Materializer>(
    store: &mut M,
    hash: &kv_chunks::Hash,
    now_ms: u64,
) -> Option<bool> {
    in_chunk_space(store, kv_chunks::KS_CHUNK_DATA, |s| {
        let mut b = [0u8; kv_chunks::CHUNK_MAX];
        match s.get_live(kv_chunks::hash_key(hash), now_ms, &mut b) {
            GetOutcome::Found { .. } => Some(true),
            GetOutcome::Absent => Some(false),
            GetOutcome::TooBig | GetOutcome::Fault => None,
        }
    })
}

/// The root a manifest record names, when it is one.
fn manifest_root(value: &[u8], meta: &RecMeta) -> Option<kv_chunks::Hash> {
    if meta.flags & RECORD_MANIFEST == 0 {
        return None;
    }
    kv_chunks::Manifest::parse(value).map(|m| m.root)
}

/// The revision bookkeeping is stamped with: the op's own.
fn chunk_rev<M: Materializer>(store: &M) -> u64 {
    store.op_revision()
}

/// The most memtable entries a write op can add, from its body alone —
/// what a disk store must have free before the op is admitted, so the op
/// never meets a full memtable part-way (its earlier writes applied, the
/// rest refused). `None`: not bounded by its body (a sweep, a range
/// delete, a lease revoke); such an op is admitted only while no flush
/// holds the memtable, when making room is a synchronous flush.
///
/// Each count is every version write the op's apply path makes (an
/// overwrite of a version the op already wrote adds nothing):
/// - `PUT` / `PUT_MANIFEST`: the value, its root's reference and queue
///   entry, and the released root of the value it replaced.
/// - `DELETE`: per key, its tombstone and a released root.
/// - `PUT_CHUNK`: the chunk, its reference count and its queue entry;
///   a node also takes a reference on each child — the count and the
///   queue entry it leaves ([`kv_chunks::FANOUT`] children at most).
/// - `TXN`: the larger of its two branches.
pub fn write_bound(op: u8, body: &[u8]) -> Option<usize> {
    const PUT_BOUND: usize = 8;
    match op {
        KV_OP_PUT | KV_OP_PUT_MANIFEST => Some(PUT_BOUND),
        KV_OP_DELETE => {
            let n = body.get(..2).map(|b| u16::from_le_bytes([b[0], b[1]]))?;
            Some(2 + 4 * usize::from(n))
        }
        KV_OP_PUT_CHUNK => {
            let len = body
                .get(32..34)
                .map(|b| usize::from(u16::from_le_bytes([b[0], b[1]])))?;
            let node = body.get(34) == Some(&kv_chunks::KIND_NODE);
            let children = if node {
                len.saturating_sub(1) / kv_chunks::HASH_LEN
            } else {
                0
            };
            Some(3 + 2 * children)
        }
        KV_OP_TXN => txn_write_bound(body),
        // Every record, and the fence record.
        KV_OP_RESTORE => {
            let n = body.get(16..18).map(|b| u16::from_le_bytes([b[0], b[1]]))?;
            Some(1 + usize::from(n))
        }
        // The hold, and the lapsed ones it sweeps.
        KV_OP_RETAIN => Some(1 + RETAIN_SWEEP),
        types::KV_OP_SPAN_GATE | types::KV_OP_SPAN_WRITE | types::KV_OP_PART => {
            span_move::write_bound(op, body)
        }
        _ => None,
    }
}

/// [`write_bound`] of a `KV_OP_TXN` body (layout: `apply_txn`).
fn txn_write_bound(body: &[u8]) -> Option<usize> {
    let mut off = 0usize;
    let cmps = read_u16(body, &mut off)?;
    for _ in 0..cmps {
        read_u8(body, &mut off)?;
        read_key(body, &mut off)?;
        read_u64(body, &mut off)?;
    }
    let mut branch = || -> Option<usize> {
        let n = read_u16(body, &mut off)?;
        let mut sum = 0usize;
        for _ in 0..n {
            let op = read_u8(body, &mut off)?;
            let len = usize::from(read_u16(body, &mut off)?);
            let inner = body.get(off..off.checked_add(len)?)?;
            off += len;
            sum = sum.checked_add(write_bound(op, inner)?)?;
        }
        Some(sum)
    };
    let then = branch()?;
    let other = branch()?;
    Some(then.max(other))
}

/// Run `f` as one op in one revision: inside the batch already open, or
/// in its own.
fn batched<M: Materializer, R>(store: &mut M, f: impl FnOnce(&mut M) -> R) -> R {
    if store.batch_open() {
        return f(store);
    }
    store.begin_batch();
    let r = f(store);
    store.end_batch();
    r
}

/// A chunk's `(references, since)`; `Ok(None)` when it has no record,
/// `Err` on a provider fault.
fn chunk_refs<M: Materializer>(
    store: &mut M,
    hash: &kv_chunks::Hash,
    now_ms: u64,
) -> Result<Option<(u64, u64)>, ()> {
    in_chunk_space(store, kv_chunks::KS_CHUNK_REF, |s| {
        let mut b = [0u8; kv_chunks::REF_LEN];
        match s.get_live(kv_chunks::hash_key(hash), now_ms, &mut b) {
            GetOutcome::Found { value_len, .. } => {
                kv_chunks::decode_ref(&b[..value_len]).map(Some).ok_or(())
            }
            GetOutcome::Absent => Ok(None),
            _ => Err(()),
        }
    })
}

fn set_chunk_refs<M: Materializer>(
    store: &mut M,
    hash: &kv_chunks::Hash,
    refs: u64,
    since: u64,
) -> bool {
    let r = kv_chunks::encode_ref(refs, since);
    in_chunk_space(store, kv_chunks::KS_CHUNK_REF, |s| {
        s.put_meta(kv_chunks::hash_key(hash), &r)
    })
}

/// Queue the current identity's `hash` at `rev` in a chunk queue
/// (`KS_CHUNK_RETIRE` or `KS_CHUNK_ZERO`, both store-wide), or take it
/// out. An unreferenced chunk is queued with the committed clock, which
/// its grace runs from.
fn chunk_queue<M: Materializer>(
    store: &mut M,
    ks: u32,
    rev: u64,
    hash: &kv_chunks::Hash,
    on: bool,
    now_ms: u64,
) -> bool {
    let (t, d, k) = store.key_identity();
    let key = kv_chunks::queued_key_of(rev, t, d, hash);
    let stamp = now_ms.to_le_bytes();
    let value: &[u8] = if ks == kv_chunks::KS_CHUNK_ZERO {
        &stamp
    } else {
        &[]
    };
    store.set_key_identity(kv_chunks::QUEUE_TENANT, kv_chunks::QUEUE_DATABASE, ks);
    let ok = if on {
        store.put_meta(&key, value)
    } else {
        store.remove_meta(&key)
    };
    store.set_key_identity(t, d, k);
    ok
}

/// Run `f` as the identity `(tenant, database)` a queue entry names.
fn as_identity<M: Materializer, R>(
    store: &mut M,
    tenant: u32,
    database: u32,
    f: impl FnOnce(&mut M) -> R,
) -> R {
    let (t, d, k) = store.key_identity();
    store.set_key_identity(tenant, database, k);
    let r = f(store);
    store.set_key_identity(t, d, k);
    r
}

/// One more reference to a stored chunk (a record's root, a node's
/// child): out of the unreferenced queue when it was there.
fn incref_chunk<M: Materializer>(store: &mut M, hash: &kv_chunks::Hash, now_ms: u64) -> bool {
    let rev = chunk_rev(store);
    match chunk_refs(store, hash, now_ms) {
        Ok(Some((0, since))) => {
            chunk_queue(store, kv_chunks::KS_CHUNK_ZERO, since, hash, false, now_ms)
                && set_chunk_refs(store, hash, 1, rev)
        }
        Ok(Some((refs, _))) => set_chunk_refs(store, hash, refs + 1, rev),
        _ => false,
    }
}

/// One reference fewer: a chunk left with none waits in the unreferenced
/// queue for the floor to pass this revision.
fn decref_chunk<M: Materializer>(store: &mut M, hash: &kv_chunks::Hash, now_ms: u64) -> bool {
    let rev = chunk_rev(store);
    match chunk_refs(store, hash, now_ms) {
        Ok(Some((refs, _))) if refs > 0 => {
            set_chunk_refs(store, hash, refs - 1, rev)
                && (refs > 1
                    || chunk_queue(store, kv_chunks::KS_CHUNK_ZERO, rev, hash, true, now_ms))
        }
        _ => false,
    }
}

/// A manifest a write superseded or deleted: its root's reference goes
/// once the committed floor passes the superseding revision (history may
/// read the old manifest until then) — queued at the superseding write's
/// own revision (the op's).
fn release_root<M: Materializer>(store: &mut M, root: &kv_chunks::Hash, now_ms: u64) -> bool {
    let rev = store.op_revision();
    chunk_queue(store, kv_chunks::KS_CHUNK_RETIRE, rev, root, true, now_ms)
}

/// KV_OP_PUT_CHUNK: `[hash:32][len:u16][chunk]`.
fn apply_put_chunk<M: Materializer>(
    store: &mut M,
    body: &[u8],
    _out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    let (Some(hash), Some(len)) = (
        body.get(..kv_chunks::HASH_LEN)
            .and_then(|h| <kv_chunks::Hash>::try_from(h).ok()),
        body.get(32..34)
            .map(|b| u16::from_le_bytes([b[0], b[1]]) as usize),
    ) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    let Some(chunk) = body.get(34..34 + len).filter(|_| body.len() == 34 + len) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    let Some((kind, payload)) = kv_chunks::parse_chunk(chunk) else {
        return (KV_RESULT_BAD_CHUNK, 0);
    };
    if kv_chunks::sha256(chunk) != hash {
        return (KV_RESULT_BAD_CHUNK, 0);
    }
    let rev = chunk_rev(store);
    match chunk_refs(store, &hash, now_ms) {
        // Content-addressed: the same bytes, already here. One nothing
        // references yet starts its wait afresh, so a producer about to
        // name it is not raced by the sweep.
        Ok(Some((0, since))) => {
            let ok = chunk_queue(store, kv_chunks::KS_CHUNK_ZERO, since, &hash, false, now_ms)
                && set_chunk_refs(store, &hash, 0, rev)
                && chunk_queue(store, kv_chunks::KS_CHUNK_ZERO, rev, &hash, true, now_ms);
            return if ok {
                (KV_RESULT_OK, 0)
            } else {
                (KV_RESULT_INTERNAL, 0)
            };
        }
        Ok(Some(_)) => return (KV_RESULT_OK, 0),
        Ok(None) => {}
        Err(()) => return (KV_RESULT_INTERNAL, 0),
    }
    // A node is accepted only over its whole subtree: every child it
    // names is stored, so a stored root is a whole value.
    if kind == kv_chunks::KIND_NODE {
        for child in kv_chunks::children(payload) {
            match chunk_stored(store, &child, now_ms) {
                Some(true) => {}
                Some(false) => return (KV_RESULT_MISSING_CHUNK, 0),
                None => return (KV_RESULT_INTERNAL, 0),
            }
        }
    }
    // A new chunk takes its records whole or not at all, and leaves the
    // sweep its room ([`SWEEP_ROOM`]).
    if store.free_slots() < CHUNK_RECORDS + SWEEP_ROOM {
        return (KV_RESULT_INTERNAL, 0);
    }
    let stored = in_chunk_space(store, kv_chunks::KS_CHUNK_DATA, |s| {
        s.put_meta(kv_chunks::hash_key(&hash), chunk)
    });
    let ok = stored
        && set_chunk_refs(store, &hash, 0, rev)
        && chunk_queue(store, kv_chunks::KS_CHUNK_ZERO, rev, &hash, true, now_ms)
        && (kind != kv_chunks::KIND_NODE
            || kv_chunks::children(payload).all(|c| incref_chunk(store, &c, now_ms)));
    if !ok {
        return (KV_RESULT_INTERNAL, 0);
    }
    (KV_RESULT_OK, 0)
}

/// Most queue entries one sweep takes.
pub const SWEEP_BUDGET_MAX: usize = 64;

/// Records a sweep's pass may have written when it takes one more chunk: the
/// largest node's removal (its own records, and two for each child) still
/// fits the disk store's memtable.
const SWEEP_WRITES: usize =
    disk_store::MEMTABLE_MAX_ENTRIES - CHUNK_RECORDS - 2 * kv_chunks::FANOUT;

/// A due-list of queue entries.
type Due = [kv_chunks::Queued; SWEEP_BUDGET_MAX];

const NO_ENTRY: kv_chunks::Queued = kv_chunks::Queued {
    rev: 0,
    tenant: 0,
    database: 0,
    hash: [0; kv_chunks::HASH_LEN],
};

/// Which entries of a chunk queue a walk takes.
#[derive(Clone, Copy)]
struct DueAt {
    /// Queued at or below the floor…
    floor: u64,
    /// …by an earlier op than this one (an op never writes a key it
    /// wrote already)…
    before: u64,
    /// …and, for an unreferenced chunk, queued on the committed clock
    /// before this.
    queued_before_ms: u64,
}

/// The entries of the chunk queue `ks` due by `due` (every entry, with
/// `None`), at most `left`, into `got`: how many. `None` on a provider
/// fault. The walk stops at the first entry not due: the queue
/// sorts by revision, and the committed clock never runs backwards
/// along the log, so nothing after it is due either.
fn due_entries<M: Materializer>(
    store: &mut M,
    ks: u32,
    due: Option<DueAt>,
    left: usize,
    got: &mut Due,
) -> Option<usize> {
    let mut n = 0usize;
    let (t, d, k) = store.key_identity();
    store.set_key_identity(kv_chunks::QUEUE_TENANT, kv_chunks::QUEUE_DATABASE, ks);
    let r = store.walk_live_meta(&[], &[], 0, 0, |key, value, _| {
        if n >= left {
            return false;
        }
        let Some(q) = kv_chunks::queued_key(key) else {
            return true;
        };
        let taken = due.is_none_or(|d| {
            q.rev <= d.floor
                && q.rev < d.before
                && (ks != kv_chunks::KS_CHUNK_ZERO
                    || <[u8; kv_chunks::ZERO_VALUE_LEN]>::try_from(value)
                        .is_ok_and(|b| u64::from_le_bytes(b) < d.queued_before_ms))
        });
        if taken {
            if let Some(g) = got.get_mut(n) {
                *g = q;
            }
            n += 1;
        }
        taken && n < left
    });
    store.set_key_identity(t, d, k);
    (r == KV_RESULT_OK).then_some(n)
}

/// A sweep's body length.
pub const SWEEP_BODY_LEN: usize = 8 + 8 + 2;

/// The sweep's answer: entries are due at its floor now (another sweep
/// takes them).
pub const SWEEP_MORE: u8 = 0x01;
/// The sweep's answer: entries wait in the queues (for the floor, or for
/// their grace).
pub const SWEEP_WAITING: u8 = 0x02;

/// KV_OP_CHUNK_SWEEP: `[floor:u64][queued_before_ms:u64][budget:u16]`,
/// store-wide. Releases due at or below the floor drop their references;
/// chunks unreferenced since at or below it, and queued on the committed
/// clock before `queued_before_ms`, go (a node's children lose a
/// reference each and start their own wait). Answered `KV_RESULT_OK` with
/// `[flags:u8]`: [`SWEEP_MORE`], [`SWEEP_WAITING`].
///
/// Both bounds travel in the committed command, so every replica sweeps
/// alike; its proposer names only a floor that committed, and a clock
/// bound its graph's grace allows.
fn apply_chunk_sweep<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    let u64_at = |at: usize| {
        body.get(at..at + 8)
            .and_then(|b| <[u8; 8]>::try_from(b).ok())
            .map(u64::from_le_bytes)
    };
    let (Some(floor), Some(queued_before_ms), Some(budget)) = (
        u64_at(0),
        u64_at(8),
        body.get(16..18)
            .map(|b| u16::from_le_bytes([b[0], b[1]]) as usize),
    ) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    if body.len() != SWEEP_BODY_LEN {
        return (KV_RESULT_INTERNAL, 0);
    }
    let mut left = budget.min(SWEEP_BUDGET_MAX);
    let due = DueAt {
        floor,
        before: store.op_revision(),
        queued_before_ms,
    };
    let mut got: Due = [NO_ENTRY; SWEEP_BUDGET_MAX];
    // A pass stops where its writes might outgrow what one op may add to
    // the disk store's memtable: the next takes the rest.
    let mut writes = 0usize;
    let mut cut = false;
    // Releases: a superseded manifest's root loses its reference.
    let Some(n) = due_entries(store, kv_chunks::KS_CHUNK_RETIRE, Some(due), left, &mut got) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    for q in &got[..n] {
        let ok = as_identity(store, q.tenant, q.database, |s| {
            chunk_queue(s, kv_chunks::KS_CHUNK_RETIRE, q.rev, &q.hash, false, now_ms)
                && decref_chunk(s, &q.hash, now_ms)
        });
        if !ok {
            return (KV_RESULT_INTERNAL, 0);
        }
    }
    left -= n;
    writes += 3 * n;
    // Unreferenced chunks: gone, a node's children released. A node the
    // store has no room to take apart stays queued; the pass goes on to
    // the rest, whose removals make room.
    let Some(n) = due_entries(store, kv_chunks::KS_CHUNK_ZERO, Some(due), left, &mut got) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    let mut short_of_room = false;
    for q in &got[..n] {
        if writes > SWEEP_WRITES {
            cut = true;
            break;
        }
        match as_identity(store, q.tenant, q.database, |s| {
            remove_chunk(s, q.rev, &q.hash, now_ms)
        }) {
            Removal::Done(children) => writes += CHUNK_RECORDS + 2 * children,
            Removal::NoRoom => short_of_room = true,
            Removal::Fault => return (KV_RESULT_INTERNAL, 0),
        }
    }
    // What is left: due now (this pass's own queueing included — a later
    // revision may take it), or waiting. A pass short of room says only
    // that work waits: what it left needs room it could not make, so
    // proposing again at once would find the same.
    let mut probe: Due = [NO_ENTRY; SWEEP_BUDGET_MAX];
    let mut any = |store: &mut M, ks: u32, due: Option<DueAt>| {
        due_entries(store, ks, due, 1, &mut probe).map(|n| n > 0)
    };
    let later = Some(DueAt {
        before: u64::MAX,
        ..due
    });
    let (Some(r_due), Some(z_due), Some(r_any), Some(z_any)) = (
        any(store, kv_chunks::KS_CHUNK_RETIRE, later),
        any(store, kv_chunks::KS_CHUNK_ZERO, later),
        any(store, kv_chunks::KS_CHUNK_RETIRE, None),
        any(store, kv_chunks::KS_CHUNK_ZERO, None),
    ) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    let Some(o) = out.first_mut() else {
        return (KV_RESULT_INTERNAL, 0);
    };
    *o = if cut || ((r_due || z_due) && !short_of_room) {
        SWEEP_MORE
    } else {
        0
    } | if r_any || z_any { SWEEP_WAITING } else { 0 };
    (KV_RESULT_OK, 1)
}

/// What taking one unreferenced chunk apart came to.
enum Removal {
    /// Gone, and this many children with a reference fewer.
    Done(usize),
    /// Left as it was: the store has no room for the entries its
    /// children would queue.
    NoRoom,
    Fault,
}

/// Records the removal of one chunk frees: its data, its references and
/// its entry in the unreferenced queue.
const CHUNK_RECORDS: usize = 3;

/// Room a chunk upload leaves the store: enough for a sweep to take any
/// node apart — a node's removal queues an entry for each of up to
/// `FANOUT` children before its own records are reused — with the record
/// writes that name the uploads to spare. A provider with a fixed number
/// of records ([`Materializer::free_slots`]) would otherwise fill with
/// superseded trees the sweep has no room to take apart, and refuse every
/// upload for want of the room only the sweep makes.
pub const SWEEP_ROOM: usize = kv_chunks::FANOUT;

/// An unreferenced chunk, queued at `since`, goes: its record and
/// references, and a node's reference on each child. A node goes only
/// when the store has room for an entry per child: all of it, or none.
fn remove_chunk<M: Materializer>(
    store: &mut M,
    since: u64,
    h: &kv_chunks::Hash,
    now_ms: u64,
) -> Removal {
    let mut chunk = [0u8; kv_chunks::CHUNK_MAX];
    let len = in_chunk_space(store, kv_chunks::KS_CHUNK_DATA, |s| {
        match s.get_live(kv_chunks::hash_key(h), now_ms, &mut chunk) {
            GetOutcome::Found { value_len, .. } => Some(value_len),
            _ => None,
        }
    });
    let Some(len) = len else {
        return Removal::Fault;
    };
    let node = match kv_chunks::parse_chunk(&chunk[..len]) {
        Some((kv_chunks::KIND_NODE, payload)) => Some(payload),
        _ => None,
    };
    let children = node.map_or(0, |p| kv_chunks::children(p).count());
    if store.free_slots().saturating_add(CHUNK_RECORDS) < children {
        return Removal::NoRoom;
    }
    let ok = chunk_queue(store, kv_chunks::KS_CHUNK_ZERO, since, h, false, now_ms)
        && in_chunk_space(store, kv_chunks::KS_CHUNK_REF, |s| {
            s.remove_meta(kv_chunks::hash_key(h))
        })
        && in_chunk_space(store, kv_chunks::KS_CHUNK_DATA, |s| {
            s.remove_meta(kv_chunks::hash_key(h))
        })
        && node.is_none_or(|p| kv_chunks::children(p).all(|c| decref_chunk(store, &c, now_ms)));
    if ok {
        Removal::Done(children)
    } else {
        Removal::Fault
    }
}

/// KV_OP_GET_CHUNK: `[hash:32]`.
fn apply_get_chunk<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    let Some(hash) = body
        .get(..kv_chunks::HASH_LEN)
        .filter(|_| body.len() == kv_chunks::HASH_LEN)
        .and_then(|h| <kv_chunks::Hash>::try_from(h).ok())
    else {
        return (KV_RESULT_INTERNAL, 0);
    };
    in_chunk_space(store, kv_chunks::KS_CHUNK_DATA, |s| {
        let mut b = [0u8; kv_chunks::CHUNK_MAX];
        match s.get_live(kv_chunks::hash_key(&hash), now_ms, &mut b) {
            GetOutcome::Found { value_len: n, .. } if n <= out.len() => {
                out[..n].copy_from_slice(&b[..n]);
                (KV_RESULT_OK, n)
            }
            GetOutcome::Absent => (KV_RESULT_NOT_FOUND, 0),
            _ => (KV_RESULT_INTERNAL, 0),
        }
    })
}

fn apply_cas<M: Materializer>(
    store: &mut M,
    body: &[u8],
    _out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    let mut off = 0;
    let Some(key) = read_key(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    let Some(witness) = read_u64(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    let Some(value) = read_value(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };

    // The live lookup sees an expired record as absent, so the
    // witness check sees a fresh world.
    let mut scratch = [0u8; MAX_VALUE_LEN];
    match store.get_live(key, now_ms, &mut scratch) {
        GetOutcome::Found { meta, value_len } => {
            // Existing record: witness must equal the current mod_revision.
            if meta.mod_revision != witness {
                return (KV_RESULT_CAS_FAILED, 0);
            }
            let old_root = manifest_root(&scratch[..value_len], &meta);
            // No expiry of its own: the deadline stays, and the lease.
            if !store.write(key, value, Some(&meta), Attrs::kept(Some(&meta))) {
                return (KV_RESULT_INTERNAL, 0);
            }
            if let Some(root) = old_root {
                if !release_root(store, &root, now_ms) {
                    return (KV_RESULT_INTERNAL, 0);
                }
            }
            (KV_RESULT_OK, 0)
        }
        GetOutcome::Absent => {
            // No existing record: witness of 0 means create-if-absent.
            if witness != 0 {
                return (KV_RESULT_CAS_FAILED, 0);
            }
            if !store.write(key, value, None, Attrs::NONE) {
                return (KV_RESULT_INTERNAL, 0);
            }
            (KV_RESULT_OK, 0)
        }
        GetOutcome::TooBig | GetOutcome::Fault => (KV_RESULT_INTERNAL, 0),
    }
}

fn apply_txn<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    // Layout:
    //   [cmp_count:u16] then per cmp: [cmp_op:u8][key_len:u16][key][witness:u64]
    //   [then_count:u16] then per op: [op:u8][body_len:u16][body…]
    //   [else_count:u16] then per op: [op:u8][body_len:u16][body…]
    let mut off = 0;
    let Some(cmp_count) = read_u16(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    let mut succeeded = true;
    let mut c = 0u16;
    while c < cmp_count {
        let Some(cmp_op) = read_u8(body, &mut off) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        let Some(key) = read_key(body, &mut off) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        let Some(witness) = read_u64(body, &mut off) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        // Absent or expired keys have an effective mod_revision of 0.
        let mut scratch = [0u8; MAX_VALUE_LEN];
        let current_rev = match store.get_live(key, now_ms, &mut scratch) {
            GetOutcome::Found { meta, .. } => meta.mod_revision,
            GetOutcome::Absent => 0,
            GetOutcome::TooBig | GetOutcome::Fault => return (KV_RESULT_INTERNAL, 0),
        };
        let cmp_ok = match cmp_op {
            TXN_CMP_MOD_EQUAL => current_rev == witness,
            TXN_CMP_MOD_NOT_EQUAL => current_rev != witness,
            TXN_CMP_MOD_GREATER => current_rev > witness,
            TXN_CMP_MOD_LESS => current_rev < witness,
            _ => return (KV_RESULT_INTERNAL, 0),
        };
        if !cmp_ok {
            succeeded = false;
            // Don't early-exit: we still need to walk the body to find
            // the THEN and ELSE op lists.
        }
        c += 1;
    }
    // Skip past the THEN list when ELSE will run, and vice versa.
    let Some(then_count) = read_u16(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    let then_start = off;
    // Walk the THEN list to find its end.
    let mut t = 0u16;
    while t < then_count {
        if read_u8(body, &mut off).is_none() {
            return (KV_RESULT_INTERNAL, 0);
        }
        let Some(blen) = read_u16(body, &mut off) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        if off + blen as usize > body.len() {
            return (KV_RESULT_INTERNAL, 0);
        }
        off += blen as usize;
        t += 1;
    }
    let then_end = off;
    let Some(else_count) = read_u16(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    let else_start = off;

    let (branch_count, branch_start, branch_end) = if succeeded {
        (then_count, then_start, then_end)
    } else {
        // For ELSE we also need to bound the slice for safety; the
        // body should end after the last ELSE op, but compute via walk.
        let mut e = 0u16;
        let mut local_off = else_start;
        while e < else_count {
            if read_u8(body, &mut local_off).is_none() {
                return (KV_RESULT_INTERNAL, 0);
            }
            let Some(blen) = read_u16(body, &mut local_off) else {
                return (KV_RESULT_INTERNAL, 0);
            };
            if local_off + blen as usize > body.len() {
                return (KV_RESULT_INTERNAL, 0);
            }
            local_off += blen as usize;
            e += 1;
        }
        (else_count, else_start, local_off)
    };

    // Header: [succeeded:u8][op_count:u16 LE]
    if out.len() < 3 {
        return (KV_RESULT_INTERNAL, 0);
    }
    out[0] = if succeeded { 1 } else { 0 };
    out[1..3].copy_from_slice(&branch_count.to_le_bytes());
    let mut out_off = 3usize;

    // Execute the chosen branch's ops, accumulating per-op results.
    let mut op_buf_off = branch_start;
    let mut sub_out = [0u8; 8192];
    let mut k = 0u16;
    while k < branch_count {
        let Some(op_byte) = read_u8(body, &mut op_buf_off) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        let Some(blen) = read_u16(body, &mut op_buf_off) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        let bend = op_buf_off + blen as usize;
        if bend > branch_end {
            return (KV_RESULT_INTERNAL, 0);
        }
        let sub_body = &body[op_buf_off..bend];
        op_buf_off = bend;

        let (sub_result, sub_len) = apply_mat(store, op_byte, sub_body, &mut sub_out, now_ms);
        // What an op found (a key absent, a witness stale) is its answer. One
        // that could not be applied refuses the transaction whole: an INSERT
        // that stored its row but not its index entry would leave an index
        // that lies. So does a refused transaction within this one, whose
        // earlier ops wrote.
        let whole = matches!(op_byte, KV_OP_TXN | KV_OP_ETCD_TXN | KV_OP_IDEMPOTENT);
        if refused(sub_result, sub_len) && (whole || !refused_for_state(sub_result)) {
            return (sub_result, 0);
        }

        if out_off + 1 + 2 + sub_len > out.len() {
            return (KV_RESULT_INTERNAL, 0);
        }
        out[out_off] = sub_result;
        out_off += 1;
        out[out_off..out_off + 2].copy_from_slice(&(sub_len as u16).to_le_bytes());
        out_off += 2;
        out[out_off..out_off + sub_len].copy_from_slice(&sub_out[..sub_len]);
        out_off += sub_len;

        k += 1;
    }

    (KV_RESULT_TXN, out_off)
}

/// etcd's span rules: no `end` = the one key (`[key, key‖0)`), `\0` =
/// unbounded above, else `[start, end)`. The successor is built in `succ`.
fn etcd_span<'a>(
    start: &'a [u8],
    end: &'a [u8],
    succ: &'a mut [u8; MAX_KEY_LEN + 1],
) -> Option<(&'a [u8], &'a [u8])> {
    if end.is_empty() {
        let n = start.len();
        if n >= succ.len() {
            return None;
        }
        succ[..n].copy_from_slice(start);
        succ[n] = 0;
        Some((start, &succ[..n + 1]))
    } else if end == [0] {
        Some((start, &[]))
    } else {
        Some((start, end))
    }
}

/// [`KV_OP_DELETE_META`]: gather the span's live keys (and, with prev_kv,
/// values) into the answer, in key order, then delete them all at one
/// revision, as etcd's DeleteRange.
fn apply_delete_meta<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    let mut off = 0usize;
    let (Some(start), Some(end), Some(flags)) = (
        read_key(body, &mut off),
        read_key(body, &mut off),
        read_u8(body, &mut off),
    ) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    let prev_kv = flags & 1 != 0;
    // As RANGE_META: previous values that are manifests only for a
    // reader that reads them.
    let manifests = flags & DELETE_META_FLAG_MANIFESTS != 0;
    let mut refused = false;
    let mut succ = [0u8; MAX_KEY_LEN + 1];
    let Some((start, end)) = etcd_span(start, end, &mut succ) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    if out.len() < 11 {
        return (KV_RESULT_INTERNAL, 0);
    }
    let mut at = 11usize;
    let mut n = 0u64;
    let mut full = false;
    let r = store.walk_live_meta(start, end, 0, now_ms, |k, v, m| {
        if prev_kv && !manifests && m.flags & RECORD_MANIFEST != 0 {
            refused = true;
            return false;
        }
        if range_meta_put_as(out, &mut at, k, v, m, !prev_kv, manifests) {
            n += 1;
            true
        } else {
            full = true;
            false
        }
    });
    if r != KV_RESULT_OK {
        return (r, 0);
    }
    if refused {
        // Nothing deleted: the gather comes first.
        return (KV_RESULT_MANIFEST, 0);
    }
    if full || n > u64::from(u16::MAX) {
        return (KV_RESULT_QUOTA, 0);
    }
    // Delete what was gathered: the keys are read back from the answer.
    let mut p = 11usize;
    let mut deleted = 0u64;
    for _ in 0..n {
        let klen = u16::from_le_bytes([out[p], out[p + 1]]) as usize;
        let mut key = [0u8; MAX_KEY_LEN];
        key[..klen].copy_from_slice(&out[p + 2..p + 2 + klen]);
        let vlen_at = p + 2 + klen;
        let vlen = u32::from_le_bytes([
            out[vlen_at],
            out[vlen_at + 1],
            out[vlen_at + 2],
            out[vlen_at + 3],
        ]) as usize;
        p = vlen_at + 4 + vlen + 32 + usize::from(manifests);
        match remove_noted(store, &key[..klen], now_ms) {
            Some(true) => deleted += 1,
            Some(false) => {}
            None => return (KV_RESULT_INTERNAL, 0),
        }
    }
    out[0..8].copy_from_slice(&deleted.to_le_bytes());
    // The KVS `more` byte carries the prev_kv flag here: whether the
    // entries' values are the deleted values (the answer says what it is).
    out[8] = u8::from(prev_kv);
    out[9..11].copy_from_slice(&(n as u16).to_le_bytes());
    (KV_RESULT_KVS, at)
}

/// Keys one [`KV_OP_LEASE_REVOKE`] deletes; the caller asks again for the
/// rest. Each is a tombstone and at most one released root, so the op fits
/// the disk store's memtable.
pub const REVOKE_KEYS_MAX: u64 = 240;

/// [`KV_OP_LEASE_REVOKE`] (`delete`) / [`KV_OP_LEASE_KEYS`]: the live keys
/// attached to a lease, gathered into the answer as far as it holds them
/// (`more` = 1 when some did not fit) and, for a revoke, deleted at one
/// revision.
fn apply_lease_keys<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
    delete: bool,
) -> (u8, usize) {
    let mut off = 0usize;
    let Some(lease) = read_u64(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    if lease == 0 || out.len() < 11 {
        return (KV_RESULT_INTERNAL, 0);
    }
    if !delete {
        // A listing pages in key order from its cursor.
        let after = read_key(body, &mut off).unwrap_or(&[]);
        return lease_keys_page(store, lease, after, out, now_ms);
    }
    let mut at = 11usize;
    let mut n = 0u64;
    let mut more = false;
    let r = store.walk_live_meta(&[], &[], 0, now_ms, |k, v, m| {
        if m.lease_id != lease {
            return true;
        }
        if n < REVOKE_KEYS_MAX && range_meta_put(out, &mut at, k, v, m, true) {
            n += 1;
            true
        } else {
            more = true;
            false
        }
    });
    if r != KV_RESULT_OK {
        return (r, 0);
    }
    let mut deleted = 0u64;
    if delete {
        let mut p = 11usize;
        for _ in 0..n {
            let klen = u16::from_le_bytes([out[p], out[p + 1]]) as usize;
            let mut key = [0u8; MAX_KEY_LEN];
            key[..klen].copy_from_slice(&out[p + 2..p + 2 + klen]);
            // Key-only entries: no value bytes follow the length.
            p += 2 + klen + 4 + 32;
            match remove_noted(store, &key[..klen], now_ms) {
                Some(true) => deleted += 1,
                Some(false) => {}
                None => return (KV_RESULT_INTERNAL, 0),
            }
        }
    }
    out[0..8].copy_from_slice(&(if delete { deleted } else { n }).to_le_bytes());
    out[8] = u8::from(more);
    out[9..11].copy_from_slice(&(n as u16).to_le_bytes());
    (KV_RESULT_KVS, at)
}

/// The restore fence record's keyspace and key ([`KV_OP_RESTORE`]): the
/// store's own, never a user key, so a fresh store's emptiness, its keys'
/// digest ([`KV_OP_HASH_KV`]) and every walk of the bound identity are
/// untouched by it. Value `[fence:u64 LE][snapshot_revision:u64 LE]`.
pub const KS_RESTORE_FENCE: u32 = 0x800D_0001;
const RESTORE_FENCE_KEY: &[u8] = b"fence";

/// One record of a [`KV_OP_RESTORE`] page.
struct RestoreRecord<'a> {
    key: &'a [u8],
    value: &'a [u8],
    meta: RecMeta,
}

fn parse_restore_record<'a>(body: &'a [u8], off: &mut usize) -> Option<RestoreRecord<'a>> {
    let key = read_key(body, off)?;
    let vlen = u32::from_le_bytes(body.get(*off..*off + 4)?.try_into().ok()?) as usize;
    *off += 4;
    let value = body.get(*off..*off + vlen)?;
    *off += vlen;
    let create_revision = read_u64(body, off)?;
    let mod_revision = read_u64(body, off)?;
    let version = read_u64(body, off)?;
    let lease_id = read_u64(body, off)?;
    let flags = read_u8(body, off)?;
    Some(RestoreRecord {
        key,
        value,
        meta: RecMeta {
            create_revision,
            mod_revision,
            version,
            lease_id,
            expiry_ms: 0,
            commit_ts: 0,
            flags,
        },
    })
}

/// [`KV_OP_RESTORE`]: one page of an exact restore (the rules are the op's
/// docs). Checked whole before anything is written: the fence, every
/// record's shape and bounds, every key's absence (or exact presence),
/// the room; then the new records, the revision and — on a store not yet
/// fenced — the fence record.
fn apply_restore<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    const BAD: (u8, usize) = (KV_RESULT_INTERNAL, 0);
    let mut off = 0usize;
    let (Some(fence), Some(snapshot), Some(count)) = (
        read_u64(body, &mut off),
        read_u64(body, &mut off),
        read_u16(body, &mut off),
    ) else {
        return BAD;
    };
    if fence == 0 || out.len() < 4 {
        return BAD;
    }
    let mut fb = [0u8; 16];
    let held = in_chunk_space(store, KS_RESTORE_FENCE, |s| {
        match s.get_live(RESTORE_FENCE_KEY, now_ms, &mut fb) {
            GetOutcome::Absent => Some(None),
            GetOutcome::Found { value_len: 16, .. } => Some(Some((
                u64::from_le_bytes(fb[0..8].try_into().unwrap_or([0; 8])),
                u64::from_le_bytes(fb[8..16].try_into().unwrap_or([0; 8])),
            ))),
            _ => None,
        }
    });
    let fenced = match held {
        None => return BAD,
        Some(Some(f)) if f == (fence, snapshot) => true,
        Some(Some(_)) => return (KV_RESULT_EXISTS, 0),
        // Fresh is a store that has never written: revision 0. (Not
        // merely one with no live key — a store that wrote and deleted
        // has revisions a restored version could sit below, and a replay
        // of this page over its own result must see what the first run
        // saw: nothing, as of revision 0.)
        Some(None) if store.revision() == 0 => false,
        Some(None) => return (KV_RESULT_EXISTS, 0),
    };
    // Pass one: every record checked, nothing written.
    let records_at = off;
    let mut fresh = 0usize;
    let mut held_n = 0u16;
    let mut probe = [0u8; MAX_VALUE_LEN];
    for _ in 0..count {
        let Some(r) = parse_restore_record(body, &mut off) else {
            return BAD;
        };
        let m = &r.meta;
        if m.version == 0
            || m.create_revision == 0
            || m.create_revision > m.mod_revision
            || m.mod_revision > snapshot
            || m.flags != 0
            || r.key.is_empty()
            || r.key.len() > MAX_KEY_LEN
            || r.value.len() > MAX_VALUE_LEN
        {
            return BAD;
        }
        match store.get_live(r.key, now_ms, &mut probe) {
            GetOutcome::Absent => fresh += 1,
            GetOutcome::Found { value_len, meta }
                if probe.get(..value_len) == Some(r.value)
                    && (
                        meta.create_revision,
                        meta.mod_revision,
                        meta.version,
                        meta.lease_id,
                    ) == (m.create_revision, m.mod_revision, m.version, m.lease_id) =>
            {
                held_n += 1;
            }
            GetOutcome::Found { .. } | GetOutcome::TooBig => return (KV_RESULT_EXISTS, 0),
            GetOutcome::Fault => return BAD,
        }
    }
    if off != body.len() {
        return BAD;
    }
    // A key twice in one page is no snapshot's.
    let mut a = records_at;
    for i in 0..count {
        let Some(ra) = parse_restore_record(body, &mut a) else {
            return BAD;
        };
        let mut b = a;
        for _ in i + 1..count {
            let Some(rb) = parse_restore_record(body, &mut b) else {
                return BAD;
            };
            if rb.key == ra.key {
                return BAD;
            }
        }
    }
    if store.free_slots() < fresh + usize::from(!fenced) {
        return (KV_RESULT_QUOTA, 0);
    }
    // Pass two: the records as they were.
    let mut off = records_at;
    let mut written = 0u16;
    for _ in 0..count {
        let Some(r) = parse_restore_record(body, &mut off) else {
            return BAD;
        };
        if let GetOutcome::Absent = store.get_live(r.key, now_ms, &mut probe) {
            if !store.import_exact(r.key, r.value, &r.meta) {
                return BAD;
            }
            written += 1;
        }
    }
    store.raise_revision(snapshot);
    // History below the snapshot is not here (each key holds only its
    // version as of `snapshot`), so a change feed or watch resuming from
    // under it must be told it was compacted, never handed a partial
    // history as though it were whole.
    if store.compact_revision() < snapshot {
        store.set_compact_revision(snapshot);
    }
    if !fenced {
        let mut v = [0u8; 16];
        v[0..8].copy_from_slice(&fence.to_le_bytes());
        v[8..16].copy_from_slice(&snapshot.to_le_bytes());
        if !in_chunk_space(store, KS_RESTORE_FENCE, |s| {
            s.put_meta(RESTORE_FENCE_KEY, &v)
        }) {
            return BAD;
        }
    }
    // Watchers and change feeds of this identity cannot have seen these
    // versions arrive in revision order: the keyspace changed whole.
    store.note_whole();
    out[0..2].copy_from_slice(&written.to_le_bytes());
    out[2..4].copy_from_slice(&held_n.to_le_bytes());
    (KV_RESULT_OK, 4)
}

/// [`KV_OP_COMPACT`]: etcd's Compact, refused as etcd refuses it — a
/// revision already compacted, or one the store has not reached.
///
/// A live retention hold ([`KV_OP_RETAIN`]) below `rev` stops it there:
/// the store compacts to the lowest hold's floor (no further when that is
/// already its floor) and answers `KV_RESULT_OK` all the same — what the
/// Compact asked for that a hold keeps is released when the hold is.
fn apply_compact<M: Materializer>(store: &mut M, body: &[u8], now_ms: u64) -> (u8, usize) {
    let mut off = 0usize;
    let Some(rev) = read_u64(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    if rev <= store.compact_revision() {
        return (KV_RESULT_COMPACTED, 0);
    }
    if rev > store.revision() {
        return (KV_RESULT_FUTURE_REV, 0);
    }
    let Some(held) = hold_floor(store, now_ms) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    let to = rev.min(held);
    if to > store.compact_revision() {
        store.set_compact_revision(to);
    }
    (KV_RESULT_OK, 0)
}

/// Retention holds' keyspace ([`KV_OP_RETAIN`]): the store's own, under
/// the zero tenant and database whoever takes one (compaction is the
/// store's, not one identity's). A hold is `name` →
/// `[floor:u64 LE][expires_ms:u64 LE]` (0: never), on the store's clock.
pub const KS_RETENTION_HOLD: u32 = 0x800D_0002;
/// Lapsed holds one [`KV_OP_RETAIN`] removes as it applies.
const RETAIN_SWEEP: usize = 4;
const HOLD_VALUE_LEN: usize = 16;

fn in_hold_space<M: Materializer, R>(store: &mut M, f: impl FnOnce(&mut M) -> R) -> R {
    let (t, d, k) = store.key_identity();
    store.set_key_identity(0, 0, KS_RETENTION_HOLD);
    let r = f(store);
    store.set_key_identity(t, d, k);
    r
}

/// A hold record's `(floor, expires_ms)`.
fn hold_value(v: &[u8]) -> Option<(u64, u64)> {
    let v = v.get(..HOLD_VALUE_LEN)?;
    Some((
        u64::from_le_bytes(v[0..8].try_into().ok()?),
        u64::from_le_bytes(v[8..16].try_into().ok()?),
    ))
}

fn hold_lives(expires_ms: u64, now_ms: u64) -> bool {
    expires_ms == 0 || now_ms < expires_ms
}

/// Remove the hold record `name` when there is one: `false` on a fault.
fn remove_hold<M: Materializer>(store: &mut M, name: &[u8], now_ms: u64) -> bool {
    in_hold_space(store, |s| {
        let mut v = [0u8; HOLD_VALUE_LEN];
        match s.get_live(name, now_ms, &mut v) {
            GetOutcome::Absent => true,
            GetOutcome::Found { .. } | GetOutcome::TooBig => s.remove_meta(name),
            GetOutcome::Fault => false,
        }
    })
}

/// The lowest live hold's floor (`u64::MAX`: none); `None` on a fault.
pub fn hold_floor<M: Materializer>(store: &mut M, now_ms: u64) -> Option<u64> {
    let mut low = u64::MAX;
    let r = in_hold_space(store, |s| {
        s.walk_live_meta(&[], &[], 0, now_ms, |_, v, _| {
            if let Some((floor, exp)) = hold_value(v) {
                if hold_lives(exp, now_ms) && floor < low {
                    low = floor;
                }
            }
            true
        })
    });
    (r == KV_RESULT_OK).then_some(low)
}

/// How far history may be reclaimed now, of a `requested` floor: never past
/// a live retention hold (a backup is still reading there). The floor
/// already in force when a hold lies below it; `None` when the device
/// deferred or failed the read of the holds.
pub fn reclaim_floor<S: RunStorage>(
    mat: &mut DiskMaterializer<'_, S>,
    requested: u64,
    now_ms: u64,
) -> Option<u64> {
    let held = hold_floor(mat, now_ms)?;
    Some(requested.min(held).max(mat.store.state.compaction_floor))
}

/// [`KV_OP_RETAIN`]: take, move, renew or release one hold (the rules
/// are the op's docs).
fn apply_retain<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    const BAD: (u8, usize) = (KV_RESULT_INTERNAL, 0);
    let mut off = 0usize;
    let (Some(floor), Some(ttl)) = (read_u64(body, &mut off), read_u64(body, &mut off)) else {
        return BAD;
    };
    let Some(name) = read_key(body, &mut off) else {
        return BAD;
    };
    if name.len() > types::RETAIN_NAME_MAX
        || off != body.len()
        || out.len() < types::RETAIN_ANSWER_LEN
    {
        return BAD;
    }
    let mut at = 0u64;
    if !name.is_empty() {
        // Lapsed holds go first, a few per op (a lapsed hold already
        // holds nothing: this is only its record).
        let mut lapsed = [[0u8; types::RETAIN_NAME_MAX]; RETAIN_SWEEP];
        let mut lapsed_len = [0usize; RETAIN_SWEEP];
        let mut n = 0usize;
        let walked = in_hold_space(store, |s| {
            s.walk_live_meta(&[], &[], 0, now_ms, |k, v, _| {
                let gone = hold_value(v).is_none_or(|(_, exp)| !hold_lives(exp, now_ms));
                if gone && k != name && k.len() <= types::RETAIN_NAME_MAX {
                    lapsed[n][..k.len()].copy_from_slice(k);
                    lapsed_len[n] = k.len();
                    n += 1;
                }
                n < RETAIN_SWEEP
            })
        });
        if walked != KV_RESULT_OK {
            return BAD;
        }
        for i in 0..n {
            if !remove_hold(store, &lapsed[i][..lapsed_len[i]], now_ms) {
                return BAD;
            }
        }
        if floor == 0 {
            if !remove_hold(store, name, now_ms) {
                return BAD;
            }
        } else {
            at = if floor == types::RETAIN_AT_CURRENT {
                store.revision()
            } else {
                floor
            };
            if at < store.compact_revision() {
                return (KV_RESULT_COMPACTED, 0);
            }
            if at > store.revision() {
                return (KV_RESULT_FUTURE_REV, 0);
            }
            let expires = if ttl == 0 {
                0
            } else {
                now_ms.saturating_add(ttl).max(1)
            };
            let mut v = [0u8; HOLD_VALUE_LEN];
            v[0..8].copy_from_slice(&at.to_le_bytes());
            v[8..16].copy_from_slice(&expires.to_le_bytes());
            if !in_hold_space(store, |s| s.put_meta(name, &v)) {
                return BAD;
            }
        }
    }
    let Some(low) = hold_floor(store, now_ms) else {
        return BAD;
    };
    out[0..8].copy_from_slice(&at.to_le_bytes());
    out[8..16].copy_from_slice(&store.compact_revision().to_le_bytes());
    out[16..24].copy_from_slice(&low.to_le_bytes());
    (KV_RESULT_OK, types::RETAIN_ANSWER_LEN)
}

/// [`KV_OP_HASH_KV`]: an order-free digest of the live keys at a
/// revision (each entry hashed alone, the hashes summed), and their size.
fn apply_hash_kv<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    let mut off = 0usize;
    let Some(rev) = read_u64(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    if rev > store.revision() {
        return (KV_RESULT_FUTURE_REV, 0);
    }
    if rev != 0 && rev < store.compact_revision() {
        return (KV_RESULT_COMPACTED, 0);
    }
    if out.len() < 36 {
        return (KV_RESULT_INTERNAL, 0);
    }
    let (mut sum, mut bytes, mut keys) = (0u64, 0u64, 0u64);
    let r = store.walk_live_meta(&[], &[], rev, now_ms, |k, v, m| {
        let mut h = fnv1a64(k) ^ fnv1a64(v).rotate_left(17);
        for x in [m.create_revision, m.mod_revision, m.version, m.lease_id] {
            h = (h ^ x).wrapping_mul(0x0000_0100_0000_01B3);
        }
        sum = sum.wrapping_add(h);
        bytes += (k.len() + v.len()) as u64;
        keys += 1;
        true
    });
    if r != KV_RESULT_OK {
        return (r, 0);
    }
    let hash = (sum ^ (sum >> 32)) as u32;
    let hash_rev = if rev == 0 { store.revision() } else { rev };
    out[0..4].copy_from_slice(&hash.to_le_bytes());
    out[4..12].copy_from_slice(&store.compact_revision().to_le_bytes());
    out[12..20].copy_from_slice(&hash_rev.to_le_bytes());
    out[20..28].copy_from_slice(&bytes.to_le_bytes());
    out[28..36].copy_from_slice(&keys.to_le_bytes());
    (KV_RESULT_OK, 36)
}

/// One page of [`KV_OP_LEASE_KEYS`]: the lease's keys after `after`, in
/// ascending key order, as many as the answer holds (`more` = 1 when
/// keys remain: the caller asks again from the last key it got). A
/// provider that walks in key order is read once; one that does not
/// (the memory provider's hash slots) is walked once per key, taking
/// the least key past the last each time.
fn lease_keys_page<M: Materializer>(
    store: &mut M,
    lease: u64,
    after: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    let mut at = 11usize;
    let mut n = 0u64;
    let mut more = false;
    let r = store.walk_live_meta(after, &[], 0, now_ms, |k, _v, m| {
        if m.lease_id != lease || (!after.is_empty() && k == after) {
            return true;
        }
        more = n >= u64::from(u16::MAX) || !range_meta_put(out, &mut at, k, &[], m, true);
        n += u64::from(!more);
        !more
    });
    if r != KV_RESULT_OK {
        return (r, 0);
    }
    out[0..8].copy_from_slice(&n.to_le_bytes());
    out[8] = u8::from(more);
    out[9..11].copy_from_slice(&(n as u16).to_le_bytes());
    (KV_RESULT_KVS, at)
}

/// One compare of a [`KV_OP_ETCD_TXN`] body, parsed.
struct EtcdCmp<'a> {
    target: u8,
    result: u8,
    key: &'a [u8],
    end: &'a [u8],
    operand: u64,
    value: &'a [u8],
}

fn parse_etcd_cmp<'a>(body: &'a [u8], off: &mut usize) -> Option<EtcdCmp<'a>> {
    let target = read_u8(body, off)?;
    let result = read_u8(body, off)?;
    let key = read_key(body, off)?;
    let end = read_key(body, off)?;
    let operand = read_u64(body, off)?;
    let vlen = u32::from_le_bytes(body.get(*off..*off + 4)?.try_into().ok()?) as usize;
    *off += 4;
    let value = body.get(*off..*off + vlen)?;
    *off += vlen;
    Some(EtcdCmp {
        target,
        result,
        key,
        end,
        operand,
        value,
    })
}

/// Whether one key (its value and metadata, or `None` when absent)
/// satisfies `c`: an absent key is all zeros and fails any value compare.
fn etcd_cmp_one(c: &EtcdCmp<'_>, kv: Option<(&[u8], &RecMeta)>) -> bool {
    use core::cmp::Ordering;
    let ord = match (c.target, kv) {
        (3, None) => return false,
        (3, Some((v, _))) => v.cmp(c.value),
        (t, kv) => {
            let actual = match (t, kv.map(|(_, m)| *m)) {
                (_, None) => 0,
                (0, Some(m)) => m.version,
                (1, Some(m)) => m.create_revision,
                (2, Some(m)) => m.mod_revision,
                (_, Some(m)) => m.lease_id,
            };
            actual.cmp(&c.operand)
        }
    };
    match c.result {
        0 => ord == Ordering::Equal,
        1 => ord == Ordering::Greater,
        2 => ord == Ordering::Less,
        _ => ord != Ordering::Equal,
    }
}

/// Whether compare `c` holds over its key or range (every key must; no
/// key compares as one absent key). `None` on a store fault.
fn etcd_cmp_holds<M: Materializer>(store: &mut M, c: &EtcdCmp<'_>, now_ms: u64) -> Option<bool> {
    let mut succ = [0u8; MAX_KEY_LEN + 1];
    let (start, end) = etcd_span(c.key, c.end, &mut succ)?;
    let mut seen = false;
    let mut all = true;
    // A value compare against a large value reads its chunks, which the
    // walk cannot while it holds the store: the walk stops at one, the
    // compare reads it, and the walk resumes after its key.
    let mut from = [0u8; MAX_KEY_LEN + 1];
    let mut from_len = start.len();
    from[..from_len].copy_from_slice(start);
    loop {
        let mut large: Option<(kv_chunks::Manifest, usize, [u8; MAX_KEY_LEN])> = None;
        let r = store.walk_live_meta(&from[..from_len], end, 0, now_ms, |k, v, m| {
            seen = true;
            if c.target == 3 && m.flags & RECORD_MANIFEST != 0 {
                let mut kb = [0u8; MAX_KEY_LEN];
                kb[..k.len()].copy_from_slice(k);
                large = kv_chunks::Manifest::parse(v).map(|mf| (mf, k.len(), kb));
                if large.is_none() {
                    all = false;
                }
                return false;
            }
            if !etcd_cmp_one(c, Some((v, m))) {
                all = false;
                return false;
            }
            true
        });
        if r != KV_RESULT_OK {
            return None;
        }
        let Some((mf, kl, kb)) = large else {
            break;
        };
        let ord = cmp_large_value(store, &mf, c.value, now_ms)?;
        if !etcd_result_holds(c.result, ord) {
            all = false;
            break;
        }
        // Resume just after the large value's key.
        from[..kl].copy_from_slice(&kb[..kl]);
        from[kl] = 0;
        from_len = kl + 1;
    }
    Some(if seen { all } else { etcd_cmp_one(c, None) })
}

/// Does an etcd compare `result` accept `ord` (the key's against the
/// operand)?
fn etcd_result_holds(result: u8, ord: core::cmp::Ordering) -> bool {
    use core::cmp::Ordering;
    match result {
        0 => ord == Ordering::Equal,
        1 => ord == Ordering::Greater,
        2 => ord == Ordering::Less,
        _ => ord != Ordering::Equal,
    }
}

/// A large value against `operand`, byte-wise, reading only the leading
/// chunks a difference (or the operand's end) needs. `None` on a
/// provider fault or a tree that does not read back.
fn cmp_large_value<M: Materializer>(
    store: &mut M,
    m: &kv_chunks::Manifest,
    operand: &[u8],
    now_ms: u64,
) -> Option<core::cmp::Ordering> {
    use core::cmp::Ordering;
    let mut r = kv_chunks::Reader::new(*m);
    let mut at = 0usize;
    let mut chunk = [0u8; kv_chunks::CHUNK_MAX];
    while let Some(h) = r.want() {
        let n = in_chunk_space(store, kv_chunks::KS_CHUNK_DATA, |s| {
            match s.get_live(kv_chunks::hash_key(&h), now_ms, &mut chunk) {
                GetOutcome::Found { value_len, .. } => Some(value_len),
                _ => None,
            }
        })?;
        if let kv_chunks::Step::Data(d) = r.take(&chunk[..n])? {
            let rest = operand.get(at..).unwrap_or(&[]);
            let k = d.len().min(rest.len());
            match d[..k].cmp(&rest[..k]) {
                Ordering::Equal => {}
                o => return Some(o),
            }
            if rest.len() <= d.len() {
                // The operand ended within (or exactly at the end of)
                // this chunk; the value is longer than it.
                return Some(
                    if (at + d.len()) as u64 == m.total && rest.len() == d.len() {
                        Ordering::Equal
                    } else {
                        Ordering::Greater
                    },
                );
            }
            at += d.len();
        }
    }
    // The value ended before the operand did.
    Some(Ordering::Less)
}

/// The key a Txn write op writes (a Put's, or a single-key DeleteRange's).
fn etcd_op_key(kind: u8, body: &[u8]) -> Option<&[u8]> {
    let mut off = 0usize;
    match kind {
        types::ETCD_OP_PUT | types::ETCD_OP_PUT_MANIFEST => read_key(body, &mut off),
        3 => {
            let key = read_key(body, &mut off)?;
            let end = read_key(body, &mut off)?;
            end.is_empty().then_some(key)
        }
        _ => None,
    }
}

/// `[kind:u8][len:u32 LE]` of the op at `ops[p..]`.
fn etcd_op_head(ops: &[u8], p: usize) -> Option<(u8, usize)> {
    let h = ops.get(p..p + 5)?;
    Some((h[0], u32::from_le_bytes([h[1], h[2], h[3], h[4]]) as usize))
}

/// [`KV_OP_ETCD_TXN`]: evaluate the compares, then apply the chosen
/// branch's ops in order, each answering into the reply (a Range after a
/// Put sees it, as in etcd).
fn apply_etcd_txn<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
    depth: u8,
) -> (u8, usize) {
    if usize::from(depth) > types::ETCD_TXN_DEPTH_MAX || out.len() < 2 {
        return (KV_RESULT_INTERNAL, 0);
    }
    let mut off = 0usize;
    let Some(ncmp) = read_u8(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    let mut succeeded = true;
    for _ in 0..ncmp {
        let Some(c) = parse_etcd_cmp(body, &mut off) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        if succeeded {
            match etcd_cmp_holds(store, &c, now_ms) {
                Some(h) => succeeded = h,
                None => return (KV_RESULT_INTERNAL, 0),
            }
        }
    }
    // The branches: `then`, then `else`; the chosen one is `[from, to)`.
    let mut branches = [(0usize, 0usize, 0u8); 2];
    for b in &mut branches {
        let Some(n) = read_u8(body, &mut off) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        let from = off;
        for _ in 0..n {
            let Some((_, len)) = etcd_op_head(body, off) else {
                return (KV_RESULT_INTERNAL, 0);
            };
            off += 5 + len;
            if off > body.len() {
                return (KV_RESULT_INTERNAL, 0);
            }
        }
        *b = (from, off, n);
    }
    let (from, to, n) = branches[if succeeded { 0 } else { 1 }];
    let ops = &body[from..to];
    // etcd refuses a branch that writes one key twice, before applying.
    let mut p = 0usize;
    for i in 0..n {
        let Some((kind, len)) = etcd_op_head(ops, p) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        if !(types::ETCD_OP_RANGE..=types::ETCD_OP_PUT_MANIFEST).contains(&kind) {
            // A branch op kind from a newer peer: refused before any op of
            // the branch applies.
            return (KV_RESULT_UNSUPPORTED, 0);
        }
        let key = etcd_op_key(kind, &ops[p + 5..p + 5 + len]);
        let mut q = p + 5 + len;
        if let Some(k) = key {
            for _ in i + 1..n {
                let Some((k2, l2)) = etcd_op_head(ops, q) else {
                    return (KV_RESULT_INTERNAL, 0);
                };
                if etcd_op_key(k2, &ops[q + 5..q + 5 + l2]) == Some(k) {
                    return (KV_RESULT_DUPLICATE, 0);
                }
                q += 5 + l2;
            }
        }
        p += 5 + len;
    }
    out[0] = u8::from(succeeded);
    out[1] = n;
    let mut at = 2usize;
    let mut p = 0usize;
    for _ in 0..n {
        let Some((kind, len)) = etcd_op_head(ops, p) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        let op_body = &ops[p + 5..p + 5 + len];
        p += 5 + len;
        if at + 6 > out.len() {
            return (KV_RESULT_INTERNAL, 0);
        }
        let sub = &mut out[at + 6..];
        let (r, rn) = match kind {
            1 => apply_range_meta(store, op_body, sub, now_ms),
            types::ETCD_OP_PUT => apply_put(store, op_body, sub, now_ms, false),
            types::ETCD_OP_PUT_MANIFEST => apply_put(store, op_body, sub, now_ms, true),
            3 => apply_delete_meta(store, op_body, sub, now_ms),
            4 => apply_etcd_txn(store, op_body, sub, now_ms, depth + 1),
            // A branch op kind from a newer peer.
            _ => (KV_RESULT_UNSUPPORTED, 0),
        };
        if !matches!(r, KV_RESULT_OK | KV_RESULT_KVS | KV_RESULT_ETCD_TXN) {
            // An op the store refused ends the transaction with its reason.
            return (r, 0);
        }
        out[at] = kind;
        out[at + 1] = r;
        out[at + 2..at + 6].copy_from_slice(&(rn as u32).to_le_bytes());
        at += 6 + rn;
    }
    (KV_RESULT_ETCD_TXN, at)
}

fn apply_delete<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    let mut off = 0;
    let Some(count) = read_u16(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    // Checked whole first: once it starts, nothing refuses it.
    let mut end = off;
    for _ in 0..count {
        if read_key(body, &mut end).is_none() {
            return (KV_RESULT_INTERNAL, 0);
        }
    }
    let Some(answer) = out.get_mut(..8) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    let mut deleted: i64 = 0;
    while let Some(key) = (off < end).then(|| read_key(body, &mut off)).flatten() {
        match remove_noted(store, key, now_ms) {
            Some(true) => deleted += 1,
            Some(false) => {}
            None => return (KV_RESULT_INTERNAL, 0),
        }
    }
    answer.copy_from_slice(&deleted.to_le_bytes());
    (KV_RESULT_INTEGER, 8)
}

/// Whether an INCR, DECR, APPEND or PREPEND body ends with
/// [`types::MODIFY_FLAG_MEMCACHED`].
fn memcached_rules(body: &[u8], off: &mut usize) -> bool {
    read_u8(body, off).unwrap_or(0) & types::MODIFY_FLAG_MEMCACHED != 0
}

fn apply_incr_or_decr<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    is_incr: bool,
    now_ms: u64,
) -> (u8, usize) {
    let mut off = 0;
    let Some(key) = read_key(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    let Some(delta) = read_i64(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    let memcached = memcached_rules(body, &mut off);
    // The live lookup sees an expired record as absent, so INCR on an
    // expired key starts fresh from 0.
    let mut scratch = [0u8; MAX_VALUE_LEN];
    let old = match store.get_live(key, now_ms, &mut scratch) {
        GetOutcome::Found { meta, .. } if meta.flags & RECORD_MANIFEST != 0 => {
            return (KV_RESULT_WRONG_TYPE, 0);
        }
        GetOutcome::Found { value_len, meta } => Some((value_len, meta)),
        GetOutcome::Absent if memcached => return (KV_RESULT_NOT_FOUND, 0),
        GetOutcome::Absent => None,
        GetOutcome::TooBig | GetOutcome::Fault => return (KV_RESULT_INTERNAL, 0),
    };
    let current = old.map_or(&b"0"[..], |(n, _)| &scratch[..n]);
    let old = old.map(|(_, m)| m);
    let mut buf = [0u8; 32];
    // The new number, and its digits' length in `buf`.
    let sum = if memcached {
        parse_decimal_u64(current).map(|n| {
            let by = delta as u64;
            let sum = if is_incr {
                n.wrapping_add(by)
            } else {
                n.saturating_sub(by)
            };
            (sum as i64, format_decimal_u64(sum, &mut buf))
        })
    } else {
        parse_decimal_i64(current)
            .and_then(|n| {
                if is_incr {
                    n.checked_add(delta)
                } else {
                    n.checked_sub(delta)
                }
            })
            .map(|sum| (sum, format_decimal_i64(sum, &mut buf)))
    };
    let Some((new_value, n)) = sum else {
        return (KV_RESULT_WRONG_TYPE, 0);
    };
    if !store.write(key, &buf[..n], old.as_ref(), Attrs::kept(old.as_ref())) {
        return (KV_RESULT_INTERNAL, 0);
    }

    if out.len() < 8 {
        return (KV_RESULT_INTERNAL, 0);
    }
    out[..8].copy_from_slice(&new_value.to_le_bytes());
    (KV_RESULT_INTEGER, 8)
}

fn apply_append<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    apply_concat(store, body, out, now_ms, false)
}

fn apply_prepend<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    apply_concat(store, body, out, now_ms, true)
}

/// APPEND/PREPEND share everything except which side the new bytes
/// join. Both preserve the record's TTL, bump the revision, and create an
/// absent key with just the new bytes, unless the op goes by memcached's
/// rules.
fn apply_concat<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
    prepend: bool,
) -> (u8, usize) {
    let mut off = 0;
    let Some(key) = read_key(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    let Some(add) = read_value(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    let memcached = memcached_rules(body, &mut off);
    // The live lookup sees an expired record as absent, so
    // APPEND/PREPEND start fresh rather than extending a stale value.
    let mut scratch = [0u8; MAX_VALUE_LEN];
    let new_len: usize = match store.get_live(key, now_ms, &mut scratch) {
        // A large value is not extended byte-wise in place.
        GetOutcome::Found { meta, .. } if meta.flags & RECORD_MANIFEST != 0 => {
            return (KV_RESULT_MANIFEST, 0);
        }
        GetOutcome::Found {
            value_len: existing_len,
            meta,
        } => {
            let combined_len = existing_len + add.len();
            if combined_len > MAX_VALUE_LEN {
                return (KV_RESULT_TOO_LARGE, 0);
            }
            // Stage the combined value so neither side is clobbered
            // mid-copy.
            let mut tmp = [0u8; MAX_VALUE_LEN];
            if prepend {
                tmp[..add.len()].copy_from_slice(add);
                tmp[add.len()..combined_len].copy_from_slice(&scratch[..existing_len]);
            } else {
                tmp[..existing_len].copy_from_slice(&scratch[..existing_len]);
                tmp[existing_len..combined_len].copy_from_slice(add);
            }
            if !store.write(
                key,
                &tmp[..combined_len],
                Some(&meta),
                Attrs::kept(Some(&meta)),
            ) {
                return (KV_RESULT_INTERNAL, 0);
            }
            combined_len
        }
        GetOutcome::Absent if memcached => return (KV_RESULT_NOT_FOUND, 0),
        GetOutcome::Absent => {
            if !store.write(key, add, None, Attrs::NONE) {
                return (KV_RESULT_INTERNAL, 0);
            }
            add.len()
        }
        GetOutcome::TooBig | GetOutcome::Fault => return (KV_RESULT_INTERNAL, 0),
    };

    if out.len() < 8 {
        return (KV_RESULT_INTERNAL, 0);
    }
    out[..8].copy_from_slice(&(new_len as i64).to_le_bytes());
    (KV_RESULT_INTEGER, 8)
}

fn apply_exists<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    let mut off = 0;
    let Some(key) = read_key(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    let mut scratch = [0u8; MAX_VALUE_LEN];
    let count: i64 = match store.get_live(key, now_ms, &mut scratch) {
        GetOutcome::Found { .. } => 1,
        GetOutcome::Absent => 0,
        GetOutcome::TooBig | GetOutcome::Fault => return (KV_RESULT_INTERNAL, 0),
    };
    if out.len() < 8 {
        return (KV_RESULT_INTERNAL, 0);
    }
    out[..8].copy_from_slice(&count.to_le_bytes());
    (KV_RESULT_INTEGER, 8)
}

fn apply_strlen<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    let mut off = 0;
    let Some(key) = read_key(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    let mut scratch = [0u8; MAX_VALUE_LEN];
    let len: i64 = match store.get_live(key, now_ms, &mut scratch) {
        // A large value's length is its manifest's total.
        GetOutcome::Found { value_len, meta } if meta.flags & RECORD_MANIFEST != 0 => {
            match kv_chunks::Manifest::parse(&scratch[..value_len]) {
                Some(m) => m.total as i64,
                None => return (KV_RESULT_INTERNAL, 0),
            }
        }
        GetOutcome::Found { value_len, .. } => value_len as i64,
        GetOutcome::Absent => 0,
        GetOutcome::TooBig | GetOutcome::Fault => return (KV_RESULT_INTERNAL, 0),
    };
    if out.len() < 8 {
        return (KV_RESULT_INTERNAL, 0);
    }
    out[..8].copy_from_slice(&len.to_le_bytes());
    (KV_RESULT_INTEGER, 8)
}

fn apply_mget<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    let mut off = 0;
    let Some(count) = read_u16(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    if out.len() < 2 {
        return (KV_RESULT_INTERNAL, 0);
    }
    let mut out_off = 0;
    out[out_off..out_off + 2].copy_from_slice(&count.to_le_bytes());
    out_off += 2;
    // The flags byte after the keys: a reader that reads manifests.
    let mut end = off;
    for _ in 0..count {
        if read_key(body, &mut end).is_none() {
            return (KV_RESULT_INTERNAL, 0);
        }
    }
    let marked = body
        .get(end)
        .is_some_and(|f| f & types::MGET_FLAG_MANIFESTS != 0);
    let mut scratch = [0u8; MAX_VALUE_LEN];
    let mut i = 0;
    while i < count {
        let Some(key) = read_key(body, &mut off) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        let flags = match store.get_live(key, now_ms, &mut scratch) {
            // Unmarked, a manifest refuses the whole op rather than being
            // answered as its bytes.
            GetOutcome::Found { meta, .. } if meta.flags & RECORD_MANIFEST != 0 && !marked => {
                return (KV_RESULT_MANIFEST, 0);
            }
            GetOutcome::Found { value_len: n, meta } => {
                if out_off + 4 + n > out.len() {
                    return (KV_RESULT_INTERNAL, 0);
                }
                out[out_off..out_off + 4].copy_from_slice(&(n as u32).to_le_bytes());
                out_off += 4;
                out[out_off..out_off + n].copy_from_slice(&scratch[..n]);
                out_off += n;
                meta.flags & RECORD_MANIFEST
            }
            GetOutcome::Absent => {
                if out_off + 4 > out.len() {
                    return (KV_RESULT_INTERNAL, 0);
                }
                out[out_off..out_off + 4].copy_from_slice(&KV_ARRAY_ELEMENT_NULL.to_le_bytes());
                out_off += 4;
                0
            }
            GetOutcome::TooBig | GetOutcome::Fault => return (KV_RESULT_INTERNAL, 0),
        };
        if marked {
            let Some(o) = out.get_mut(out_off) else {
                return (KV_RESULT_INTERNAL, 0);
            };
            *o = flags;
            out_off += 1;
        }
        i += 1;
    }
    (KV_RESULT_ARRAY, out_off)
}

fn apply_mset<M: Materializer>(
    store: &mut M,
    body: &[u8],
    _out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    let mut off = 0;
    let Some(count) = read_u16(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    // The marks after the pairs: which values are manifests. Each is
    // checked — its root stored — before any pair is written.
    let pairs_at = off;
    let mut end = off;
    for _ in 0..count {
        if read_key(body, &mut end).is_none() || read_value(body, &mut end).is_none() {
            return (KV_RESULT_INTERNAL, 0);
        }
    }
    let marks = match body.get(end..) {
        Some([]) => None,
        Some(m) if m.len() == usize::from(count) => Some(m),
        _ => return (KV_RESULT_INTERNAL, 0),
    };
    let marked = |i: u16| marks.is_some_and(|m| m.get(usize::from(i)) == Some(&1));
    if marks.is_some() {
        let mut p = pairs_at;
        for i in 0..count {
            let (_, Some(value)) = (read_key(body, &mut p), read_value(body, &mut p)) else {
                return (KV_RESULT_INTERNAL, 0);
            };
            if marked(i) {
                let Some(m) = kv_chunks::Manifest::parse(value) else {
                    return (KV_RESULT_BAD_CHUNK, 0);
                };
                match chunk_stored(store, &m.root, now_ms) {
                    Some(true) => {}
                    Some(false) => return (KV_RESULT_MISSING_CHUNK, 0),
                    None => return (KV_RESULT_INTERNAL, 0),
                }
            }
        }
    }
    let mut scratch = [0u8; MAX_VALUE_LEN];
    let mut i = 0;
    while i < count {
        let Some(key) = read_key(body, &mut off) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        let Some(value) = read_value(body, &mut off) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        let manifest = if marked(i) {
            kv_chunks::Manifest::parse(value)
        } else {
            None
        };
        let (old, old_root) = match store.get_live(key, now_ms, &mut scratch) {
            GetOutcome::Found { value_len, meta } => {
                (Some(meta), manifest_root(&scratch[..value_len], &meta))
            }
            GetOutcome::Absent => (None, None),
            GetOutcome::TooBig | GetOutcome::Fault => return (KV_RESULT_INTERNAL, 0),
        };
        let attrs = Attrs {
            // MSET clears TTL — Redis semantics.
            expiry_ms: 0,
            flags: if manifest.is_some() {
                RECORD_MANIFEST
            } else {
                0
            },
            ..Attrs::kept(old.as_ref())
        };
        // Each key its own revision; a released manifest's bookkeeping in
        // the key's. A manifest holds its root; the one replaced releases
        // its own.
        let ok = batched(store, |s| {
            s.write(key, value, old.as_ref(), attrs)
                && manifest.is_none_or(|m| incref_chunk(s, &m.root, now_ms))
                && old_root.is_none_or(|root| release_root(s, &root, now_ms))
        });
        if !ok {
            return (KV_RESULT_INTERNAL, 0);
        }
        i += 1;
    }
    (KV_RESULT_OK, 0)
}

fn apply_scan<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    store.scan_op(body, out, now_ms)
}

// ── Body builders (host-side convenience for building op bodies) ─────
//
// The PIC anchor builds bodies inline in its `build_op_body` function.
// Host tests benefit from typed helpers; expose them here so a test
// can write `body_put(...)` rather than re-derive the body shape.

pub fn body_put_get(out: &mut [u8], key: &[u8]) -> Option<usize> {
    if out.len() < 2 + key.len() {
        return None;
    }
    out[..2].copy_from_slice(&(key.len() as u16).to_le_bytes());
    out[2..2 + key.len()].copy_from_slice(key);
    Some(2 + key.len())
}

pub fn body_put_set(
    out: &mut [u8],
    key: &[u8],
    value: &[u8],
    flags: u8,
    expiry_ms: u64,
) -> Option<usize> {
    let need = 2 + key.len() + 4 + value.len() + 1 + 8;
    if out.len() < need {
        return None;
    }
    out[..2].copy_from_slice(&(key.len() as u16).to_le_bytes());
    let mut p = 2;
    out[p..p + key.len()].copy_from_slice(key);
    p += key.len();
    out[p..p + 4].copy_from_slice(&(value.len() as u32).to_le_bytes());
    p += 4;
    out[p..p + value.len()].copy_from_slice(value);
    p += value.len();
    out[p] = flags;
    p += 1;
    out[p..p + 8].copy_from_slice(&expiry_ms.to_le_bytes());
    Some(need)
}

/// `KV_OP_GET_AT` body: `[revision:u64 LE][key_len:u16 LE][key…]`.
pub fn body_get_at(out: &mut [u8], revision: u64, key: &[u8]) -> Option<usize> {
    let need = 8 + 2 + key.len();
    if out.len() < need {
        return None;
    }
    out[..8].copy_from_slice(&revision.to_le_bytes());
    out[8..10].copy_from_slice(&(key.len() as u16).to_le_bytes());
    out[10..need].copy_from_slice(key);
    Some(need)
}

/// `KV_OP_SCAN_AT` body: `[revision:u64][cursor:u64][limit:u16]`, LE.
pub fn body_scan_at(out: &mut [u8], revision: u64, cursor: u64, limit: u16) -> Option<usize> {
    if out.len() < 18 {
        return None;
    }
    out[..8].copy_from_slice(&revision.to_le_bytes());
    out[8..16].copy_from_slice(&cursor.to_le_bytes());
    out[16..18].copy_from_slice(&limit.to_le_bytes());
    Some(18)
}

/// One comparison clause inside a TXN body. `witness` is the
/// `mod_revision` to compare against (`0` matches an absent key).
pub struct TxnCmp<'a> {
    pub cmp_op: u8,
    pub key: &'a [u8],
    pub witness: u64,
}

/// One pre-encoded op inside a TXN branch. `body` must already be in
/// the per-op layout (e.g. produced by `body_put_get`, `body_put_set`,
/// etc.). Use these in `body_put_txn`'s `then_ops` / `else_ops`.
pub struct TxnOp<'a> {
    pub op: u8,
    pub body: &'a [u8],
}

/// Build a `KV_OP_TXN` body. See `KV_OP_TXN` in
/// `modules/common/types.rs`.
pub fn body_put_txn(
    out: &mut [u8],
    cmps: &[TxnCmp<'_>],
    then_ops: &[TxnOp<'_>],
    else_ops: &[TxnOp<'_>],
) -> Option<usize> {
    if cmps.len() > u16::MAX as usize
        || then_ops.len() > u16::MAX as usize
        || else_ops.len() > u16::MAX as usize
    {
        return None;
    }
    let mut p = 0usize;
    if out.len() < 2 {
        return None;
    }
    out[p..p + 2].copy_from_slice(&(cmps.len() as u16).to_le_bytes());
    p += 2;
    for c in cmps {
        let need = 1 + 2 + c.key.len() + 8;
        if p + need > out.len() {
            return None;
        }
        out[p] = c.cmp_op;
        p += 1;
        out[p..p + 2].copy_from_slice(&(c.key.len() as u16).to_le_bytes());
        p += 2;
        out[p..p + c.key.len()].copy_from_slice(c.key);
        p += c.key.len();
        out[p..p + 8].copy_from_slice(&c.witness.to_le_bytes());
        p += 8;
    }
    for list in [then_ops, else_ops] {
        if p + 2 > out.len() {
            return None;
        }
        out[p..p + 2].copy_from_slice(&(list.len() as u16).to_le_bytes());
        p += 2;
        for op in list {
            if op.body.len() > u16::MAX as usize {
                return None;
            }
            let need = 1 + 2 + op.body.len();
            if p + need > out.len() {
                return None;
            }
            out[p] = op.op;
            p += 1;
            out[p..p + 2].copy_from_slice(&(op.body.len() as u16).to_le_bytes());
            p += 2;
            out[p..p + op.body.len()].copy_from_slice(op.body);
            p += op.body.len();
        }
    }
    Some(p)
}

/// Decode a `KV_RESULT_TXN` body into `(succeeded, op_results)` where
/// each op result is `(result_code, body)`. Host-side convenience for
/// tests / anchors that re-emit per-op responses.
///
/// Host-only (uses `alloc::vec::Vec`). Gated off the no_std PIC build
/// via the `#[cfg]` below, same pattern as `read_result_array`.
#[cfg(test)]
pub fn read_result_txn(body: &[u8]) -> Option<(bool, alloc::vec::Vec<(u8, alloc::vec::Vec<u8>)>)> {
    use alloc::vec::Vec;
    if body.len() < 3 {
        return None;
    }
    let succeeded = body[0] != 0;
    let op_count = u16::from_le_bytes([body[1], body[2]]) as usize;
    let mut out: Vec<(u8, Vec<u8>)> = Vec::with_capacity(op_count);
    let mut p = 3usize;
    for _ in 0..op_count {
        if p + 3 > body.len() {
            return None;
        }
        let code = body[p];
        let blen = u16::from_le_bytes([body[p + 1], body[p + 2]]) as usize;
        p += 3;
        if p + blen > body.len() {
            return None;
        }
        out.push((code, body[p..p + blen].to_vec()));
        p += blen;
    }
    Some((succeeded, out))
}

pub fn body_put_cas(out: &mut [u8], key: &[u8], witness: u64, value: &[u8]) -> Option<usize> {
    let need = 2 + key.len() + 8 + 4 + value.len();
    if out.len() < need {
        return None;
    }
    out[..2].copy_from_slice(&(key.len() as u16).to_le_bytes());
    let mut p = 2;
    out[p..p + key.len()].copy_from_slice(key);
    p += key.len();
    out[p..p + 8].copy_from_slice(&witness.to_le_bytes());
    p += 8;
    out[p..p + 4].copy_from_slice(&(value.len() as u32).to_le_bytes());
    p += 4;
    out[p..p + value.len()].copy_from_slice(value);
    Some(need)
}

pub fn body_put_delete_one(out: &mut [u8], key: &[u8]) -> Option<usize> {
    if out.len() < 2 + 2 + key.len() {
        return None;
    }
    out[..2].copy_from_slice(&1u16.to_le_bytes());
    out[2..4].copy_from_slice(&(key.len() as u16).to_le_bytes());
    out[4..4 + key.len()].copy_from_slice(key);
    Some(4 + key.len())
}

pub fn body_put_incr(out: &mut [u8], key: &[u8], delta: i64) -> Option<usize> {
    if out.len() < 2 + key.len() + 8 {
        return None;
    }
    out[..2].copy_from_slice(&(key.len() as u16).to_le_bytes());
    out[2..2 + key.len()].copy_from_slice(key);
    out[2 + key.len()..2 + key.len() + 8].copy_from_slice(&delta.to_le_bytes());
    Some(2 + key.len() + 8)
}

pub fn body_put_append(out: &mut [u8], key: &[u8], suffix: &[u8]) -> Option<usize> {
    let need = 2 + key.len() + 4 + suffix.len();
    if out.len() < need {
        return None;
    }
    out[..2].copy_from_slice(&(key.len() as u16).to_le_bytes());
    let mut p = 2;
    out[p..p + key.len()].copy_from_slice(key);
    p += key.len();
    out[p..p + 4].copy_from_slice(&(suffix.len() as u32).to_le_bytes());
    p += 4;
    out[p..p + suffix.len()].copy_from_slice(suffix);
    Some(need)
}

pub fn body_put_mget(out: &mut [u8], keys: &[&[u8]]) -> Option<usize> {
    let total_keys_bytes: usize = keys.iter().map(|k| 2 + k.len()).sum();
    let need = 2 + total_keys_bytes;
    if out.len() < need {
        return None;
    }
    out[..2].copy_from_slice(&(keys.len() as u16).to_le_bytes());
    let mut p = 2;
    for key in keys {
        out[p..p + 2].copy_from_slice(&(key.len() as u16).to_le_bytes());
        p += 2;
        out[p..p + key.len()].copy_from_slice(key);
        p += key.len();
    }
    Some(need)
}

pub fn body_put_mset(out: &mut [u8], pairs: &[(&[u8], &[u8])]) -> Option<usize> {
    let total: usize = pairs.iter().map(|(k, v)| 2 + k.len() + 4 + v.len()).sum();
    let need = 2 + total;
    if out.len() < need {
        return None;
    }
    out[..2].copy_from_slice(&(pairs.len() as u16).to_le_bytes());
    let mut p = 2;
    for (key, value) in pairs {
        out[p..p + 2].copy_from_slice(&(key.len() as u16).to_le_bytes());
        p += 2;
        out[p..p + key.len()].copy_from_slice(key);
        p += key.len();
        out[p..p + 4].copy_from_slice(&(value.len() as u32).to_le_bytes());
        p += 4;
        out[p..p + value.len()].copy_from_slice(value);
        p += value.len();
    }
    Some(need)
}

// ── Result body readers (host-side decoders) ─────────────────────────

pub fn read_result_integer(body: &[u8]) -> Option<i64> {
    if body.len() < 8 {
        return None;
    }
    let mut buf = [0u8; 8];
    buf.copy_from_slice(&body[..8]);
    Some(i64::from_le_bytes(buf))
}

/// Decode a KV_RESULT_ARRAY body into a vec of `Option<Vec<u8>>` where
/// `None` represents the array's null-bulk sentinel.
///
/// Host-only (uses `alloc::vec::Vec`). Gated off the no_std PIC build
/// via the `#[cfg]` below.
#[cfg(test)]
pub fn read_result_array(body: &[u8]) -> Option<alloc::vec::Vec<Option<alloc::vec::Vec<u8>>>> {
    if body.len() < 2 {
        return None;
    }
    let count = u16::from_le_bytes([body[0], body[1]]) as usize;
    let mut out = alloc::vec::Vec::with_capacity(count);
    let mut off = 2;
    for _ in 0..count {
        if off + 4 > body.len() {
            return None;
        }
        let len = u32::from_le_bytes([body[off], body[off + 1], body[off + 2], body[off + 3]]);
        off += 4;
        if len == KV_ARRAY_ELEMENT_NULL {
            out.push(None);
        } else {
            let n = len as usize;
            if off + n > body.len() {
                return None;
            }
            out.push(Some(body[off..off + n].to_vec()));
            off += n;
        }
    }
    Some(out)
}

#[cfg(test)]
extern crate alloc;

// ── Cross-range transactions ───────────────────────────────────────────
//
// Two-phase commit built entirely out of ordinary replicated records, so
// that both state-store providers get it identically and every existing
// crash-injection and differential test covers it for free.
//
// An intent is a record at `KS_TXN_INTENT || user_key` whose value is an
// encoded `IntentRecord` followed by the STAGED OP VERBATIM — the same
// `[op_byte][body]` bytes that a single-range `KV_OP_TXN` would have
// applied. Resolution replays those bytes through `apply_mat`, which
// means a committed cross-range write executes down exactly the code
// path its single-range twin does. There is no second write path to
// keep in agreement with the first.
//
// The home `TransactionRecord` lives at `KS_TXN_RECORD || txn_id` and is
// the only authority on the outcome. Participants never decide; they
// stage, and they resolve when told.

pub use internal_key::{is_txn_state, KS_TXN_INTENT, KS_TXN_RECORD};

/// 4-byte big-endian keyspace prefix, matching `sql_exec::kv_key`.
const KEYSPACE_PREFIX_LEN: usize = 4;

/// Build `KS_TXN_INTENT || key`. `None` if the result would exceed the
/// key bound — a fail-closed refusal, never a truncated key: a truncated
/// intent key would shadow the WRONG user key.
fn intent_key(out: &mut [u8; MAX_KEY_LEN], key: &[u8]) -> Option<usize> {
    let total = KEYSPACE_PREFIX_LEN + key.len();
    if total > MAX_KEY_LEN {
        return None;
    }
    out[0..KEYSPACE_PREFIX_LEN].copy_from_slice(&KS_TXN_INTENT.to_be_bytes());
    out[KEYSPACE_PREFIX_LEN..total].copy_from_slice(key);
    Some(total)
}

/// Build `KS_TXN_RECORD || txn_id`.
fn txn_record_key(out: &mut [u8; MAX_KEY_LEN], txn_id: u128) -> usize {
    out[0..KEYSPACE_PREFIX_LEN].copy_from_slice(&KS_TXN_RECORD.to_be_bytes());
    out[KEYSPACE_PREFIX_LEN..KEYSPACE_PREFIX_LEN + 16].copy_from_slice(&txn_id.to_le_bytes());
    KEYSPACE_PREFIX_LEN + 16
}

// ── What unresolved transactions hold back ────────────────────────────
//
// A staged write becomes a version when its transaction resolves, stamped
// with the transaction's commit timestamp, and by then later writes of this
// store have later timestamps. So a prepare fixes the lowest timestamp its
// transaction may still commit at, its floor: the prepare's own, which is
// above every one this store has given out. The coordinator commits at or
// above the floors of all its participants. Until the last intent is gone
// the store may not say that all is written at or below a timestamp the
// floor is under ([`txn_floor`]).
//
// The floors are one small record, written by the commands that stage and
// resolve: every replica, a replay and a snapshot hold the same, and the
// lowest is found without a walk of the intents.

/// The store's own keyspace for the floors, in no tenant.
pub const KS_TXN_FLOOR: u32 = 0x800D_0006;
const FLOOR_KEY: &[u8] = b"floors";
/// Transactions with intents here at once. A prepare past it is refused
/// `KV_RESULT_QUOTA`, and is asked again.
const TXN_FLOORS_MAX: usize = 64;
/// `[txn:16][floor:8][intents:4]`.
const FLOOR_LEN: usize = 16 + 8 + 4;

#[derive(Clone, Copy)]
struct Floor {
    txn: u128,
    at: u64,
    intents: u32,
}

struct Floors {
    held: [Floor; TXN_FLOORS_MAX],
    n: usize,
}

impl Floors {
    fn live(&self) -> &[Floor] {
        self.held.get(..self.n).unwrap_or(&[])
    }

    fn find(&mut self, txn: u128) -> Option<&mut Floor> {
        self.held.iter_mut().take(self.n).find(|f| f.txn == txn)
    }

    fn lowest(&self) -> Option<&Floor> {
        self.live().iter().min_by_key(|f| f.at)
    }
}

/// Run `f` bound to `ks` of the store's own, in no tenant, then restore the
/// command's identity: what it keeps there is for the whole store, whoever
/// the command in flight is for.
fn in_store_space<M: Materializer, R>(store: &mut M, ks: u32, f: impl FnOnce(&mut M) -> R) -> R {
    let (t, d, k) = store.key_identity();
    store.set_key_identity(0, 0, ks);
    let r = f(store);
    store.set_key_identity(t, d, k);
    r
}

/// The floors held here. `None` on a fault.
fn load_floors<M: Materializer>(store: &mut M) -> Option<Floors> {
    let mut b = [0u8; TXN_FLOORS_MAX * FLOOR_LEN];
    let n = in_store_space(store, KS_TXN_FLOOR, |s| {
        match s.get_live(FLOOR_KEY, 0, &mut b) {
            GetOutcome::Found { value_len, .. } => Some(value_len),
            GetOutcome::Absent => Some(0),
            GetOutcome::TooBig | GetOutcome::Fault => None,
        }
    })?;
    let mut floors = Floors {
        held: [Floor {
            txn: 0,
            at: 0,
            intents: 0,
        }; TXN_FLOORS_MAX],
        n: n / FLOOR_LEN,
    };
    for (f, e) in floors
        .held
        .iter_mut()
        .zip(b.get(..n)?.chunks_exact(FLOOR_LEN))
    {
        f.txn = u128::from_le_bytes(*e.first_chunk()?);
        f.at = u64::from_le_bytes(*e.get(16..)?.first_chunk()?);
        f.intents = u32::from_le_bytes(*e.get(24..)?.first_chunk()?);
    }
    Some(floors)
}

/// Keep the floors of transactions that still have intents here.
fn store_floors<M: Materializer>(store: &mut M, floors: &Floors) -> Option<()> {
    let mut b = [0u8; TXN_FLOORS_MAX * FLOOR_LEN];
    let mut n = 0usize;
    for (f, e) in floors
        .live()
        .iter()
        .filter(|f| f.intents > 0)
        .zip(b.chunks_exact_mut(FLOOR_LEN))
    {
        e.get_mut(..16)?.copy_from_slice(&f.txn.to_le_bytes());
        e.get_mut(16..24)?.copy_from_slice(&f.at.to_le_bytes());
        e.get_mut(24..)?.copy_from_slice(&f.intents.to_le_bytes());
        n += FLOOR_LEN;
    }
    let b = b.get(..n)?;
    in_store_space(store, KS_TXN_FLOOR, |s| s.put_meta(FLOOR_KEY, b)).then_some(())
}

/// The lowest timestamp an unresolved intent of this store may still be
/// resolved at; `u64::MAX` with no intent. `None` on a fault.
pub fn txn_floor<M: Materializer>(store: &mut M) -> Option<u64> {
    let floors = load_floors(store)?;
    Some(floors.lowest().map_or(u64::MAX, |f| f.at))
}

/// When a transaction that committed at `commit_ts` is written here: then,
/// and never below the floor its intents held. An intent this store holds no
/// floor for (from a backup, or staged before one was kept) held nothing
/// back, and is written no earlier than the command that resolves it.
fn written_at<M: Materializer>(store: &mut M, txn_id: u128, commit_ts: u64) -> Option<u64> {
    let own = store.commit_ts();
    let floor = load_floors(store)?.find(txn_id).map_or(own, |f| f.at);
    Some(commit_ts.max(floor))
}

/// `gone` intents of the transaction are.
fn release_floor<M: Materializer>(store: &mut M, txn_id: u128, gone: u32) -> Option<()> {
    let mut floors = load_floors(store)?;
    let Some(f) = floors.find(txn_id) else {
        return Some(());
    };
    f.intents = f.intents.saturating_sub(gone);
    store_floors(store, &floors)
}

/// An intent of the transaction that holds this store back the furthest, as
/// the answer a read it blocks gives (its length): whoever gets it sees that
/// transaction to its outcome, its coordinator having died or not. Found by
/// a walk of the intents, so for one who has waited.
fn oldest_intent<M: Materializer>(
    store: &mut M,
    out: &mut [u8],
    now_ms: u64,
) -> Option<Option<usize>> {
    let floors = load_floors(store)?;
    let Some(oldest) = floors.lowest() else {
        return Some(None);
    };
    span_move::intent_in(store, &[], &[], Some(oldest.txn), out, now_ms)
}

/// An intent under the bound identity, as [`oldest_intent`] answers one.
fn intent_here<M: Materializer>(
    store: &mut M,
    out: &mut [u8],
    now_ms: u64,
) -> Option<Option<usize>> {
    if load_floors(store)?.live().is_empty() {
        return Some(None);
    }
    let ident = store.key_identity();
    let mut found = None;
    let code = store.walk_live_meta(
        &KS_TXN_INTENT.to_be_bytes(),
        &(KS_TXN_INTENT + 1).to_be_bytes(),
        0,
        now_ms,
        |key, value, _| {
            let by = value
                .get(..txn::INTENT_WIRE_LEN)
                .and_then(txn::IntentRecord::decode);
            let key = key.get(KEYSPACE_PREFIX_LEN..).unwrap_or(&[]);
            found = by.map(|by| pending_body(out, &by, ident, key).1);
            false
        },
    );
    (code == KV_RESULT_OK).then_some(found)
}

/// The single key a stageable op writes. `None` means "this op has no
/// single provable key", which refuses the prepare rather than staging
/// an intent that shadows nothing.
fn txn_op_key<'a>(op: u8, body: &'a [u8]) -> Option<&'a [u8]> {
    let read_at = |off: usize| -> Option<&'a [u8]> {
        let klen = u16::from_le_bytes([*body.get(off)?, *body.get(off + 1)?]) as usize;
        body.get(off + 2..off + 2 + klen)
    };
    match op {
        KV_OP_PUT | KV_OP_CAS | KV_OP_INCR | KV_OP_DECR | KV_OP_APPEND | KV_OP_PREPEND => {
            read_at(0)
        }
        // A DELETE body is a key LIST; only the single-key form has one
        // provable key.
        KV_OP_DELETE => {
            if body.len() >= 2 && u16::from_le_bytes([body[0], body[1]]) == 1 {
                read_at(2)
            } else {
                None
            }
        }
        _ => None,
    }
}

/// The transaction shadowing a key, as this store knows it.
enum Shadow {
    /// Not decided here: the record the intent names decides it.
    Undecided(txn::IntentRecord),
    /// Committed, its write not yet resolved: the staged op, at `staged` of
    /// the buffer it was read into.
    Committed {
        by: txn::IntentRecord,
        commit_ts: u64,
        staged: core::ops::Range<usize>,
    },
    /// Aborted: the key holds what it held before.
    Aborted(txn::IntentRecord),
}

/// Does `key` carry an unresolved intent, and is its transaction decided? A
/// reader must never see a staged write as though it were committed, nor the
/// value before it as though nothing were in flight.
///
/// When the home record lives in this partition — the common case for a
/// reader that arrives after the coordinator died — the decision is a local
/// lookup away. Nothing is written: a read is in no log. `None` inside the
/// `Ok` is no intent; `Err`, a provider fault.
fn shadow_on<M: Materializer>(
    store: &mut M,
    key: &[u8],
    now_ms: u64,
    buf: &mut [u8; MAX_VALUE_LEN],
) -> Result<Option<Shadow>, ()> {
    // The transaction keyspaces are never themselves shadowed.
    if is_txn_state(key) {
        return Ok(None);
    }
    let mut ik = [0u8; MAX_KEY_LEN];
    let Some(ik_len) = intent_key(&mut ik, key) else {
        return Ok(None);
    };
    let vlen = match store.get_live(&ik[..ik_len], now_ms, buf) {
        GetOutcome::Found { value_len, .. } => value_len,
        GetOutcome::Absent => return Ok(None),
        GetOutcome::TooBig | GetOutcome::Fault => return Err(()),
    };
    let rec = buf
        .get(..txn::INTENT_WIRE_LEN)
        .and_then(txn::IntentRecord::decode)
        .ok_or(())?;
    let mut rk = [0u8; MAX_KEY_LEN];
    let rk_len = txn_record_key(&mut rk, rec.transaction_id);
    // Sized to the record, not to MAX_VALUE_LEN: this is on the point-read
    // path, on a bounded stack.
    let mut rbuf = [0u8; txn::TXN_RECORD_MAX_WIRE_LEN];
    let decided = match store.get_live(&rk[..rk_len], now_ms, &mut rbuf) {
        GetOutcome::Found { value_len, .. } => txn::TransactionRecord::decode(&rbuf[..value_len])
            .map(|r| txn::resolve_intent(&rec, &r)),
        GetOutcome::Fault => return Err(()),
        _ => None,
    };
    Ok(Some(match decided {
        Some(txn::IntentResolution::Commit(commit_ts)) => Shadow::Committed {
            by: rec,
            commit_ts,
            staged: txn::INTENT_WIRE_LEN..vlen,
        },
        Some(txn::IntentResolution::Abort) => Shadow::Aborted(rec),
        // Undecided, the wrong authority, or an abandoned epoch: not this
        // store's to settle.
        _ => Shadow::Undecided(rec),
    }))
}

/// What a committed, unresolved write leaves its key holding, when the op
/// alone says so: `Some(None)` for a delete. Any other (an increment, a
/// conditional put) depends on what it is applied to: `None`.
fn staged_value(staged: &[u8]) -> Option<Option<&[u8]>> {
    let (&op, body) = staged.split_first()?;
    match op {
        KV_OP_DELETE => Some(None),
        KV_OP_PUT => {
            let mut off = 0usize;
            read_key(body, &mut off)?;
            let value = read_value(body, &mut off)?;
            (read_u8(body, &mut off)? == 0).then_some(Some(value))
        }
        _ => None,
    }
}

/// Settle the intent on `key` for a command that is itself in the log: a
/// decided one is resolved as `KV_OP_TXN_RESOLVE` would, at its own
/// transaction's timestamp, and what the command writes next is above that.
/// `Ok` with the transaction another command must wait for, if one is left.
fn settle_intent<M: Materializer>(
    store: &mut M,
    key: &[u8],
    now_ms: u64,
) -> Result<Option<txn::IntentRecord>, u8> {
    let mut buf = [0u8; MAX_VALUE_LEN];
    let own = store.commit_ts();
    let mut next = own;
    let (by, staged) = match shadow_on(store, key, now_ms, &mut buf) {
        Ok(None) => return Ok(None),
        Ok(Some(Shadow::Undecided(by))) => return Ok(Some(by)),
        Ok(Some(Shadow::Committed {
            by,
            commit_ts,
            staged,
        })) => {
            let at = written_at(store, by.transaction_id, commit_ts).ok_or(KV_RESULT_INTERNAL)?;
            store.set_commit_ts(at);
            next = own.max(at + 1);
            (by, buf.get(staged))
        }
        Ok(Some(Shadow::Aborted(by))) => (by, None),
        Err(()) => return Err(KV_RESULT_INTERNAL),
    };
    resolve_one(store, key, staged, now_ms)?;
    release_floor(store, by.transaction_id, 1).ok_or(KV_RESULT_INTERNAL)?;
    store.set_commit_ts(next);
    Ok(None)
}

/// End the intent on `key`: apply the op a committed transaction `staged`
/// there (the same bytes, down the path a single-range write takes), and
/// remove the intent, at one revision.
fn resolve_one<M: Materializer>(
    store: &mut M,
    key: &[u8],
    staged: Option<&[u8]>,
    now_ms: u64,
) -> Result<(), u8> {
    let mut ik = [0u8; MAX_KEY_LEN];
    let Some(ik_len) = intent_key(&mut ik, key) else {
        return Err(KV_RESULT_INTERNAL);
    };
    batched(store, |s| {
        if let Some(staged) = staged {
            let (&op, body) = staged.split_first().ok_or(KV_RESULT_INTERNAL)?;
            let mut out = [0u8; MAX_VALUE_LEN];
            let (r, n) = apply_mat(s, op, body, &mut out, now_ms);
            // The comparisons passed at prepare, and the coordinator has
            // committed. A refusal for what the op found is its outcome; any
            // other is this participant's, and the resolve is tried again.
            if refused(r, n) && !refused_for_state(r) {
                return Err(r);
            }
        }
        match s.remove(&ik[..ik_len], now_ms) {
            Some(_) => Ok(()),
            None => Err(KV_RESULT_INTERNAL),
        }
    })
}

/// Answer `KV_RESULT_TXN_PENDING`: `key` waits for the transaction whose
/// intent `by` is on it under `ident`. The body says all it takes to settle
/// that intent ([`types::KV_RESULT_TXN_PENDING`]).
pub(crate) fn pending_body(
    out: &mut [u8],
    by: &txn::IntentRecord,
    ident: (u32, u32, u32),
    key: &[u8],
) -> (u8, usize) {
    const HEAD: usize = types::TXN_PENDING_HEAD;
    let Some(out) = out.get_mut(..HEAD + key.len()) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    out[0..16].copy_from_slice(&by.transaction_id.to_le_bytes());
    out[16..32].copy_from_slice(&by.home_range_id);
    out[32..36].copy_from_slice(&by.epoch.to_le_bytes());
    out[36..40].copy_from_slice(&ident.0.to_le_bytes());
    out[40..44].copy_from_slice(&ident.1.to_le_bytes());
    out[44..48].copy_from_slice(&ident.2.to_le_bytes());
    out[48..HEAD].copy_from_slice(&(key.len() as u16).to_le_bytes());
    out[HEAD..].copy_from_slice(key);
    (KV_RESULT_TXN_PENDING, out.len())
}

/// [`pending_body`] under the bound identity.
fn pending_here<M: Materializer>(
    store: &M,
    out: &mut [u8],
    by: &txn::IntentRecord,
    key: &[u8],
) -> (u8, usize) {
    pending_body(out, by, store.key_identity(), key)
}

/// `KV_OP_TXN_PREPARE`: evaluate this participant's comparisons and
/// stage its writes, or vote to abort having staged nothing. A yes answers
/// the floor: the lowest timestamp the transaction may commit at. A failed
/// comparison is `KV_RESULT_CAS_FAILED` and nothing else is: another
/// transaction's intent in the way is `KV_RESULT_TXN_PENDING`, and an op that
/// can never be staged `KV_RESULT_UNSUPPORTED` or `KV_RESULT_TOO_LARGE`.
fn apply_txn_prepare<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    if body.len() < 16 + 16 + 8 + 4 {
        return (KV_RESULT_INTERNAL, 0);
    }
    let mut id_bytes = [0u8; 16];
    id_bytes.copy_from_slice(&body[0..16]);
    let txn_id = u128::from_le_bytes(id_bytes);
    let mut home = [0u8; 16];
    home.copy_from_slice(&body[16..32]);
    let mut off = 32usize;
    let Some(provisional_ts) = read_u64(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    let epoch = u32::from_le_bytes([body[40], body[41], body[42], body[43]]);
    off += 4;
    let txn_body = &body[off..];

    // A zero id or an unleased timestamp is not a transaction. Refuse
    // rather than stage intents no coordinator can be found for.
    if txn_id == 0 || provisional_ts == 0 {
        return (KV_RESULT_INTERNAL, 0);
    }

    // ── Comparisons, against live state ──────────────────────────────
    let mut coff = 0usize;
    let Some(cmp_count) = read_u16(txn_body, &mut coff) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    let mut c = 0u16;
    while c < cmp_count {
        let Some(cmp_op) = read_u8(txn_body, &mut coff) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        let Some(key) = read_key(txn_body, &mut coff) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        let Some(witness) = read_u64(txn_body, &mut coff) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        // A key under someone else's unresolved intent cannot be
        // compared: its value is not yet decided. Refuse, naming it, rather
        // than compare against a value that may be about to change.
        match settle_intent(store, key, now_ms) {
            Ok(Some(by)) if by.transaction_id != txn_id => {
                return pending_here(store, out, &by, key)
            }
            Ok(_) => {}
            Err(r) => return (r, 0),
        }
        let mut scratch = [0u8; MAX_VALUE_LEN];
        let current_rev = match store.get_live(key, now_ms, &mut scratch) {
            GetOutcome::Found { meta, .. } => meta.mod_revision,
            GetOutcome::Absent => 0,
            GetOutcome::TooBig | GetOutcome::Fault => return (KV_RESULT_INTERNAL, 0),
        };
        let ok = match cmp_op {
            TXN_CMP_MOD_EQUAL => current_rev == witness,
            TXN_CMP_MOD_NOT_EQUAL => current_rev != witness,
            TXN_CMP_MOD_GREATER => current_rev > witness,
            TXN_CMP_MOD_LESS => current_rev < witness,
            _ => return (KV_RESULT_INTERNAL, 0),
        };
        if !ok {
            // Vote abort. Nothing staged, so nothing to unwind.
            return (KV_RESULT_CAS_FAILED, 0);
        }
        c += 1;
    }

    // ── Stage the THEN branch ────────────────────────────────────────
    //
    // Only THEN. A cross-range transaction whose comparisons hold takes
    // the THEN branch by construction; the ELSE branch is the
    // single-range conditional form and has no meaning once the
    // coordinator has already decided to prepare.
    let Some(then_count) = read_u16(txn_body, &mut coff) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    // Two passes: prove every op stageable and unconflicted BEFORE
    // writing any intent. Prepare is all-or-nothing within the
    // participant — a partial stage leaves intents that the abort path
    // does not know the keys of.
    let scan_start = coff;
    let mut floor = 0u64;
    let mut intent_hdr = [0u8; txn::INTENT_WIRE_LEN];
    let mut staged = 0u32;
    for pass in 0..2 {
        if pass == 1 {
            // Every other transaction met is settled, and what this command
            // writes is above it. A transaction with intents here already
            // is told a higher floor for these, whose span may have come
            // from a store that closed more; the lower one holds this store
            // back until all are gone.
            floor = provisional_ts.max(store.commit_ts());
            let intent = txn::IntentRecord {
                transaction_id: txn_id,
                home_range_id: home,
                provisional_timestamp: floor,
                epoch,
                kind: txn::IntentKind::Write,
            };
            if intent.encode(&mut intent_hdr).is_none() {
                return (KV_RESULT_INTERNAL, 0);
            }
        }
        let mut soff = scan_start;
        let mut k = 0u16;
        while k < then_count {
            let Some(op_byte) = read_u8(txn_body, &mut soff) else {
                return (KV_RESULT_INTERNAL, 0);
            };
            let Some(blen) = read_u16(txn_body, &mut soff) else {
                return (KV_RESULT_INTERNAL, 0);
            };
            let Some(sub) = txn_body.get(soff..soff + blen as usize) else {
                return (KV_RESULT_INTERNAL, 0);
            };
            soff += blen as usize;
            let Some(key) = txn_op_key(op_byte, sub) else {
                return (KV_RESULT_UNSUPPORTED, 0);
            };
            let mut ik = [0u8; MAX_KEY_LEN];
            let Some(ik_len) = intent_key(&mut ik, key) else {
                return (KV_RESULT_TOO_LARGE, 0);
            };
            if pass == 0 {
                // Write-write conflict: someone else's intent already
                // shadows this key. First writer wins.
                match settle_intent(store, key, now_ms) {
                    Ok(Some(by)) if by.transaction_id != txn_id => {
                        return pending_here(store, out, &by, key)
                    }
                    Ok(_) => {}
                    Err(r) => return (r, 0),
                }
            } else {
                let total = txn::INTENT_WIRE_LEN + 1 + sub.len();
                if total > MAX_VALUE_LEN {
                    return (KV_RESULT_TOO_LARGE, 0);
                }
                let mut val = [0u8; MAX_VALUE_LEN];
                val[..txn::INTENT_WIRE_LEN].copy_from_slice(&intent_hdr);
                val[txn::INTENT_WIRE_LEN] = op_byte;
                val[txn::INTENT_WIRE_LEN + 1..total].copy_from_slice(sub);
                let ik = &ik[..ik_len];
                let mut probe = [0u8; MAX_VALUE_LEN];
                let old = match store.get_live(ik, now_ms, &mut probe) {
                    GetOutcome::Found { meta, .. } => Some(meta),
                    GetOutcome::Absent => None,
                    GetOutcome::TooBig | GetOutcome::Fault => return (KV_RESULT_INTERNAL, 0),
                };
                let wrote = store.write(ik, &val[..total], old.as_ref(), Attrs::NONE);
                if !wrote {
                    return (KV_RESULT_INTERNAL, 0);
                }
                staged += u32::from(old.is_none());
            }
            k += 1;
        }
    }

    if staged > 0 {
        let Some(mut floors) = load_floors(store) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        if let Some(f) = floors.find(txn_id) {
            f.intents = f.intents.saturating_add(staged);
        } else {
            let Some(f) = floors.held.get_mut(floors.n) else {
                return (KV_RESULT_QUOTA, 0);
            };
            *f = Floor {
                txn: txn_id,
                at: floor,
                intents: staged,
            };
            floors.n += 1;
        }
        if store_floors(store, &floors).is_none() {
            return (KV_RESULT_INTERNAL, 0);
        }
    }
    let Some(b) = out.get_mut(..8) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    b.copy_from_slice(&floor.to_le_bytes());
    (KV_RESULT_OK, 8)
}

/// `KV_OP_TXN_RESOLVE`: make staged intents real, or drop them.
fn apply_txn_resolve<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    if body.len() < 16 + 16 + 4 + 1 + 8 + 2 {
        return (KV_RESULT_INTERNAL, 0);
    }
    let mut id_bytes = [0u8; 16];
    id_bytes.copy_from_slice(&body[0..16]);
    let txn_id = u128::from_le_bytes(id_bytes);
    let mut home = [0u8; 16];
    home.copy_from_slice(&body[16..32]);
    let epoch = u32::from_le_bytes([body[32], body[33], body[34], body[35]]);
    let committed = body[36] != 0;
    // The transaction's MVCC commit timestamp: every
    // version a committed resolve materializes carries it, so a
    // multi-range transaction's events share one timestamp on the
    // change feed regardless of which range resolved when.
    let commit_ts = u64::from_le_bytes([
        body[37], body[38], body[39], body[40], body[41], body[42], body[43], body[44],
    ]);
    let mut off = 45usize;
    let Some(key_count) = read_u16(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };

    // Committed, the staged ops materialize under the TRANSACTION's commit
    // timestamp, not the resolve command's own — the stamp that makes
    // intents ordinary records with the right MVCC identity. Aborted, the
    // intents are only removed.
    if committed {
        let Some(at) = written_at(store, txn_id, commit_ts) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        store.set_commit_ts(at);
    }

    let mut resolved: u32 = 0;
    let mut k = 0u16;
    while k < key_count {
        let Some(key) = read_key(body, &mut off) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        let mut ik = [0u8; MAX_KEY_LEN];
        let Some(ik_len) = intent_key(&mut ik, key) else {
            return (KV_RESULT_INTERNAL, 0);
        };
        let mut val = [0u8; MAX_VALUE_LEN];
        let vlen = match store.get_live(&ik[..ik_len], now_ms, &mut val) {
            GetOutcome::Found { value_len, .. } => value_len,
            // No intent: already resolved, or never staged here.
            // Resolution is retried until acked, so this is the
            // expected steady state of a redelivery, not an error.
            GetOutcome::Absent => {
                k += 1;
                continue;
            }
            GetOutcome::TooBig | GetOutcome::Fault => return (KV_RESULT_INTERNAL, 0),
        };
        let Some(rec) = val
            .get(..txn::INTENT_WIRE_LEN)
            .and_then(txn::IntentRecord::decode)
        else {
            return (KV_RESULT_INTERNAL, 0);
        };
        // Identity before outcome. An intent belonging to a different
        // transaction, or to a different incarnation of this one, is
        // LEFT IN PLACE: resolving it would decide someone else's
        // transaction from this one's authority.
        if rec.transaction_id != txn_id || rec.home_range_id != home || rec.epoch != epoch {
            k += 1;
            continue;
        }
        let staged = val.get(txn::INTENT_WIRE_LEN..vlen).filter(|_| committed);
        if let Err(r) = resolve_one(store, key, staged, now_ms) {
            return (r, 0);
        }
        resolved += 1;
        k += 1;
    }

    if out.len() < 8 || (resolved > 0 && release_floor(store, txn_id, resolved).is_none()) {
        return (KV_RESULT_INTERNAL, 0);
    }
    out[0..8].copy_from_slice(&i64::from(resolved).to_le_bytes());
    (KV_RESULT_INTEGER, 8)
}

/// `KV_OP_TXN_RECORD`: write or advance the home transaction record, as
/// [`txn::admit_record`] rules. The answer, a refusal too, says what the
/// record now is ([`types::KV_OP_TXN_RECORD`]); it is empty when there is
/// none, except to an abort, which is told that is what the transaction is.
fn apply_txn_record<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    let Some(incoming) = txn::TransactionRecord::decode(body) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    // Nobody could finish such a transaction for a coordinator that died.
    if incoming.status == txn::TxnStatus::Pending && incoming.key_at(0).is_none() {
        return (KV_RESULT_UNSUPPORTED, 0);
    }
    let mut rk = [0u8; MAX_KEY_LEN];
    let rk_len = txn_record_key(&mut rk, incoming.transaction_id);
    let rk = &rk[..rk_len];

    let mut cur = [0u8; MAX_VALUE_LEN];
    let existing = match store.get_live(rk, now_ms, &mut cur) {
        GetOutcome::Found { value_len, meta } => {
            match txn::TransactionRecord::decode(&cur[..value_len]) {
                Some(r) => Some((r, meta)),
                None => return (KV_RESULT_INTERNAL, 0),
            }
        }
        GetOutcome::Absent => None,
        GetOutcome::TooBig | GetOutcome::Fault => return (KV_RESULT_INTERNAL, 0),
    };

    let say = |out: &mut [u8], r: &txn::TransactionRecord| match out
        .get_mut(..types::TXN_RECORD_ANSWER_LEN)
    {
        Some(b) => {
            b[0] = r.status as u8;
            b[1..9].copy_from_slice(&r.time_left(now_ms).to_le_bytes());
            b[9..17].copy_from_slice(&r.provisional_commit_timestamp.to_le_bytes());
            b[17..].copy_from_slice(&r.opened_at.to_le_bytes());
            types::TXN_RECORD_ANSWER_LEN
        }
        None => 0,
    };
    // This is where `Committed → Aborted` dies, and `Aborted → Committed`:
    // a stale retry, an abort for a transaction that decided in time and a
    // coordinator overtaken by one all arrive here and all bounce. The
    // answer is how a coordinator learns the decision it has to carry out.
    let prev = existing.as_ref().map(|(r, _)| r);
    let next = match txn::admit_record(prev, &incoming, now_ms, store.op_revision()) {
        txn::Admitted::Hold(next) => next,
        txn::Admitted::Refuse => {
            return (KV_RESULT_CAS_FAILED, prev.map_or(0, |r| say(out, r)));
        }
        txn::Admitted::Nothing => {
            let aborted = incoming.status == txn::TxnStatus::Aborted;
            let Some(b) = out.get_mut(..types::TXN_RECORD_ANSWER_LEN) else {
                return (KV_RESULT_INTERNAL, 0);
            };
            b.fill(0);
            b[0] = txn::TxnStatus::Aborted as u8;
            return (KV_RESULT_OK, if aborted { b.len() } else { 0 });
        }
        txn::Admitted::Delete => {
            // Not `remove_noted`: no client wrote this key, so none is told
            // that it went.
            return match store.remove(rk, now_ms) {
                Some(_) => (KV_RESULT_OK, 0),
                None => (KV_RESULT_INTERNAL, 0),
            };
        }
    };
    let mut enc = [0u8; txn::TXN_RECORD_MAX_WIRE_LEN];
    let Some(n) = next.encode(&mut enc) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    let old = existing.map(|(_, m)| m);
    if !store.write(rk, &enc[..n], old.as_ref(), Attrs::kept(old.as_ref())) {
        return (KV_RESULT_INTERNAL, 0);
    }
    (KV_RESULT_OK, say(out, &next))
}

// ── Exactly-once execution under a caller identity ────────────────────

/// Keyspace holding idempotency records, keyed by the caller's identity.
pub const KS_IDEMPOTENCY: u32 = 0x800D_0003;

/// Build `KS_IDEMPOTENCY || idempotency_key`.
fn idempotency_key_bytes(out: &mut [u8; MAX_KEY_LEN], id: u64) -> usize {
    out[0..KEYSPACE_PREFIX_LEN].copy_from_slice(&KS_IDEMPOTENCY.to_be_bytes());
    out[KEYSPACE_PREFIX_LEN..KEYSPACE_PREFIX_LEN + 8].copy_from_slice(&id.to_le_bytes());
    KEYSPACE_PREFIX_LEN + 8
}

/// `KV_OP_IDEMPOTENT`: run the inner op exactly once for this identity.
///
/// The record is written AFTER the mutation and in the same apply, so
/// the two are one replicated decision. Writing it first would let a
/// crash between the two suppress an op that never ran — which turns a
/// lost reply into a lost write, the failure this op exists to prevent.
fn apply_idempotent<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    let mut off = 0usize;
    let Some(id) = read_u64(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    let Some(&inner_op) = body.get(off) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    off += 1;
    let Some(inner) = body.get(off..) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    // A zero identity is not an identity. Refuse rather than collapse
    // every unidentified caller onto one record, which would make the
    // first such op suppress all the others.
    if id == 0 {
        return (KV_RESULT_INTERNAL, 0);
    }

    let mut ik = [0u8; MAX_KEY_LEN];
    let ik_len = idempotency_key_bytes(&mut ik, id);
    let mut rbuf = [0u8; txn::IDEMPOTENCY_RECORD_WIRE_LEN];
    match store.get_live(&ik[..ik_len], now_ms, &mut rbuf) {
        GetOutcome::Found { value_len, .. } => {
            // Already committed under this identity. Replay the answer
            // and do NOT re-execute.
            let Some(rec) = txn::IdempotencyRecord::decode(&rbuf[..value_len]) else {
                return (KV_RESULT_INTERNAL, 0);
            };
            return (rec.result, 0);
        }
        GetOutcome::Absent => {}
        GetOutcome::TooBig | GetOutcome::Fault => return (KV_RESULT_INTERNAL, 0),
    }

    let (result, len) = apply_mat(store, inner_op, inner, out, now_ms);
    // Record only what happened. A refused op did nothing, and its retry
    // is a first try: it may succeed, and takes effect once.
    if refused(result, len) {
        return (result, len);
    }
    let rec = txn::IdempotencyRecord {
        idempotency_key: id,
        committed_revision: store.revision(),
        result,
    };
    let mut enc = [0u8; txn::IDEMPOTENCY_RECORD_WIRE_LEN];
    if rec.encode(&mut enc).is_none() || !store.write(&ik[..ik_len], &enc, None, Attrs::NONE) {
        return (KV_RESULT_INTERNAL, 0);
    }
    (result, len)
}

/// `KV_OP_IDEMPOTENT_LOOKUP`: read an idempotency identity WITHOUT running
/// anything. The rediscovery route — a caller that lost its reply
/// but kept its intent asks whether the mutation committed, and is told
/// `Committed`/`DidNotHappen`/`Indeterminate` rather than made to re-submit
/// the whole op to find out. Purely read-only; writes no record.
fn apply_idempotent_lookup<M: Materializer>(
    store: &mut M,
    body: &[u8],
    out: &mut [u8],
    now_ms: u64,
) -> (u8, usize) {
    let mut off = 0usize;
    let Some(id) = read_u64(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    let Some(identity_revision) = read_u64(body, &mut off) else {
        return (KV_RESULT_INTERNAL, 0);
    };
    // A zero identity is not an identity — the same refusal the capture
    // path makes, for the same reason (every unidentified caller would
    // collapse onto one record).
    if id == 0 {
        return (KV_RESULT_INTERNAL, 0);
    }

    let mut ik = [0u8; MAX_KEY_LEN];
    let ik_len = idempotency_key_bytes(&mut ik, id);
    let mut rbuf = [0u8; txn::IDEMPOTENCY_RECORD_WIRE_LEN];
    let record = match store.get_live(&ik[..ik_len], now_ms, &mut rbuf) {
        GetOutcome::Found { value_len, .. } => {
            match txn::IdempotencyRecord::decode(&rbuf[..value_len]) {
                Some(rec) => Some(rec),
                None => return (KV_RESULT_INTERNAL, 0),
            }
        }
        GetOutcome::Absent => None,
        GetOutcome::TooBig | GetOutcome::Fault => return (KV_RESULT_INTERNAL, 0),
    };

    // The reclaim floor — NOT the read horizon — is what separates a
    // truthful "did not happen" from the honest "I can no longer tell".
    let outcome = txn::interpret_lookup(record.as_ref(), identity_revision, store.reclaim_floor());
    match outcome.encode(out) {
        Some(n) => (KV_RESULT_IDEMPOTENT_LOOKUP, n),
        None => (KV_RESULT_INTERNAL, 0),
    }
}
