//! index_backfill — the online index backfill worker.
//!
//! Completes indexes created over POPULATED tables. `CREATE INDEX` on
//! such a table writes its descriptor at `SchemaPhase::Backfilling`:
//! from that phase on, every writer maintains the index inside its own
//! transaction (`write_insert_allowed`), while readers refuse it
//! (`read_allowed` is `Public` only — an index that
//! has not reached exactness must not serve). This worker's whole job
//! is to make the pre-existing rows catch up and then flip the phase.
//!
//! ## Writers do not wait for it
//!
//! Rows change while the walk is under way, and the writer that changes
//! one maintains its entry. Two things keep the worker from undoing that:
//!
//! - An entry is written only if its row is still the version the scan
//!   read. Entry and comparison are one transaction, so an entry for a
//!   value an UPDATE has replaced, or for a row a DELETE has removed, is
//!   never written: the transaction fails and the span is read again.
//! - The walk resumes by key, not by the store's cursor
//!   (`common/span_walk.rs`), so rows inserted or deleted behind it do
//!   not move it past one it has not indexed. The key is persisted in
//!   `KS_RELATIONAL_JOB` after every span, and a crash resumes there.
//!
//! `DROP INDEX` deletes the descriptor first and the entries after. The
//! worker looks for the descriptor after every span and publishes only
//! over one that is still there; when it is gone it deletes the entries
//! it may have written behind the drop, and stops.
//!
//! ## One index at a time
//!
//! The catalog poll picks the first Backfilling index and drives it to
//! Public before looking again. Serial by design, like the executor
//! and the supervisor: bounded memory, no interleaving to reason
//! about, and index builds are rare operator-initiated events.

#![no_std]
use core::ffi::c_void;

use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;

#[path = "../../common/types.rs"]
pub mod types;

#[path = "../../common/wire.rs"]
pub mod wire;

// One mount chain: sql_exec → sql_core → relational (→ db_ops), the
// same rule every relational consumer follows.
#[path = "../../common/sql_exec.rs"]
pub mod sql_exec;

#[path = "../../common/telemetry.rs"]
pub mod telemetry;

#[path = "../../common/envelope.rs"]
pub mod envelope;
use envelope::{read_envelope, Inbox, ENVELOPE_HDR};

#[path = "../../../target/fluxor/clustor-common/wake.rs"]
pub mod wake;
use wake::Wake;

#[path = "../../common/kv_txn.rs"]
pub mod kv_txn;
use kv_txn::TxnBody;

#[path = "../../common/span_walk.rs"]
pub mod span_walk;
use span_walk::{Page, SpanWalk};

use sql_exec::relational::{self, IndexDescriptor, ObjectKind, TableDescriptor, Value};
use sql_exec::{kv_key, prefix_successor};
use types::{
    KV_OP_DELETE, KV_OP_GET, KV_OP_PUT, KV_OP_RANGE_SCAN, KV_OP_TXN, KV_RESULT_NOT_FOUND,
    KV_RESULT_OK, KV_RESULT_RANGE, KV_RESULT_TXN, PROTO_INTERNAL_JOB,
};
use wire::{MSG_KV_PENDING, MSG_KV_REQUEST, MSG_KV_RESPONSE};

const _: () = assert!(
    kv_txn::CMP_MOD_GREATER == types::TXN_CMP_MOD_GREATER
        && kv_txn::CMP_MOD_LESS == types::TXN_CMP_MOD_LESS
        && kv_txn::OP_PUT == KV_OP_PUT
        && kv_txn::OP_DELETE == KV_OP_DELETE
        && kv_txn::KV_BODY_MAX == wire::KV_REQUEST_PAYLOAD_MAX - KV_REQ_HEAD
);

// ── Capacities ───────────────────────────────────────────────────────

/// Database id (single-database composition, like the executor).
const DATABASE_ID: u32 = 0;

/// Rows asked for per page.
const PAGE_LIMIT: u16 = 16;

/// Index descriptors asked for per catalog page.
const CATALOG_PAGE: u16 = 32;

/// Catalog poll cadence while idle, ms.
const POLL_MS: u64 = 1000;

/// How long a reply is waited for before the step is given up and taken
/// again from the durable key. A request or its reply can be lost, and
/// nothing else would ever move the worker on. Above any round trip the
/// store is still working on: it says so (`MSG_KV_PENDING`), which starts
/// the wait again.
const REPLY_TIMEOUT_MS: u64 = 10_000;

/// Longest KV key read or written.
const MAX_KV_KEY: usize = span_walk::SPAN_KEY_MAX;
const _: () = assert!(MAX_KV_KEY > sql_exec::KEYSPACE_PREFIX_LEN + relational::MAX_PRIMARY_KEY_LEN);

/// A request, with its envelope header.
const ENV_BUF: usize = ENVELOPE_HDR + wire::KV_REQUEST_PAYLOAD_MAX;

// ── States ───────────────────────────────────────────────────────────

const S_IDLE: u8 = 0; // waiting out the poll interval
const S_CATALOG: u8 = 1; // catalog page in flight
const S_TDESCR: u8 = 2; // table descriptor read in flight
const S_JOB: u8 = 3; // resume-key read in flight
const S_SCAN: u8 = 4; // row page in flight
const S_ENTRY: u8 = 5; // one transaction of entries in flight
const S_CHECK: u8 = 6; // is the descriptor still there, after a span
const S_SAVE: u8 = 7; // resume-key persist in flight
const S_PUBLISH: u8 = 8; // descriptor flip to Public in flight
const S_CLEANUP: u8 = 9; // resume-key delete in flight
const S_SWEEP: u8 = 10; // page of a dropped index's entries in flight
const S_SWEEP_DEL: u8 = 11; // their deletion in flight

#[repr(C)]
struct BfState {
    syscalls: *const SyscallTable,
    kv_in: i32,
    /// `kv_in`'s envelope reading (`common/envelope.rs`).
    kv_inbox: Inbox,
    kv_out: i32,

    state: u8,
    last_poll_ms: u64,
    corr: u64,
    /// When the request in flight was sent, or the store last said it was
    /// working on it.
    sent_ms: u64,
    /// A request in `env[..unsent]` the channel has not taken yet.
    unsent: usize,

    /// The index being built and its table.
    d: IndexDescriptor,
    td: TableDescriptor,
    walk: SpanWalk,
    /// Cursor of the catalog or sweep page in flight.
    cursor: u64,
    /// The row page being indexed — every row of the walk's span — as the
    /// scan answered it, the store revision it was read at, and how far
    /// the entries have got.
    page: [u8; wire::KV_RESPONSE_BODY_MAX],
    page_len: usize,
    page_at: usize,
    page_left: u16,
    page_revision: u64,
    batch_rows: u16,
    txn: TxnBody,

    env: [u8; ENV_BUF],
    /// An envelope read whole.
    scratch: [u8; ENVELOPE_HDR + wire::FRAME_PAYLOAD_MAX],

    m_indexed: u64,
    m_published: u64,
    m_errors: u64,
    /// `dev_millis` of the last counters emit.
    counters_ms: u64,
    logged_fault: u8,
}

impl BfState {
    fn init(&mut self, sys: *const SyscallTable) {
        self.syscalls = sys;
        self.kv_in = -1;
        self.kv_inbox = Inbox::new();
        self.kv_out = -1;
        self.state = S_IDLE;
        self.last_poll_ms = 0;
        self.corr = 0;
        self.d = IndexDescriptor::EMPTY;
        self.td = TableDescriptor::EMPTY;
        self.sent_ms = 0;
        self.unsent = 0;
        self.walk = SpanWalk::EMPTY;
        self.cursor = 0;
        self.page_len = 0;
        self.page_at = 0;
        self.page_left = 0;
        self.page_revision = 0;
        self.batch_rows = 0;
        self.txn.clear();
        self.m_indexed = 0;
        self.m_published = 0;
        self.m_errors = 0;
        self.counters_ms = 0;
        self.logged_fault = 0;
    }
}

// ── KV plumbing (executor pattern) ───────────────────────────────────

/// Fixed head of a `MSG_KV_REQUEST` payload, up to its body.
const KV_REQ_HEAD: usize = 18;
const BODY_AT: usize = wire::ENVELOPE_HDR + KV_REQ_HEAD;

/// Send the request whose body is staged at `env[BODY_AT..]` and wait in
/// `next` for its reply. One the channel cannot take now is kept and
/// written by [`flush`].
fn kv_send(bf: &mut BfState, op: u8, body_len: usize, next: u8) {
    if BODY_AT + body_len > bf.env.len() {
        fault(bf, b"[ixbf] request too long");
        return;
    }
    bf.corr = bf.corr.wrapping_add(1).max(1);
    let payload = KV_REQ_HEAD + body_len;
    bf.env[0] = MSG_KV_REQUEST;
    bf.env[1..3].copy_from_slice(&(payload as u16).to_le_bytes());
    let at = wire::ENVELOPE_HDR;
    bf.env[at..at + 8].copy_from_slice(&bf.corr.to_le_bytes());
    bf.env[at + 8] = PROTO_INTERNAL_JOB;
    bf.env[at + 9..at + 13].copy_from_slice(&0u32.to_le_bytes());
    bf.env[at + 13] = 0;
    bf.env[at + 14] = 0;
    bf.env[at + 15] = op;
    bf.env[at + 16..at + 18].copy_from_slice(&(body_len as u16).to_le_bytes());
    bf.unsent = at + payload;
    bf.state = next;
    if !bf.syscalls.is_null() {
        bf.sent_ms = unsafe { dev_millis(&*bf.syscalls) };
    }
    flush(bf);
}

/// Write the held request, if there is one and the channel has room.
fn flush(bf: &mut BfState) {
    if bf.unsent == 0 || bf.syscalls.is_null() {
        return;
    }
    unsafe {
        let sys = &*bf.syscalls;
        if (sys.channel_write)(bf.kv_out, bf.env.as_mut_ptr(), bf.unsent) == bf.unsent as i32 {
            bf.unsent = 0;
        }
    }
}

fn stage_get(bf: &mut BfState, key: &[u8]) -> Option<usize> {
    let need = 2 + key.len();
    if BODY_AT + need > bf.env.len() {
        return None;
    }
    bf.env[BODY_AT..BODY_AT + 2].copy_from_slice(&(key.len() as u16).to_le_bytes());
    bf.env[BODY_AT + 2..BODY_AT + need].copy_from_slice(key);
    Some(need)
}

fn stage_put(bf: &mut BfState, key: &[u8], value: &[u8]) -> Option<usize> {
    let need = 2 + key.len() + 4 + value.len() + 1 + 8;
    if BODY_AT + need > bf.env.len() {
        return None;
    }
    let mut p = BODY_AT;
    bf.env[p..p + 2].copy_from_slice(&(key.len() as u16).to_le_bytes());
    p += 2;
    bf.env[p..p + key.len()].copy_from_slice(key);
    p += key.len();
    bf.env[p..p + 4].copy_from_slice(&(value.len() as u32).to_le_bytes());
    p += 4;
    bf.env[p..p + value.len()].copy_from_slice(value);
    p += value.len();
    bf.env[p] = 0;
    p += 1;
    bf.env[p..p + 8].copy_from_slice(&0u64.to_le_bytes());
    Some(need)
}

fn stage_scan(
    bf: &mut BfState,
    start: &[u8],
    end: &[u8],
    cursor: u64,
    limit: u16,
) -> Option<usize> {
    let need = 2 + start.len() + 2 + end.len() + 10;
    if BODY_AT + need > bf.env.len() {
        return None;
    }
    let mut p = BODY_AT;
    bf.env[p..p + 2].copy_from_slice(&(start.len() as u16).to_le_bytes());
    p += 2;
    bf.env[p..p + start.len()].copy_from_slice(start);
    p += start.len();
    bf.env[p..p + 2].copy_from_slice(&(end.len() as u16).to_le_bytes());
    p += 2;
    bf.env[p..p + end.len()].copy_from_slice(end);
    p += end.len();
    bf.env[p..p + 8].copy_from_slice(&cursor.to_le_bytes());
    p += 8;
    bf.env[p..p + 2].copy_from_slice(&limit.to_le_bytes());
    Some(need)
}

fn stage_delete_one(bf: &mut BfState, key: &[u8]) -> Option<usize> {
    let need = 2 + 2 + key.len();
    if BODY_AT + need > bf.env.len() {
        return None;
    }
    bf.env[BODY_AT..BODY_AT + 2].copy_from_slice(&1u16.to_le_bytes());
    bf.env[BODY_AT + 2..BODY_AT + 4].copy_from_slice(&(key.len() as u16).to_le_bytes());
    bf.env[BODY_AT + 4..BODY_AT + need].copy_from_slice(key);
    Some(need)
}

// ── Keys ─────────────────────────────────────────────────────────────

fn catalog_index_bounds(start: &mut [u8], end: &mut [u8]) -> Option<(usize, usize)> {
    let mut body = [0u8; 5];
    body[0..4].copy_from_slice(&DATABASE_ID.to_be_bytes());
    body[4] = ObjectKind::Index as u8;
    let sn = kv_key(start, relational::KS_RELATIONAL_CATALOG, &body)?;
    let en = prefix_successor(&start[..sn], end)?;
    Some((sn, en))
}

fn index_descr_key(out: &mut [u8], index_id: u32) -> Option<usize> {
    let mut body = [0u8; relational::CATALOG_KEY_LEN];
    let n = relational::encode_catalog_key(&mut body, DATABASE_ID, ObjectKind::Index, index_id)?;
    kv_key(out, relational::KS_RELATIONAL_CATALOG, &body[..n])
}

fn table_descr_key(out: &mut [u8], table_id: u32) -> Option<usize> {
    let mut body = [0u8; relational::CATALOG_KEY_LEN];
    let n = relational::encode_catalog_key(&mut body, DATABASE_ID, ObjectKind::Table, table_id)?;
    kv_key(out, relational::KS_RELATIONAL_CATALOG, &body[..n])
}

fn job_key(out: &mut [u8], index_id: u32) -> Option<usize> {
    let mut body = [0u8; 8];
    let n = relational::encode_job_key(&mut body, u64::from(index_id))?;
    kv_key(out, relational::KS_RELATIONAL_JOB, &body[..n])
}

fn table_bounds(table_id: u32, start: &mut [u8], end: &mut [u8]) -> Option<(usize, usize)> {
    let mut body = [0u8; relational::TABLE_ID_LEN];
    let bn = relational::encode_table_prefix(&mut body, table_id)?;
    let sn = kv_key(start, relational::KS_RELATIONAL_TABLE, &body[..bn])?;
    let en = prefix_successor(&start[..sn], end)?;
    Some((sn, en))
}

/// The span of one index's entries.
fn entry_bounds(index_id: u32, start: &mut [u8], end: &mut [u8]) -> Option<(usize, usize)> {
    let sn = kv_key(
        start,
        relational::KS_RELATIONAL_INDEX,
        &index_id.to_be_bytes(),
    )?;
    let en = prefix_successor(&start[..sn], end)?;
    Some((sn, en))
}

/// One `[klen:u16][key][vlen:u32][value]` record of a scan answer, and
/// the offset of the one after it.
fn scan_record(page: &[u8], at: usize) -> Option<(&[u8], &[u8], usize)> {
    let klen = u16::from_le_bytes(page.get(at..at + 2)?.try_into().ok()?) as usize;
    let key = page.get(at + 2..at + 2 + klen)?;
    let voff = at + 2 + klen;
    let vlen = u32::from_le_bytes(page.get(voff..voff + 4)?.try_into().ok()?) as usize;
    let next = (voff + 4).checked_add(vlen)?;
    Some((key, page.get(voff + 4..next)?, next))
}

/// The cursor and record count a scan answer begins with.
fn scan_head(body: &[u8]) -> Option<(u64, u16)> {
    let cursor = u64::from_le_bytes(body.get(0..8)?.try_into().ok()?);
    let count = u16::from_le_bytes(body.get(8..10)?.try_into().ok()?);
    Some((cursor, count))
}

/// Offset of a scan answer's first record.
const SCAN_HEAD: usize = 10;

// ── The pump ─────────────────────────────────────────────────────────

/// GET one key, for `next` to act on.
fn send_get(bf: &mut BfState, key: Option<usize>, buf: &[u8], next: u8) {
    match key.and_then(|n| stage_get(bf, &buf[..n])) {
        Some(bn) => kv_send(bf, KV_OP_GET, bn, next),
        None => fault(bf, b"[ixbf] key"),
    }
}

fn fault(bf: &mut BfState, what: &[u8]) {
    // Faults return to polling: the next poll retries from the durable
    // key. Counted so a stuck build is visible, not silent.
    bf.state = S_IDLE;
    bf.unsent = 0;
    bf.m_errors = bf.m_errors.wrapping_add(1);
    if bf.logged_fault == 0 {
        bf.logged_fault = 1;
        unsafe {
            if !bf.syscalls.is_null() {
                dev_log(&*bf.syscalls, 3, what.as_ptr(), what.len());
            }
        }
    }
}

/// Ask for the catalog page at `cursor`, of every index descriptor.
fn send_catalog_scan(bf: &mut BfState, cursor: u64) {
    let mut start = [0u8; MAX_KV_KEY];
    let mut end = [0u8; MAX_KV_KEY];
    let staged = catalog_index_bounds(&mut start, &mut end)
        .and_then(|(sn, en)| stage_scan(bf, &start[..sn], &end[..en], cursor, CATALOG_PAGE));
    match staged {
        Some(bn) => kv_send(bf, KV_OP_RANGE_SCAN, bn, S_CATALOG),
        None => fault(bf, b"[ixbf] catalog bounds"),
    }
}

fn on_catalog(bf: &mut BfState, result: u8, body: &[u8]) {
    let Some((cursor, count)) = scan_head(body).filter(|_| result == KV_RESULT_RANGE) else {
        fault(bf, b"[ixbf] catalog scan failed");
        return;
    };
    let mut at = SCAN_HEAD;
    for _ in 0..count {
        let Some((_, rec, next)) = scan_record(body, at) else {
            fault(bf, b"[ixbf] catalog page corrupt");
            return;
        };
        at = next;
        let Some(d) = IndexDescriptor::decode(rec) else {
            continue;
        };
        if d.phase == relational::SchemaPhase::Backfilling {
            bf.d = d;
            // Need the table's descriptor for column types.
            let mut key = [0u8; MAX_KV_KEY];
            let kn = table_descr_key(&mut key, d.table_id);
            send_get(bf, kn, &key, S_TDESCR);
            return;
        }
    }
    if cursor != 0 {
        send_catalog_scan(bf, cursor);
    } else {
        bf.state = S_IDLE; // nothing to build
    }
}

fn on_tdescr(bf: &mut BfState, result: u8, body: &[u8]) {
    if result != KV_RESULT_OK {
        fault(bf, b"[ixbf] table descriptor missing");
        return;
    }
    let Some(td) = TableDescriptor::decode(body) else {
        fault(bf, b"[ixbf] table descriptor corrupt");
        return;
    };
    bf.td = td;
    // Resume point, if any.
    let mut key = [0u8; MAX_KV_KEY];
    let kn = job_key(&mut key, bf.d.index_id);
    send_get(bf, kn, &key, S_JOB);
}

/// The resume point: the key everything below is indexed, or none.
fn on_job(bf: &mut BfState, result: u8, body: &[u8]) {
    if result != KV_RESULT_OK && result != KV_RESULT_NOT_FOUND {
        fault(bf, b"[ixbf] job read failed");
        return;
    }
    let mut start = [0u8; MAX_KV_KEY];
    let mut end = [0u8; MAX_KV_KEY];
    let begun = table_bounds(bf.d.table_id, &mut start, &mut end).is_some_and(|(sn, en)| {
        // Only a key of this table is a place to resume in it.
        let resume = result == KV_RESULT_OK && body >= &start[..sn] && body < &end[..en];
        let from = if resume { body } else { &start[..sn] };
        bf.walk.begin(from, &end[..en])
    });
    if begun {
        send_row_scan(bf);
    } else {
        fault(bf, b"[ixbf] table bounds");
    }
}

fn send_row_scan(bf: &mut BfState) {
    let mut start = [0u8; MAX_KV_KEY];
    let mut end = [0u8; MAX_KV_KEY];
    let (lo, hi, cursor) = bf.walk.request();
    let (sn, en) = (lo.len(), hi.len());
    start[..sn].copy_from_slice(lo);
    end[..en].copy_from_slice(hi);
    match stage_scan(bf, &start[..sn], &end[..en], cursor, PAGE_LIMIT) {
        Some(bn) => kv_send(bf, KV_OP_RANGE_SCAN, bn, S_SCAN),
        None => fault(bf, b"[ixbf] scan stage"),
    }
}

fn on_scan(bf: &mut BfState, result: u8, revision: u64, body: &[u8]) {
    // A page answered at no revision has nothing to hold its rows to.
    let head = scan_head(body).filter(|_| result == KV_RESULT_RANGE && revision != 0);
    let Some((cursor, count)) = head.filter(|_| body.len() <= bf.page.len()) else {
        fault(bf, b"[ixbf] row scan failed");
        return;
    };
    let mut keys = [(0usize, 0usize); PAGE_LIMIT as usize];
    if count > PAGE_LIMIT {
        fault(bf, b"[ixbf] row page too long");
        return;
    }
    let mut at = SCAN_HEAD;
    for slot in &mut keys[..count as usize] {
        let Some((key, _, next)) = scan_record(body, at) else {
            fault(bf, b"[ixbf] row page corrupt");
            return;
        };
        *slot = (at + 2, key.len());
        at = next;
    }
    let verdict = bf.walk.on_page(cursor, count as usize, |i| {
        let (at, len) = keys[i];
        &body[at..at + len]
    });
    match verdict {
        Page::Again => send_row_scan(bf),
        Page::Unusable => fault(bf, b"[ixbf] row key too long"),
        Page::Whole => {
            bf.page[..body.len()].copy_from_slice(body);
            bf.page_len = body.len();
            bf.page_at = SCAN_HEAD;
            bf.page_left = count;
            bf.page_revision = revision;
            send_entries(bf);
        }
    }
}

/// Write the entries of the page's next rows, as many as one transaction
/// holds, each on condition that its row is unchanged; or, past the last,
/// look whether the index still exists.
fn send_entries(bf: &mut BfState) {
    bf.txn.clear();
    bf.batch_rows = 0;
    while bf.page_left > 0 {
        let mark = bf.txn.mark();
        match add_entry(bf) {
            Ok(Some(next)) => {
                bf.page_at = next;
                bf.page_left -= 1;
                bf.batch_rows += 1;
            }
            Ok(None) if bf.batch_rows > 0 => {
                bf.txn.rewind(mark);
                break;
            }
            Ok(None) => {
                fault(bf, b"[ixbf] entry too long");
                return;
            }
            Err(what) => {
                fault(bf, what);
                return;
            }
        }
    }
    if bf.batch_rows > 0 {
        send_txn(bf, S_ENTRY);
        return;
    }
    let mut key = [0u8; MAX_KV_KEY];
    let kn = index_descr_key(&mut key, bf.d.index_id);
    send_get(bf, kn, &key, S_CHECK);
}

/// Add the entry of the row at `page_at`: the offset of the row after it,
/// or `None` when it does not fit.
fn add_entry(bf: &mut BfState) -> Result<Option<usize>, &'static [u8]> {
    let (row_key, row, next) =
        scan_record(&bf.page[..bf.page_len], bf.page_at).ok_or(&b"[ixbf] page corrupt"[..])?;
    // The row's PRIMARY KEY is its user-key body (past the keyspace).
    let pk = row_key
        .get(sql_exec::KEYSPACE_PREFIX_LEN..)
        .ok_or(&b"[ixbf] page corrupt"[..])?;
    let col =
        bf.d.key_columns()
            .first()
            .and_then(|&id| bf.td.column(id))
            .ok_or(&b"[ixbf] column gone"[..])?;
    let value = match relational::row_lookup(row, col.column_id, col.ty) {
        Some(relational::ColumnLookup::Present(v)) => v,
        Some(relational::ColumnLookup::Absent) => Value::Null,
        None => return Err(b"[ixbf] row corrupt"),
    };
    let mut val = [0u8; relational::MAX_INDEX_VALUE_LEN];
    let vn = relational::encode_index_value(&mut val, &[col.ty], &[value])
        .ok_or(&b"[ixbf] value encode"[..])?;
    let mut body = [0u8; MAX_KV_KEY];
    let mut key = [0u8; MAX_KV_KEY];
    let kn = relational::index_user_key(bf.d.index_id, &val[..vn], pk, &mut body)
        .and_then(|n| kv_key(&mut key, relational::KS_RELATIONAL_INDEX, &body[..n]))
        .ok_or(&b"[ixbf] entry key"[..])?;
    let fits = bf.txn.unchanged_since(row_key, bf.page_revision) && bf.txn.put(&key[..kn], &[]);
    Ok(fits.then_some(next))
}

fn send_txn(bf: &mut BfState, next: u8) {
    match bf.txn.encode(&mut bf.env[BODY_AT..]) {
        Some(bn) => kv_send(bf, KV_OP_TXN, bn, next),
        None => fault(bf, b"[ixbf] txn stage"),
    }
}

fn on_entries(bf: &mut BfState, result: u8, body: &[u8]) {
    match (result, body.first()) {
        (KV_RESULT_TXN, Some(1)) => {
            bf.m_indexed = bf.m_indexed.wrapping_add(u64::from(bf.batch_rows));
            send_entries(bf);
        }
        // A writer changed one of the rows since the scan. Read the span
        // again: entries already written are written the same.
        (KV_RESULT_TXN, _) => send_row_scan(bf),
        _ => fault(bf, b"[ixbf] entry write failed"),
    }
}

/// The span is indexed. Persist where the next begins, unless the index
/// was dropped meanwhile.
fn on_check(bf: &mut BfState, result: u8) {
    match result {
        KV_RESULT_OK => {}
        KV_RESULT_NOT_FOUND => return send_sweep_scan(bf, 0),
        _ => return fault(bf, b"[ixbf] descriptor read failed"),
    }
    if !bf.walk.advance() {
        publish(bf);
        return;
    }
    let mut key = [0u8; MAX_KV_KEY];
    let mut from = [0u8; MAX_KV_KEY];
    let n = bf.walk.done_below().len();
    from[..n].copy_from_slice(bf.walk.done_below());
    let staged =
        job_key(&mut key, bf.d.index_id).and_then(|kn| stage_put(bf, &key[..kn], &from[..n]));
    match staged {
        Some(bn) => kv_send(bf, KV_OP_PUT, bn, S_SAVE),
        None => fault(bf, b"[ixbf] job persist stage"),
    }
}

/// Every row is indexed: flip the descriptor to Public, if it is there.
fn publish(bf: &mut BfState) {
    let mut d = bf.d;
    d.phase = relational::SchemaPhase::Public;
    let mut rec = [0u8; 512];
    let mut key = [0u8; MAX_KV_KEY];
    let (Some(rn), Some(kn)) = (d.encode(&mut rec), index_descr_key(&mut key, d.index_id)) else {
        fault(bf, b"[ixbf] descr encode");
        return;
    };
    bf.txn.clear();
    if bf.txn.compare(kv_txn::CMP_MOD_GREATER, &key[..kn], 0) && bf.txn.put(&key[..kn], &rec[..rn])
    {
        send_txn(bf, S_PUBLISH);
    } else {
        fault(bf, b"[ixbf] descr stage");
    }
}

fn on_publish(bf: &mut BfState, result: u8, body: &[u8]) {
    match (result, body.first()) {
        (KV_RESULT_TXN, Some(1)) => {}
        (KV_RESULT_TXN, _) => return send_sweep_scan(bf, 0), // dropped
        _ => return fault(bf, b"[ixbf] publish failed"),
    }
    bf.m_published = bf.m_published.wrapping_add(1);
    if !bf.syscalls.is_null() {
        let msg = b"[ixbf] index published";
        unsafe { dev_log(&*bf.syscalls, 2, msg.as_ptr(), msg.len()) };
    }
    send_job_delete(bf);
}

/// The build is over, one way or the other: its resume key goes.
fn send_job_delete(bf: &mut BfState) {
    let mut key = [0u8; MAX_KV_KEY];
    let staged = job_key(&mut key, bf.d.index_id).and_then(|kn| stage_delete_one(bf, &key[..kn]));
    match staged {
        Some(bn) => kv_send(bf, KV_OP_DELETE, bn, S_CLEANUP),
        None => fault(bf, b"[ixbf] job delete stage"),
    }
}

/// The index was dropped: look for entries written behind the drop.
fn send_sweep_scan(bf: &mut BfState, cursor: u64) {
    let mut start = [0u8; MAX_KV_KEY];
    let mut end = [0u8; MAX_KV_KEY];
    let staged = entry_bounds(bf.d.index_id, &mut start, &mut end)
        .and_then(|(sn, en)| stage_scan(bf, &start[..sn], &end[..en], cursor, PAGE_LIMIT));
    match staged {
        Some(bn) => kv_send(bf, KV_OP_RANGE_SCAN, bn, S_SWEEP),
        None => fault(bf, b"[ixbf] sweep stage"),
    }
}

/// Delete the page's entries and look again from the start, until there
/// are none.
fn on_sweep(bf: &mut BfState, result: u8, body: &[u8]) {
    let Some((cursor, count)) = scan_head(body).filter(|_| result == KV_RESULT_RANGE) else {
        fault(bf, b"[ixbf] sweep scan failed");
        return;
    };
    bf.txn.clear();
    let mut at = SCAN_HEAD;
    for _ in 0..count {
        let Some((key, _, next)) = scan_record(body, at) else {
            fault(bf, b"[ixbf] sweep page corrupt");
            return;
        };
        if !bf.txn.delete(key) {
            break; // the next look finds the rest
        }
        at = next;
    }
    if !bf.txn.is_empty() {
        send_txn(bf, S_SWEEP_DEL);
    } else if cursor != 0 {
        send_sweep_scan(bf, cursor);
    } else {
        send_job_delete(bf);
    }
}

fn on_kv_response(bf: &mut BfState, result: u8, revision: u64, body: &[u8]) {
    match bf.state {
        S_CATALOG => on_catalog(bf, result, body),
        S_TDESCR => on_tdescr(bf, result, body),
        S_JOB => on_job(bf, result, body),
        S_SCAN => on_scan(bf, result, revision, body),
        S_ENTRY => on_entries(bf, result, body),
        S_CHECK => on_check(bf, result),
        S_SAVE if result == KV_RESULT_OK => send_row_scan(bf),
        S_SAVE => fault(bf, b"[ixbf] job persist failed"),
        S_PUBLISH => on_publish(bf, result, body),
        S_SWEEP => on_sweep(bf, result, body),
        S_SWEEP_DEL if result == KV_RESULT_TXN => send_sweep_scan(bf, 0),
        S_SWEEP_DEL => fault(bf, b"[ixbf] sweep delete failed"),
        S_CLEANUP => bf.state = S_IDLE,
        _ => {}
    }
}

// ── Module ABI ───────────────────────────────────────────────────────

fluxor_rt::module_facts! { state: BfState }

#[no_mangle]
#[link_section = ".text.module_new"]
pub extern "C" fn module_new(
    in_chan: i32,
    out_chan: i32,
    _ctrl_chan: i32,
    _params: *const u8,
    _params_len: usize,
    state: *mut u8,
    state_size: usize,
    syscalls: *const c_void,
) -> i32 {
    if state.is_null() || syscalls.is_null() {
        return -1;
    }
    if state_size < core::mem::size_of::<BfState>() {
        return -1;
    }
    let sys_ptr = syscalls.cast::<SyscallTable>();
    let bf = unsafe { &mut *state.cast::<BfState>() };
    bf.init(sys_ptr);
    bf.kv_in = in_chan;
    bf.kv_out = out_chan;
    0
}

#[no_mangle]
#[link_section = ".text.module_step"]
pub extern "C" fn module_step(state: *mut u8) -> StepReturn {
    if state.is_null() {
        return StepReturn::error(-1);
    }
    let bf = unsafe { &mut *state.cast::<BfState>() };
    let sys_ptr = bf.syscalls;
    if sys_ptr.is_null() {
        return StepReturn::error(-1);
    }
    let now = unsafe { dev_millis(&*sys_ptr) };

    flush(bf);
    let read = unsafe { read_envelope(&mut bf.kv_inbox, &*sys_ptr, bf.kv_in, &mut bf.scratch) };
    if let Some((msg, len)) = read {
        let mut payload = [0u8; wire::FRAME_PAYLOAD_MAX];
        payload[..len].copy_from_slice(&bf.scratch[..len]);
        let payload = &payload[..len];
        let corr = payload
            .get(..8)
            .map(|b| u64::from_le_bytes(b.try_into().unwrap_or([0; 8])));
        // A reply to a request given up on is not the one waited for.
        if bf.state != S_IDLE && corr == Some(bf.corr) {
            if msg == MSG_KV_PENDING {
                bf.sent_ms = now;
            } else if msg == MSG_KV_RESPONSE && len >= 20 {
                let revision = u64::from_le_bytes(payload[10..18].try_into().unwrap_or([0; 8]));
                let blen = u16::from_le_bytes([payload[18], payload[19]]) as usize;
                if let Some(body) = payload.get(20..20 + blen) {
                    on_kv_response(bf, payload[9], revision, body);
                }
            }
        }
    }

    if bf.state != S_IDLE && now.saturating_sub(bf.sent_ms) >= REPLY_TIMEOUT_MS {
        fault(bf, b"[ixbf] no reply");
    }
    if bf.state == S_IDLE && now.wrapping_sub(bf.last_poll_ms) >= POLL_MS {
        bf.last_poll_ms = now;
        send_catalog_scan(bf, 0);
    }

    unsafe {
        let sys = &*sys_ptr;
        if telemetry::counters_due(sys, now, &mut bf.counters_ms) {
            telemetry::emit_counters(sys, &[bf.m_indexed, bf.m_published, bf.m_errors]);
        }
        // The next step: a reply left unread (one is read per step), the
        // reply deadline while a request is out, else the next catalog poll;
        // the counters' window while telemetry is collected.
        let mut w = Wake::new(now);
        w.again_if(read.is_some());
        if bf.state == S_IDLE {
            w.after(bf.last_poll_ms, POLL_MS);
        } else {
            w.after(bf.sent_ms, REPLY_TIMEOUT_MS);
        }
        if let Some(at) = telemetry::counters_next_ms(sys, bf.counters_ms) {
            w.at(at);
        }
        w.arm(sys);
    }
    StepReturn::Continue
}
