//! relational_executor — the shared relational execution engine.
//!
//! Compiles typed relational operations into bounded Lattice KV reads,
//! ordered scans and writes. ONE executor serves both connectors: the
//! intermediate representation, catalogs, name resolution,
//! binding, planning and execution are shared modules rather than
//! per-connector ones. Two executors would satisfy the letter of that
//! and break its intent — they would eventually disagree about what a
//! statement means for a given schema, and nothing would surface the
//! disagreement until someone compared the ports.
//!
//! ## Durability is inherited, not implemented
//!
//! Every write leaves here as a `MSG_KV_REQUEST` and acquires its
//! durability from the same Raft + WAL path a Redis `SET` takes. This
//! module contains no persistence of its own, which is the point of
//! A client of the canonical KV API, not another storage engine:
//! a `CREATE TABLE` that survived a crash differently from a `SET` would
//! mean there were two durability stories to reason about.
//!
//! ## One statement at a time, and why
//!
//! Execution is a state machine driven one KV round trip per
//! cooperative step, with a single statement in flight and a short queue
//! behind it. Serializing is a THROUGHPUT limit, deliberately taken in
//! exchange for two properties that matter more at this stage:
//!
//! - Fixed memory. A statement's working set — the descriptor, the
//!   staged result rows — is bounded by one job's arrays rather than by
//!   how many clients happened to connect.
//! - No interleaving to reason about. A `CREATE TABLE` allocates an id,
//!   writes a descriptor and writes a name-index entry as three separate
//!   durable writes; concurrent statements would need those three atomic
//!   against each other. Serializing sidesteps that — the honest way to
//!   keep the catalog consistent rather than the fast one.
//!
//! A full queue is reported as `ERR_BUSY` rather than dropped, so a
//! client backs off instead of assuming its statement was wrong.
//!
//! ## Atomicity: statement, and transaction
//!
//! A multi-row `INSERT` executes as ONE `KV_OP_TXN` (statement
//! atomicity): every row key
//! is compared absent, then every row is written, inside a single Raft
//! entry. A crash cannot leave a partial statement, and a duplicate key
//! anywhere in the batch fails the WHOLE statement with nothing written.
//!
//! When a batch's rows straddle a range boundary the router refuses it as
//! single-range; the executor forwards it to a `txn_coordinator` for
//! two-phase commit where one is wired, and refuses BY NAME (feature not
//! supported) where one is not — half a statement is worse than a refusal.
//!
//! `BEGIN … COMMIT` extends this across statements: each buffered INSERT's
//! writes are deferred and replayed as one atomic `KV_OP_TXN` at COMMIT
//! (single-range in the worker, or forwarded to the coordinator when it
//! spans ranges), ROLLBACK drops them, and a read inside a transaction is
//! refused rather than served without its own uncommitted writes. See the
//! transaction section on `TxnSlot` below.

#![no_std]
use core::ffi::c_void;

use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;

#[path = "../../common/types.rs"]
pub mod types;

#[path = "../../common/wire.rs"]
pub mod wire;

// Only `sql_exec` is mounted: it mounts `sql_core`, which mounts
// `relational`, so all three agree on one set of types. Mounting them
// separately would give this module two incompatible `relational` trees.
#[path = "../../common/sql_exec.rs"]
pub mod sql_exec;

use sql_exec::sql_core;

#[path = "../../common/kv_txn.rs"]
pub mod kv_txn;
use kv_txn::TxnBody;

#[path = "../../common/telemetry.rs"]
pub mod telemetry;

#[path = "../../common/envelope.rs"]
pub mod envelope;
use envelope::{read_envelope, Inbox, ENVELOPE_HDR};

use sql_core::relational::{
    self, ColumnDescriptor, LogicalType, ObjectKind, TableDescriptor, Value, MAX_COLUMNS,
    MAX_KEY_COLUMNS, MAX_PRIMARY_KEY_LEN, MAX_ROW_BYTES,
};
use sql_core::{
    bind_create_table, bind_insert_row, bind_projection, bound_row_key_values, error_code, parse,
    Access, BoundColumn, Statement,
};
use sql_exec::{
    kv_key, prefix_successor, Acc, Num, ResponseBuilder, ERR_BUSY, ERR_CORRUPT, ERR_DUPLICATE_KEY,
    ERR_NO_SUCH_TABLE, ERR_RESULT_TOO_LARGE, ERR_STORE, ERR_TABLE_EXISTS, ERR_TIMEOUT, OUTCOME_OK,
    TAG_ALTER, TAG_BEGIN, TAG_COMMIT, TAG_CREATE_TABLE, TAG_DROP_TABLE, TAG_EMPTY, TAG_INSERT,
    TAG_ROLLBACK, TAG_SELECT, TAG_SET, TAG_SHOW,
};
use types::{
    KV_OP_DELETE, KV_OP_GET, KV_OP_INCR, KV_OP_PUT, KV_OP_RANGE_SCAN, KV_OP_TXN, KV_RESULT_INTEGER,
    KV_RESULT_NOT_FOUND, KV_RESULT_OK, KV_RESULT_RANGE, PROTO_INTERNAL_SQL, PUT_FLAG_NX,
};
use wire::{
    MSG_KV_PENDING, MSG_KV_REQUEST, MSG_KV_RESPONSE, MSG_SQL_REQUEST, MSG_SQL_RESPONSE,
    MSG_TXN_SUBMIT, MSG_TXN_SUBMIT_RESULT, TXN_SUBMIT_COMMITTED, TXN_SUBMIT_CONFLICT,
    TXN_SUBMIT_KEY_EXISTS, TXN_SUBMIT_REFUSED, TXN_SUBMIT_UNSUPPORTED,
};

const _: () = assert!(
    kv_txn::CMP_MOD_EQUAL == types::TXN_CMP_MOD_EQUAL
        && kv_txn::CMP_MOD_GREATER == types::TXN_CMP_MOD_GREATER
        && kv_txn::CMP_MOD_LESS == types::TXN_CMP_MOD_LESS
        && kv_txn::OP_PUT == KV_OP_PUT
        && kv_txn::OP_DELETE == KV_OP_DELETE
        && kv_txn::KV_BODY_MAX == wire::KV_REQUEST_PAYLOAD_MAX - KV_REQ_HEAD
);

// ── Capacities ────────────────────────────────────────────────────────

/// Staged result rows. The cap on a result set: a `SELECT` whose rows
/// exceed it is reported `ERR_RESULT_TOO_LARGE` rather than truncated,
/// because a short result set is indistinguishable from a complete one.
/// Cursors are the real answer and are future work.
const ROWS_BUF: usize = 24576;

/// Response payload buffer: the staged rows plus a header, the column
/// descriptors, and slack.
const RESP_BUF: usize = ROWS_BUF + 4096;

/// Inbound statement scratch: the longest SQL request (or 2PC outcome)
/// taken; a longer one is discarded whole by its inbox.
const SCRATCH_BUF: usize = 4096 + sql_exec::SQL_REQUEST_HEAD + 64;

/// Inbound KV reply room: one whole channel frame. The worker answers
/// within the frame (`wire::KV_RESPONSE_BODY_MAX`), not within this
/// module's statement scratch — a `KV_OP_RANGE_SCAN` page of wide rows is
/// byte-bound near the frame — so a reply read into anything smaller is
/// discarded as oversize and the statement waits out the watchdog.
const KV_IN_BUF: usize = wire::FRAME_PAYLOAD_MAX;
const _: () = assert!(KV_IN_BUF >= SCRATCH_BUF);

/// `ORDER BY` on the primary key sorts the staged result in the executor
/// because a store need not return a scan in key order (the in-memory KV
/// engine does not). These bound the sort: at most this many rows, whose
/// sort keys total at most this many bytes. A larger ordered result is
/// reported `ERR_RESULT_TOO_LARGE`, never silently truncated or
/// mis-ordered.
const MAX_SORT_ROWS: usize = 512;
const SORT_KEY_BUF: usize = 8192;

/// Secondary indexes one table may carry.
const MAX_TABLE_INDEXES: usize = 4;

/// Index entries asked for per page of an index-served SELECT.
const IX_PAGE: usize = 32;

/// Staged primary keys of a SELECT that fetches its rows one at a time:
/// one page of index entries, or the values of an `IN` list, as
/// `[len:u16][key]` records.
const IX_PK_BUF: usize = IX_PAGE * (2 + MAX_PRIMARY_KEY_LEN);
const _: () = assert!(sql_core::MAX_IN_VALUES <= IX_PAGE);

/// Statements waiting behind the one in flight.
const QUEUE_DEPTH: usize = 4;

/// A refusal's whole envelope: a response with no columns and no rows.
const REJECT_ENV: usize = 128;

/// Rows asked for per `KV_OP_RANGE_SCAN` page, so one step's work stays
/// small. The worker also ends a page at its answer room
/// (`wire::KV_RESPONSE_BODY_MAX`), so a page of wide rows comes back
/// shorter, with a cursor to continue from.
const SCAN_PAGE: u16 = 64;

/// Rows asked for per page by a statement that writes what it scans. The
/// page is written back as as many transactions as it needs.
const WRITE_PAGE: u16 = 32;
const _: () = assert!(ROWS_BUF >= wire::KV_RESPONSE_BODY_MAX);

/// Times one page is scanned again because another writer changed a row
/// between the scan and the write, or a SELECT started over because the
/// range map changed under its scan, before the statement gives up.
const MAX_PAGE_RETRIES: u8 = 8;

/// Index descriptors asked for per catalog page.
const CATALOG_PAGE: u16 = 32;

/// Aggregation bounds: result items per query, and distinct groups per
/// `GROUP BY`. A query exceeding either is reported, never truncated.
const MAX_AGG_ITEMS: usize = 8;
const MAX_GROUPS: usize = 32;
const AGG_KEY_MAX: usize = 48;
/// Aggregate function discriminants stored in `agg_item_func`.
const AGG_NONE: u8 = 0; // a bare group column
const AGG_COUNT: u8 = 1;
const AGG_SUM: u8 = 2;
const AGG_MIN: u8 = 3;
const AGG_MAX: u8 = 4;
const AGG_AVG: u8 = 5;

/// Longest KV user key this module builds: the keyspace prefix plus the
/// widest of a primary-key composite and a catalog name key.
const MAX_KV_KEY: usize = sql_exec::KEYSPACE_PREFIX_LEN
    + if MAX_PRIMARY_KEY_LEN > relational::CATALOG_NAME_KEY_MAX {
        MAX_PRIMARY_KEY_LEN
    } else {
        relational::CATALOG_NAME_KEY_MAX
    };

/// Sequence id of the table-id allocator. Table ids are handed out by a
/// durable `INCR` on this one key, so two concurrent `CREATE TABLE`s
/// cannot receive the same id even though this module serializes them —
/// the allocator does not depend on that serialization, and a future
/// concurrent executor inherits the guarantee.
const TABLE_ID_SEQUENCE: u32 = 0;

/// The database every object belongs to in this build. `sql_exec`'s key
/// composition pins tenant and database to 0; a second database needs the
/// KV envelope widened, and that is recorded there.
const DATABASE_ID: u32 = 0;

// ── Phases ────────────────────────────────────────────────────────────
//
// One phase per outstanding KV round trip. The name says which REPLY the
// phase is waiting for, not what it is about to send, because that is
// what `on_kv_response` dispatches on.

/// How long the single serializing executor will wait for one KV reply
/// before declaring the statement wedged and reclaiming its slot. A
/// dropped reply (channel overflow on a saturated storage path) would
/// otherwise leave `phase != P_IDLE` forever, wedging every session that
/// queues behind it. Set well above any legitimate round trip — even a
/// Raft commit with an fsync stall completes in well under a second — so
/// the watchdog only ever fires on a genuine loss, never on slowness.
/// Kept under a well-behaved client's read timeout so the client receives
/// the abort as an ordinary `57014` error rather than a socket timeout.
const WEDGE_TIMEOUT_MS: u64 = 10_000;

/// The watchdog timer is armed for a shade longer than the deadline so
/// that when its wake lands, `now - inflight_since_ms` is unambiguously
/// past `WEDGE_TIMEOUT_MS` and the check in `module_step` fires on that
/// very wake rather than waiting for a later, traffic-driven step.
const WEDGE_TIMER_MS: u32 = 10_500;

/// Timer provider (`provider::contract::TIMER`) and its opcodes, mirrored
/// from the kernel ABI: `CREATE` mints a one-shot fd, `SET` arms it for
/// `arg[0..4]` ms. A fired timer fd makes this module runnable, which is
/// how the watchdog is reached without incoming SQL.
const TIMER_CONTRACT: u32 = abi::registry::timer::ID as u32;
const TIMER_CREATE: u32 = abi::registry::timer::CREATE;
const TIMER_SET: u32 = abi::registry::timer::SET;
const TIMER_CANCEL: u32 = abi::registry::timer::CANCEL;

const P_IDLE: u8 = 0;

/// `query_latency_us` bucket upper bounds, µs — 50 µs to 2.5 s. MUST match
/// the manifest's `[[observability.instrument]] bounds_us` row: the id-table
/// ships the declaration; the record carries counts only. Sized for an
/// embedded SQL-over-KV executor: a cached point read lands in the low
/// buckets, a cross-range 2PC in the middle, and a wedged KV round-trip is
/// caught by the watchdog before the top bucket lies about it.
const LAT_BOUNDS_US: [u64; 15] = [
    50, 100, 250, 500, 1_000, 2_500, 5_000, 10_000, 25_000, 50_000, 100_000, 250_000, 500_000,
    1_000_000, 2_500_000,
];
/// Ring-telemetry id of `query_latency_us` — its POSITION in the manifest's
/// `[observability].metrics` list. Count before reordering.
const LAT_HIST_RING_ID: u16 = 7;
/// Waiting for the name-index lookup that resolves a table name to its id.
/// Longest table name the executor will cache. Longer names simply do
/// not get cached; they still work, they just pay the lookup.
const MAX_CACHED_NAME: usize = 64;

const P_NAME: u8 = 1;
/// CREATE: waiting for the allocator INCR.
const P_CT_ALLOC: u8 = 2;
/// CREATE: waiting for the descriptor write.
const P_CT_DESCR: u8 = 3;
/// CREATE: waiting for the name-index write.
const P_CT_NAME: u8 = 4;
/// INSERT/SELECT/DROP: waiting for the descriptor read.
const P_DESCR: u8 = 5;
/// INSERT: waiting for a row write.
const P_INS_ROW: u8 = 6;
/// SELECT: waiting for a scan page.
const P_SEL_SCAN: u8 = 7;
/// SELECT: waiting for a point read.
const P_SEL_POINT: u8 = 8;
/// DROP TABLE: waiting for the descriptor delete.
const P_DROP_DESCR: u8 = 11;
/// DROP TABLE: waiting for the name-index delete.
const P_DROP_NAME: u8 = 12;
/// Multi-row INSERT: waiting for the single atomic TXN.
const P_INS_TXN: u8 = 13;
/// CREATE INDEX: waiting for the index-name existence check.
const P_CI_NAME: u8 = 14;
/// CREATE INDEX: waiting for the id allocator INCR.
const P_CI_ALLOC: u8 = 15;
/// CREATE INDEX: waiting for the is-the-table-empty probe.
const P_CI_EMPTY: u8 = 16;
/// CREATE INDEX: waiting for the descriptor write.
const P_CI_DESCR: u8 = 17;
/// CREATE INDEX: waiting for the name-index write.
const P_CI_NAME_W: u8 = 18;
/// DROP INDEX: waiting for the index-name lookup.
const P_DI_NAME: u8 = 19;
/// DROP INDEX: waiting for the descriptor delete.
const P_DI_DESCR: u8 = 22;
/// DROP INDEX: waiting for the name-index delete.
const P_DI_NAME_W: u8 = 23;
/// Waiting for a catalog page listing the table's indexes.
const P_LIST: u8 = 24;
/// SELECT: waiting for an index-entry scan page.
const P_SEL_IX: u8 = 25;
/// SELECT: waiting for one row fetched by a staged primary key.
const P_SEL_IXROW: u8 = 26;
/// DELETE, UPDATE or a drop's sweep: waiting for a page to write back.
const P_WRITE_SCAN: u8 = 28;
/// DELETE, UPDATE or a drop's sweep: waiting for one transaction of the
/// page.
const P_WRITE_TXN: u8 = 29;
/// SELECT with aggregates: waiting for a scan page to fold into groups.
const P_AGG_SCAN: u8 = 33;
/// ALTER TABLE ADD COLUMN: waiting for the descriptor write-back.
const P_ALTER_WRITE: u8 = 34;
/// Cross-range INSERT: forwarded to `txn_coordinator`, awaiting the
/// `MSG_TXN_SUBMIT_RESULT` two-phase-commit outcome.
const P_TXN_COORD: u8 = 36;
/// JOIN: full-scanning the OUTER table, buffering its raw rows.
const P_JOIN_LEFT: u8 = 37;
/// JOIN: full-scanning the INNER table, probing the outer buffer per row.
const P_JOIN_RIGHT: u8 = 38;

/// JOIN: max outer rows buffered, and the bytes to hold them. A join whose
/// outer side exceeds either refuses rather than truncating.
const MAX_JOIN_ROWS: usize = 128;
const JOIN_BUF: usize = 16384;

// ── State ─────────────────────────────────────────────────────────────

/// A queued statement, still in wire form. Kept as bytes rather than
/// parsed because parsing borrows the text, and a parsed form cannot
/// outlive the step that produced it.
#[derive(Clone, Copy)]
struct Queued {
    len: u16,
    from_mysql: bool,
    buf: [u8; SCRATCH_BUF],
}

/// Concurrent multi-statement transactions the executor can hold open.
/// Small on purpose: the serial executor is not a high-concurrency
/// transaction engine, and a transaction opened past this many refuses
/// rather than grows unbounded state.
const MAX_TXN_SLOTS: usize = 2;

/// Connection slots a connector has, so the sessions whose autocommit
/// setting is held.
const MAX_SESSIONS: usize = 16;

/// Whose transaction, or whose setting: a connection slot of one
/// connector, for as long as one client holds it (`sql_exec`'s
/// `KIND_SESSION_END`).
#[derive(Clone, Copy, PartialEq, Eq)]
struct SessionId {
    from_mysql: bool,
    conn_id: u8,
    session: u32,
}

/// One open `BEGIN … COMMIT` transaction: the accumulated absence
/// comparisons and PUTs of every buffered `INSERT`, replayed as ONE
/// atomic `KV_OP_TXN` at `COMMIT`. Deferring the writes this way gives
/// isolation for free — nothing reaches the store until COMMIT, so no
/// other connection sees an uncommitted row — and makes ROLLBACK a
/// matter of dropping the buffer. Reads and non-INSERT DML inside a
/// transaction are refused rather than silently served stale.
#[repr(C)]
#[derive(Clone, Copy)]
struct TxnSlot {
    owner: Option<SessionId>,
    rows: u64,
    body: TxnBody,
}

impl TxnSlot {
    const EMPTY: Self = Self {
        owner: None,
        rows: 0,
        body: TxnBody::new(),
    };
}

/// What a page of scanned keys is being written back as.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Write {
    Delete,
    Update,
    /// A dropped table's rows.
    DropRows,
    /// A dropped index's entries.
    DropEntries,
}

impl Write {
    /// Every key of the span goes, whatever it holds.
    fn sweeps(self) -> bool {
        matches!(self, Self::DropRows | Self::DropEntries)
    }
}

#[repr(C)]
struct ExecState {
    syscalls: *const SyscallTable,

    // Inputs: pg_in[0], mysql_in[1], kv_in[2], txn_result_in[3]
    pg_in: i32,
    mysql_in: i32,
    kv_in: i32,
    /// MSG_TXN_SUBMIT_RESULT from txn_coordinator (cross-range 2PC). -1
    /// (unwired) in single-range compositions, where a cross-range INSERT
    /// is refused rather than coordinated.
    txn_result_in: i32,
    /// Each input's envelope reading (`common/envelope.rs`).
    pg_inbox: Inbox,
    mysql_inbox: Inbox,
    kv_inbox: Inbox,
    txn_result_inbox: Inbox,
    // Outputs: pg_out[0], mysql_out[1], kv_out[2], txn_submit_out[4]
    pg_out: i32,
    mysql_out: i32,
    kv_out: i32,
    /// MSG_TXN_SUBMIT to txn_coordinator when a batch spans ranges.
    txn_submit_out: i32,

    /// The transaction a statement outside `BEGIN` is building or has in
    /// flight, kept until its reply: a `KV_RESULT_CROSS_RANGE` one is
    /// forwarded to the coordinator from here.
    txn: TxnBody,
    /// Open `BEGIN … COMMIT` transactions, at most one per session.
    txn_slots: [TxnSlot; MAX_TXN_SLOTS],
    /// The slot whose COMMIT is in flight (index), or -1. `finish_job`
    /// frees it however the statement ends: a COMMIT that failed or timed
    /// out leaves no transaction behind, as either server leaves none.
    committing_slot: i8,
    /// MySQL sessions that turned autocommit off, by connection slot: the
    /// session number, or 0.
    manual_commit: [u32; MAX_SESSIONS],

    // ── Catalog name cache (schema generation) ───────────────────────
    //
    // The name -> id lookup is a whole KV round trip and ~45% of a
    // point read's latency. Caching it is only sound with a validator:
    // the catalog lives in STORAGE and another compute graph can change
    // it under us, and a stale mapping reads the WRONG TABLE — a wrong
    // answer, not a slow one.
    //
    // Two rules make it sound, learned from a failed first version:
    //
    // 1. Only SELECT statements are served from the cache. A statement
    //    that mutates the catalog bumps the generation ITSELF, so its
    //    own reply looks exactly like another writer invalidating it —
    //    the first version failed `backup_and_restore_round_trip` on
    //    precisely that ("the drop must bite": DROP invalidated its own
    //    entry mid-statement and failed closed). A SELECT never bumps,
    //    so any generation movement it observes is genuinely another
    //    writer.
    // 2. The mapping is assumed, never trusted: the reply carries the
    //    generation current when the read EXECUTED, and a mismatch
    //    throws the answer away and redoes the statement with a real
    //    lookup. A SELECT has written nothing, so the redo is always
    //    safe.
    cache_name: [u8; MAX_CACHED_NAME],
    cache_name_len: u8,
    cache_table_id: u32,
    cache_generation: u64,
    cache_valid: bool,
    /// The cached table's descriptor and the indexes a SELECT may pick
    /// from, as of `cache_generation`, so a repeated SELECT goes straight
    /// to its rows. Validated like the name, with one more condition: each
    /// partition counts its own catalog generations, so only a reply from
    /// the partition that holds the catalog vouches for them.
    cache_descr: bool,
    cache_source: u32,
    cache_td: TableDescriptor,
    cache_idx: [relational::IndexDescriptor; MAX_TABLE_INDEXES],
    cache_idx_count: u8,
    /// Rows have been answered by a partition that does not hold the
    /// catalog: descriptors read there could not be validated, so none are
    /// used.
    cache_split: bool,
    /// Every reply of this statement so far came from `cache_source` at
    /// `cache_generation`.
    catalog_steady: bool,
    /// This job runs on cached descriptors no reply has vouched for yet.
    unproven: bool,
    /// This job resolved its table through the cache; its result must
    /// be generation-validated before it reaches the client.
    used_cached_name: bool,
    /// The table name this job resolves, which the reply is cached under.
    pending_name: [u8; MAX_CACHED_NAME],
    pending_name_len: u8,
    /// Generation observed on the most recent reply; what a fresh
    /// cache entry is stamped with.
    last_generation: u64,
    last_source: u32,
    /// Store revision the most recent reply was answered at.
    last_revision: u64,

    // ── The job in flight ────────────────────────────────────────────
    phase: u8,
    /// Reply on `mysql_out` rather than `pg_out`.
    from_mysql: bool,
    corr_id: u64,
    conn_id: u8,
    session: u32,
    /// The session ended while its statement was in flight: what it holds
    /// is dropped when the statement finishes.
    session_ended: bool,
    tenant_id: u32,
    /// The statement text, owned so it survives across steps.
    sql: [u8; sql_core::MAX_SQL_LEN],
    sql_len: u16,
    /// Correlation id of the outstanding KV request. Monotonic, so a
    /// reply from an abandoned job is recognised and dropped rather than
    /// applied to the current one — which would answer one client's
    /// statement with another's data.
    kv_corr: u64,

    table_id: u32,
    /// In-flight CREATE/DROP INDEX id.
    index_id: u32,
    td: TableDescriptor,

    /// JOIN state. `join_stage` 0 = no join, 1 = outer table, 2 = inner
    /// table. `td_left` keeps the outer descriptor while the inner is
    /// resolved; `join_lcol`/`join_rcol` are the resolved join column ids;
    /// `join_left` buffers the outer table's raw rows to probe as inner rows
    /// stream in. The join is `SELECT *`, so the result is every outer column
    /// then every inner column.
    join_stage: u8,
    td_left: TableDescriptor,
    join_lcol: u16,
    join_rcol: u16,
    join_lname: [u8; 64],
    join_lname_len: u8,
    join_uname: [u8; 64],
    join_uname_len: u8,
    join_utable: [u8; 64],
    join_utable_len: u8,
    join_left: [u8; JOIN_BUF],
    join_left_off: [u16; MAX_JOIN_ROWS + 1],
    join_left_count: u16,
    /// The table's indexes, loaded per statement: the ones a write
    /// maintains, or for `CREATE INDEX` and `DROP TABLE` all of them. A
    /// table cannot have more than fit, because CREATE INDEX refuses one.
    idx: [relational::IndexDescriptor; MAX_TABLE_INDEXES],
    idx_count: u8,
    /// The catalog held more than `idx` does.
    idx_overflow: bool,
    /// DROP TABLE is cascading through `idx[..idx_count]`: the DROP INDEX
    /// steps run once per index and return to the cascade.
    drop_cascade: bool,
    /// Cascade position within `idx`.
    drop_ix_i: u8,
    /// Primary keys staged to be fetched one point read at a time.
    ix_pks: [u8; IX_PK_BUF],
    ix_pks_len: u16,
    ix_pks_at: u16,
    /// The staged keys came from index entries, so each has a row. The
    /// values of an `IN` list need not.
    ix_from_entries: bool,
    /// The ORDERED index value being probed (encode_index_value form).
    filter_ix: [u8; 256],
    filter_ix_len: u16,
    /// The scan cursor.
    cursor: u64,
    affected: u64,

    /// The page being written back, held in `rows[..rows_len]` because
    /// the replies to its transactions overwrite the one it arrived in:
    /// the next record's offset and how many are left, the store revision
    /// the page was read at, and the cursor of the page after it.
    write: Write,
    page_at: usize,
    page_left: u16,
    page_revision: u64,
    page_next: u64,
    /// The last record of the transaction in flight, and how many rows it
    /// writes; and the last record of this page already written (0: none).
    batch_at: usize,
    batch_rows: u16,
    done_at: usize,
    /// That record's key, kept while the page is scanned again
    /// (`done_len` 0: take the page from its start).
    done_key: [u8; MAX_KV_KEY],
    done_len: u16,
    page_retries: u8,
    /// Keys were deleted ahead of a page still to come. An ordinal cursor
    /// then passes over as many live keys, so the span is scanned again
    /// from the start once this pass is over.
    pass_again: bool,

    /// Staged result rows in `ResponseBuilder::push_cell` encoding.
    rows: [u8; ROWS_BUF],
    rows_len: usize,
    row_count: u16,
    /// Column ids of the projection, resolved once when the descriptor
    /// arrives so each scan page does not re-resolve them.
    proj: [u16; MAX_COLUMNS],
    proj_len: usize,
    /// Residual predicates the executor applies to every staged row — the
    /// whole `WHERE` conjunction (the access-driving predicate is applied
    /// redundantly, which keeps the plan simple). `filt_count == 0` = no
    /// filter. Each `filt_op` is a `sql_core::CmpOp` discriminant
    /// (0=Eq 1=Lt 2=Le 3=Gt 4=Ge).
    filt_count: u8,
    filt_col: [u16; sql_core::MAX_PREDICATES],
    filt_op: [u8; sql_core::MAX_PREDICATES],
    filt_len: [u16; sql_core::MAX_PREDICATES],
    filt_buf: [[u8; relational::MAX_PLAIN_VALUE_LEN]; sql_core::MAX_PREDICATES],
    /// One `col [NOT] IN (v…)` residual: the column's value must (not)
    /// match one of the plain-encoded list entries.
    in_active: bool,
    in_negate: bool,
    /// The list holds a NULL, which makes `NOT IN` true of nothing.
    in_null: bool,
    in_col: u16,
    in_count: u8,
    in_val_len: [u16; sql_core::MAX_IN_VALUES],
    in_vals: [[u8; relational::MAX_PLAIN_VALUE_LEN]; sql_core::MAX_IN_VALUES],
    /// The bounds of a bounded SELECT scan, stored so each continuation
    /// page reproduces them exactly. A full scan, a key prefix, and a key
    /// range differ only here.
    scan_lo: [u8; MAX_KV_KEY],
    scan_lo_len: u16,
    scan_hi: [u8; MAX_KV_KEY],
    scan_hi_len: u16,
    /// `LIMIT`, or `u32::MAX` for none.
    limit: u32,

    /// `ORDER BY` state. When `sort_active`, every staged result row has a
    /// sort key (its primary key, which is order-preserving) captured in
    /// `sort_keys`, and `reply_rows` reorders the staged rows by it before
    /// shipping. The in-scan LIMIT early-stop is disabled while sorting so
    /// the smallest keys — not the first rows scanned — survive the limit.
    sort_active: bool,
    sort_n: u16,
    sort_key_off: [u32; MAX_SORT_ROWS],
    sort_key_len: [u16; MAX_SORT_ROWS],
    sort_keys: [u8; SORT_KEY_BUF],
    sort_keys_len: u32,
    /// ORDER BY target column + direction. The sort key captured per row is
    /// this column's ORDER-PRESERVING encoding, so any column (not just the
    /// primary key) and either direction can be honoured.
    sort_col: u16,
    sort_ty: LogicalType,
    sort_desc: bool,
    /// `SELECT DISTINCT`.
    distinct: bool,
    /// `OFFSET` — result rows to skip after ordering.
    offset: u32,

    /// Aggregation state. When `agg_active`, the scan folds each matching
    /// row into a per-group accumulator instead of staging it, and the
    /// reply is one computed row per group.
    agg_active: bool,
    agg_n: u8,          // projection item count
    agg_group_col: u16, // GROUP BY column id; 0 = a single global group
    agg_group_ty: LogicalType,
    agg_item_func: [u8; MAX_AGG_ITEMS], // AGG_* per item
    agg_item_col: [u16; MAX_AGG_ITEMS], // the aggregated/grouped column id
    agg_item_ty: [LogicalType; MAX_AGG_ITEMS],
    agg_item_name: [[u8; 32]; MAX_AGG_ITEMS], // result header
    agg_item_name_len: [u8; MAX_AGG_ITEMS],
    agg_grp_count: u16,
    agg_grp_key: [[u8; AGG_KEY_MAX]; MAX_GROUPS],
    agg_grp_key_len: [u16; MAX_GROUPS],
    acc: [Acc; MAX_GROUPS * MAX_AGG_ITEMS],

    queue: [Queued; QUEUE_DEPTH],
    queue_len: usize,

    // Telemetry (manifest order).
    m_statements: u64,
    m_rows_returned: u64,
    m_rows_written: u64,
    m_errors: u64,
    /// SELECTs redone because the catalog moved under a cached name
    /// mapping. Near zero in steady state; rising means DDL is racing
    /// reads, or the cache is being invalidated too eagerly.
    m_stale_name_retries: u64,
    m_queue_rejects: u64,
    /// Statements the watchdog aborted because their KV round-trip never
    /// returned. Non-zero means the storage path dropped a reply (or
    /// wedged) and the executor reclaimed the slot to stay live.
    m_stmt_timeouts: u64,
    /// `dev_micros` at `begin_statement`, for the query-latency histogram.
    stmt_start_us: u64,
    /// Declared-dimension index of the statement in flight — the position in
    /// the manifest's `db.operation.name` enum (0=select 1=insert 2=update
    /// 3=delete 4=ddl); `0xFF` = untimed (session control, empty).
    stmt_kind: u8,
    /// `query_latency_us` (METRIC_HISTOGRAM_16) accumulation, one 16-bucket
    /// row per declared operation kind. Bucket i counts durations in
    /// `(LAT_BOUNDS_US[i-1], LAT_BOUNDS_US[i]]`; last = +Inf. Per-bucket
    /// counts, monotonic since boot (cumulative temporality): the OTLP
    /// encoder ships them verbatim as `bucket_counts` and derives the
    /// datapoint `count` as their sum.
    lat_hist: [[u64; 16]; 5],
    /// Throttle (`dev_millis` of the last kernel-ring emit round).
    last_ring_tlm_ms: u64,
    step_ctr: u64,
    /// `dev_millis` when the in-flight statement issued its outstanding KV
    /// request. The watchdog measures `now - inflight_since_ms` against
    /// `WEDGE_TIMEOUT_MS`; meaningful only while `busy()`.
    inflight_since_ms: u64,
    /// One-shot timer fd (or `-1` if the platform refused one). Armed for
    /// `WEDGE_TIMEOUT_MS` at every KV hop so the scheduler wakes this
    /// module to check the deadline even when no SQL traffic is arriving —
    /// without it, a wedged, input-starved executor is never stepped and
    /// the watchdog can never fire.
    timer_handle: i32,

    /// A finished statement's response envelope, `env[..out_held]`, that
    /// its connector channel has not yet taken (0: none), and the channel.
    /// While one is held no statement starts, so `env` stays untouched
    /// until it is written.
    out_held: usize,
    out_held_dest: i32,
    /// A refusal answered while a statement is in flight, written from
    /// its own envelope so the statement's `env` is never disturbed; held
    /// the same way when its channel cannot take it yet (0: none).
    rej_env: [u8; REJECT_ENV],
    rej_held: usize,
    rej_held_dest: i32,

    /// An envelope read whole: header room, then the payload. Sized for
    /// a KV reply; statement inputs are read through its first
    /// `ENVELOPE_HDR + SCRATCH_BUF` bytes.
    scratch: [u8; ENVELOPE_HDR + KV_IN_BUF],
    resp: [u8; RESP_BUF],
    env: [u8; RESP_BUF + wire::ENVELOPE_HDR],
}

impl ExecState {
    fn init(&mut self, syscalls: *const SyscallTable) {
        self.syscalls = syscalls;
        self.pg_in = -1;
        self.mysql_in = -1;
        self.kv_in = -1;
        self.txn_result_in = -1;
        self.pg_inbox = Inbox::new();
        self.mysql_inbox = Inbox::new();
        self.kv_inbox = Inbox::new();
        self.txn_result_inbox = Inbox::new();
        self.pg_out = -1;
        self.mysql_out = -1;
        self.kv_out = -1;
        self.txn_submit_out = -1;
        self.txn.clear();
        self.txn_slots = [TxnSlot::EMPTY; MAX_TXN_SLOTS];
        self.committing_slot = -1;
        self.manual_commit = [0; MAX_SESSIONS];
        self.session = 0;
        self.session_ended = false;
        self.phase = P_IDLE;
        self.stmt_start_us = 0;
        self.stmt_kind = 0xFF;
        self.lat_hist = [[0; 16]; 5];
        self.last_ring_tlm_ms = 0;
        self.from_mysql = false;
        self.corr_id = 0;
        self.conn_id = 0;
        self.tenant_id = 0;
        self.sql_len = 0;
        self.kv_corr = 0;
        self.table_id = 0;
        self.index_id = 0;
        self.td = TableDescriptor::EMPTY;
        self.join_stage = 0;
        self.td_left = TableDescriptor::EMPTY;
        self.join_lcol = 0;
        self.join_rcol = 0;
        self.join_lname_len = 0;
        self.join_uname_len = 0;
        self.join_utable_len = 0;
        self.join_left_count = 0;
        self.join_left_off[0] = 0;
        self.idx = [relational::IndexDescriptor::EMPTY; MAX_TABLE_INDEXES];
        self.idx_count = 0;
        self.idx_overflow = false;
        self.ix_from_entries = false;
        self.write = Write::Delete;
        self.page_at = 0;
        self.page_left = 0;
        self.page_revision = 0;
        self.page_next = 0;
        self.batch_at = 0;
        self.batch_rows = 0;
        self.done_at = 0;
        self.done_len = 0;
        self.page_retries = 0;
        self.pass_again = false;
        self.drop_cascade = false;
        self.drop_ix_i = 0;
        self.ix_pks = [0; IX_PK_BUF];
        self.ix_pks_len = 0;
        self.ix_pks_at = 0;
        self.filter_ix = [0; 256];
        self.filter_ix_len = 0;
        self.cursor = 0;
        self.affected = 0;
        self.rows_len = 0;
        self.row_count = 0;
        self.proj_len = 0;
        self.filt_count = 0;
        self.in_active = false;
        self.in_null = false;
        self.scan_lo_len = 0;
        self.scan_hi_len = 0;
        self.limit = u32::MAX;
        self.sort_active = false;
        self.sort_n = 0;
        self.sort_keys_len = 0;
        self.sort_col = 0;
        self.sort_ty = LogicalType::Null;
        self.sort_desc = false;
        self.distinct = false;
        self.offset = 0;
        self.agg_active = false;
        self.agg_n = 0;
        self.agg_group_col = 0;
        self.agg_group_ty = LogicalType::Null;
        self.agg_grp_count = 0;
        self.queue_len = 0;
        self.m_statements = 0;
        self.m_rows_returned = 0;
        self.m_rows_written = 0;
        self.m_errors = 0;
        self.m_stale_name_retries = 0;
        self.cache_name_len = 0;
        self.cache_table_id = 0;
        self.cache_generation = 0;
        self.cache_valid = false;
        self.cache_descr = false;
        self.cache_split = false;
        self.catalog_steady = false;
        self.unproven = false;
        self.used_cached_name = false;
        self.pending_name_len = 0;
        self.last_generation = 0;
        self.last_revision = 0;
        self.m_queue_rejects = 0;
        self.m_stmt_timeouts = 0;
        self.step_ctr = 0;
        self.inflight_since_ms = 0;
        self.timer_handle = -1;
        self.out_held = 0;
        self.out_held_dest = -1;
        self.rej_held = 0;
        self.rej_held_dest = -1;
    }

    fn busy(&self) -> bool {
        self.phase != P_IDLE
    }
}

// ── Channel helpers ───────────────────────────────────────────────────

/// Write one envelope. `env` is caller-supplied because the payloads
/// here are far too large for a stack buffer inside a module step.
unsafe fn write_envelope(
    sys: &SyscallTable,
    chan: i32,
    msg_type: u8,
    payload_len: usize,
    env: &mut [u8],
) -> bool {
    if chan < 0 || payload_len > u16::MAX as usize {
        return false;
    }
    // The payload is already at `env[ENVELOPE_HDR..]`; only the header
    // is stamped here, so a large response is never copied twice.
    env[0] = msg_type;
    env[1] = (payload_len & 0xFF) as u8;
    env[2] = ((payload_len >> 8) & 0xFF) as u8;
    let total = wire::ENVELOPE_HDR + payload_len;
    (sys.channel_write)(chan, env.as_mut_ptr(), total) == total as i32
}

// ── Reply ─────────────────────────────────────────────────────────────

/// Send a response with no rows: a completion or an error.
fn reply_simple(exec: &mut ExecState, outcome: u8, tag: u8, affected: u64) {
    if answer_unproven(exec) {
        return;
    }
    let (corr, conn, from_mysql) = (exec.corr_id, exec.conn_id, exec.from_mysql);
    let n = {
        let Some(b) = ResponseBuilder::new(&mut exec.resp, corr, conn, outcome, tag, affected, &[])
        else {
            exec.phase = P_IDLE;
            return;
        };
        b.finish()
    };
    ship(exec, n, from_mysql);
    if outcome != OUTCOME_OK {
        exec.m_errors = exec.m_errors.wrapping_add(1);
    }
    finish_job(exec);
}

/// Answer a constant-expression select with a one-row, one-column
/// result set.
///
/// The column is synthesised here rather than read from a catalog,
/// because there is no table involved. PostgreSQL names an unaliased
/// expression `?column?`, and matching that spelling matters: a client
/// that displays headers shows what a real server would.
fn reply_constant(exec: &mut ExecState, value: sql_core::Literal<'_>, alias: Option<&[u8]>) {
    let (ty, cell) = {
        let mut tmp = [0u8; relational::MAX_PLAIN_VALUE_LEN];
        match literal_cell(value, &mut tmp) {
            Some((ty, Some(n))) => {
                exec.rows[..n].copy_from_slice(&tmp[..n]);
                (ty, Some(n))
            }
            Some((ty, None)) => (ty, None),
            None => {
                reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
                return;
            }
        }
    };
    let name = alias.unwrap_or(b"?column?");
    let Some(col) = ColumnDescriptor::new(1, ty, true, false, name) else {
        reply_simple(exec, sql_exec::ERR_NAME_TOO_LONG, TAG_EMPTY, 0);
        return;
    };
    let (corr, conn, from_mysql) = (exec.corr_id, exec.conn_id, exec.from_mysql);
    let n = {
        let (resp, rows) = (&mut exec.resp, &exec.rows);
        let cols: [&ColumnDescriptor; 1] = [&col];
        match ResponseBuilder::new(resp, corr, conn, OUTCOME_OK, TAG_SELECT, 1, &cols) {
            Some(b) => {
                // One cell: `[len:u32][value]`, the same encoding
                // `push_cell` produces. A NULL is the marker with no
                // bytes following — distinct from a zero-length value,
                // because `SELECT NULL` and `SELECT ''` are different
                // answers.
                let mut staged = [0u8; 4 + relational::MAX_PLAIN_VALUE_LEN];
                let total = match cell {
                    None => {
                        staged[..4].copy_from_slice(&sql_exec::NULL_CELL.to_le_bytes());
                        4
                    }
                    Some(n) => {
                        staged[..4].copy_from_slice(&(n as u32).to_le_bytes());
                        staged[4..4 + n].copy_from_slice(&rows[..n]);
                        4 + n
                    }
                };
                b.finish_with_rows(1, &staged[..total])
            }
            None => None,
        }
    };
    ship(exec, n, from_mysql);
    finish_job(exec);
}

/// Encode a bare literal as a typed cell.
///
/// The type comes from the literal's own syntax here — unlike a column
/// value, there is no schema to take it from. The inner `Option` is the
/// NULL/present distinction: `None` means SQL NULL and carries no bytes,
/// which is NOT the same as a present value of length zero.
fn literal_cell(
    lit: sql_core::Literal<'_>,
    out: &mut [u8],
) -> Option<(LogicalType, Option<usize>)> {
    let (ty, v) = match lit {
        sql_core::Literal::Int(x) => (LogicalType::BigInt, Value::BigInt(x)),
        sql_core::Literal::Float(x) => (LogicalType::Double, Value::Double(x)),
        sql_core::Literal::Bool(b) => (LogicalType::Boolean, Value::Boolean(b)),
        sql_core::Literal::Str(s) => (
            LogicalType::VarChar {
                length: relational::MAX_TEXT_LEN as u16,
            },
            Value::Text(s),
        ),
        // A bare NULL, or a function call the connector answers. Typed
        // as text because that is the widest thing a client will accept
        // without complaint, and the value is NULL either way.
        sql_core::Literal::Null => (
            LogicalType::VarChar {
                length: relational::MAX_TEXT_LEN as u16,
            },
            Value::Null,
        ),
    };
    if v.is_null() {
        return Some((ty, None));
    }
    let n = relational::encode_value_plain(out, ty, v)?;
    Some((ty, Some(n)))
}

/// Send the staged result set.
fn reply_rows(exec: &mut ExecState) {
    if answer_unproven(exec) {
        return;
    }
    let (corr, conn, from_mysql) = (exec.corr_id, exec.conn_id, exec.from_mysql);
    // DISTINCT / ORDER BY / OFFSET / LIMIT are all applied here, once every
    // matching row is staged, in SQL's order: dedupe, then sort, then skip
    // OFFSET, then take LIMIT.
    if defer_limit(exec) && !finalize_result(exec) {
        reply_simple(exec, ERR_RESULT_TOO_LARGE, TAG_EMPTY, 0);
        return;
    }
    let (count, rows_len) = (exec.row_count, exec.rows_len);
    // Resolve the projection's descriptors into a local array of
    // references, then build. `td` and `resp` are disjoint fields, so
    // both borrows coexist.
    let mut cols: [&ColumnDescriptor; MAX_COLUMNS] = [&ColumnDescriptor::EMPTY; MAX_COLUMNS];
    let mut ncols = 0usize;
    {
        let td = &exec.td;
        for i in 0..exec.proj_len {
            match td.column(exec.proj[i]) {
                Some(c) => {
                    cols[ncols] = c;
                    ncols += 1;
                }
                None => {
                    // The projection was resolved from this same
                    // descriptor, so this is unreachable — but a
                    // mismatched column would ship a result set whose
                    // headers disagree with its cells, so it fails closed.
                    reply_simple(exec, ERR_CORRUPT, TAG_EMPTY, 0);
                    return;
                }
            }
        }
    }
    let n = {
        let (resp, rows) = (&mut exec.resp, &exec.rows);
        match ResponseBuilder::new(
            resp,
            corr,
            conn,
            OUTCOME_OK,
            TAG_SELECT,
            u64::from(count),
            &cols[..ncols],
        ) {
            Some(b) => b.finish_with_rows(count, &rows[..rows_len]),
            None => None,
        }
    };
    match n {
        Some(_) => {
            exec.m_rows_returned = exec.m_rows_returned.wrapping_add(u64::from(count));
            ship(exec, n, from_mysql);
            finish_job(exec);
        }
        // The staged rows fit their own buffer but not the response.
        // Report it; a truncated result set must not be sent.
        None => reply_simple(exec, ERR_RESULT_TOO_LARGE, TAG_EMPTY, 0),
    }
}

/// Copy a finished response payload into the envelope buffer and write.
/// A response the channel cannot take now is held in `env` and written
/// by [`flush_held`] once it can: a response is never dropped for want of
/// room.
fn ship(exec: &mut ExecState, payload_len: Option<usize>, from_mysql: bool) {
    let Some(len) = payload_len else {
        return;
    };
    let dest = if from_mysql {
        exec.mysql_out
    } else {
        exec.pg_out
    };
    let state = session_state(exec, session_id(exec));
    sql_exec::set_session_state(&mut exec.resp[..len], state);
    {
        let (env, resp) = (&mut exec.env, &exec.resp);
        if wire::ENVELOPE_HDR + len > env.len() {
            return;
        }
        env[wire::ENVELOPE_HDR..wire::ENVELOPE_HDR + len].copy_from_slice(&resp[..len]);
    }
    unsafe {
        let sys = exec.syscalls;
        if !sys.is_null()
            && !write_envelope(&*sys, dest, MSG_SQL_RESPONSE, len, &mut exec.env)
            && dest >= 0
        {
            exec.out_held = wire::ENVELOPE_HDR + len;
            exec.out_held_dest = dest;
            // Level-triggered once expired: the module stays runnable
            // until the response is written and the timer cancelled.
            arm_timer(exec, 1);
        }
    }
}

/// Write the held response, if any: whether none is held now.
fn flush_held(exec: &mut ExecState) -> bool {
    if exec.out_held == 0 {
        return true;
    }
    let sys = exec.syscalls;
    if sys.is_null() {
        return false;
    }
    let total = exec.out_held;
    let n = unsafe { ((*sys).channel_write)(exec.out_held_dest, exec.env.as_mut_ptr(), total) };
    if n != total as i32 {
        return false;
    }
    exec.out_held = 0;
    if !exec.busy() && exec.rej_held == 0 {
        disarm_watchdog(exec);
    }
    true
}

/// Clear the job and start the next queued statement, if any.
fn finish_job(exec: &mut ExecState) {
    // Close the latency bracket opened in `begin_statement`: classify the
    // elapsed µs into the kind's 16-bucket row. Untimed kinds (session
    // control) and a missing clock leave no sample.
    if exec.stmt_kind < 5 && exec.stmt_start_us != 0 && !exec.syscalls.is_null() {
        let now = unsafe { dev_micros(&*exec.syscalls) };
        let dur = now.wrapping_sub(exec.stmt_start_us);
        let mut bi = 0usize;
        while bi < LAT_BOUNDS_US.len() && dur > LAT_BOUNDS_US[bi] {
            bi += 1;
        }
        exec.lat_hist[exec.stmt_kind as usize][bi] =
            exec.lat_hist[exec.stmt_kind as usize][bi].wrapping_add(1);
    }
    exec.stmt_kind = 0xFF;
    exec.stmt_start_us = 0;
    exec.phase = P_IDLE;
    // The statement is done; stop the wake timer so its (level-triggered)
    // expiry does not keep re-stepping an idle executor. A dequeued
    // statement that issues a KV op re-arms it in `kv_send`. A held
    // response keeps it: the timer is what steps the executor to write it.
    if exec.out_held == 0 && exec.rej_held == 0 {
        disarm_watchdog(exec);
    }
    exec.rows_len = 0;
    exec.row_count = 0;
    exec.proj_len = 0;
    exec.filt_count = 0;
    exec.limit = u32::MAX;
    exec.affected = 0;
    exec.cursor = 0;
    // Clear the JOIN machine so the next statement's catalog load is not
    // misrouted into the inner-table probe, and the cascade so a DROP
    // INDEX after a DROP TABLE that failed part way is its own statement.
    exec.join_stage = 0;
    exec.join_left_count = 0;
    exec.drop_cascade = false;
    if exec.committing_slot >= 0 {
        exec.txn_slots[exec.committing_slot as usize].owner = None;
        exec.committing_slot = -1;
    }
    if exec.session_ended {
        exec.session_ended = false;
        forget_session(exec, session_id(exec));
    }
    start_queued(exec);
}

/// Begin the next queued statement, unless a statement is in flight or a
/// response is still held (the statement would build in `env`).
fn start_queued(exec: &mut ExecState) {
    if exec.busy() || exec.out_held != 0 {
        return;
    }
    if exec.queue_len > 0 {
        let next = exec.queue[0];
        let n = exec.queue_len;
        let mut i = 1;
        while i < n {
            exec.queue[i - 1] = exec.queue[i];
            i += 1;
        }
        exec.queue_len = n - 1;
        begin_statement(exec, next.from_mysql, next.len as usize, &next.buf);
    }
}

// ── KV request construction ───────────────────────────────────────────

/// Send one KV request and record the phase its reply belongs to.
///
/// A failed write ends the job with `ERR_STORE` rather than retrying: a
/// full outbound channel that stays full is a wedged graph, and spinning
/// on it would turn that into a livelock while the client waited.
fn kv_send(exec: &mut ExecState, op: u8, body_len: usize, next_phase: u8) {
    exec.kv_corr = exec.kv_corr.wrapping_add(1);
    let corr = exec.kv_corr;
    let (tenant, conn) = (exec.tenant_id, exec.conn_id);
    // The router discards a request longer than it can read, and nothing
    // answers it.
    if body_len > kv_txn::KV_BODY_MAX {
        reply_simple(exec, sql_exec::ERR_TOO_MANY_ITEMS, TAG_EMPTY, 0);
        return;
    }
    // The body has already been staged at `env[BODY_AT..]`.
    let ok = {
        let env = &mut exec.env;
        let at = wire::ENVELOPE_HDR;
        if at + KV_REQ_HEAD + body_len > env.len() {
            false
        } else {
            env[at..at + 8].copy_from_slice(&corr.to_le_bytes());
            env[at + 8] = PROTO_INTERNAL_SQL;
            env[at + 9..at + 13].copy_from_slice(&tenant.to_le_bytes());
            env[at + 13] = conn;
            env[at + 14] = 0; // default consistency
            env[at + 15] = op;
            env[at + 16..at + 18].copy_from_slice(&(body_len as u16).to_le_bytes());
            true
        }
    };
    if !ok {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    }
    let (sent, now) = unsafe {
        let sys = exec.syscalls;
        if sys.is_null() {
            (false, 0)
        } else {
            let ok = write_envelope(
                &*sys,
                exec.kv_out,
                MSG_KV_REQUEST,
                KV_REQ_HEAD + body_len,
                &mut exec.env,
            );
            (ok, dev_millis(&*sys))
        }
    };
    if sent {
        exec.phase = next_phase;
        // Arm the watchdog: this is the instant we begin waiting for a
        // reply that may never come. Refreshed at every KV hop so a
        // legitimately multi-hop statement is judged per-hop, not by its
        // whole-statement wall time.
        exec.inflight_since_ms = now;
        arm_watchdog(exec);
    } else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
    }
}

/// The store is still working on the KV exchange in flight (the router's
/// `MSG_KV_PENDING`, `[corr_id u64][conn_id u8]` in `exec.scratch`): the
/// watchdog starts again. It reclaims a statement whose reply is never
/// coming, not one a loaded store is taking long to decide.
fn on_kv_pending(exec: &mut ExecState, now: u64) {
    let corr = u64::from_le_bytes(exec.scratch[..8].try_into().unwrap_or([0; 8]));
    if !exec.busy() || corr != exec.kv_corr || now == 0 {
        return;
    }
    exec.inflight_since_ms = now;
    arm_watchdog(exec);
}

/// Arm the one-shot wake timer for `WEDGE_TIMER_MS`. Its firing makes the
/// module runnable, so `module_step` runs the watchdog check even if no
/// SQL is arriving to step it. A no-op when the platform gave no timer.
fn arm_watchdog(exec: &mut ExecState) {
    arm_timer(exec, WEDGE_TIMER_MS);
}

/// Arm the wake timer for `ms`.
fn arm_timer(exec: &mut ExecState, ms: u32) {
    if exec.timer_handle < 0 {
        return;
    }
    unsafe {
        let sys = exec.syscalls;
        if sys.is_null() {
            return;
        }
        let mut ms = ms.to_le_bytes();
        ((*sys).provider_call)(
            exec.timer_handle,
            TIMER_SET,
            ms.as_mut_ptr(),
            4,
            core::ptr::null_mut(),
            0,
        );
    }
}

/// Disarm the wake timer once a statement leaves flight. The timer is
/// level-triggered — an expired-but-active timer keeps the module
/// runnable — so cancelling on completion is what stops a fired watchdog
/// from hot-spinning the executor while it is idle.
fn disarm_watchdog(exec: &mut ExecState) {
    if exec.timer_handle < 0 {
        return;
    }
    unsafe {
        let sys = exec.syscalls;
        if sys.is_null() {
            return;
        }
        ((*sys).provider_call)(
            exec.timer_handle,
            TIMER_CANCEL,
            core::ptr::null_mut(),
            0,
            core::ptr::null_mut(),
            0,
        );
    }
}

/// Fixed head of a `MSG_KV_REQUEST` payload, up to its body.
const KV_REQ_HEAD: usize = 18;
/// Offset in `env` where a KV request body is staged.
const BODY_AT: usize = wire::ENVELOPE_HDR + KV_REQ_HEAD;

/// Stage a `KV_OP_GET` body: `[key_len:u16][key…]`.
fn stage_get(exec: &mut ExecState, key: &[u8]) -> Option<usize> {
    let env = &mut exec.env;
    let need = 2 + key.len();
    if BODY_AT + need > env.len() {
        return None;
    }
    env[BODY_AT..BODY_AT + 2].copy_from_slice(&(key.len() as u16).to_le_bytes());
    env[BODY_AT + 2..BODY_AT + need].copy_from_slice(key);
    Some(need)
}

/// Stage a `KV_OP_PUT` body:
/// `[key_len:u16][key][value_len:u32][value][flags:u8][expiry:u64]`.
fn stage_put(exec: &mut ExecState, key: &[u8], value: &[u8], flags: u8) -> Option<usize> {
    let env = &mut exec.env;
    let need = 2 + key.len() + 4 + value.len() + 1 + 8;
    if BODY_AT + need > env.len() {
        return None;
    }
    let mut p = BODY_AT;
    env[p..p + 2].copy_from_slice(&(key.len() as u16).to_le_bytes());
    p += 2;
    env[p..p + key.len()].copy_from_slice(key);
    p += key.len();
    env[p..p + 4].copy_from_slice(&(value.len() as u32).to_le_bytes());
    p += 4;
    env[p..p + value.len()].copy_from_slice(value);
    p += value.len();
    env[p] = flags;
    p += 1;
    env[p..p + 8].copy_from_slice(&0u64.to_le_bytes());
    Some(need)
}

/// Stage a `KV_OP_INCR` body: `[key_len:u16][key][delta:i64]`.
fn stage_incr(exec: &mut ExecState, key: &[u8], delta: i64) -> Option<usize> {
    let env = &mut exec.env;
    let need = 2 + key.len() + 8;
    if BODY_AT + need > env.len() {
        return None;
    }
    env[BODY_AT..BODY_AT + 2].copy_from_slice(&(key.len() as u16).to_le_bytes());
    let mut p = BODY_AT + 2;
    env[p..p + key.len()].copy_from_slice(key);
    p += key.len();
    env[p..p + 8].copy_from_slice(&delta.to_le_bytes());
    Some(need)
}

/// Stage a `KV_OP_RANGE_SCAN` body:
/// `[start_len:u16][start][end_len:u16][end][cursor:u64][limit:u16]`.
fn stage_range_scan(
    exec: &mut ExecState,
    start: &[u8],
    end: &[u8],
    cursor: u64,
    limit: u16,
) -> Option<usize> {
    let env = &mut exec.env;
    let need = 2 + start.len() + 2 + end.len() + 8 + 2;
    if BODY_AT + need > env.len() {
        return None;
    }
    let mut p = BODY_AT;
    env[p..p + 2].copy_from_slice(&(start.len() as u16).to_le_bytes());
    p += 2;
    env[p..p + start.len()].copy_from_slice(start);
    p += start.len();
    env[p..p + 2].copy_from_slice(&(end.len() as u16).to_le_bytes());
    p += 2;
    env[p..p + end.len()].copy_from_slice(end);
    p += end.len();
    env[p..p + 8].copy_from_slice(&cursor.to_le_bytes());
    p += 8;
    env[p..p + 2].copy_from_slice(&limit.to_le_bytes());
    Some(need)
}

// ── Key builders ──────────────────────────────────────────────────────

/// The catalog name-index key for a table name.
fn name_key(out: &mut [u8], name: &[u8]) -> Option<usize> {
    let mut body = [0u8; relational::CATALOG_NAME_KEY_MAX];
    let n = relational::encode_catalog_name_key(&mut body, DATABASE_ID, ObjectKind::Table, name)?;
    kv_key(out, relational::KS_RELATIONAL_CATALOG_NAME, &body[..n])
}

/// The catalog key for a table descriptor.
fn descr_key(out: &mut [u8], table_id: u32) -> Option<usize> {
    let mut body = [0u8; relational::CATALOG_KEY_LEN];
    let n = relational::encode_catalog_key(&mut body, DATABASE_ID, ObjectKind::Table, table_id)?;
    kv_key(out, relational::KS_RELATIONAL_CATALOG, &body[..n])
}

/// The catalog-name key for an INDEX name.
fn index_name_key(out: &mut [u8], name: &[u8]) -> Option<usize> {
    let mut body = [0u8; relational::CATALOG_NAME_KEY_MAX];
    let n = relational::encode_catalog_name_key(&mut body, DATABASE_ID, ObjectKind::Index, name)?;
    kv_key(out, relational::KS_RELATIONAL_CATALOG_NAME, &body[..n])
}

/// The catalog key for an index descriptor.
fn index_descr_key(out: &mut [u8], index_id: u32) -> Option<usize> {
    let mut body = [0u8; relational::CATALOG_KEY_LEN];
    let n = relational::encode_catalog_key(&mut body, DATABASE_ID, ObjectKind::Index, index_id)?;
    kv_key(out, relational::KS_RELATIONAL_CATALOG, &body[..n])
}

/// The table-id allocator key.
fn allocator_key(out: &mut [u8]) -> Option<usize> {
    let mut body = [0u8; 8];
    let n = relational::encode_sequence_key(&mut body, TABLE_ID_SEQUENCE)?;
    kv_key(out, relational::KS_RELATIONAL_SEQUENCE, &body[..n])
}

/// The scan bounds for every row of one table.
fn table_bounds(table_id: u32, start: &mut [u8], end: &mut [u8]) -> Option<(usize, usize)> {
    let mut body = [0u8; relational::TABLE_ID_LEN];
    let bn = relational::encode_table_prefix(&mut body, table_id)?;
    let sn = kv_key(start, relational::KS_RELATIONAL_TABLE, &body[..bn])?;
    let en = prefix_successor(&start[..sn], end)?;
    Some((sn, en))
}

/// Emit one diagnostic line. Present because the alternative when a
/// path fails is guessing which of a dozen `ERR_STORE` sites fired, and
/// a module that cannot report its own effective state makes silence
/// ambiguous.
fn diag(exec: &ExecState, tag: &[u8], a: u8, b: u64) {
    unsafe {
        let sys = exec.syscalls;
        if sys.is_null() {
            return;
        }
        let mut line = [0u8; 96];
        let n = tag.len().min(48);
        line[..n].copy_from_slice(&tag[..n]);
        let mut p = n;
        line[p] = b' ';
        p += 1;
        // Two hex-ish fields is enough to name the site and its code.
        for shift in [4u32, 0] {
            line[p] = hexit((a >> shift) & 0xF);
            p += 1;
        }
        line[p] = b' ';
        p += 1;
        for shift in (0..16).rev() {
            line[p] = hexit(((b >> (shift * 4)) & 0xF) as u8);
            p += 1;
        }
        dev_log(&*sys, 2, line.as_ptr(), p);
    }
}

fn hexit(n: u8) -> u8 {
    if n < 10 {
        b'0' + n
    } else {
        b'a' + (n - 10)
    }
}

// ── Statement entry ───────────────────────────────────────────────────

/// The session of the statement in flight.
fn session_id(exec: &ExecState) -> SessionId {
    SessionId {
        from_mysql: exec.from_mysql,
        conn_id: exec.conn_id,
        session: exec.session,
    }
}

/// What the answer to session `id` says of it. The transaction a COMMIT
/// is sending is over, whatever comes of it.
fn session_state(exec: &ExecState, id: SessionId) -> u8 {
    let mut state = 0;
    if open_txn(exec, id).is_some_and(|i| i as i8 != exec.committing_slot) {
        state |= sql_exec::SESSION_IN_TRANSACTION;
    }
    if manual_commit(exec, id) {
        state |= sql_exec::SESSION_MANUAL_COMMIT;
    }
    state
}

/// Drop everything held for a session between its statements.
fn forget_session(exec: &mut ExecState, id: SessionId) {
    if let Some(i) = open_txn(exec, id) {
        exec.txn_slots[i].owner = None;
    }
    if manual_commit(exec, id) {
        exec.manual_commit[id.conn_id as usize] = 0;
    }
}

/// A connection closed. What it had queued will have nobody to answer and
/// is not run. A statement already in flight is left to finish — its
/// write may be in the log — and the session is forgotten behind it.
fn on_session_end(exec: &mut ExecState, id: SessionId) {
    let mut kept = 0;
    for i in 0..exec.queue_len {
        let q = &exec.queue[i];
        let theirs = q.from_mysql == id.from_mysql
            && sql_exec::decode_sql_request(&q.buf[..q.len as usize])
                .is_some_and(|r| r.conn_id == id.conn_id && r.session == id.session);
        if !theirs {
            if kept != i {
                exec.queue[kept] = exec.queue[i];
            }
            kept += 1;
        }
    }
    exec.queue_len = kept;
    if exec.busy() && session_id(exec) == id {
        exec.session_ended = true;
    } else {
        forget_session(exec, id);
    }
}

/// Accept one `MSG_SQL_REQUEST`: run it, or queue it, or refuse.
fn on_sql_request(exec: &mut ExecState, from_mysql: bool, payload: &[u8]) {
    if let Some(req) = sql_exec::decode_sql_request(payload) {
        if req.kind == sql_exec::KIND_SESSION_END {
            on_session_end(
                exec,
                SessionId {
                    from_mysql,
                    conn_id: req.conn_id,
                    session: req.session,
                },
            );
            return;
        }
    }
    if exec.busy() || exec.out_held != 0 {
        if exec.queue_len >= QUEUE_DEPTH {
            // Report it. A dropped statement is a client hung forever;
            // ERR_BUSY is a condition it can back off from.
            exec.m_queue_rejects = exec.m_queue_rejects.wrapping_add(1);
            reject_now(exec, from_mysql, payload, ERR_BUSY);
            return;
        }
        let slot = exec.queue_len;
        let n = payload.len().min(SCRATCH_BUF);
        exec.queue[slot].len = n as u16;
        exec.queue[slot].from_mysql = from_mysql;
        exec.queue[slot].buf[..n].copy_from_slice(&payload[..n]);
        exec.queue_len += 1;
        return;
    }
    begin_statement(exec, from_mysql, payload.len(), payload);
}

/// Answer a request we are not going to run, without disturbing the job
/// in flight. The correlation and connection come from the REFUSED
/// request, not from the running one — replying with the running job's
/// identity would deliver the error to the wrong client.
fn reject_now(exec: &mut ExecState, from_mysql: bool, payload: &[u8], code: u8) {
    let Some(req) = sql_exec::decode_sql_request(payload) else {
        return;
    };
    let (corr, conn) = (req.corr_id, req.conn_id);
    let n = {
        let Some(b) = ResponseBuilder::new(&mut exec.resp, corr, conn, code, TAG_EMPTY, 0, &[])
        else {
            return;
        };
        b.finish()
    };
    exec.m_errors = exec.m_errors.wrapping_add(1);
    let Some(len) = n else {
        return;
    };
    let id = SessionId {
        from_mysql,
        conn_id: conn,
        session: req.session,
    };
    let state = session_state(exec, id);
    sql_exec::set_session_state(&mut exec.resp[..len], state);
    let total = wire::ENVELOPE_HDR + len;
    if total > exec.rej_env.len() {
        return;
    }
    let dest = if from_mysql {
        exec.mysql_out
    } else {
        exec.pg_out
    };
    exec.rej_env[wire::ENVELOPE_HDR..total].copy_from_slice(&exec.resp[..len]);
    unsafe {
        let sys = exec.syscalls;
        if !sys.is_null()
            && !write_envelope(&*sys, dest, MSG_SQL_RESPONSE, len, &mut exec.rej_env)
            && dest >= 0
        {
            exec.rej_held = total;
            exec.rej_held_dest = dest;
            arm_timer(exec, 1);
        }
    }
}

/// Write the held refusal, if any: whether none is held now.
fn flush_rej(exec: &mut ExecState) -> bool {
    if exec.rej_held == 0 {
        return true;
    }
    let sys = exec.syscalls;
    if sys.is_null() {
        return false;
    }
    let total = exec.rej_held;
    let n = unsafe { ((*sys).channel_write)(exec.rej_held_dest, exec.rej_env.as_mut_ptr(), total) };
    if n != total as i32 {
        return false;
    }
    exec.rej_held = 0;
    if exec.busy() {
        // The statement in flight is judged by its own deadline again.
        arm_watchdog(exec);
    } else if exec.out_held == 0 {
        disarm_watchdog(exec);
    }
    true
}

/// Parse a statement and take the first step of executing it.
fn begin_statement(exec: &mut ExecState, from_mysql: bool, len: usize, payload: &[u8]) {
    let Some(req) = sql_exec::decode_sql_request(&payload[..len.min(payload.len())]) else {
        return; // malformed envelope: nothing to reply to
    };
    exec.from_mysql = from_mysql;
    exec.corr_id = req.corr_id;
    exec.conn_id = req.conn_id;
    exec.session = req.session;
    exec.tenant_id = req.tenant_id;
    // What fits of a statement too long is not that statement, so none of
    // it is kept; `accepted` answers it once the job is set up.
    let sl = if req.sql.len() <= sql_core::MAX_SQL_LEN {
        req.sql.len()
    } else {
        0
    };
    exec.sql[..sl].copy_from_slice(&req.sql[..sl]);
    exec.sql_len = sl as u16;
    let dialect = if from_mysql {
        sql_core::Dialect::MySql
    } else {
        sql_core::Dialect::Postgres
    };
    let accepted = if sl < req.sql.len() {
        Err(sql_core::SqlError::TooLong)
    } else {
        sql_core::canonicalize(&mut exec.sql[..sl], dialect)
    };
    exec.m_statements = exec.m_statements.wrapping_add(1);
    // Latency bracket opens here; the kind is classified after parse
    // (`step_statement`) and `finish_job` closes the bracket.
    exec.stmt_kind = 0xFF;
    exec.stmt_start_us = unsafe {
        if exec.syscalls.is_null() {
            0
        } else {
            dev_micros(&*exec.syscalls)
        }
    };
    // Per-STATEMENT: whether this job's result needs generation
    // validation is a property of this statement, not of the module's
    // lifetime.
    exec.used_cached_name = false;
    exec.unproven = false;
    exec.page_retries = 0;
    // The job is now "in flight" for the purposes of `reply_simple`
    // even before a KV request goes out, so a statement answered
    // entirely from here still clears correctly.
    exec.phase = P_NAME;
    match accepted {
        Ok(()) => step_statement(exec),
        Err(e) => reply_simple(exec, error_code(e), TAG_EMPTY, 0),
    }
}

/// Dispatch on the parsed statement. Called with the text already in
/// `exec.sql`; the text is copied to a local first because parsing
/// borrows it and the dispatch mutates `exec`.
fn step_statement(exec: &mut ExecState) {
    let mut text = [0u8; sql_core::MAX_SQL_LEN];
    let n = exec.sql_len as usize;
    text[..n].copy_from_slice(&exec.sql[..n]);
    let stmt = match parse(&text[..n]) {
        Ok(s) => s,
        Err(e) => {
            reply_simple(exec, error_code(e), TAG_EMPTY, 0);
            return;
        }
    };
    // Classify for the query-latency histogram's declared dimension
    // (manifest `db.operation.name` enum order). Session control and empty
    // statements are protocol chatter, not queries — untimed (0xFF).
    exec.stmt_kind = match &stmt {
        Statement::Select(_) => 0,
        Statement::Insert(_) => 1,
        Statement::Update(_) => 2,
        Statement::Delete(_) => 3,
        Statement::CreateTable(_)
        | Statement::DropTable { .. }
        | Statement::CreateIndex { .. }
        | Statement::DropIndex { .. } => 4,
        _ => 0xFF,
    };
    // Transaction gate: inside an open BEGIN … COMMIT, only INSERT
    // (buffered) and the session verbs are honoured. A read cannot see the
    // transaction's own buffered writes, and UPDATE/DELETE-in-transaction
    // is not buffered yet, so both refuse rather than answer wrongly —
    // the transaction stays open for the client to COMMIT or ROLLBACK.
    // With autocommit off an UPDATE or DELETE would open one, so it is
    // refused the same way rather than committed behind the client's back.
    let id = session_id(exec);
    let refused = if open_txn(exec, id).is_some() {
        !matches!(
            stmt,
            Statement::Insert(_) | Statement::Session(_) | Statement::Empty
        )
    } else {
        manual_commit(exec, id) && matches!(stmt, Statement::Update(_) | Statement::Delete(_))
    };
    if refused {
        reply_simple(exec, sql_exec::ERR_UNSUPPORTED, TAG_EMPTY, 0);
        return;
    }

    match stmt {
        Statement::Empty => reply_simple(exec, OUTCOME_OK, TAG_EMPTY, 0),
        Statement::Session(s) => {
            match s {
                // BEGIN opens a deferred write batch, COMMIT replays it as
                // one atomic TXN, ROLLBACK drops it. See the transaction
                // section above.
                sql_core::SessionStatement::Begin => begin_txn(exec),
                sql_core::SessionStatement::Commit => commit_txn(exec),
                sql_core::SessionStatement::Rollback => rollback_txn(exec),
                sql_core::SessionStatement::Set { autocommit } => {
                    set_autocommit(exec, autocommit);
                }
                sql_core::SessionStatement::Show(_) => reply_simple(exec, OUTCOME_OK, TAG_SHOW, 0),
                sql_core::SessionStatement::SelectConstant { value, alias } => {
                    // A constant select must return a ROW, not just a
                    // completion. `SELECT 1` is the liveness probe every
                    // driver and pooler sends (and it reads no store
                    // state, so it is allowed even inside a transaction).
                    reply_constant(exec, value, alias);
                }
            }
        }
        // Every DDL/DML path starts by resolving the table name, so they
        // share one first step.
        Statement::CreateTable(ct) => start_name_lookup(exec, ct.name),
        Statement::DropTable { name, .. } => start_name_lookup(exec, name),
        // CREATE INDEX resolves the TABLE first (the index hangs off
        // its descriptor); DROP INDEX resolves the INDEX name.
        Statement::CreateIndex { table, .. } => start_name_lookup(exec, table),
        Statement::DropIndex { name, .. } => send_index_name_lookup(exec, name, P_DI_NAME),
        Statement::Insert(ins) => start_name_lookup(exec, ins.table),
        Statement::Select(s) => start_name_lookup(exec, s.table),
        Statement::Delete(d) => start_name_lookup(exec, d.table),
        Statement::Update(u) => start_name_lookup(exec, u.table),
        Statement::AlterTableAddColumn { table, .. } => start_name_lookup(exec, table),
    }
}

/// Is this statement's first keyword SELECT?
///
/// Deliberately dumber than the parser: leading ASCII whitespace, then
/// a case-insensitive `SELECT` followed by more whitespace. Anything
/// else — including comments, which this never sees in practice — is
/// "no", and "no" only costs the lookup. The parser proper runs after
/// the lookup returns (`after_name`), so at cache-decision time this
/// prefix test is all the statement-kind information that exists, and
/// it errs in the only safe direction.
fn statement_is_select(exec: &ExecState) -> bool {
    let sql = &exec.sql[..exec.sql_len as usize];
    let mut i = 0;
    while i < sql.len() && sql[i].is_ascii_whitespace() {
        i += 1;
    }
    if sql.len() < i + 7 {
        return false;
    }
    sql[i..i + 6].eq_ignore_ascii_case(b"SELECT") && sql[i + 6].is_ascii_whitespace()
}

/// Start the SELECT over from its first name lookup, trusting nothing
/// cached. It has written nothing and answered nothing, and `start_select`
/// resets what it had gathered.
fn redo_select(exec: &mut ExecState) {
    exec.cache_valid = false;
    exec.used_cached_name = false;
    exec.unproven = false;
    exec.join_stage = 0;
    let mut text = [0u8; sql_core::MAX_SQL_LEN];
    let n = statement_text(exec, &mut text);
    match parse(&text[..n]) {
        Ok(Statement::Select(s)) => start_name_lookup(exec, s.table),
        _ => reply_simple(exec, ERR_STORE, TAG_EMPTY, 0),
    }
}

/// An answer reached from cached descriptors alone (an unknown column, a
/// predicate no row can meet) may be a stale one: reach it again from the
/// store's. Whether that was needed.
fn answer_unproven(exec: &mut ExecState) -> bool {
    if exec.unproven {
        exec.m_stale_name_retries = exec.m_stale_name_retries.wrapping_add(1);
        redo_select(exec);
        return true;
    }
    false
}

/// Run a SELECT on the cached descriptors.
fn select_cached(exec: &mut ExecState) {
    exec.table_id = exec.cache_table_id;
    exec.td = exec.cache_td;
    exec.idx = exec.cache_idx;
    exec.idx_count = exec.cache_idx_count;
    exec.idx_overflow = false;
    exec.unproven = true;
    let mut text = [0u8; sql_core::MAX_SQL_LEN];
    let n = statement_text(exec, &mut text);
    match parse(&text[..n]) {
        Ok(Statement::Select(sel)) => start_select(exec, &sel),
        Ok(_) => reply_simple(exec, ERR_STORE, TAG_EMPTY, 0),
        Err(e) => reply_simple(exec, error_code(e), TAG_EMPTY, 0),
    }
}

fn start_name_lookup(exec: &mut ExecState, table: &[u8]) {
    // Remember the name: the reply is cached under it.
    let keep = table.len().min(MAX_CACHED_NAME);
    exec.pending_name[..keep].copy_from_slice(&table[..keep]);
    exec.pending_name_len = keep as u8;

    // Cache hit, SELECT only (see the cache fields for why mutating
    // statements must not be served from here). The id is assumed, and
    // `used_cached_name` arms the generation validator in
    // `on_kv_response` — nothing reaches the client until the reply
    // proves the mapping was current when the read executed.
    if statement_is_select(exec)
        && exec.cache_valid
        && exec.cache_name_len as usize == table.len()
        && table.len() <= MAX_CACHED_NAME
        && exec.cache_name[..table.len()] == *table
    {
        exec.used_cached_name = true;
        exec.catalog_steady = true;
        // A JOIN's inner table is not what the statement selects from.
        if exec.cache_descr && !exec.cache_split && exec.join_stage != 2 {
            select_cached(exec);
            return;
        }
        let id_be = exec.cache_table_id.to_be_bytes();
        after_name(exec, KV_RESULT_OK, &id_be);
        return;
    }

    exec.used_cached_name = false;
    let mut key = [0u8; MAX_KV_KEY];
    let Some(kn) = name_key(&mut key, table) else {
        reply_simple(exec, sql_exec::ERR_NAME_TOO_LONG, TAG_EMPTY, 0);
        return;
    };
    let Some(bn) = stage_get(exec, &key[..kn]) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    kv_send(exec, KV_OP_GET, bn, P_NAME);
}

// ── KV reply dispatch ─────────────────────────────────────────────────

/// A decoded `MSG_KV_RESPONSE`: `[corr:8][conn:1][result:1][rev:8]
/// [blen:2][body]`.
struct KvReply<'a> {
    corr_id: u64,
    result: u8,
    body: &'a [u8],
    /// The catalog generation current when this reply's command
    /// executed, from the MSG_KV_RESPONSE fence tail. Zero if the
    /// responder sent no tail — and zero matches no cache entry, so an
    /// absent tail degrades to always revalidating.
    catalog_generation: u64,
    /// The partition that answered, from the same tail.
    source_id: u32,
    /// The store revision it was answered at.
    revision: u64,
}

fn decode_kv_reply(payload: &[u8]) -> Option<KvReply<'_>> {
    if payload.len() < 20 {
        return None;
    }
    let blen = u16::from_le_bytes([payload[18], payload[19]]) as usize;
    if payload.len() < 20 + blen {
        return None;
    }
    let mut c = [0u8; 8];
    c.copy_from_slice(&payload[0..8]);
    let mut rev = [0u8; 8];
    rev.copy_from_slice(&payload[10..18]);
    // Catalog generation rides the fence tail after the body.
    let (catalog_generation, source_id) = wire::FenceTail::decode(&payload[20 + blen..])
        .map_or((0, 0), |t| (t.catalog_generation, t.source_id));
    Some(KvReply {
        corr_id: u64::from_le_bytes(c),
        result: payload[9],
        body: &payload[20..20 + blen],
        catalog_generation,
        source_id,
        revision: u64::from_le_bytes(rev),
    })
}

fn on_kv_response(exec: &mut ExecState, payload: &[u8]) {
    let Some(r) = decode_kv_reply(payload) else {
        return;
    };
    // A reply from an abandoned job must not be applied to the current
    // one: it would answer this client's statement with another's data.
    if exec.phase == P_IDLE || r.corr_id != exec.kv_corr {
        return;
    }
    // `payload` is the caller's copy of the reply, not `exec` state, so
    // the body is borrowed whole while the handlers mutate `exec`.
    let (result, body) = (r.result, r.body);
    let body_len = body.len();
    exec.last_generation = r.catalog_generation;
    exec.last_source = r.source_id;
    exec.last_revision = r.revision;

    // Late validation of an optimistic cache hit. The mapping was
    // assumed, not trusted; this is where it is checked, BEFORE any
    // reply handler can turn the result into an answer. Only SELECTs
    // are ever served from the cache, so nothing has been written and
    // redoing the whole statement against a real lookup is always
    // safe.
    let vouched = r.source_id == exec.cache_source;
    if exec.unproven && !vouched {
        exec.cache_split = true;
    }
    if exec.used_cached_name
        && (r.catalog_generation != exec.cache_generation || (exec.unproven && !vouched))
    {
        exec.m_stale_name_retries = exec.m_stale_name_retries.wrapping_add(1);
        redo_select(exec);
        return;
    }
    // The map changed under a scan, and a cursor of the old one could skip
    // or repeat rows.
    if result == types::KV_RESULT_DIRTY_EPOCH
        && statement_is_select(exec)
        && exec.page_retries < MAX_PAGE_RETRIES
    {
        exec.page_retries += 1;
        redo_select(exec);
        return;
    }
    exec.unproven = false;
    exec.catalog_steady &= vouched && r.catalog_generation == exec.cache_generation;

    // What these two mean does not depend on what was asked.
    match result {
        types::KV_RESULT_TXN_PENDING => {
            return reply_simple(exec, sql_exec::ERR_SERIALIZATION, TAG_EMPTY, 0)
        }
        types::KV_RESULT_OUTCOME_UNKNOWN => {
            return reply_simple(exec, sql_exec::ERR_OUTCOME_UNKNOWN, TAG_EMPTY, 0)
        }
        _ => {}
    }

    match exec.phase {
        P_NAME => after_name(exec, result, &body[..body_len]),
        P_CT_ALLOC => after_ct_alloc(exec, result, &body[..body_len]),
        P_CT_DESCR => after_ct_descr(exec, result),
        P_CT_NAME => after_ct_name(exec, result),
        P_DESCR => after_descr(exec, result, &body[..body_len]),
        P_INS_ROW => after_ins_row(exec, result),
        P_INS_TXN => after_ins_txn(exec, result, &body[..body_len]),
        P_CI_NAME => after_ci_name(exec, result),
        P_CI_ALLOC => after_ci_alloc(exec, result, &body[..body_len]),
        P_CI_EMPTY => after_ci_empty(exec, result, &body[..body_len]),
        P_CI_DESCR => after_ci_descr(exec, result),
        P_CI_NAME_W => after_ci_name_w(exec, result),
        P_DI_NAME => after_di_name(exec, result, &body[..body_len]),
        P_DI_DESCR => after_di_descr(exec, result),
        P_DI_NAME_W => after_di_name_w(exec, result),
        P_LIST => after_list(exec, result, &body[..body_len]),
        P_SEL_IX => after_sel_ix(exec, result, &body[..body_len]),
        P_SEL_IXROW => after_sel_ixrow(exec, result, &body[..body_len]),
        P_SEL_SCAN => after_sel_scan(exec, result, &body[..body_len]),
        P_JOIN_LEFT => after_join_left(exec, result, &body[..body_len]),
        P_JOIN_RIGHT => after_join_right(exec, result, &body[..body_len]),
        P_AGG_SCAN => after_agg_scan(exec, result, &body[..body_len]),
        P_ALTER_WRITE => match result {
            KV_RESULT_OK => reply_simple(exec, OUTCOME_OK, TAG_ALTER, 0),
            _ => reply_simple(exec, ERR_STORE, TAG_EMPTY, 0),
        },
        P_SEL_POINT => after_sel_point(exec, result, &body[..body_len]),
        P_DROP_DESCR => after_drop_descr(exec, result),
        P_DROP_NAME => after_drop_name(exec, result),
        P_WRITE_SCAN => after_write_scan(exec, result, &body[..body_len]),
        P_WRITE_TXN => after_write_txn(exec, result, &body[..body_len]),
        _ => reply_simple(exec, ERR_STORE, TAG_EMPTY, 0),
    }
}

/// Re-parse the statement into a local buffer so a handler can consult
/// it. Returns the text length; the caller parses `text[..n]`.
fn statement_text(exec: &ExecState, text: &mut [u8]) -> usize {
    let n = (exec.sql_len as usize).min(text.len());
    text[..n].copy_from_slice(&exec.sql[..n]);
    n
}

/// The name lookup came back. Every statement kind branches here on
/// whether the table exists.
fn after_name(exec: &mut ExecState, result: u8, body: &[u8]) {
    let exists = result == KV_RESULT_OK;
    if !exists && result != KV_RESULT_NOT_FOUND {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    }
    if exists {
        // The name-index value is the table id, big-endian so the value
        // and the key halves of the catalog agree on byte order.
        if body.len() < 4 {
            reply_simple(exec, ERR_CORRUPT, TAG_EMPTY, 0);
            return;
        }
        exec.table_id = u32::from_be_bytes([body[0], body[1], body[2], body[3]]);
        // A REAL lookup refreshes the cache, stamped with the
        // generation observed on the reply that produced it.
        //
        // Generation ZERO means "no generation available" — the
        // separated path, where DataResponse cannot carry it yet — and
        // an unavailable generation must disable the cache, not arm it:
        // a mapping stamped 0 would validate against every later 0 and
        // serve a stale table id across compute graphs. On the combined
        // path a found table implies at least one catalog write, so a
        // real generation is never 0 here.
        if !exec.used_cached_name && exec.last_generation != 0 {
            let n = exec.pending_name_len as usize;
            if n > 0 && n <= MAX_CACHED_NAME {
                exec.cache_name[..n].copy_from_slice(&exec.pending_name[..n]);
                exec.cache_name_len = n as u8;
                exec.cache_table_id = exec.table_id;
                exec.cache_generation = exec.last_generation;
                exec.cache_source = exec.last_source;
                exec.cache_valid = true;
                exec.cache_descr = false;
                exec.catalog_steady = true;
            }
        }
    }

    let mut text = [0u8; sql_core::MAX_SQL_LEN];
    let n = statement_text(exec, &mut text);
    let stmt = match parse(&text[..n]) {
        Ok(s) => s,
        Err(e) => {
            reply_simple(exec, error_code(e), TAG_EMPTY, 0);
            return;
        }
    };
    match stmt {
        Statement::CreateTable(ct) => {
            if exists {
                // `IF NOT EXISTS` makes an existing table a success —
                // which is what the client asked for, and reporting an
                // error would break idempotent schema setup scripts.
                if ct.if_not_exists {
                    reply_simple(exec, OUTCOME_OK, TAG_CREATE_TABLE, 0);
                } else {
                    reply_simple(exec, ERR_TABLE_EXISTS, TAG_EMPTY, 0);
                }
                return;
            }
            // Allocate an id with a durable INCR. Doing this BEFORE
            // writing anything means a crash here leaks an id and
            // nothing else; the reverse order could leave a descriptor
            // no name resolves to.
            let mut key = [0u8; MAX_KV_KEY];
            let Some(kn) = allocator_key(&mut key) else {
                reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
                return;
            };
            let Some(bn) = stage_incr(exec, &key[..kn], 1) else {
                reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
                return;
            };
            kv_send(exec, KV_OP_INCR, bn, P_CT_ALLOC);
        }
        Statement::DropTable { if_exists, .. } => {
            if !exists {
                if if_exists {
                    reply_simple(exec, OUTCOME_OK, TAG_DROP_TABLE, 0);
                } else {
                    reply_simple(exec, ERR_NO_SUCH_TABLE, TAG_EMPTY, 0);
                }
                return;
            }
            start_descr_read(exec);
        }
        Statement::Insert(_)
        | Statement::Select(_)
        | Statement::CreateIndex { .. }
        | Statement::Delete(_)
        | Statement::Update(_)
        | Statement::AlterTableAddColumn { .. } => {
            if !exists {
                reply_simple(exec, ERR_NO_SUCH_TABLE, TAG_EMPTY, 0);
                return;
            }
            start_descr_read(exec);
        }
        _ => reply_simple(exec, ERR_STORE, TAG_EMPTY, 0),
    }
}

fn start_descr_read(exec: &mut ExecState) {
    let mut key = [0u8; MAX_KV_KEY];
    let Some(kn) = descr_key(&mut key, exec.table_id) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    let Some(bn) = stage_get(exec, &key[..kn]) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    kv_send(exec, KV_OP_GET, bn, P_DESCR);
}

fn after_ct_alloc(exec: &mut ExecState, result: u8, body: &[u8]) {
    if result != KV_RESULT_INTEGER || body.len() < 8 {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    }
    let mut v = [0u8; 8];
    v.copy_from_slice(&body[0..8]);
    let counter = i64::from_le_bytes(v);
    // Table id 0 is reserved so a zero-valued key is never mistaken for
    // a real table; the allocator's first INCR returns 1.
    if counter <= 0 || counter > u32::MAX as i64 {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    }
    exec.table_id = counter as u32;

    let mut text = [0u8; sql_core::MAX_SQL_LEN];
    let n = statement_text(exec, &mut text);
    let Ok(Statement::CreateTable(ct)) = parse(&text[..n]) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    // `catalog_revision` is the table id for now. It exists so a plan can
    // detect a schema change and rebind; with no online schema
    // change implemented there is nothing yet to bump it, and using a
    // fabricated clock value would be worse than a stable one.
    let td = match bind_create_table(&ct, exec.table_id, DATABASE_ID, u64::from(exec.table_id)) {
        Ok(td) => td,
        Err(e) => {
            reply_simple(exec, error_code(e), TAG_EMPTY, 0);
            return;
        }
    };
    exec.td = td;

    let mut key = [0u8; MAX_KV_KEY];
    let Some(kn) = descr_key(&mut key, exec.table_id) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    let mut val = [0u8; 8192];
    let Some(vn) = td.encode(&mut val) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    let Some(bn) = stage_put(exec, &key[..kn], &val[..vn], 0) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    kv_send(exec, KV_OP_PUT, bn, P_CT_DESCR);
}

fn after_ct_descr(exec: &mut ExecState, result: u8) {
    if result != KV_RESULT_OK {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    }
    // The name index is written LAST, and that order is the one thing
    // making a crash mid-CREATE safe: the name is what every statement
    // resolves through, so until it exists the table is invisible. A
    // crash after the descriptor leaves an unreachable descriptor —
    // wasted space, not a broken catalog. The reverse order would leave
    // a name resolving to a descriptor that is not there.
    let mut key = [0u8; MAX_KV_KEY];
    let mut text = [0u8; sql_core::MAX_SQL_LEN];
    let n = statement_text(exec, &mut text);
    let Ok(Statement::CreateTable(ct)) = parse(&text[..n]) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    let Some(kn) = name_key(&mut key, ct.name) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    let id = exec.table_id.to_be_bytes();
    // NX so a concurrent creator cannot be overwritten. This executor
    // serializes, so it cannot race itself — but the guarantee should
    // come from the write, not from the scheduling, or it evaporates the
    // moment a second executor exists.
    let Some(bn) = stage_put(exec, &key[..kn], &id, PUT_FLAG_NX) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    kv_send(exec, KV_OP_PUT, bn, P_CT_NAME);
}

fn after_ct_name(exec: &mut ExecState, result: u8) {
    match result {
        KV_RESULT_OK => reply_simple(exec, OUTCOME_OK, TAG_CREATE_TABLE, 0),
        // NX refused: someone else created the name between our lookup
        // and our write. `CAS_FAILED` is how the engine spells a failed
        // NX, since the flag is a compare-and-set against "absent".
        types::KV_RESULT_CAS_FAILED | types::KV_RESULT_EXISTS => {
            reply_simple(exec, ERR_TABLE_EXISTS, TAG_EMPTY, 0)
        }
        _ => reply_simple(exec, ERR_STORE, TAG_EMPTY, 0),
    }
}

/// The descriptor arrived. Branch to the statement's real work.
fn after_descr(exec: &mut ExecState, result: u8, body: &[u8]) {
    if result != KV_RESULT_OK {
        // The name index resolved but the descriptor is gone. That is
        // corruption, not absence: absence would have failed the name
        // lookup.
        reply_simple(exec, ERR_CORRUPT, TAG_EMPTY, 0);
        return;
    }
    let Some(td) = TableDescriptor::decode(body) else {
        reply_simple(exec, ERR_CORRUPT, TAG_EMPTY, 0);
        return;
    };
    exec.td = td;

    // JOIN inner table: its descriptor is now loaded — begin the probe scan
    // rather than re-routing the statement (the outer table is already
    // buffered, and a join needs no index survey).
    if exec.join_stage == 2 {
        start_join_right(exec);
        return;
    }

    let mut text = [0u8; sql_core::MAX_SQL_LEN];
    let n = statement_text(exec, &mut text);
    let stmt = match parse(&text[..n]) {
        Ok(s) => s,
        Err(e) => {
            reply_simple(exec, error_code(e), TAG_EMPTY, 0);
            return;
        }
    };
    match stmt {
        // All need the table's indexes first: INSERT/UPDATE/DELETE
        // maintain them inside a transaction, SELECT may be SERVED by
        // one, CREATE INDEX counts them, and DROP TABLE drops them.
        Statement::Insert(_)
        | Statement::Select(_)
        | Statement::Delete(_)
        | Statement::Update(_)
        | Statement::DropTable { .. } => send_index_list(exec, 0),
        Statement::AlterTableAddColumn { column, ty, .. } => {
            // Append a nullable column to the loaded descriptor and write it
            // back. Existing rows are untouched — they simply lack the
            // column and read it as NULL. The catalog PUT bumps the schema
            // generation, so any cached descriptor is invalidated.
            if sql_core::resolve_column(&exec.td, column).is_ok() {
                reply_simple(exec, ERR_DUPLICATE_KEY, TAG_EMPTY, 0);
                return;
            }
            let next_id = (exec.td.columns().len() + 1) as u16;
            let Some(cd) = ColumnDescriptor::new(next_id, ty, true, false, column) else {
                reply_simple(exec, sql_exec::ERR_UNKNOWN_COLUMN, TAG_EMPTY, 0);
                return;
            };
            if exec.td.add_column(cd).is_err() {
                reply_simple(
                    exec,
                    error_code(sql_core::SqlError::TooManyItems),
                    TAG_EMPTY,
                    0,
                );
                return;
            }
            let mut key = [0u8; MAX_KV_KEY];
            let Some(kn) = descr_key(&mut key, exec.table_id) else {
                reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
                return;
            };
            let mut val = [0u8; 8192];
            let Some(vn) = exec.td.encode(&mut val) else {
                reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
                return;
            };
            let Some(bn) = stage_put(exec, &key[..kn], &val[..vn], 0) else {
                reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
                return;
            };
            kv_send(exec, KV_OP_PUT, bn, P_ALTER_WRITE);
        }
        Statement::CreateIndex { column, .. } => {
            // The indexed column must exist; refusing here beats a
            // descriptor no query could ever use.
            if sql_core::resolve_column(&exec.td, column).is_err() {
                reply_simple(exec, sql_exec::ERR_UNKNOWN_COLUMN, TAG_EMPTY, 0);
                return;
            }
            send_index_list(exec, 0);
        }
        _ => reply_simple(exec, ERR_STORE, TAG_EMPTY, 0),
    }
}

// ── INSERT ────────────────────────────────────────────────────────────

/// Encode row `idx` of an INSERT into `key`/`row`. Returns the two
/// lengths, or the SQL error code to refuse with.
fn encode_insert_row(
    exec: &ExecState,
    ins: &sql_core::Insert<'_>,
    idx: usize,
    key: &mut [u8; MAX_KV_KEY],
    row: &mut [u8; MAX_ROW_BYTES],
) -> Result<(usize, usize), u8> {
    let mut bound = [BoundColumn {
        column_id: 0,
        ty: LogicalType::Null,
        value: Value::Null,
    }; MAX_COLUMNS];
    let bn = bind_insert_row(&exec.td, ins, idx, &mut bound).map_err(error_code)?;
    let mut kv = [Value::Null; MAX_KEY_COLUMNS];
    let kn = bound_row_key_values(&exec.td, &bound[..bn], &mut kv).map_err(error_code)?;
    let mut ktypes = [LogicalType::Null; MAX_KEY_COLUMNS];
    let tn = exec.td.primary_key_types(&mut ktypes).ok_or(ERR_CORRUPT)?;
    let mut keybody = [0u8; MAX_PRIMARY_KEY_LEN];
    let kb = relational::encode_primary_key(&mut keybody, exec.table_id, &ktypes[..tn], &kv[..kn])
        .ok_or(sql_exec::ERR_LITERAL_TOO_LONG)?;
    let kk = kv_key(key, relational::KS_RELATIONAL_TABLE, &keybody[..kb]).ok_or(ERR_STORE)?;
    let mut cols = [relational::ColumnValue {
        column_id: 0,
        ty: LogicalType::Null,
        value: Value::Null,
    }; MAX_COLUMNS];
    for i in 0..bn {
        cols[i] = relational::ColumnValue {
            column_id: bound[i].column_id,
            ty: bound[i].ty,
            value: bound[i].value,
        };
    }
    let rn = relational::encode_row(row, &cols[..bn]).ok_or(sql_exec::ERR_TOO_MANY_ITEMS)?;
    Ok((kk, rn))
}

/// Index-entry user key for row `idx` under index `d`:
/// `kv_key(KS_RELATIONAL_INDEX, index_user_key(id, ordered(value), pk))`.
fn encode_insert_index_key(
    exec: &ExecState,
    ins: &sql_core::Insert<'_>,
    idx: usize,
    d: &relational::IndexDescriptor,
    key: &mut [u8; MAX_KV_KEY],
) -> Result<usize, u8> {
    let mut bound = [BoundColumn {
        column_id: 0,
        ty: LogicalType::Null,
        value: Value::Null,
    }; MAX_COLUMNS];
    let bn = bind_insert_row(&exec.td, ins, idx, &mut bound).map_err(error_code)?;
    // The indexed column's value in this row. An index over a column
    // the row leaves NULL indexes the NULL ordering — encode it like
    // any value, so `WHERE col = x` and the index agree on order.
    let col_id = d.key_columns()[0];
    let (ty, value) = bound[..bn]
        .iter()
        .find(|b| b.column_id == col_id)
        .map(|b| (b.ty, b.value))
        .unwrap_or((LogicalType::Null, Value::Null));
    let mut valbuf = [0u8; relational::MAX_INDEX_VALUE_LEN];
    let ivn = relational::encode_index_value(&mut valbuf, &[ty], &[value])
        .ok_or(sql_exec::ERR_LITERAL_TOO_LONG)?;
    // The row's primary key (the body handed to kv_key for the row).
    let mut kv = [Value::Null; MAX_KEY_COLUMNS];
    let kn = bound_row_key_values(&exec.td, &bound[..bn], &mut kv).map_err(error_code)?;
    let mut ktypes = [LogicalType::Null; MAX_KEY_COLUMNS];
    let tn = exec.td.primary_key_types(&mut ktypes).ok_or(ERR_CORRUPT)?;
    let mut pk = [0u8; MAX_PRIMARY_KEY_LEN];
    let pkn = relational::encode_primary_key(&mut pk, exec.table_id, &ktypes[..tn], &kv[..kn])
        .ok_or(sql_exec::ERR_LITERAL_TOO_LONG)?;
    let mut body =
        [0u8; relational::INDEX_ID_LEN + 2 * relational::MAX_INDEX_VALUE_LEN + 2 * 512 + 4];
    let bn2 = relational::index_user_key(d.index_id, &valbuf[..ivn], &pk[..pkn], &mut body)
        .ok_or(sql_exec::ERR_LITERAL_TOO_LONG)?;
    kv_key(key, relational::KS_RELATIONAL_INDEX, &body[..bn2]).ok_or(ERR_STORE)
}

// ── Multi-statement transactions (BEGIN … COMMIT / ROLLBACK) ─────────
//
// Deferred atomic write batches: every buffered INSERT's comparisons and
// PUTs accumulate in the connection's slot, and COMMIT replays the whole
// accumulation as ONE `KV_OP_TXN` (single-range in the worker, or
// forwarded to `txn_coordinator` when it spans ranges). Isolation is a
// consequence of deferral — nothing reaches the store until COMMIT, so no
// other connection observes an uncommitted row — and ROLLBACK just drops
// the slot. Reads and non-INSERT DML inside a transaction are refused
// (`the transaction gate` in `step_statement`), because a buffered write
// is invisible to a store read and serving one stale would be the silent
// wrong answer this design exists to avoid.

/// The open transaction of session `id`, if any.
fn open_txn(exec: &ExecState, id: SessionId) -> Option<usize> {
    exec.txn_slots.iter().position(|t| t.owner == Some(id))
}

/// Open a transaction for session `id`. `None` when every slot is taken:
/// the executor refuses a further concurrent transaction rather than
/// grow state.
fn alloc_txn(exec: &mut ExecState, id: SessionId) -> Option<usize> {
    let i = exec.txn_slots.iter().position(|t| t.owner.is_none())?;
    let slot = &mut exec.txn_slots[i];
    slot.owner = Some(id);
    slot.rows = 0;
    slot.body.clear();
    Some(i)
}

/// Whether session `id` turned autocommit off.
fn manual_commit(exec: &ExecState, id: SessionId) -> bool {
    id.from_mysql
        && id.session != 0
        && exec.manual_commit.get(id.conn_id as usize) == Some(&id.session)
}

/// `SET autocommit = …`, or any other `SET`. With it off, the next INSERT
/// opens a transaction; turning it back on commits the one that is open,
/// as MySQL defines. PostgreSQL has no such setting.
fn set_autocommit(exec: &mut ExecState, on: Option<bool>) {
    let id = session_id(exec);
    if let (Some(on), true) = (on, id.from_mysql) {
        let was_off = manual_commit(exec, id);
        let Some(held) = exec.manual_commit.get_mut(id.conn_id as usize) else {
            reply_simple(exec, sql_exec::ERR_UNSUPPORTED, TAG_EMPTY, 0);
            return;
        };
        *held = if on { 0 } else { id.session };
        if on && was_off && open_txn(exec, id).is_some() {
            commit_txn(exec);
            return;
        }
    }
    reply_simple(exec, OUTCOME_OK, TAG_SET, 0);
}

/// `BEGIN`: open a transaction for this session. Idempotent within an
/// open one (Postgres warns and continues); refuses when no slot is free.
fn begin_txn(exec: &mut ExecState) {
    let id = session_id(exec);
    if open_txn(exec, id).is_some() || alloc_txn(exec, id).is_some() {
        reply_simple(exec, OUTCOME_OK, TAG_BEGIN, 0);
    } else {
        reply_simple(exec, ERR_BUSY, TAG_EMPTY, 0);
    }
}

/// `ROLLBACK`: drop every buffered write. Nothing was ever sent, so there
/// is nothing to undo. A ROLLBACK with no open transaction is a no-op.
fn rollback_txn(exec: &mut ExecState) {
    if let Some(i) = open_txn(exec, session_id(exec)) {
        exec.txn_slots[i].owner = None;
    }
    reply_simple(exec, OUTCOME_OK, TAG_ROLLBACK, 0);
}

/// `COMMIT`: send every buffered INSERT as ONE `KV_OP_TXN` down the
/// normal insert path — which commits it single-range in the worker or
/// forwards it to `txn_coordinator` when it spans ranges. An empty or
/// absent transaction commits trivially.
fn commit_txn(exec: &mut ExecState) {
    let Some(i) = open_txn(exec, session_id(exec)) else {
        reply_simple(exec, OUTCOME_OK, TAG_COMMIT, 0);
        return;
    };
    exec.committing_slot = i as i8;
    exec.affected = exec.txn_slots[i].rows;
    if exec.txn_slots[i].body.is_empty() {
        reply_simple(exec, OUTCOME_OK, TAG_COMMIT, 0);
        return;
    }
    send_txn(exec, P_INS_TXN);
}

/// The transaction going out: the one being committed, or the
/// statement's own.
fn outgoing_txn<'a>(slots: &'a [TxnSlot], own: &'a TxnBody, committing: i8) -> &'a TxnBody {
    if committing >= 0 {
        &slots[committing as usize].body
    } else {
        own
    }
}

/// Send [`outgoing_txn`].
fn send_txn(exec: &mut ExecState, next_phase: u8) {
    let body = outgoing_txn(&exec.txn_slots, &exec.txn, exec.committing_slot);
    let Some(n) = body.encode(&mut exec.env[BODY_AT..]) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    kv_send(exec, KV_OP_TXN, n, next_phase);
}

/// INSERT as ONE `KV_OP_TXN`: compare every row key absent, THEN write
/// every row and its index entries. The worker evaluates the whole thing
/// atomically inside one Raft entry, which is what SQL statement
/// atomicity demands. A failed comparison means a duplicate key and
/// NOTHING is written. On an ordered multi-range map the router executes
/// the TXN only when every key lives in ONE range and answers
/// `KV_RESULT_CROSS_RANGE` otherwise, which `after_ins_txn` takes to the
/// cross-range transaction coordinator.
///
/// Inside an open transaction the comparisons and writes are added to the
/// session's slot instead, and the statement is answered now: nothing
/// reaches the store until COMMIT sends the slot.
fn send_insert_txn(exec: &mut ExecState, ins: &sql_core::Insert<'_>, slot: Option<usize>) {
    // Replacing a row means deleting the index entries of the one it
    // replaces, which takes a read this path does not make.
    if ins.or_replace && exec.idx_count > 0 {
        reply_simple(exec, sql_exec::ERR_UNSUPPORTED, TAG_EMPTY, 0);
        return;
    }
    let mark = match slot {
        Some(i) => exec.txn_slots[i].body.mark(),
        None => {
            exec.txn.clear();
            exec.txn.mark()
        }
    };
    let rows = ins.row_count();
    for idx in 0..rows {
        if let Err(code) = add_insert_row(exec, ins, idx, slot) {
            // The rows before this one go too. In a transaction, what its
            // earlier statements buffered stays.
            if let Some(i) = slot {
                exec.txn_slots[i].body.rewind(mark);
            }
            reply_simple(exec, code, TAG_EMPTY, 0);
            return;
        }
    }
    exec.affected = rows as u64;
    match slot {
        Some(i) => {
            exec.txn_slots[i].rows += rows as u64;
            reply_simple(exec, OUTCOME_OK, TAG_INSERT, rows as u64);
        }
        None => send_txn(exec, P_INS_TXN),
    }
}

/// Add row `idx` of an INSERT to the transaction: its comparison, its PUT
/// and one PUT per index entry. Entry values are empty — the entry IS its
/// key; the row is fetched by the primary key embedded in it. Returns the
/// code to refuse the statement with.
fn add_insert_row(
    exec: &mut ExecState,
    ins: &sql_core::Insert<'_>,
    idx: usize,
    slot: Option<usize>,
) -> Result<(), u8> {
    let mut key = [0u8; MAX_KV_KEY];
    let mut row = [0u8; MAX_ROW_BYTES];
    let (kk, rn) = encode_insert_row(exec, ins, idx, &mut key, &mut row)?;
    let mut ikeys = [[0u8; MAX_KV_KEY]; MAX_TABLE_INDEXES];
    let mut ikn = [0usize; MAX_TABLE_INDEXES];
    let nidx = exec.idx_count as usize;
    for i in 0..nidx {
        let d = exec.idx[i];
        ikn[i] = encode_insert_index_key(exec, ins, idx, &d, &mut ikeys[i])?;
    }
    let body = match slot {
        Some(i) => &mut exec.txn_slots[i].body,
        None => &mut exec.txn,
    };
    let key = &key[..kk];
    let mut fits = true;
    if !ins.or_replace {
        // The store compares against what is stored, and the other rows
        // of this statement or transaction are not.
        if body.puts(key) {
            return Err(ERR_DUPLICATE_KEY);
        }
        fits = body.compare(kv_txn::CMP_MOD_EQUAL, key, 0);
    }
    fits = fits && body.put(key, &row[..rn]);
    for i in 0..nidx {
        fits = fits && body.put(&ikeys[i][..ikn[i]], &[]);
    }
    if fits {
        Ok(())
    } else {
        Err(sql_exec::ERR_TOO_MANY_ITEMS)
    }
}

/// Answer a TXN reply: `TAG_COMMIT` when a COMMIT produced the TXN,
/// `success_tag` when a statement did.
fn finish_txn_reply(exec: &mut ExecState, outcome: u8, success_tag: u8, affected: u64) {
    if outcome != OUTCOME_OK {
        reply_simple(exec, outcome, TAG_EMPTY, 0);
    } else if exec.committing_slot >= 0 {
        reply_simple(exec, OUTCOME_OK, TAG_COMMIT, affected);
    } else {
        reply_simple(exec, OUTCOME_OK, success_tag, affected);
    }
}

fn after_ins_txn(exec: &mut ExecState, result: u8, body: &[u8]) {
    match result {
        types::KV_RESULT_TXN if !body.is_empty() => {
            if body[0] == 1 {
                let affected = exec.affected;
                exec.m_rows_written = exec.m_rows_written.wrapping_add(affected);
                finish_txn_reply(exec, OUTCOME_OK, TAG_INSERT, affected);
            } else {
                // A comparison failed: some row's key already exists.
                // Nothing was written — that is the whole point (and it
                // aborts the whole transaction on a COMMIT).
                finish_txn_reply(exec, ERR_DUPLICATE_KEY, TAG_EMPTY, 0);
            }
        }
        types::KV_RESULT_CROSS_RANGE => {
            // The rows straddle a range boundary. Where a mode-2
            // `txn_coordinator` is wired, forward the SAME TXN body for
            // two-phase commit and wait for the outcome; otherwise there
            // is no coordinator and half a statement is worse than none,
            // so refuse BY NAME.
            if exec.txn_submit_out < 0 || exec.txn_result_in < 0 {
                finish_txn_reply(exec, sql_exec::ERR_UNSUPPORTED, TAG_EMPTY, 0);
            } else {
                forward_cross_range_txn(exec);
            }
        }
        _ => finish_txn_reply(exec, ERR_STORE, TAG_EMPTY, 0),
    }
}

/// Forward the transaction just refused as single-range to the
/// `txn_coordinator` for two-phase commit, and wait in `P_TXN_COORD` for
/// `MSG_TXN_SUBMIT_RESULT`. The submit is built in `scratch`, which the
/// reply is done with:
/// `[corr:u64][proto:u8][conn:u8][body_len:u16][body]`.
fn forward_cross_range_txn(exec: &mut ExecState) {
    const SUBMIT_HEAD: usize = 12;
    let at = wire::ENVELOPE_HDR;
    let mut body = [0u8; kv_txn::KV_BODY_MAX];
    let txn = outgoing_txn(&exec.txn_slots, &exec.txn, exec.committing_slot);
    let Some(body_len) = txn.encode(&mut body) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    let (corr, conn, mysql) = (exec.corr_id, exec.conn_id, exec.from_mysql);
    let sc = &mut exec.scratch;
    sc[at..at + 8].copy_from_slice(&corr.to_le_bytes());
    sc[at + 8] = u8::from(mysql);
    sc[at + 9] = conn;
    sc[at + 10..at + SUBMIT_HEAD].copy_from_slice(&(body_len as u16).to_le_bytes());
    sc[at + SUBMIT_HEAD..at + SUBMIT_HEAD + body_len].copy_from_slice(&body[..body_len]);

    let (ok, now) = unsafe {
        let sys = exec.syscalls;
        if sys.is_null() {
            (false, 0)
        } else {
            let ok = write_envelope(
                &*sys,
                exec.txn_submit_out,
                MSG_TXN_SUBMIT,
                SUBMIT_HEAD + body_len,
                &mut exec.scratch,
            );
            (ok, dev_millis(&*sys))
        }
    };
    if !ok {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    }
    // Wait for the coordinator, judged by a deadline of its own.
    exec.phase = P_TXN_COORD;
    exec.inflight_since_ms = now;
    arm_watchdog(exec);
}

/// Handle `MSG_TXN_SUBMIT_RESULT` from the coordinator: the outcome of a
/// forwarded cross-range INSERT. Payload:
/// `[client_corr:u64][proto:u8][conn:u8][outcome:u8]`.
fn on_txn_result(exec: &mut ExecState, payload: &[u8]) {
    if exec.phase != P_TXN_COORD || payload.len() < 11 {
        return;
    }
    let corr = u64::from_le_bytes(payload[0..8].try_into().unwrap_or([0; 8]));
    if corr != exec.corr_id {
        return; // a result for a statement no longer in flight
    }
    match payload[10] {
        TXN_SUBMIT_COMMITTED => {
            let affected = exec.affected;
            exec.m_rows_written = exec.m_rows_written.wrapping_add(affected);
            finish_txn_reply(exec, OUTCOME_OK, TAG_INSERT, affected);
        }
        TXN_SUBMIT_KEY_EXISTS => finish_txn_reply(exec, ERR_DUPLICATE_KEY, TAG_EMPTY, 0),
        TXN_SUBMIT_CONFLICT => finish_txn_reply(exec, sql_exec::ERR_SERIALIZATION, TAG_EMPTY, 0),
        TXN_SUBMIT_REFUSED => finish_txn_reply(exec, ERR_STORE, TAG_EMPTY, 0),
        TXN_SUBMIT_UNSUPPORTED => finish_txn_reply(exec, sql_exec::ERR_UNSUPPORTED, TAG_EMPTY, 0),
        // `TXN_SUBMIT_UNKNOWN`, and any answer not known here.
        _ => finish_txn_reply(exec, sql_exec::ERR_OUTCOME_UNKNOWN, TAG_EMPTY, 0),
    }
}

// ── The table's indexes ──────────────────────────────────────────────

/// One page of the catalog's Index-kind band: every index descriptor of
/// this database, any table. `cursor` 0 starts the list.
fn send_index_list(exec: &mut ExecState, cursor: u64) {
    if cursor == 0 {
        exec.idx_count = 0;
        exec.idx_overflow = false;
    }
    let mut start = [0u8; MAX_KV_KEY];
    // Prefix: [database:u32 BE][kind:Index].
    let mut body = [0u8; 5];
    body[0..4].copy_from_slice(&DATABASE_ID.to_be_bytes());
    body[4] = ObjectKind::Index as u8;
    let Some(sn) = kv_key(&mut start, relational::KS_RELATIONAL_CATALOG, &body) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    let mut end = [0u8; MAX_KV_KEY];
    let Some(en) = prefix_successor(&start[..sn], &mut end) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    let Some(bn) = stage_range_scan(exec, &start[..sn], &end[..en], cursor, CATALOG_PAGE) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    kv_send(exec, KV_OP_RANGE_SCAN, bn, P_LIST);
}

/// A page of the list: keep this table's indexes, and go on to the next
/// page until the cursor is spent. An index left unread is one a write
/// would silently leave stale.
fn after_list(exec: &mut ExecState, result: u8, body: &[u8]) {
    if result != KV_RESULT_RANGE || body.len() < 10 {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    }
    let mut text = [0u8; sql_core::MAX_SQL_LEN];
    let n = statement_text(exec, &mut text);
    let Ok(stmt) = parse(&text[..n]) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    // CREATE INDEX counts every index the table has and DROP TABLE drops
    // every one, half-built ones included. The rest want the ones a write
    // maintains.
    let all = matches!(
        stmt,
        Statement::CreateIndex { .. } | Statement::DropTable { .. }
    );
    let count = u16::from_le_bytes([body[8], body[9]]) as usize;
    let mut at = 10usize;
    for _ in 0..count {
        let Some(rec) = scan_record(body, at) else {
            reply_simple(exec, ERR_CORRUPT, TAG_EMPTY, 0);
            return;
        };
        at = rec.next;
        let Some(d) = relational::IndexDescriptor::decode(rec.value) else {
            continue;
        };
        let maintained = relational::write_insert_allowed(d.phase)
            && d.exactness == relational::IndexExactness::Synchronous;
        if d.table_id != exec.table_id || !(all || maintained) {
            continue;
        }
        if exec.idx_count as usize >= MAX_TABLE_INDEXES {
            exec.idx_overflow = true;
        } else {
            exec.idx[exec.idx_count as usize] = d;
            exec.idx_count += 1;
        }
    }
    let cursor = u64::from_le_bytes(body[0..8].try_into().unwrap_or([0; 8]));
    if cursor != 0 {
        send_index_list(exec, cursor);
        return;
    }
    // More indexes than a write can maintain: refuse it rather than leave
    // one stale. A read picks from the ones it has.
    if exec.idx_overflow
        && matches!(
            stmt,
            Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_)
        )
    {
        reply_simple(exec, sql_exec::ERR_TOO_MANY_ITEMS, TAG_EMPTY, 0);
        return;
    }
    match stmt {
        Statement::Insert(ins) => send_insert(exec, &ins),
        Statement::Select(sel) => {
            if exec.cache_valid && exec.catalog_steady && exec.cache_table_id == exec.table_id {
                exec.cache_td = exec.td;
                exec.cache_idx = exec.idx;
                exec.cache_idx_count = exec.idx_count;
                exec.cache_descr = true;
            }
            start_select(exec, &sel);
        }
        Statement::Delete(del) => start_write(exec, Write::Delete, &del.where_),
        Statement::Update(upd) => start_update(exec, &upd),
        Statement::CreateIndex { name, .. } => {
            if exec.idx_count as usize >= MAX_TABLE_INDEXES {
                reply_simple(exec, sql_exec::ERR_TOO_MANY_ITEMS, TAG_EMPTY, 0);
                return;
            }
            send_index_name_lookup(exec, name, P_CI_NAME);
        }
        Statement::DropTable { .. } => {
            exec.drop_cascade = true;
            exec.drop_ix_i = 0;
            drop_next(exec);
        }
        _ => reply_simple(exec, ERR_STORE, TAG_EMPTY, 0),
    }
}

/// One `[klen:u16][key][vlen:u32][value]` record of a scan page.
struct ScanRecord<'a> {
    key: &'a [u8],
    value: &'a [u8],
    /// Offset of the record after it.
    next: usize,
}

fn scan_record(page: &[u8], at: usize) -> Option<ScanRecord<'_>> {
    let klen = u16::from_le_bytes(page.get(at..at + 2)?.try_into().ok()?) as usize;
    let key = page.get(at + 2..at + 2 + klen)?;
    let voff = at + 2 + klen;
    let vlen = u32::from_le_bytes(page.get(voff..voff + 4)?.try_into().ok()?) as usize;
    let next = (voff + 4).checked_add(vlen)?;
    Some(ScanRecord {
        key,
        value: page.get(voff + 4..next)?,
        next,
    })
}

// ── SELECT served by a secondary index ───────────────────────────────

/// The readable synchronous index whose single key column is
/// `column_id`, if any.
fn index_on(exec: &ExecState, column_id: u16) -> Option<&relational::IndexDescriptor> {
    exec.idx[..exec.idx_count as usize]
        .iter()
        .find(|d| d.key_columns() == [column_id] && d.readable())
}

/// One page of index entries; stage their PRIMARY KEYS and fetch rows.
fn send_ix_scan(exec: &mut ExecState) {
    let mut prefix = [0u8; MAX_KV_KEY];
    let vn = exec.filter_ix_len as usize;
    let mut val = [0u8; relational::MAX_INDEX_VALUE_LEN];
    val[..vn].copy_from_slice(&exec.filter_ix[..vn]);
    let mut pbody = [0u8; relational::INDEX_ID_LEN + 2 * relational::MAX_INDEX_VALUE_LEN + 2];
    let Some(pb) = relational::index_user_prefix(exec.index_id, &val[..vn], &mut pbody) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    let Some(pn) = kv_key(&mut prefix, relational::KS_RELATIONAL_INDEX, &pbody[..pb]) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    let mut end = [0u8; MAX_KV_KEY];
    let Some(en) = prefix_successor(&prefix[..pn], &mut end) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    let cursor = exec.cursor;
    let Some(bn) = stage_range_scan(exec, &prefix[..pn], &end[..en], cursor, IX_PAGE as u16) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    kv_send(exec, KV_OP_RANGE_SCAN, bn, P_SEL_IX);
}

fn after_sel_ix(exec: &mut ExecState, result: u8, body: &[u8]) {
    if result != KV_RESULT_RANGE || body.len() < 10 {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    }
    exec.cursor = u64::from_le_bytes(body[0..8].try_into().unwrap_or([0; 8]));
    let count = u16::from_le_bytes([body[8], body[9]]) as usize;
    exec.ix_pks_len = 0;
    exec.ix_pks_at = 0;
    exec.ix_from_entries = true;
    let mut at = 10usize;
    for _ in 0..count {
        // Entry keys are full user keys: [keyspace:4][composite body].
        let mut pk = [0u8; relational::MAX_PRIMARY_KEY_LEN];
        let entry = scan_record(body, at).and_then(|rec| {
            let kbody = rec.key.get(sql_exec::KEYSPACE_PREFIX_LEN..)?;
            let (_, n) = relational::index_user_key_primary(kbody, &mut pk)?;
            Some((rec.next, n))
        });
        let Some((next, pk_len)) = entry else {
            reply_simple(exec, ERR_CORRUPT, TAG_EMPTY, 0);
            return;
        };
        if !stage_pk(exec, &pk[..pk_len]) {
            reply_simple(exec, ERR_RESULT_TOO_LARGE, TAG_EMPTY, 0);
            return;
        }
        at = next;
    }
    send_next_ix_row(exec);
}

/// Stage one primary key to be fetched. `false`: there is no room.
fn stage_pk(exec: &mut ExecState, pk: &[u8]) -> bool {
    let w = exec.ix_pks_len as usize;
    let Some(out) = exec.ix_pks.get_mut(w..w + 2 + pk.len()) else {
        return false;
    };
    out[..2].copy_from_slice(&(pk.len() as u16).to_le_bytes());
    out[2..].copy_from_slice(pk);
    exec.ix_pks_len = (w + 2 + pk.len()) as u16;
    true
}

/// `WHERE key IN (…)` on a single-column key: stage each listed key once
/// and fetch the rows, rather than scanning the table for them.
fn start_key_list(exec: &mut ExecState, s: &sql_core::Select<'_>) {
    exec.ix_pks_len = 0;
    exec.ix_pks_at = 0;
    exec.ix_from_entries = false;
    for i in 0..s.where_.in_count {
        if s.where_.in_vals[i] == sql_core::Literal::Null {
            continue; // equal to nothing
        }
        let mut key = [0u8; MAX_KV_KEY];
        let kn = match bind_key(exec, s.where_.in_col, s.where_.in_vals[i], &mut key) {
            Ok(n) => n,
            Err(code) => {
                reply_simple(exec, code, TAG_EMPTY, 0);
                return;
            }
        };
        let pk = &key[sql_exec::KEYSPACE_PREFIX_LEN..kn];
        if !pk_staged(exec, pk) && !stage_pk(exec, pk) {
            reply_simple(exec, ERR_RESULT_TOO_LARGE, TAG_EMPTY, 0);
            return;
        }
    }
    send_next_ix_row(exec);
}

/// Whether `pk` is staged already.
fn pk_staged(exec: &ExecState, pk: &[u8]) -> bool {
    let staged = &exec.ix_pks[..exec.ix_pks_len as usize];
    let mut at = 0usize;
    while let Some(len) = staged.get(at..at + 2) {
        let n = u16::from_le_bytes([len[0], len[1]]) as usize;
        if staged.get(at + 2..at + 2 + n) == Some(pk) {
            return true;
        }
        at += 2 + n;
    }
    false
}

/// The row key of literal `lit` for the single key column `column`.
fn bind_key(
    exec: &ExecState,
    column: &[u8],
    lit: sql_core::Literal<'_>,
    out: &mut [u8],
) -> Result<usize, u8> {
    let col = sql_core::resolve_column(&exec.td, column).map_err(error_code)?;
    let value = sql_core::bind_value(lit, col.ty, col.nullable).map_err(error_code)?;
    row_key(exec, value, out).ok_or(sql_exec::ERR_LITERAL_TOO_LONG)
}

/// Fetch the next staged primary key's row, or advance the scan, or
/// finish.
fn send_next_ix_row(exec: &mut ExecState) {
    if exec.ix_pks_at >= exec.ix_pks_len {
        if exec.cursor != 0 {
            send_ix_scan(exec);
        } else {
            reply_rows(exec);
        }
        return;
    }
    let at = exec.ix_pks_at as usize;
    let pk_len = u16::from_le_bytes([exec.ix_pks[at], exec.ix_pks[at + 1]]) as usize;
    let mut key = [0u8; MAX_KV_KEY];
    let mut pk = [0u8; relational::MAX_PRIMARY_KEY_LEN];
    pk[..pk_len].copy_from_slice(&exec.ix_pks[at + 2..at + 2 + pk_len]);
    exec.ix_pks_at = (at + 2 + pk_len) as u16;
    let Some(kn) = kv_key(&mut key, relational::KS_RELATIONAL_TABLE, &pk[..pk_len]) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    let Some(bn) = stage_get(exec, &key[..kn]) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    kv_send(exec, KV_OP_GET, bn, P_SEL_IXROW);
}

fn after_sel_ixrow(exec: &mut ExecState, result: u8, body: &[u8]) {
    match result {
        KV_RESULT_OK => match take_row(exec, body) {
            Ok(true) => send_next_ix_row(exec),
            Ok(false) => reply_rows(exec),
            Err(code) => reply_simple(exec, code, TAG_EMPTY, 0),
        },
        // An entry pointing at a missing row: index corruption —
        // reported, never skipped, because a silently shorter result
        // is indistinguishable from a correct one. A key the statement
        // listed is simply not there.
        KV_RESULT_NOT_FOUND if exec.ix_from_entries => {
            reply_simple(exec, ERR_CORRUPT, TAG_EMPTY, 0);
        }
        KV_RESULT_NOT_FOUND => send_next_ix_row(exec),
        _ => reply_simple(exec, ERR_STORE, TAG_EMPTY, 0),
    }
}

// ── CREATE INDEX / DROP INDEX ────────────────────────────────────────

/// Resolve an index NAME (kind Index), for `next_phase` to act on.
fn send_index_name_lookup(exec: &mut ExecState, name: &[u8], next_phase: u8) {
    let mut key = [0u8; MAX_KV_KEY];
    let Some(kn) = index_name_key(&mut key, name) else {
        reply_simple(exec, sql_exec::ERR_NAME_TOO_LONG, TAG_EMPTY, 0);
        return;
    };
    let Some(bn) = stage_get(exec, &key[..kn]) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    kv_send(exec, KV_OP_GET, bn, next_phase);
}

/// CREATE INDEX: the index-name existence probe answered.
fn after_ci_name(exec: &mut ExecState, result: u8) {
    match result {
        KV_RESULT_OK => reply_simple(exec, ERR_TABLE_EXISTS, TAG_EMPTY, 0),
        KV_RESULT_NOT_FOUND => {
            // Allocate an id. Indexes share the table allocator: one
            // catalog, one id space, no second counter to reconcile.
            let mut key = [0u8; MAX_KV_KEY];
            let Some(kn) = allocator_key(&mut key) else {
                reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
                return;
            };
            let Some(bn) = stage_incr(exec, &key[..kn], 1) else {
                reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
                return;
            };
            kv_send(exec, KV_OP_INCR, bn, P_CI_ALLOC);
        }
        _ => reply_simple(exec, ERR_STORE, TAG_EMPTY, 0),
    }
}

fn after_ci_alloc(exec: &mut ExecState, result: u8, body: &[u8]) {
    if result != KV_RESULT_INTEGER || body.len() < 8 {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    }
    let counter = i64::from_le_bytes(body[0..8].try_into().unwrap_or([0; 8]));
    if counter <= 0 || counter > u32::MAX as i64 {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    }
    exec.index_id = counter as u32;
    // Is the table empty? One-row probe of its prefix. A populated
    // table needs the backfill worker (an index that reads incomplete
    // would return wrong absences), which lands as its own module —
    // until then this refuses BY NAME.
    let mut start = [0u8; MAX_KV_KEY];
    let mut end = [0u8; MAX_KV_KEY];
    let Some((sn, en)) = table_bounds(exec.table_id, &mut start, &mut end) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    let Some(bn) = stage_range_scan(exec, &start[..sn], &end[..en], 0, 1) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    kv_send(exec, KV_OP_RANGE_SCAN, bn, P_CI_EMPTY);
}

fn after_ci_empty(exec: &mut ExecState, result: u8, body: &[u8]) {
    if result != KV_RESULT_RANGE || body.len() < 10 {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    }
    let populated = u16::from_le_bytes([body[8], body[9]]) > 0;
    // Empty table: exact by construction, born Public. Populated
    // table: born Backfilling — writers maintain it from this moment
    // (write_insert_allowed), readers refuse it (read_allowed is
    // Public only), and the index_backfill worker walks the existing
    // rows and flips it Public. CONCURRENTLY-style: the statement
    // returns when the descriptor is durable, not when the build
    // finishes; the index simply doesn't serve until it is exact.
    // (Descriptor first, name last — the same crash rule CREATE TABLE
    // follows.)
    let mut text = [0u8; sql_core::MAX_SQL_LEN];
    let n = statement_text(exec, &mut text);
    let Ok(Statement::CreateIndex { name, column, .. }) = parse(&text[..n]) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    let Ok(col) = sql_core::resolve_column(&exec.td, column) else {
        reply_simple(exec, sql_exec::ERR_UNKNOWN_COLUMN, TAG_EMPTY, 0);
        return;
    };
    let Ok(mut d) = relational::IndexDescriptor::new(
        exec.index_id,
        &exec.td,
        name,
        &[col.column_id],
        false,
        relational::IndexExactness::Synchronous,
    ) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    d.phase = if populated {
        relational::SchemaPhase::Backfilling
    } else {
        relational::SchemaPhase::Public
    };
    d.direction = relational::SchemaDirection::Add;
    let mut rec = [0u8; 512];
    let Some(rn) = d.encode(&mut rec) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    let mut key = [0u8; MAX_KV_KEY];
    let Some(kn) = index_descr_key(&mut key, exec.index_id) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    let Some(bn) = stage_put(exec, &key[..kn], &rec[..rn], PUT_FLAG_NX) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    kv_send(exec, KV_OP_PUT, bn, P_CI_DESCR);
}

fn after_ci_descr(exec: &mut ExecState, result: u8) {
    if result != KV_RESULT_OK {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    }
    let mut text = [0u8; sql_core::MAX_SQL_LEN];
    let n = statement_text(exec, &mut text);
    let Ok(Statement::CreateIndex { name, .. }) = parse(&text[..n]) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    let mut key = [0u8; MAX_KV_KEY];
    let Some(kn) = index_name_key(&mut key, name) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    let id_be = exec.index_id.to_be_bytes();
    let Some(bn) = stage_put(exec, &key[..kn], &id_be, PUT_FLAG_NX) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    kv_send(exec, KV_OP_PUT, bn, P_CI_NAME_W);
}

fn after_ci_name_w(exec: &mut ExecState, result: u8) {
    match result {
        KV_RESULT_OK => reply_simple(exec, OUTCOME_OK, sql_exec::TAG_CREATE_INDEX, 0),
        types::KV_RESULT_CAS_FAILED | types::KV_RESULT_EXISTS => {
            reply_simple(exec, ERR_TABLE_EXISTS, TAG_EMPTY, 0)
        }
        _ => reply_simple(exec, ERR_STORE, TAG_EMPTY, 0),
    }
}

/// DROP INDEX: the name lookup answered.
fn after_di_name(exec: &mut ExecState, result: u8, body: &[u8]) {
    let mut text = [0u8; sql_core::MAX_SQL_LEN];
    let n = statement_text(exec, &mut text);
    let Ok(Statement::DropIndex { if_exists, .. }) = parse(&text[..n]) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    match result {
        KV_RESULT_NOT_FOUND => {
            if if_exists {
                reply_simple(exec, OUTCOME_OK, sql_exec::TAG_DROP_INDEX, 0);
            } else {
                reply_simple(exec, ERR_NO_SUCH_TABLE, TAG_EMPTY, 0);
            }
        }
        KV_RESULT_OK if body.len() >= 4 => {
            exec.index_id = u32::from_be_bytes([body[0], body[1], body[2], body[3]]);
            send_di_descr_delete(exec);
        }
        _ => reply_simple(exec, ERR_STORE, TAG_EMPTY, 0),
    }
}

/// The descriptor goes first: from then on no statement maintains the
/// index and the backfill worker, if it is building this one, finds it
/// gone and stops, so the sweep that follows is of entries nothing adds
/// to. The name goes last, because a drop that failed part way is
/// finished by dropping the name again.
fn send_di_descr_delete(exec: &mut ExecState) {
    let mut key = [0u8; MAX_KV_KEY];
    let Some(kn) = index_descr_key(&mut key, exec.index_id) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    let kslice: &[u8] = &key[..kn];
    let Some(bn) = stage_delete(exec, &[kslice]) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    kv_send(exec, KV_OP_DELETE, bn, P_DI_DESCR);
}

fn after_di_descr(exec: &mut ExecState, result: u8) {
    if result != KV_RESULT_OK && result != KV_RESULT_INTEGER && result != KV_RESULT_NOT_FOUND {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    }
    let mut prefix = [0u8; MAX_KV_KEY];
    let mut succ = [0u8; MAX_KV_KEY];
    let bounds = index_id_prefix_user(&mut prefix, exec.index_id)
        .and_then(|pn| prefix_successor(&prefix[..pn], &mut succ).map(|sn| (pn, sn)));
    let Some((pn, sn)) = bounds else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    start_sweep(exec, Write::DropEntries, &prefix[..pn], &succ[..sn]);
}

/// The index's entries are gone: delete its name.
fn send_di_name_delete(exec: &mut ExecState) {
    // The index NAME: in a DROP TABLE cascade it comes from the staged
    // descriptor (there is no DROP INDEX statement to parse); a plain
    // DROP INDEX takes it from the statement, as ever. Both paths go
    // through `index_name_key`, so the case-folded catalog key is the
    // one CREATE INDEX wrote.
    let mut nbuf = [0u8; relational::MAX_NAME_LEN];
    let name: &[u8] = if exec.drop_cascade {
        let d = &exec.idx[exec.drop_ix_i as usize];
        let nb = d.name.as_bytes();
        nbuf[..nb.len()].copy_from_slice(nb);
        &nbuf[..nb.len()]
    } else {
        let mut text = [0u8; sql_core::MAX_SQL_LEN];
        let n = statement_text(exec, &mut text);
        let Ok(Statement::DropIndex { name, .. }) = parse(&text[..n]) else {
            reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
            return;
        };
        let nb = name;
        nbuf[..nb.len()].copy_from_slice(nb);
        &nbuf[..nb.len()]
    };
    let mut key = [0u8; MAX_KV_KEY];
    let Some(kn) = index_name_key(&mut key, name) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    let kslice: &[u8] = &key[..kn];
    let Some(bn) = stage_delete(exec, &[kslice]) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    kv_send(exec, KV_OP_DELETE, bn, P_DI_NAME_W);
}

fn after_di_name_w(exec: &mut ExecState, result: u8) {
    if result == KV_RESULT_OK || result == KV_RESULT_INTEGER || result == KV_RESULT_NOT_FOUND {
        if exec.drop_cascade {
            // One cascaded index fully gone; on to the next (or to the
            // table's own descriptor + name).
            exec.drop_ix_i += 1;
            drop_next(exec);
        } else {
            reply_simple(exec, OUTCOME_OK, sql_exec::TAG_DROP_INDEX, 0);
        }
    } else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
    }
}

/// User-key of the whole-index scan prefix under KS_RELATIONAL_INDEX.
fn index_id_prefix_user(out: &mut [u8], index_id: u32) -> Option<usize> {
    // The user-key body is just the fixed-width id: every entry's body
    // starts with it (see relational::index_user_key).
    kv_key(
        out,
        relational::KS_RELATIONAL_INDEX,
        &index_id.to_be_bytes(),
    )
}

fn send_insert(exec: &mut ExecState, ins: &sql_core::Insert<'_>) {
    // With autocommit off, the first INSERT opens the transaction.
    let id = session_id(exec);
    let slot = match open_txn(exec, id) {
        None if manual_commit(exec, id) => {
            let opened = alloc_txn(exec, id);
            if opened.is_none() {
                reply_simple(exec, ERR_BUSY, TAG_EMPTY, 0);
                return;
            }
            opened
        }
        open => open,
    };
    // Statement atomicity: more than one row — or ANY row of a
    // table with secondary indexes (index entries update in the
    // same transaction as primary records) — goes as ONE atomic TXN
    // command. So does every insert inside a transaction, which buffers
    // it.
    if ins.row_count() > 1 || exec.idx_count > 0 || slot.is_some() {
        send_insert_txn(exec, ins, slot);
        return;
    }
    let mut key = [0u8; MAX_KV_KEY];
    let mut row = [0u8; MAX_ROW_BYTES];
    let (kk, rn) = match encode_insert_row(exec, ins, 0, &mut key, &mut row) {
        Ok(v) => v,
        Err(code) => {
            reply_simple(exec, code, TAG_EMPTY, 0);
            return;
        }
    };
    // NX: an INSERT must not silently replace an existing row. SQL
    // spells that as a duplicate-key error, and without the flag an
    // INSERT would behave as an UPSERT — losing data the client never
    // asked to overwrite. `INSERT OR REPLACE` is the caller ASKING for
    // exactly that overwrite: the put goes unconditional, and the MVCC
    // engine mints a fresh commit timestamp for the new version (so a
    // CDC feed reports the resubmission as a new event).
    let put_flags = if ins.or_replace { 0 } else { PUT_FLAG_NX };
    let Some(bl) = stage_put(exec, &key[..kk], &row[..rn], put_flags) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    kv_send(exec, KV_OP_PUT, bl, P_INS_ROW);
}

fn after_ins_row(exec: &mut ExecState, result: u8) {
    match result {
        KV_RESULT_OK => {
            exec.m_rows_written = exec.m_rows_written.wrapping_add(1);
            reply_simple(exec, OUTCOME_OK, TAG_INSERT, 1);
        }
        // NX refused because the key is already there. The engine spells
        // that `CAS_FAILED` — the NX flag IS a compare-and-set against
        // "absent" — and for an INSERT it means exactly one thing: a row
        // already exists at this primary key.
        types::KV_RESULT_CAS_FAILED | types::KV_RESULT_EXISTS => {
            reply_simple(exec, ERR_DUPLICATE_KEY, TAG_EMPTY, 0)
        }
        _ => reply_simple(exec, ERR_STORE, TAG_EMPTY, 0),
    }
}

// ── SELECT ────────────────────────────────────────────────────────────

fn start_select(exec: &mut ExecState, s: &sql_core::Select<'_>) {
    // A JOIN runs a separate two-table path: buffer the outer table's rows,
    // then stream the inner table probing the buffer by the join key.
    if let Some(j) = s.join {
        start_join(exec, s, &j);
        return;
    }
    // An aggregate/grouped query computes its result columns rather than
    // projecting stored ones, so it takes a separate path.
    if let sql_core::Projection::Aggregate { .. } = s.projection {
        start_aggregate(exec, s);
        return;
    }
    // Resolve the projection once. Each scan page then only needs the
    // column ids, not the statement text.
    let mut cols: [&ColumnDescriptor; MAX_COLUMNS] = [&ColumnDescriptor::EMPTY; MAX_COLUMNS];
    let ncols = match bind_projection(&exec.td, &s.projection, &mut cols) {
        Ok(k) => k,
        Err(e) => {
            reply_simple(exec, error_code(e), TAG_EMPTY, 0);
            return;
        }
    };
    for (i, c) in cols[..ncols].iter().enumerate() {
        exec.proj[i] = c.column_id;
    }
    exec.proj_len = ncols;
    exec.limit = s.limit.unwrap_or(u32::MAX);
    exec.filt_count = 0;
    exec.scan_lo_len = 0;
    exec.scan_hi_len = 0;
    exec.sort_active = false;
    exec.sort_n = 0;
    exec.sort_keys_len = 0;
    exec.sort_desc = false;
    exec.distinct = s.distinct;
    exec.offset = s.offset.unwrap_or(0);
    exec.rows_len = 0;
    exec.row_count = 0;
    exec.cursor = 0;

    // Every predicate in the conjunction becomes a residual filter applied
    // to each staged row, so the answer is the full `WHERE` regardless of
    // which predicate `plan_access` picks to drive the scan.
    if let Err(e) = install_filters(exec, &s.where_) {
        reply_simple(exec, error_code(e), TAG_EMPTY, 0);
        return;
    }

    // ORDER BY on ANY column, either direction. The store need not return a
    // scan in any particular order (the memory engine does not), so the
    // result is sorted in the executor by the sort column's ORDER-
    // PRESERVING encoding, captured per row during the scan.
    if let Some(ob) = s.order {
        match sql_core::resolve_column(&exec.td, ob.column) {
            Ok(c) => {
                exec.sort_active = true;
                exec.sort_col = c.column_id;
                exec.sort_ty = c.ty;
                exec.sort_desc = ob.desc;
            }
            Err(e) => {
                reply_simple(exec, error_code(e), TAG_EMPTY, 0);
                return;
            }
        }
    }

    let access = match sql_core::plan_access(&exec.td, &s.where_) {
        Ok(a) => a,
        Err(e) => {
            reply_simple(exec, error_code(e), TAG_EMPTY, 0);
            return;
        }
    };
    if let Access::PointRead(v) = access {
        let mut key = [0u8; MAX_KV_KEY];
        let Some(kn) = row_key(exec, v, &mut key) else {
            reply_simple(exec, sql_exec::ERR_LITERAL_TOO_LONG, TAG_EMPTY, 0);
            return;
        };
        let Some(bn) = stage_get(exec, &key[..kn]) else {
            reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
            return;
        };
        kv_send(exec, KV_OP_GET, bn, P_SEL_POINT);
        return;
    }
    if exec.in_active && !exec.in_negate && exec.td.primary_key() == [exec.in_col] {
        start_key_list(exec, s);
        return;
    }
    // An exact, readable index serves an EQUALITY on its column: the rows
    // it names are fetched by primary key instead of the whole table being
    // scanned. Every predicate is still applied to each, so the rest of
    // the conjunction needs no plan of its own. A range has no such form:
    // each row it selects costs a round trip, against a scan's page of
    // them.
    if matches!(access, Access::FullScan) {
        match find_index_probe(exec, &s.where_) {
            Ok(true) => {
                send_ix_scan(exec);
                return;
            }
            Ok(false) => {}
            Err(code) => {
                reply_simple(exec, code, TAG_EMPTY, 0);
                return;
            }
        }
    }
    scan_access(exec, access, P_SEL_SCAN, SCAN_PAGE);
}

/// Look for an equality a readable index can serve, and set up the probe:
/// `exec.index_id` and the ordered value in `exec.filter_ix`.
fn find_index_probe(exec: &mut ExecState, w: &sql_core::Where<'_>) -> Result<bool, u8> {
    for p in w.as_slice() {
        if p.op != sql_core::CmpOp::Eq || p.value == sql_core::Literal::Null {
            continue;
        }
        let col = sql_core::resolve_column(&exec.td, p.column).map_err(error_code)?;
        let Some(index_id) = index_on(exec, col.column_id).map(|d| d.index_id) else {
            continue;
        };
        let value = sql_core::bind_value(p.value, col.ty, col.nullable).map_err(error_code)?;
        let n = relational::encode_index_value(&mut exec.filter_ix, &[col.ty], &[value])
            .ok_or(sql_exec::ERR_TYPE_MISMATCH)?;
        exec.index_id = index_id;
        exec.filter_ix_len = n as u16;
        return Ok(true);
    }
    Ok(false)
}

/// Scan the rows `access` reaches, from the cursor `exec` holds.
fn scan_access(exec: &mut ExecState, access: Access<'_>, phase: u8, page: u16) {
    let mut start = [0u8; MAX_KV_KEY];
    let mut end = [0u8; MAX_KV_KEY];
    let Some((sn, en)) = access_bounds(exec, access, &mut start, &mut end) else {
        reply_simple(exec, sql_exec::ERR_LITERAL_TOO_LONG, TAG_EMPTY, 0);
        return;
    };
    send_scan_paged(exec, &start[..sn], &end[..en], phase, page);
}

/// Stable byte code for a comparison operator, stored in `filter_op`.
fn cmp_discriminant(op: sql_core::CmpOp) -> u8 {
    match op {
        sql_core::CmpOp::Eq => 0,
        sql_core::CmpOp::Lt => 1,
        sql_core::CmpOp::Le => 2,
        sql_core::CmpOp::Gt => 3,
        sql_core::CmpOp::Ge => 4,
        sql_core::CmpOp::IsNull => 5,
        sql_core::CmpOp::IsNotNull => 6,
    }
}

/// The row key — or, for a composite key, the prefix — whose leading key
/// column is `value`.
fn row_key(exec: &ExecState, value: Value<'_>, out: &mut [u8]) -> Option<usize> {
    let mut ktypes = [LogicalType::Null; MAX_KEY_COLUMNS];
    let tn = exec.td.primary_key_types(&mut ktypes)?;
    let mut body = [0u8; MAX_PRIMARY_KEY_LEN];
    let n =
        relational::encode_primary_key_prefix(&mut body, exec.table_id, &ktypes[..tn], &[value])?;
    kv_key(out, relational::KS_RELATIONAL_TABLE, &body[..n])
}

/// Byte bounds `[start, end)` of the rows `access` reaches. The key
/// encoding preserves order and no value's encoding is a prefix of
/// another's, so every row at a leading value lies in
/// `[key, prefix_successor(key))`, and an exclusive bound differs from an
/// inclusive one in which end of that span it takes.
fn access_bounds(
    exec: &ExecState,
    access: Access<'_>,
    start: &mut [u8],
    end: &mut [u8],
) -> Option<(usize, usize)> {
    let edge = |value: Value<'_>, after: bool, out: &mut [u8]| {
        let mut key = [0u8; MAX_KV_KEY];
        let n = row_key(exec, value, &mut key)?;
        if after {
            return prefix_successor(&key[..n], out);
        }
        out.get_mut(..n)?.copy_from_slice(&key[..n]);
        Some(n)
    };
    let (mut sn, mut en) = table_bounds(exec.table_id, start, end)?;
    match access {
        Access::FullScan => {}
        Access::PointRead(v) | Access::KeyPrefix(v) => {
            sn = edge(v, false, start)?;
            en = edge(v, true, end)?;
        }
        Access::KeyRange { lo, hi } => {
            if let Some(b) = lo {
                sn = edge(b.value, !b.inclusive, start)?;
            }
            if let Some(b) = hi {
                en = edge(b.value, b.inclusive, end)?;
            }
        }
    }
    Some((sn, en))
}

fn send_scan(exec: &mut ExecState, start: &[u8], end: &[u8], phase: u8) {
    send_scan_paged(exec, start, end, phase, SCAN_PAGE);
}

/// Case-insensitive ASCII byte equality — SQL identifiers are folded.
fn ci_eq(a: &[u8], b: &[u8]) -> bool {
    a.eq_ignore_ascii_case(b)
}

/// Begin a JOIN: map the `ON` refs to the outer (`s.table`) and inner
/// (`j.table`) columns, resolve the outer join column against the loaded
/// descriptor, stash the outer descriptor, and full-scan the outer table into
/// the row buffer (phase `P_JOIN_LEFT`).
fn start_join(exec: &mut ExecState, s: &sql_core::Select<'_>, j: &sql_core::Join<'_>) {
    let (lname, uname): (&[u8], &[u8]) =
        if ci_eq(j.left_table, s.table) && ci_eq(j.right_table, j.table) {
            (j.left_col, j.right_col)
        } else if ci_eq(j.left_table, j.table) && ci_eq(j.right_table, s.table) {
            (j.right_col, j.left_col)
        } else {
            // The ON qualifiers don't name the two joined tables.
            reply_simple(exec, sql_exec::ERR_UNSUPPORTED, TAG_EMPTY, 0);
            return;
        };
    let lcol = match sql_core::resolve_column(&exec.td, lname) {
        Ok(c) => c.column_id,
        Err(e) => {
            reply_simple(exec, error_code(e), TAG_EMPTY, 0);
            return;
        }
    };
    if lname.len() > 64 || uname.len() > 64 || j.table.len() > 64 {
        reply_simple(exec, sql_exec::ERR_NAME_TOO_LONG, TAG_EMPTY, 0);
        return;
    }
    exec.td_left = exec.td;
    exec.join_lcol = lcol;
    exec.join_lname[..lname.len()].copy_from_slice(lname);
    exec.join_lname_len = lname.len() as u8;
    exec.join_uname[..uname.len()].copy_from_slice(uname);
    exec.join_uname_len = uname.len() as u8;
    exec.join_utable[..j.table.len()].copy_from_slice(j.table);
    exec.join_utable_len = j.table.len() as u8;
    exec.join_stage = 1;
    exec.join_left_count = 0;
    exec.join_left_off[0] = 0;
    exec.row_count = 0;
    exec.rows_len = 0;
    exec.cursor = 0;

    let mut start = [0u8; MAX_KV_KEY];
    let mut end = [0u8; MAX_KV_KEY];
    let Some((sn, en)) = table_bounds(exec.table_id, &mut start, &mut end) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    send_scan(exec, &start[..sn], &end[..en], P_JOIN_LEFT);
}

/// A page of the outer table: buffer each raw row, then page or (when the scan
/// ends) resolve the inner table's catalog to begin the probe.
fn after_join_left(exec: &mut ExecState, result: u8, body: &[u8]) {
    if result != KV_RESULT_RANGE || body.len() < 10 {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    }
    let next_cursor = u64::from_le_bytes(body[0..8].try_into().unwrap_or([0; 8]));
    let count = u16::from_le_bytes([body[8], body[9]]) as usize;
    let mut p = 10usize;
    for _ in 0..count {
        let Some(rec) = scan_record(body, p) else {
            reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
            return;
        };
        p = rec.next;
        let row = rec.value;
        // Buffer the raw row.
        let i = exec.join_left_count as usize;
        let at = exec.join_left_off[i] as usize;
        if i >= MAX_JOIN_ROWS || at + row.len() > exec.join_left.len() {
            reply_simple(exec, ERR_RESULT_TOO_LARGE, TAG_EMPTY, 0);
            return;
        }
        exec.join_left[at..at + row.len()].copy_from_slice(row);
        exec.join_left_off[i + 1] = (at + row.len()) as u16;
        exec.join_left_count += 1;
    }
    if next_cursor != 0 {
        exec.cursor = next_cursor;
        let mut start = [0u8; MAX_KV_KEY];
        let mut end = [0u8; MAX_KV_KEY];
        let Some((sn, en)) = table_bounds(exec.table_id, &mut start, &mut end) else {
            reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
            return;
        };
        send_scan(exec, &start[..sn], &end[..en], P_JOIN_LEFT);
        return;
    }
    // Outer table buffered → resolve the inner table's catalog.
    exec.join_stage = 2;
    let mut name = [0u8; 64];
    let n = exec.join_utable_len as usize;
    name[..n].copy_from_slice(&exec.join_utable[..n]);
    start_name_lookup(exec, &name[..n]);
}

/// Begin the inner-table full scan once its descriptor is loaded (into
/// `exec.td`). Resolves the inner join column and starts phase `P_JOIN_RIGHT`.
fn start_join_right(exec: &mut ExecState) {
    let mut uname = [0u8; 64];
    let un = exec.join_uname_len as usize;
    uname[..un].copy_from_slice(&exec.join_uname[..un]);
    let rcol = match sql_core::resolve_column(&exec.td, &uname[..un]) {
        Ok(c) => c.column_id,
        Err(e) => {
            reply_simple(exec, error_code(e), TAG_EMPTY, 0);
            return;
        }
    };
    exec.join_rcol = rcol;
    exec.cursor = 0;
    let mut start = [0u8; MAX_KV_KEY];
    let mut end = [0u8; MAX_KV_KEY];
    let Some((sn, en)) = table_bounds(exec.table_id, &mut start, &mut end) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    send_scan(exec, &start[..sn], &end[..en], P_JOIN_RIGHT);
}

/// A page of the inner table: for each inner row, probe the buffered outer
/// rows by the join key and stage a combined row per match. Reply when done.
fn after_join_right(exec: &mut ExecState, result: u8, body: &[u8]) {
    if result != KV_RESULT_RANGE || body.len() < 10 {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    }
    let next_cursor = u64::from_le_bytes(body[0..8].try_into().unwrap_or([0; 8]));
    let count = u16::from_le_bytes([body[8], body[9]]) as usize;
    let mut p = 10usize;
    for _ in 0..count {
        let Some(rec) = scan_record(body, p) else {
            reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
            return;
        };
        p = rec.next;
        let urow = rec.value;
        let mut ukey = [0u8; relational::MAX_ORDERED_VALUE_LEN];
        let Some(ukn) = join_key_bytes(&exec.td, urow, exec.join_rcol, &mut ukey) else {
            continue; // NULL join key never matches
        };
        // Probe every buffered outer row.
        for i in 0..exec.join_left_count as usize {
            let lo = exec.join_left_off[i] as usize;
            let hi = exec.join_left_off[i + 1] as usize;
            let mut lkey = [0u8; relational::MAX_ORDERED_VALUE_LEN];
            let lrow = &exec.join_left[lo..hi];
            let lkn = join_key_bytes(&exec.td_left, lrow, exec.join_lcol, &mut lkey);
            if lkn.is_none_or(|n| lkey[..n] != ukey[..ukn]) {
                continue;
            }
            // Copied out for the match alone: staging writes `exec`.
            let mut row = [0u8; MAX_ROW_BYTES];
            let ln = hi - lo;
            row[..ln].copy_from_slice(&exec.join_left[lo..hi]);
            if !stage_join_row(exec, &row[..ln], urow) {
                reply_simple(exec, ERR_RESULT_TOO_LARGE, TAG_EMPTY, 0);
                return;
            }
        }
    }
    if next_cursor != 0 {
        exec.cursor = next_cursor;
        let mut start = [0u8; MAX_KV_KEY];
        let mut end = [0u8; MAX_KV_KEY];
        let Some((sn, en)) = table_bounds(exec.table_id, &mut start, &mut end) else {
            reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
            return;
        };
        send_scan(exec, &start[..sn], &end[..en], P_JOIN_RIGHT);
        return;
    }
    reply_join(exec);
}

/// The order-preserving encoding of a row's join column, or `None` for NULL.
fn join_key_bytes(td: &TableDescriptor, row: &[u8], col_id: u16, out: &mut [u8]) -> Option<usize> {
    let col = td.column(col_id)?;
    match relational::row_lookup(row, col_id, col.ty) {
        Some(relational::ColumnLookup::Present(v)) if !v.is_null() => {
            relational::encode_value_ordered(out, col.ty, v)
        }
        _ => None,
    }
}

/// Stage a combined join row: every outer column (from `lrow`) then every
/// inner column (from `urow`), in `stage_row`'s cell encoding.
fn stage_join_row(exec: &mut ExecState, lrow: &[u8], urow: &[u8]) -> bool {
    let ncol_l = exec.td_left.columns().len();
    let ncol_r = exec.td.columns().len();
    let mut cell = [0u8; relational::MAX_PLAIN_VALUE_LEN];
    for side in 0..2 {
        let n = if side == 0 { ncol_l } else { ncol_r };
        for ci in 0..n {
            let (col_id, ty) = if side == 0 {
                let c = exec.td_left.columns()[ci];
                (c.column_id, c.ty)
            } else {
                let c = exec.td.columns()[ci];
                (c.column_id, c.ty)
            };
            let raw: &[u8] = if side == 0 { lrow } else { urow };
            let (marker, cn) = match relational::row_lookup(raw, col_id, ty) {
                Some(relational::ColumnLookup::Present(v)) if !v.is_null() => {
                    match relational::encode_value_plain(&mut cell, ty, v) {
                        Some(k) => (k as u32, k),
                        None => return false,
                    }
                }
                _ => (sql_exec::NULL_CELL, 0),
            };
            if exec.rows_len + 4 + cn > exec.rows.len() {
                return false;
            }
            let at = exec.rows_len;
            exec.rows[at..at + 4].copy_from_slice(&marker.to_le_bytes());
            exec.rows_len += 4;
            if marker != sql_exec::NULL_CELL {
                let at = exec.rows_len;
                exec.rows[at..at + cn].copy_from_slice(&cell[..cn]);
                exec.rows_len += cn;
            }
        }
    }
    exec.row_count += 1;
    true
}

/// Reply a JOIN result: the column descriptors are every outer column then
/// every inner column, and the staged rows already match that shape.
fn reply_join(exec: &mut ExecState) {
    if answer_unproven(exec) {
        return;
    }
    let (corr, conn, from_mysql) = (exec.corr_id, exec.conn_id, exec.from_mysql);
    let (count, rows_len) = (exec.row_count, exec.rows_len);
    let mut cols: [&ColumnDescriptor; MAX_COLUMNS] = [&ColumnDescriptor::EMPTY; MAX_COLUMNS];
    let mut ncols = 0usize;
    for c in exec.td_left.columns() {
        if ncols >= MAX_COLUMNS {
            reply_simple(exec, ERR_RESULT_TOO_LARGE, TAG_EMPTY, 0);
            return;
        }
        cols[ncols] = c;
        ncols += 1;
    }
    for c in exec.td.columns() {
        if ncols >= MAX_COLUMNS {
            reply_simple(exec, ERR_RESULT_TOO_LARGE, TAG_EMPTY, 0);
            return;
        }
        cols[ncols] = c;
        ncols += 1;
    }
    let n = {
        let (resp, rows) = (&mut exec.resp, &exec.rows);
        match ResponseBuilder::new(
            resp,
            corr,
            conn,
            OUTCOME_OK,
            TAG_SELECT,
            u64::from(count),
            &cols[..ncols],
        ) {
            Some(b) => b.finish_with_rows(count, &rows[..rows_len]),
            None => None,
        }
    };
    match n {
        Some(_) => {
            exec.m_rows_returned = exec.m_rows_returned.wrapping_add(u64::from(count));
            ship(exec, n, from_mysql);
            finish_job(exec);
        }
        None => reply_simple(exec, ERR_RESULT_TOO_LARGE, TAG_EMPTY, 0),
    }
}

/// `send_scan` with an explicit page size.
fn send_scan_paged(exec: &mut ExecState, start: &[u8], end: &[u8], phase: u8, page: u16) {
    // Remember the bounds so every continuation page reproduces them.
    // Without this, paging a prefix or range scan would silently widen to
    // the whole table on the second page.
    if start.len() <= exec.scan_lo.len() && end.len() <= exec.scan_hi.len() {
        exec.scan_lo[..start.len()].copy_from_slice(start);
        exec.scan_lo_len = start.len() as u16;
        exec.scan_hi[..end.len()].copy_from_slice(end);
        exec.scan_hi_len = end.len() as u16;
    }
    let cursor = exec.cursor;
    let Some(bn) = stage_range_scan(exec, start, end, cursor, page) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    kv_send(exec, KV_OP_RANGE_SCAN, bn, phase);
}

/// Rebuild the scan bounds for the statement in flight. Cheaper than
/// storing them, and guaranteed consistent with the first page's bounds
/// because it is the same computation.
fn current_scan_bounds(
    exec: &ExecState,
    start: &mut [u8],
    end: &mut [u8],
) -> Option<(usize, usize)> {
    // The bounds were pinned by `send_scan` when the first page went out;
    // reuse them verbatim so a prefix or range scan does not widen mid-run.
    if exec.scan_lo_len != 0 || exec.scan_hi_len != 0 {
        let sn = exec.scan_lo_len as usize;
        let en = exec.scan_hi_len as usize;
        if sn <= start.len() && en <= end.len() {
            start[..sn].copy_from_slice(&exec.scan_lo[..sn]);
            end[..en].copy_from_slice(&exec.scan_hi[..en]);
            return Some((sn, en));
        }
    }
    table_bounds(exec.table_id, start, end)
}

/// Append one projected row to the staging buffer.
///
/// Returns `false` when the row does not fit, which ends the statement
/// with `ERR_RESULT_TOO_LARGE`. Stopping is right: a truncated result
/// set is indistinguishable from a complete one to the client.
fn stage_row(exec: &mut ExecState, row: &[u8]) -> bool {
    let mut cell = [0u8; relational::MAX_PLAIN_VALUE_LEN];
    for i in 0..exec.proj_len {
        let col_id = exec.proj[i];
        let Some(col) = exec.td.column(col_id) else {
            return false;
        };
        let (marker, cn) = match relational::row_lookup(row, col_id, col.ty) {
            // Present and non-NULL: re-encode into the response cell.
            Some(relational::ColumnLookup::Present(v)) if !v.is_null() => {
                match relational::encode_value_plain(&mut cell, col.ty, v) {
                    Some(n) => (n as u32, n),
                    None => return false,
                }
            }
            // Present-and-NULL and ABSENT both render as SQL NULL, but
            // they are different facts: absent means the row predates the
            // column. With no column defaults implemented the rendering
            // is the same, and conflating them here would be wrong the
            // moment defaults exist — so the arms stay separate.
            Some(relational::ColumnLookup::Present(_)) => (sql_exec::NULL_CELL, 0),
            Some(relational::ColumnLookup::Absent) => (sql_exec::NULL_CELL, 0),
            None => return false,
        };
        if exec.rows_len + 4 + cn > exec.rows.len() {
            return false;
        }
        let at = exec.rows_len;
        exec.rows[at..at + 4].copy_from_slice(&marker.to_le_bytes());
        exec.rows_len += 4;
        if marker != sql_exec::NULL_CELL {
            let at = exec.rows_len;
            exec.rows[at..at + cn].copy_from_slice(&cell[..cn]);
            exec.rows_len += cn;
        }
    }
    exec.row_count += 1;
    true
}

/// True when the result must be fully staged before it is shaped, so the
/// in-scan LIMIT early-stop must NOT fire: DISTINCT dedupes across all
/// rows, ORDER BY sorts them, and OFFSET counts from the sorted front.
fn defer_limit(exec: &ExecState) -> bool {
    exec.sort_active || exec.distinct || exec.offset > 0
}

/// Record one staged row's sort key — the ORDER BY column's order-
/// preserving encoding, so a byte comparison orders rows exactly as the
/// column's values do. Returns `false` when the sort bounds are exceeded,
/// which fails the statement closed rather than dropping or mis-ordering.
fn capture_sort_key(exec: &mut ExecState, key: &[u8]) -> bool {
    let i = exec.sort_n as usize;
    let at = exec.sort_keys_len as usize;
    if i >= MAX_SORT_ROWS || at + key.len() > exec.sort_keys.len() {
        return false;
    }
    exec.sort_keys[at..at + key.len()].copy_from_slice(key);
    exec.sort_key_off[i] = at as u32;
    exec.sort_key_len[i] = key.len() as u16;
    exec.sort_keys_len = (at + key.len()) as u32;
    exec.sort_n += 1;
    true
}

/// Shape the staged result: DISTINCT, then ORDER BY, then OFFSET, then
/// LIMIT — SQL's evaluation order. Rewrites `exec.rows`/`row_count` in
/// place (through `exec.env` as scratch). Returns `false` when the staged
/// result exceeds the sort/dedupe bound, failing closed.
///
/// The staged `rows` buffer is a flat run of `row_count` rows, each
/// `proj_len` cells in `push_cell` encoding; boundaries are re-derived by
/// walking it. Everything downstream works on an index permutation of the
/// original rows, so a captured sort key (indexed by original position)
/// stays aligned through the dedupe and the sort.
fn finalize_result(exec: &mut ExecState) -> bool {
    let count = exec.row_count as usize;
    if count > MAX_SORT_ROWS {
        return false;
    }
    // Row boundaries.
    let mut off = [0u32; MAX_SORT_ROWS];
    let mut len = [0u32; MAX_SORT_ROWS];
    let mut at = 0usize;
    for r in 0..count {
        let start = at;
        for _ in 0..exec.proj_len {
            let Some(m) = exec.rows.get(at..at + 4) else {
                return false;
            };
            let marker = u32::from_le_bytes([m[0], m[1], m[2], m[3]]);
            at += 4;
            if marker != sql_exec::NULL_CELL {
                at += marker as usize;
            }
        }
        off[r] = start as u32;
        len[r] = (at - start) as u32;
    }

    // The surviving row indices, in their original (scan) order.
    let mut idx = [0u16; MAX_SORT_ROWS];
    let mut nidx = 0usize;
    for r in 0..count {
        if exec.distinct {
            // Keep only the first occurrence of each identical row.
            let (ro, rl) = (off[r] as usize, len[r] as usize);
            let dup = (0..nidx).any(|k| {
                let kr = idx[k] as usize;
                len[kr] == len[r]
                    && exec.rows[off[kr] as usize..off[kr] as usize + rl] == exec.rows[ro..ro + rl]
            });
            if dup {
                continue;
            }
        }
        idx[nidx] = r as u16;
        nidx += 1;
    }

    // ORDER BY: stable insertion sort of the index list by the captured
    // sort key (order-preserving bytes), reversed for DESC.
    if exec.sort_active && exec.sort_n as usize == count {
        let key_of = |r: usize| -> &[u8] {
            let o = exec.sort_key_off[r] as usize;
            let l = exec.sort_key_len[r] as usize;
            &exec.sort_keys[o..o + l]
        };
        for i in 1..nidx {
            let cur = idx[i];
            let mut j = i;
            while j > 0 {
                let a = key_of(idx[j - 1] as usize);
                let b = key_of(cur as usize);
                let before = if exec.sort_desc { a < b } else { a > b };
                if !before {
                    break;
                }
                idx[j] = idx[j - 1];
                j -= 1;
            }
            idx[j] = cur;
        }
    }

    // OFFSET then LIMIT over the shaped index list.
    let start = (exec.offset as usize).min(nidx);
    let end = if exec.limit == u32::MAX {
        nidx
    } else {
        (start + exec.limit as usize).min(nidx)
    };

    // Emit the surviving rows in order into `env`, then copy back.
    let mut dn = 0usize;
    let mut rows_out = 0u16;
    for &ri in &idx[start..end] {
        let (o, l) = (off[ri as usize] as usize, len[ri as usize] as usize);
        if dn + l > exec.env.len() {
            return false;
        }
        exec.env[dn..dn + l].copy_from_slice(&exec.rows[o..o + l]);
        dn += l;
        rows_out += 1;
    }
    exec.rows[..dn].copy_from_slice(&exec.env[..dn]);
    exec.rows_len = dn;
    exec.row_count = rows_out;
    true
}

/// Order two same-type values. `None` when they are incomparable — a
/// float NaN, or a type pairing that should never occur for one column.
/// The plain encoding is little-endian and therefore NOT byte-orderable,
/// so range predicates compare decoded values, not their bytes.
fn cmp_values(a: relational::Value<'_>, b: relational::Value<'_>) -> Option<core::cmp::Ordering> {
    use relational::Value as V;
    match (a, b) {
        (V::Boolean(x), V::Boolean(y)) => Some(x.cmp(&y)),
        (V::SmallInt(x), V::SmallInt(y)) => Some(x.cmp(&y)),
        (V::Int(x), V::Int(y)) => Some(x.cmp(&y)),
        (V::BigInt(x), V::BigInt(y)) => Some(x.cmp(&y)),
        (V::Float(x), V::Float(y)) => x.partial_cmp(&y),
        (V::Double(x), V::Double(y)) => x.partial_cmp(&y),
        (
            V::Decimal {
                unscaled: xu,
                scale: xs,
            },
            V::Decimal {
                unscaled: yu,
                scale: ys,
            },
        ) => {
            // Same column ⇒ same declared scale in the common case; be
            // robust to a mismatch by scaling the shallower operand up.
            if xs == ys {
                Some(xu.cmp(&yu))
            } else if xs < ys {
                let f = 10i128.checked_pow((ys - xs) as u32)?;
                Some(xu.checked_mul(f)?.cmp(&yu))
            } else {
                let f = 10i128.checked_pow((xs - ys) as u32)?;
                Some(xu.cmp(&yu.checked_mul(f)?))
            }
        }
        (V::Text(x), V::Text(y)) | (V::Bytes(x), V::Bytes(y)) => Some(x.cmp(y)),
        _ => None,
    }
}

/// `filt_op` of a comparison no row satisfies.
const FILT_NEVER: u8 = 7;

/// Resolve and encode a `WHERE` — its conjunct predicates and any `IN`
/// list — into the residual-filter slots, checked against each scan row.
fn install_filters(
    exec: &mut ExecState,
    w: &sql_core::Where<'_>,
) -> Result<(), sql_core::SqlError> {
    exec.in_active = false;
    if w.in_active {
        let col = sql_core::resolve_column(&exec.td, w.in_col)?;
        exec.in_col = col.column_id;
        exec.in_negate = w.in_negate;
        exec.in_null = false;
        exec.in_count = 0;
        for lit in &w.in_vals[..w.in_count] {
            if *lit == sql_core::Literal::Null {
                exec.in_null = true;
                continue;
            }
            let value = sql_core::bind_value(*lit, col.ty, col.nullable)?;
            let mut vbuf = [0u8; relational::MAX_PLAIN_VALUE_LEN];
            let Some(vn) = relational::encode_value_plain(&mut vbuf, col.ty, value) else {
                return Err(sql_core::SqlError::TypeMismatch);
            };
            let i = exec.in_count as usize;
            exec.in_val_len[i] = vn as u16;
            exec.in_vals[i][..vn].copy_from_slice(&vbuf[..vn]);
            exec.in_count += 1;
        }
        exec.in_active = true;
    }
    let preds = w.as_slice();
    exec.filt_count = 0;
    for pred in preds {
        let col = sql_core::resolve_column(&exec.td, pred.column)?;
        let i = exec.filt_count as usize;
        exec.filt_col[i] = col.column_id;
        exec.filt_op[i] = cmp_discriminant(pred.op);
        // A null test carries no value to encode.
        if matches!(
            pred.op,
            sql_core::CmpOp::IsNull | sql_core::CmpOp::IsNotNull
        ) {
            exec.filt_len[i] = 0;
        } else if pred.value == sql_core::Literal::Null {
            // `col OP NULL` is UNKNOWN for every row.
            exec.filt_len[i] = 0;
            exec.filt_op[i] = FILT_NEVER;
        } else {
            let value = sql_core::bind_value(pred.value, col.ty, col.nullable)?;
            let mut vbuf = [0u8; relational::MAX_PLAIN_VALUE_LEN];
            let Some(vn) = relational::encode_value_plain(&mut vbuf, col.ty, value) else {
                return Err(sql_core::SqlError::TypeMismatch);
            };
            exec.filt_len[i] = vn as u16;
            exec.filt_buf[i][..vn].copy_from_slice(&vbuf[..vn]);
        }
        exec.filt_count += 1;
    }
    Ok(())
}

/// Does `row` satisfy every residual predicate (their conjunction) and the
/// optional IN list?
fn passes_filter(exec: &ExecState, row: &[u8]) -> bool {
    for i in 0..exec.filt_count as usize {
        if !passes_one(exec, i, row) {
            return false;
        }
    }
    if exec.in_active && !passes_in(exec, row) {
        return false;
    }
    true
}

/// Membership test for `col [NOT] IN (…)`. A NULL/absent column matches
/// nothing (SQL three-valued logic), so it fails IN and — because the
/// value is UNKNOWN, not FALSE — fails NOT IN too. For the same reason a
/// NULL in the list leaves NOT IN nothing to be true of.
fn passes_in(exec: &ExecState, row: &[u8]) -> bool {
    let Some(col) = exec.td.column(exec.in_col) else {
        return false;
    };
    let mut cell = [0u8; relational::MAX_PLAIN_VALUE_LEN];
    let cn = match relational::row_lookup(row, exec.in_col, col.ty) {
        Some(relational::ColumnLookup::Present(v)) if !v.is_null() => {
            match relational::encode_value_plain(&mut cell, col.ty, v) {
                Some(n) => n,
                None => return false,
            }
        }
        _ => return false,
    };
    let mut found = false;
    for i in 0..exec.in_count as usize {
        let l = exec.in_val_len[i] as usize;
        if l == cn && exec.in_vals[i][..l] == cell[..cn] {
            found = true;
            break;
        }
    }
    if exec.in_negate {
        !found && !exec.in_null
    } else {
        found
    }
}

fn passes_one(exec: &ExecState, i: usize, row: &[u8]) -> bool {
    let filt_col = exec.filt_col[i];
    let Some(col) = exec.td.column(filt_col) else {
        return false;
    };
    // Null tests are the only predicates true OF a NULL/absent value, so
    // they are decided before the present-value path.
    let present = matches!(
        relational::row_lookup(row, filt_col, col.ty),
        Some(relational::ColumnLookup::Present(v)) if !v.is_null()
    );
    match exec.filt_op[i] {
        5 => return !present, // IS NULL: absent or NULL
        6 => return present,  // IS NOT NULL
        FILT_NEVER => return false,
        _ => {}
    }
    match relational::row_lookup(row, filt_col, col.ty) {
        Some(relational::ColumnLookup::Present(v)) if !v.is_null() => {
            // Decode the stored filter literal back to a value and compare
            // the two by type. Equality could byte-compare the canonical
            // encoding, but `<`/`>` cannot, so all five operators share the
            // one typed path.
            let Some((fv, _)) = relational::decode_value_plain(
                &exec.filt_buf[i][..exec.filt_len[i] as usize],
                col.ty,
            ) else {
                return false;
            };
            let Some(ord) = cmp_values(v, fv) else {
                return false;
            };
            use core::cmp::Ordering::{Equal, Greater, Less};
            match exec.filt_op[i] {
                0 => ord == Equal,   // Eq
                1 => ord == Less,    // Lt
                2 => ord != Greater, // Le
                3 => ord == Greater, // Gt
                4 => ord != Less,    // Ge
                _ => false,
            }
        }
        // `col OP value` is never TRUE of NULL. SQL three-valued logic
        // makes the comparison UNKNOWN, and a WHERE keeps only rows
        // where it is TRUE.
        _ => false,
    }
}

fn after_sel_scan(exec: &mut ExecState, result: u8, body: &[u8]) {
    if result != KV_RESULT_RANGE || body.len() < 10 {
        diag(exec, b"[rex] scan bad", result, body.len() as u64);
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    }
    let mut c = [0u8; 8];
    c.copy_from_slice(&body[0..8]);
    let next_cursor = u64::from_le_bytes(c);
    let count = u16::from_le_bytes([body[8], body[9]]) as usize;

    let mut p = 10usize;
    for _ in 0..count {
        let Some(rec) = scan_record(body, p) else {
            reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
            return;
        };
        p = rec.next;
        match take_row(exec, rec.value) {
            Ok(true) => {}
            Ok(false) => {
                reply_rows(exec);
                return;
            }
            Err(code) => {
                reply_simple(exec, code, TAG_EMPTY, 0);
                return;
            }
        }
    }

    if next_cursor == 0 || limit_reached(exec) {
        reply_rows(exec);
        return;
    }
    exec.cursor = next_cursor;
    let mut start = [0u8; MAX_KV_KEY];
    let mut end = [0u8; MAX_KV_KEY];
    // A prefix scan and a full scan differ only in bounds, and the
    // bounds are recomputed identically each page, so one continuation
    // path serves both.
    let Some((sn, en)) = current_scan_bounds(exec, &mut start, &mut end) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    send_scan(exec, &start[..sn], &end[..en], P_SEL_SCAN);
}

/// Whether the rows staged are the whole answer. Not while ORDER BY,
/// DISTINCT or OFFSET still has to see every matching row; without them
/// the order the rows arrive in is the answer's.
fn limit_reached(exec: &ExecState) -> bool {
    !defer_limit(exec) && u64::from(exec.row_count) >= u64::from(exec.limit)
}

/// Put one fetched row through the rest of the statement, however it was
/// found: every predicate of the `WHERE`, the sort key, the staging.
/// Returns whether more rows are wanted, or the code to refuse with.
fn take_row(exec: &mut ExecState, row: &[u8]) -> Result<bool, u8> {
    if limit_reached(exec) {
        return Ok(false);
    }
    if !passes_filter(exec, row) {
        return Ok(true);
    }
    // Capture the sort key — the ORDER BY column's order-preserving
    // encoding — BEFORE staging, so its index lines up with the row.
    if exec.sort_active {
        // Absent/NULL: the NULL key, which sorts first (last under
        // DESC) — a defined, stable place, never interleaved.
        let value = match relational::row_lookup(row, exec.sort_col, exec.sort_ty) {
            Some(relational::ColumnLookup::Present(v)) => v,
            _ => Value::Null,
        };
        let mut skey = [0u8; relational::MAX_ORDERED_VALUE_LEN];
        let n =
            relational::encode_value_ordered(&mut skey, exec.sort_ty, value).ok_or(ERR_CORRUPT)?;
        if !capture_sort_key(exec, &skey[..n]) {
            return Err(ERR_RESULT_TOO_LARGE);
        }
    }
    if !stage_row(exec, row) {
        return Err(ERR_RESULT_TOO_LARGE);
    }
    Ok(!limit_reached(exec))
}

fn after_sel_point(exec: &mut ExecState, result: u8, body: &[u8]) {
    match result {
        // A point read pins the row by its primary key, but the
        // conjunction may carry further predicates on other columns.
        KV_RESULT_OK => match take_row(exec, body) {
            Ok(_) => reply_rows(exec),
            Err(code) => reply_simple(exec, code, TAG_EMPTY, 0),
        },
        // No row at that key: an EMPTY result set, not an error. A
        // `SELECT` that matches nothing succeeded.
        KV_RESULT_NOT_FOUND => reply_rows(exec),
        _ => reply_simple(exec, ERR_STORE, TAG_EMPTY, 0),
    }
}

// ── SELECT with aggregates / GROUP BY ─────────────────────────────────

fn is_numeric(ty: LogicalType) -> bool {
    matches!(
        ty,
        LogicalType::SmallInt
            | LogicalType::Int
            | LogicalType::BigInt
            | LogicalType::Float
            | LogicalType::Double
    )
}

/// Read a column's value for numeric folding. `None` for absent, NULL,
/// or non-numeric — those do not contribute to SUM/AVG/etc.
fn value_as_num(row: &[u8], col_id: u16, ty: LogicalType) -> Option<Num> {
    match relational::row_lookup(row, col_id, ty) {
        Some(relational::ColumnLookup::Present(v)) => match v {
            Value::SmallInt(x) => Some(Num::Int(i128::from(x))),
            Value::Int(x) => Some(Num::Int(i128::from(x))),
            Value::BigInt(x) => Some(Num::Int(i128::from(x))),
            Value::Float(x) => Some(Num::Real(f64::from(x))),
            Value::Double(x) => Some(Num::Real(x)),
            _ => None,
        },
        _ => None,
    }
}

fn agg_disc(f: sql_core::AggFunc) -> u8 {
    match f {
        sql_core::AggFunc::Count => AGG_COUNT,
        sql_core::AggFunc::Sum => AGG_SUM,
        sql_core::AggFunc::Min => AGG_MIN,
        sql_core::AggFunc::Max => AGG_MAX,
        sql_core::AggFunc::Avg => AGG_AVG,
    }
}

fn default_agg_name(func: u8) -> &'static [u8] {
    match func {
        AGG_COUNT => b"count",
        AGG_SUM => b"sum",
        AGG_MIN => b"min",
        AGG_MAX => b"max",
        AGG_AVG => b"avg",
        _ => b"?column?",
    }
}

fn set_item_name(exec: &mut ExecState, i: usize, name: &[u8]) {
    let n = name.len().min(32);
    exec.agg_item_name[i][..n].copy_from_slice(&name[..n]);
    exec.agg_item_name_len[i] = n as u8;
}

fn start_aggregate(exec: &mut ExecState, s: &sql_core::Select<'_>) {
    let sql_core::Projection::Aggregate { items, count } = &s.projection else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    if *count > MAX_AGG_ITEMS {
        reply_simple(
            exec,
            error_code(sql_core::SqlError::TooManyItems),
            TAG_EMPTY,
            0,
        );
        return;
    }
    // Result-shaping over a grouped result is a follow-on; refuse it by
    // name rather than silently return groups unshaped (an ignored LIMIT
    // returns more rows than asked, an ignored ORDER BY the wrong order).
    if s.order.is_some() || s.distinct || s.offset.is_some() || s.limit.is_some() {
        reply_simple(
            exec,
            error_code(sql_core::SqlError::Unsupported),
            TAG_EMPTY,
            0,
        );
        return;
    }
    // GROUP BY column.
    exec.agg_group_col = 0;
    exec.agg_group_ty = LogicalType::Null;
    if let Some(g) = s.group_by {
        match sql_core::resolve_column(&exec.td, g) {
            Ok(c) => {
                exec.agg_group_col = c.column_id;
                exec.agg_group_ty = c.ty;
            }
            Err(e) => {
                reply_simple(exec, error_code(e), TAG_EMPTY, 0);
                return;
            }
        }
    }
    // Bind each projection item.
    exec.agg_n = *count as u8;
    for (i, &it) in items[..*count].iter().enumerate() {
        match it.func {
            None => {
                // A bare group column.
                let c = match sql_core::resolve_column(&exec.td, it.column) {
                    Ok(c) => c,
                    Err(e) => {
                        reply_simple(exec, error_code(e), TAG_EMPTY, 0);
                        return;
                    }
                };
                exec.agg_item_func[i] = AGG_NONE;
                exec.agg_item_col[i] = c.column_id;
                exec.agg_item_ty[i] = c.ty;
                let name = it.alias.unwrap_or(it.column);
                set_item_name(exec, i, name);
            }
            Some(func) => {
                let d = agg_disc(func);
                exec.agg_item_func[i] = d;
                if it.star {
                    exec.agg_item_col[i] = 0; // COUNT(*): no column
                    exec.agg_item_ty[i] = LogicalType::BigInt;
                } else {
                    let c = match sql_core::resolve_column(&exec.td, it.column) {
                        Ok(c) => c,
                        Err(e) => {
                            reply_simple(exec, error_code(e), TAG_EMPTY, 0);
                            return;
                        }
                    };
                    // SUM/MIN/MAX/AVG need a numeric column; COUNT(col)
                    // counts non-nulls of any type.
                    if d != AGG_COUNT && !is_numeric(c.ty) {
                        reply_simple(
                            exec,
                            error_code(sql_core::SqlError::Unsupported),
                            TAG_EMPTY,
                            0,
                        );
                        return;
                    }
                    exec.agg_item_col[i] = c.column_id;
                    exec.agg_item_ty[i] = c.ty;
                }
                let name = it.alias.unwrap_or_else(|| default_agg_name(d));
                set_item_name(exec, i, name);
            }
        }
    }
    if let Err(e) = install_filters(exec, &s.where_) {
        reply_simple(exec, error_code(e), TAG_EMPTY, 0);
        return;
    }
    exec.agg_active = true;
    exec.agg_grp_count = 0;
    exec.rows_len = 0;
    exec.row_count = 0;
    exec.cursor = 0;
    // A global aggregate (no GROUP BY) always returns exactly one row, even
    // over an empty table — pre-create group 0 so COUNT is 0, not no-row.
    if exec.agg_group_col == 0 {
        exec.agg_grp_count = 1;
        exec.agg_grp_key_len[0] = 0;
        clear_group_acc(exec, 0);
    }
    match sql_core::plan_access(&exec.td, &s.where_) {
        Ok(access) => scan_access(exec, access, P_AGG_SCAN, SCAN_PAGE),
        Err(e) => reply_simple(exec, error_code(e), TAG_EMPTY, 0),
    }
}

fn clear_group_acc(exec: &mut ExecState, g: usize) {
    exec.acc[g * MAX_AGG_ITEMS..(g + 1) * MAX_AGG_ITEMS].fill(Acc::EMPTY);
}

/// Find the group for `row`, creating it if new. Returns its index, or
/// `None` if the group cap is exceeded (the statement then fails closed).
fn group_of(exec: &mut ExecState, row: &[u8]) -> Option<usize> {
    if exec.agg_group_col == 0 {
        return Some(0); // pre-created global group
    }
    // Encode the group value canonically; equal values encode equally.
    let mut key = [0u8; AGG_KEY_MAX];
    let klen = match relational::row_lookup(row, exec.agg_group_col, exec.agg_group_ty) {
        Some(relational::ColumnLookup::Present(v)) => {
            relational::encode_value_plain(&mut key, exec.agg_group_ty, v)?
        }
        // Absent/NULL groups together under the NULL key.
        _ => relational::encode_value_plain(&mut key, exec.agg_group_ty, relational::Value::Null)?,
    };
    for g in 0..exec.agg_grp_count as usize {
        if exec.agg_grp_key_len[g] as usize == klen && exec.agg_grp_key[g][..klen] == key[..klen] {
            return Some(g);
        }
    }
    let g = exec.agg_grp_count as usize;
    if g >= MAX_GROUPS || klen > AGG_KEY_MAX {
        return None;
    }
    exec.agg_grp_key[g][..klen].copy_from_slice(&key[..klen]);
    exec.agg_grp_key_len[g] = klen as u16;
    exec.agg_grp_count += 1;
    clear_group_acc(exec, g);
    Some(g)
}

fn fold_row(exec: &mut ExecState, row: &[u8]) -> bool {
    let Some(g) = group_of(exec, row) else {
        return false; // group cap exceeded
    };
    for i in 0..exec.agg_n as usize {
        let b = g * MAX_AGG_ITEMS + i;
        match exec.agg_item_func[i] {
            AGG_NONE => {}
            AGG_COUNT => {
                if exec.agg_item_col[i] == 0 {
                    exec.acc[b].count += 1; // COUNT(*)
                } else if matches!(
                    relational::row_lookup(row, exec.agg_item_col[i], exec.agg_item_ty[i]),
                    Some(relational::ColumnLookup::Present(v)) if !v.is_null()
                ) {
                    exec.acc[b].count += 1; // COUNT(col): non-nulls
                }
            }
            _ => {
                if let Some(v) = value_as_num(row, exec.agg_item_col[i], exec.agg_item_ty[i]) {
                    exec.acc[b].fold(v);
                }
            }
        }
    }
    true
}

fn after_agg_scan(exec: &mut ExecState, result: u8, body: &[u8]) {
    if result != KV_RESULT_RANGE || body.len() < 10 {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    }
    let next_cursor = u64::from_le_bytes(body[0..8].try_into().unwrap_or([0; 8]));
    let count = u16::from_le_bytes([body[8], body[9]]) as usize;
    let mut p = 10usize;
    for _ in 0..count {
        let Some(rec) = scan_record(body, p) else {
            reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
            return;
        };
        p = rec.next;
        if passes_filter(exec, rec.value) && !fold_row(exec, rec.value) {
            reply_simple(exec, ERR_RESULT_TOO_LARGE, TAG_EMPTY, 0);
            return;
        }
    }
    if next_cursor == 0 {
        reply_agg(exec);
        return;
    }
    exec.cursor = next_cursor;
    let mut start = [0u8; MAX_KV_KEY];
    let mut end = [0u8; MAX_KV_KEY];
    let Some((sn, en)) = current_scan_bounds(exec, &mut start, &mut end) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    send_scan(exec, &start[..sn], &end[..en], P_AGG_SCAN);
}

/// The result type of an aggregate item, for the row-description header.
fn agg_result_ty(exec: &ExecState, i: usize) -> LogicalType {
    match exec.agg_item_func[i] {
        AGG_NONE => exec.agg_item_ty[i],
        AGG_COUNT => LogicalType::BigInt,
        AGG_AVG => LogicalType::Double,
        AGG_SUM => {
            if matches!(
                exec.agg_item_ty[i],
                LogicalType::Float | LogicalType::Double
            ) {
                LogicalType::Double
            } else {
                LogicalType::BigInt
            }
        }
        // MIN/MAX keep the element type.
        _ => exec.agg_item_ty[i],
    }
}

/// Append one aggregate result cell to the staging buffer (`push_cell`
/// wire form: a 4-byte marker then the payload; `None` is SQL NULL).
fn agg_stage_cell(exec: &mut ExecState, cell: Option<&[u8]>) -> bool {
    let payload = cell.unwrap_or(&[]);
    if exec.rows_len + 4 + payload.len() > exec.rows.len() {
        return false;
    }
    let marker: u32 = match cell {
        None => sql_exec::NULL_CELL,
        Some(_) => payload.len() as u32,
    };
    let at = exec.rows_len;
    exec.rows[at..at + 4].copy_from_slice(&marker.to_le_bytes());
    exec.rows_len += 4;
    if cell.is_some() {
        let at = exec.rows_len;
        exec.rows[at..at + payload.len()].copy_from_slice(payload);
        exec.rows_len += payload.len();
    }
    true
}

fn reply_agg(exec: &mut ExecState) {
    if answer_unproven(exec) {
        return;
    }
    let (corr, conn, from_mysql) = (exec.corr_id, exec.conn_id, exec.from_mysql);
    let n = exec.agg_n as usize;
    let groups = exec.agg_grp_count as usize;

    // Stage every group's cells into the row buffer first, so the response
    // builder (which borrows `resp`) never overlaps a read of the
    // accumulators. Each cell is computed into a local buffer, then staged.
    exec.rows_len = 0;
    for g in 0..groups {
        for i in 0..n {
            let base = g * MAX_AGG_ITEMS + i;
            let mut buf = [0u8; AGG_KEY_MAX];
            let staged = match exec.agg_item_func[i] {
                AGG_NONE => {
                    let kl = exec.agg_grp_key_len[g] as usize;
                    buf[..kl].copy_from_slice(&exec.agg_grp_key[g][..kl]);
                    agg_stage_cell(exec, Some(&buf[..kl]))
                }
                func => match encode_agg(&mut buf, func, agg_result_ty(exec, i), &exec.acc[base]) {
                    Ok(k) => agg_stage_cell(exec, k.map(|k| &buf[..k])),
                    Err(code) => {
                        reply_simple(exec, code, TAG_EMPTY, 0);
                        return;
                    }
                },
            };
            if !staged {
                reply_simple(exec, ERR_RESULT_TOO_LARGE, TAG_EMPTY, 0);
                return;
            }
        }
    }

    // Synthetic result columns: computed values, not stored ones.
    let mut descs = [ColumnDescriptor::EMPTY; MAX_AGG_ITEMS];
    for (i, desc) in descs[..n].iter_mut().enumerate() {
        let nl = exec.agg_item_name_len[i] as usize;
        let mut nm = [0u8; 32];
        nm[..nl].copy_from_slice(&exec.agg_item_name[i][..nl]);
        *desc = match ColumnDescriptor::new(0, agg_result_ty(exec, i), true, false, &nm[..nl]) {
            Some(d) => d,
            None => {
                reply_simple(exec, ERR_CORRUPT, TAG_EMPTY, 0);
                return;
            }
        };
    }
    let mut colrefs: [&ColumnDescriptor; MAX_AGG_ITEMS] = [&ColumnDescriptor::EMPTY; MAX_AGG_ITEMS];
    for i in 0..n {
        colrefs[i] = &descs[i];
    }

    let built = {
        let (resp, rows) = (&mut exec.resp, &exec.rows);
        match ResponseBuilder::new(
            resp,
            corr,
            conn,
            OUTCOME_OK,
            TAG_SELECT,
            groups as u64,
            &colrefs[..n],
        ) {
            Some(b) => b.finish_with_rows(groups as u16, &rows[..exec.rows_len]),
            None => None,
        }
    };
    match built {
        Some(_) => {
            exec.m_rows_returned = exec.m_rows_returned.wrapping_add(groups as u64);
            ship(exec, built, from_mysql);
            finish_job(exec);
        }
        None => reply_simple(exec, ERR_RESULT_TOO_LARGE, TAG_EMPTY, 0),
    }
}

/// Encode one computed aggregate as a plain result cell of type `ty`.
/// `None` is SQL NULL: everything but COUNT over no rows.
fn encode_agg(out: &mut [u8], func: u8, ty: LogicalType, acc: &Acc) -> Result<Option<usize>, u8> {
    let num = match func {
        AGG_COUNT => Num::Int(i128::from(acc.count)),
        _ if acc.count == 0 => return Ok(None),
        AGG_SUM => acc.sum,
        AGG_AVG => Num::Real(acc.sum.to_f64() / acc.count as f64),
        AGG_MIN => acc.min,
        _ => acc.max,
    };
    // A sum of integers is an integer, and one past the result type is
    // refused: the nearest value that fits is a wrong answer.
    let value = match (ty, num) {
        (LogicalType::SmallInt, Num::Int(v)) => i16::try_from(v).ok().map(Value::SmallInt),
        (LogicalType::Int, Num::Int(v)) => i32::try_from(v).ok().map(Value::Int),
        (LogicalType::BigInt, Num::Int(v)) => i64::try_from(v).ok().map(Value::BigInt),
        (LogicalType::Float, v) => Some(Value::Float(v.to_f64() as f32)),
        (LogicalType::Double, v) => Some(Value::Double(v.to_f64())),
        _ => None,
    };
    value
        .and_then(|v| relational::encode_value_plain(out, ty, v))
        .map(Some)
        .ok_or(ERR_RESULT_TOO_LARGE)
}

// ── DROP TABLE ────────────────────────────────────────────────────────

/// Take DROP TABLE's next step: each index in turn through the DROP INDEX
/// steps (descriptor, entries, name), then the table's rows, then its
/// descriptor and name. An index left behind would hold its name against
/// a later CREATE INDEX for good.
fn drop_next(exec: &mut ExecState) {
    if (exec.drop_ix_i as usize) < exec.idx_count as usize {
        exec.index_id = exec.idx[exec.drop_ix_i as usize].index_id;
        send_di_descr_delete(exec);
        return;
    }
    if exec.idx_overflow {
        // Those were all that fit. They are gone, so the list now holds
        // others.
        send_index_list(exec, 0);
        return;
    }
    exec.drop_cascade = false;
    let mut start = [0u8; MAX_KV_KEY];
    let mut end = [0u8; MAX_KV_KEY];
    let Some((sn, en)) = table_bounds(exec.table_id, &mut start, &mut end) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    start_sweep(exec, Write::DropRows, &start[..sn], &end[..en]);
}

/// The table's rows are gone: delete its descriptor.
fn send_drop_descr(exec: &mut ExecState) {
    let mut key = [0u8; MAX_KV_KEY];
    let Some(kn) = descr_key(&mut key, exec.table_id) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    let Some(bn) = stage_delete(exec, &[&key[..kn]]) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    kv_send(exec, KV_OP_DELETE, bn, P_DROP_DESCR);
}

/// Stage a `KV_OP_DELETE` body: `[key_count:u16]` then per key
/// `[key_len:u16][key…]`.
fn stage_delete(exec: &mut ExecState, keys: &[&[u8]]) -> Option<usize> {
    let env = &mut exec.env;
    let mut need = 2usize;
    for k in keys {
        need += 2 + k.len();
    }
    if BODY_AT + need > env.len() || keys.len() > u16::MAX as usize {
        return None;
    }
    env[BODY_AT..BODY_AT + 2].copy_from_slice(&(keys.len() as u16).to_le_bytes());
    let mut p = BODY_AT + 2;
    for k in keys {
        env[p..p + 2].copy_from_slice(&(k.len() as u16).to_le_bytes());
        p += 2;
        env[p..p + k.len()].copy_from_slice(k);
        p += k.len();
    }
    Some(need)
}

// ── DELETE, UPDATE and the sweeps of a drop ──────────────────────────
//
// Read-modify-write over a span of keys: scan a page, then write it back
// as transactions, as many as its rows need, each holding whole rows. A
// DELETE takes a row's index entries with it, rebuilt from the stored
// row; an UPDATE moves the entry of every indexed column it changes. A
// DELETE or UPDATE commits only if each row is still the version the scan
// read — the store's revision at the scan is compared against each row's
// — and reads the page again if one is not. A SET on a primary-key
// column, which would move the row, is refused by name.

/// Begin a DELETE or UPDATE over the rows its `WHERE` reaches.
fn start_write(exec: &mut ExecState, write: Write, w: &sql_core::Where<'_>) {
    if let Err(e) = install_filters(exec, w) {
        reply_simple(exec, error_code(e), TAG_EMPTY, 0);
        return;
    }
    let access = match sql_core::plan_access(&exec.td, w) {
        Ok(a) => a,
        Err(e) => {
            reply_simple(exec, error_code(e), TAG_EMPTY, 0);
            return;
        }
    };
    reset_write(exec, write);
    scan_access(exec, access, P_WRITE_SCAN, WRITE_PAGE);
}

/// Delete every key in `[start, end)` for a drop, then take its next
/// step.
fn start_sweep(exec: &mut ExecState, write: Write, start: &[u8], end: &[u8]) {
    reset_write(exec, write);
    send_scan_paged(exec, start, end, P_WRITE_SCAN, WRITE_PAGE);
}

fn reset_write(exec: &mut ExecState, write: Write) {
    exec.write = write;
    exec.cursor = 0;
    exec.affected = 0;
    exec.done_len = 0;
    exec.page_retries = 0;
    exec.pass_again = false;
}

/// Validate the SET list once, before anything is written: every column
/// exists, none is part of the primary key, and every literal binds.
fn start_update(exec: &mut ExecState, u: &sql_core::Update<'_>) {
    for set in &u.sets[..u.set_count] {
        let checked = sql_core::resolve_column(&exec.td, set.column).and_then(|col| {
            if exec.td.primary_key().contains(&col.column_id) {
                return Err(sql_core::SqlError::Unsupported);
            }
            sql_core::bind_value(set.value, col.ty, col.nullable).map(|_| ())
        });
        if let Err(e) = checked {
            reply_simple(exec, error_code(e), TAG_EMPTY, 0);
            return;
        }
    }
    start_write(exec, Write::Update, &u.where_);
}

/// Scan the page at `exec.cursor` with the bounds the statement began
/// with.
fn send_write_scan(exec: &mut ExecState) {
    let mut start = [0u8; MAX_KV_KEY];
    let mut end = [0u8; MAX_KV_KEY];
    let Some((sn, en)) = current_scan_bounds(exec, &mut start, &mut end) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    send_scan_paged(exec, &start[..sn], &end[..en], P_WRITE_SCAN, WRITE_PAGE);
}

fn after_write_scan(exec: &mut ExecState, result: u8, body: &[u8]) {
    // A page the store answered at no revision has nothing to hold its
    // rows to.
    let versioned = exec.last_revision != 0 || exec.write.sweeps();
    if result != KV_RESULT_RANGE || body.len() < 10 || body.len() > exec.rows.len() || !versioned {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    }
    exec.rows[..body.len()].copy_from_slice(body);
    exec.rows_len = body.len();
    exec.page_next = u64::from_le_bytes(body[0..8].try_into().unwrap_or([0; 8]));
    exec.page_left = u16::from_le_bytes([body[8], body[9]]);
    exec.page_at = 10;
    exec.done_at = 0;
    exec.page_revision = exec.last_revision;
    if exec.done_len > 0 && !skip_done(exec) {
        reply_simple(exec, ERR_CORRUPT, TAG_EMPTY, 0);
        return;
    }
    send_write_batch(exec);
}

/// Pass over the records of a page scanned again up to the last row an
/// UPDATE already wrote, so none is counted twice. If that row is gone
/// the page is taken from its start: writing the same values again is
/// harmless. `false`: the page does not parse.
fn skip_done(exec: &mut ExecState) -> bool {
    let (mut at, mut left) = (exec.page_at, exec.page_left);
    while left > 0 {
        let Some(rec) = scan_record(&exec.rows[..exec.rows_len], at) else {
            return false;
        };
        left -= 1;
        if rec.key == &exec.done_key[..exec.done_len as usize] {
            exec.done_at = at;
            exec.page_at = rec.next;
            exec.page_left = left;
            return true;
        }
        at = rec.next;
    }
    true
}

/// Send the next transaction of the page, or go on to the next page, or
/// finish.
///
/// A page may hold nothing and still have a page after it (a range of a
/// split table with no rows in the span), so only a spent cursor ends the
/// statement.
fn send_write_batch(exec: &mut ExecState) {
    match fill_write_batch(exec) {
        Err(code) => {
            reply_simple(exec, code, TAG_EMPTY, 0);
            return;
        }
        Ok(0) => {}
        Ok(rows) => {
            exec.batch_rows = rows;
            send_txn(exec, P_WRITE_TXN);
            return;
        }
    }
    exec.done_len = 0;
    exec.page_retries = 0;
    exec.cursor = exec.page_next;
    if exec.cursor == 0 && !exec.pass_again {
        finish_write(exec);
        return;
    }
    if exec.cursor == 0 {
        exec.pass_again = false;
    }
    send_write_scan(exec);
}

fn finish_write(exec: &mut ExecState) {
    let tag = match exec.write {
        Write::Delete => sql_exec::TAG_DELETE,
        Write::Update => sql_exec::TAG_UPDATE,
        Write::DropRows => return send_drop_descr(exec),
        Write::DropEntries => return send_di_name_delete(exec),
    };
    let affected = exec.affected;
    exec.m_rows_written = exec.m_rows_written.wrapping_add(affected);
    reply_simple(exec, OUTCOME_OK, tag, affected);
}

/// Build the next transaction from the page: as many whole rows as fit.
/// Returns how many it writes — 0 when the page has no more that the
/// `WHERE` keeps — or the code to refuse the statement with.
fn fill_write_batch(exec: &mut ExecState) -> Result<u16, u8> {
    exec.txn.clear();
    // Re-parsed for the SET list, whose values borrow the text.
    let mut text = [0u8; sql_core::MAX_SQL_LEN];
    let n = statement_text(exec, &mut text);
    let stmt = parse(&text[..n]).map_err(error_code)?;
    let mut sets = [relational::ColumnValue {
        column_id: 0,
        ty: LogicalType::Null,
        value: Value::Null,
    }; sql_core::MAX_LIST_COLS];
    let mut set_count = 0usize;
    if let Statement::Update(u) = &stmt {
        for set in &u.sets[..u.set_count] {
            let col = sql_core::resolve_column(&exec.td, set.column).map_err(error_code)?;
            sets[set_count] = relational::ColumnValue {
                column_id: col.column_id,
                ty: col.ty,
                value: sql_core::bind_value(set.value, col.ty, col.nullable).map_err(error_code)?,
            };
            set_count += 1;
        }
    }
    let mut rows = 0u16;
    while exec.page_left > 0 {
        let rec = scan_record(&exec.rows[..exec.rows_len], exec.page_at).ok_or(ERR_CORRUPT)?;
        let next = rec.next;
        if exec.write.sweeps() || passes_filter(exec, rec.value) {
            let mark = exec.txn.mark();
            if !add_write(exec, &sets[..set_count])? {
                exec.txn.rewind(mark);
                // A row that does not fit an empty transaction never will.
                return if rows == 0 {
                    Err(sql_exec::ERR_TOO_MANY_ITEMS)
                } else {
                    Ok(rows)
                };
            }
            exec.batch_at = exec.page_at;
            rows += 1;
        }
        exec.page_at = next;
        exec.page_left -= 1;
    }
    Ok(rows)
}

/// Add the writes of the record at `page_at`. `false`: they do not all
/// fit, and the caller rewinds.
fn add_write(exec: &mut ExecState, sets: &[relational::ColumnValue<'_>]) -> Result<bool, u8> {
    let page = &exec.rows[..exec.rows_len];
    let rec = scan_record(page, exec.page_at).ok_or(ERR_CORRUPT)?;
    if exec.write.sweeps() {
        return Ok(exec.txn.delete(rec.key));
    }
    let mut fits = exec.txn.unchanged_since(rec.key, exec.page_revision);
    let td = &exec.td;
    // The new value of a column the SET list names.
    let set_of = |id: u16| sets.iter().find(|s| s.column_id == id).map(|s| s.value);
    if exec.write == Write::Delete {
        fits = fits && exec.txn.delete(rec.key);
    } else {
        // New row = each column the old one has, with SET columns
        // overridden. A column the row predates stays absent.
        let mut cols = [relational::ColumnValue {
            column_id: 0,
            ty: LogicalType::Null,
            value: Value::Null,
        }; MAX_COLUMNS];
        let mut nc = 0usize;
        for c in td.columns() {
            let value = match set_of(c.column_id) {
                Some(v) => v,
                None => match relational::row_lookup(rec.value, c.column_id, c.ty) {
                    Some(relational::ColumnLookup::Present(v)) => v,
                    Some(relational::ColumnLookup::Absent) => continue,
                    None => return Err(ERR_CORRUPT),
                },
            };
            cols[nc] = relational::ColumnValue {
                column_id: c.column_id,
                ty: c.ty,
                value,
            };
            nc += 1;
        }
        let mut row = [0u8; MAX_ROW_BYTES];
        let rn =
            relational::encode_row(&mut row, &cols[..nc]).ok_or(sql_exec::ERR_TOO_MANY_ITEMS)?;
        fits = fits && exec.txn.put(rec.key, &row[..rn]);
    }
    for d in &exec.idx[..exec.idx_count as usize] {
        let col = d
            .key_columns()
            .first()
            .and_then(|&id| td.column(id))
            .ok_or(ERR_CORRUPT)?;
        // A row that predates the column is indexed at NULL, as the
        // backfill indexes it.
        let old = match relational::row_lookup(rec.value, col.column_id, col.ty) {
            Some(relational::ColumnLookup::Present(v)) => v,
            Some(relational::ColumnLookup::Absent) => Value::Null,
            None => return Err(ERR_CORRUPT),
        };
        let new = if exec.write == Write::Delete {
            None
        } else {
            match set_of(col.column_id) {
                Some(v) if v != old => Some(v),
                _ => continue, // the entry is already right
            }
        };
        let pk = rec
            .key
            .get(sql_exec::KEYSPACE_PREFIX_LEN..)
            .ok_or(ERR_CORRUPT)?;
        let mut key = [0u8; MAX_KV_KEY];
        let n = entry_key(d.index_id, col.ty, old, pk, &mut key)?;
        fits = fits && exec.txn.delete(&key[..n]);
        if let Some(v) = new {
            let n = entry_key(d.index_id, col.ty, v, pk, &mut key)?;
            fits = fits && exec.txn.put(&key[..n], &[]);
        }
    }
    Ok(fits)
}

/// The KV key of the entry for `value` at primary key `pk`:
/// `kv_key(KS_RELATIONAL_INDEX, index_user_key(id, ordered(value), pk))`.
fn entry_key(
    index_id: u32,
    ty: LogicalType,
    value: Value<'_>,
    pk: &[u8],
    out: &mut [u8; MAX_KV_KEY],
) -> Result<usize, u8> {
    let mut val = [0u8; relational::MAX_INDEX_VALUE_LEN];
    let vn = relational::encode_index_value(&mut val, &[ty], &[value])
        .ok_or(sql_exec::ERR_LITERAL_TOO_LONG)?;
    let mut body = [0u8; MAX_KV_KEY];
    let bn = relational::index_user_key(index_id, &val[..vn], pk, &mut body)
        .ok_or(sql_exec::ERR_LITERAL_TOO_LONG)?;
    kv_key(out, relational::KS_RELATIONAL_INDEX, &body[..bn]).ok_or(ERR_STORE)
}

fn after_write_txn(exec: &mut ExecState, result: u8, body: &[u8]) {
    match (result, body.first()) {
        (types::KV_RESULT_TXN, Some(1)) => {
            exec.affected += u64::from(exec.batch_rows);
            exec.done_at = exec.batch_at;
            if exec.write != Write::Update && exec.page_next != 0 {
                exec.pass_again = true;
            }
            send_write_batch(exec);
        }
        // Another writer reached one of the rows first. Nothing of this
        // transaction was written: read the page again. The rows an UPDATE
        // already wrote are passed over, or they would be counted twice;
        // the ones a DELETE wrote are gone.
        (types::KV_RESULT_TXN, _) => {
            if exec.page_retries >= MAX_PAGE_RETRIES {
                reply_simple(exec, ERR_BUSY, TAG_EMPTY, 0);
                return;
            }
            exec.page_retries += 1;
            if exec.write == Write::Update && exec.done_at != 0 {
                if let Some(rec) = scan_record(&exec.rows[..exec.rows_len], exec.done_at) {
                    let n = rec.key.len().min(exec.done_key.len());
                    exec.done_key[..n].copy_from_slice(&rec.key[..n]);
                    exec.done_len = n as u16;
                }
            }
            send_write_scan(exec);
        }
        // A row and its index entries in different ranges of a split
        // table. The coordinator takes only inserts.
        (types::KV_RESULT_CROSS_RANGE, _) => {
            reply_simple(exec, sql_exec::ERR_UNSUPPORTED, TAG_EMPTY, 0);
        }
        _ => reply_simple(exec, ERR_STORE, TAG_EMPTY, 0),
    }
}

fn after_drop_descr(exec: &mut ExecState, result: u8) {
    if result != KV_RESULT_OK && result != KV_RESULT_INTEGER {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    }
    let mut text = [0u8; sql_core::MAX_SQL_LEN];
    let n = statement_text(exec, &mut text);
    let Ok(Statement::DropTable { name, .. }) = parse(&text[..n]) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    let mut key = [0u8; MAX_KV_KEY];
    let Some(kn) = name_key(&mut key, name) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    let Some(bn) = stage_delete(exec, &[&key[..kn]]) else {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    };
    kv_send(exec, KV_OP_DELETE, bn, P_DROP_NAME);
}

fn after_drop_name(exec: &mut ExecState, result: u8) {
    if result != KV_RESULT_OK && result != KV_RESULT_INTEGER {
        reply_simple(exec, ERR_STORE, TAG_EMPTY, 0);
        return;
    }
    reply_simple(exec, OUTCOME_OK, TAG_DROP_TABLE, 0);
}

// ── Module ABI ────────────────────────────────────────────────────────

fluxor_rt::module_facts! { state: ExecState }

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
    if state_size < core::mem::size_of::<ExecState>() {
        return -1;
    }
    let sys_ptr = syscalls.cast::<SyscallTable>();
    let exec = unsafe { &mut *state.cast::<ExecState>() };
    exec.init(sys_ptr);

    // inputs:  pg_in[0], mysql_in[1], kv_in[2], txn_result_in[3]
    // outputs: pg_out[0], mysql_out[1], kv_out[2], txn_submit_out[4]
    exec.pg_in = in_chan;
    exec.pg_out = out_chan;
    unsafe {
        let sys = &*sys_ptr;
        exec.mysql_in = dev_channel_port(sys, 0, 1);
        exec.kv_in = dev_channel_port(sys, 0, 2);
        // Optional cross-range 2PC ports: valid only where the config
        // wires them (a two-range relational graph with a mode-2
        // txn_coordinator). A negative port means "not wired", and a
        // cross-range batch is then refused rather than coordinated.
        exec.txn_result_in = dev_channel_port(sys, 0, 3);
        exec.mysql_out = dev_channel_port(sys, 1, 1);
        exec.kv_out = dev_channel_port(sys, 1, 2);
        exec.txn_submit_out = dev_channel_port(sys, 1, 4);
    }
    // Without a KV path the module can parse but never execute, and a
    // client would hang on the first real statement. Refuse to start
    // rather than accept connections it cannot serve.
    if exec.kv_out < 0 || exec.kv_in < 0 {
        return -1;
    }
    // Mint the watchdog's wake timer. A platform that refuses one leaves
    // `timer_handle = -1`; the watchdog then degrades to firing only on
    // scheduler-/traffic-driven steps rather than being unreachable-safe,
    // so a missing timer is a soft loss, not a startup failure.
    unsafe {
        let sys = &*sys_ptr;
        exec.timer_handle =
            (sys.provider_open)(TIMER_CONTRACT, TIMER_CREATE, core::ptr::null_mut(), 0);
    }
    0
}

#[no_mangle]
#[link_section = ".text.module_step"]
pub extern "C" fn module_step(state: *mut u8) -> StepReturn {
    if state.is_null() {
        return StepReturn::error(-1);
    }
    let exec = unsafe { &mut *state.cast::<ExecState>() };
    unsafe {
        let sys_ptr = exec.syscalls;
        if sys_ptr.is_null() {
            return StepReturn::Continue;
        }
        let sys = &*sys_ptr;

        // Kernel-ring telemetry: the declared instruments, every 5 s, only
        // while a consumer is subscribed (zero-cost otherwise). Scalars by
        // manifest position; the latency histogram emits one hist16 record
        // per operation kind that has samples, kind = the declared-dimension
        // index.
        if dev_telemetry_enabled(sys) {
            let now_ms = dev_millis(sys);
            if now_ms.wrapping_sub(exec.last_ring_tlm_ms) >= 5000 {
                exec.last_ring_tlm_ms = now_ms;
                let me = dev_self_index(sys);
                if me >= 0 {
                    let midx = me as u16;
                    let t = dev_micros(sys);
                    let c = abi::contracts::telemetry::METRIC_COUNTER;
                    dev_telemetry_metric(sys, -1, midx, t, c, 0, exec.m_statements);
                    dev_telemetry_metric(sys, -1, midx, t, c, 1, exec.m_rows_returned);
                    dev_telemetry_metric(sys, -1, midx, t, c, 2, exec.m_rows_written);
                    dev_telemetry_metric(sys, -1, midx, t, c, 3, exec.m_errors);
                    dev_telemetry_metric(sys, -1, midx, t, c, 4, exec.m_queue_rejects);
                    dev_telemetry_metric(sys, -1, midx, t, c, 5, exec.m_stale_name_retries);
                    dev_telemetry_metric(sys, -1, midx, t, c, 6, exec.m_stmt_timeouts);
                    let mut k = 0usize;
                    while k < 5 {
                        let row = &exec.lat_hist[k];
                        let mut any = false;
                        let mut b = 0usize;
                        while b < 16 {
                            if row[b] != 0 {
                                any = true;
                                break;
                            }
                            b += 1;
                        }
                        if any {
                            dev_telemetry_histogram16(
                                sys,
                                -1,
                                midx,
                                t,
                                LAT_HIST_RING_ID,
                                k as u16,
                                row,
                            );
                        }
                        k += 1;
                    }
                }
            }
        }

        // Responses still waiting for their channel go before anything
        // that could produce another; the queue resumes once the held
        // response is out.
        flush_rej(exec);
        if flush_held(exec) {
            start_queued(exec);
        }

        // KV replies first: they advance the statement in flight, and
        // draining them before accepting new work keeps the queue from
        // filling behind a job that was ready to finish.
        if let Some((mt, len)) =
            read_envelope(&mut exec.kv_inbox, sys, exec.kv_in, &mut exec.scratch)
        {
            if mt == MSG_KV_RESPONSE {
                let mut tmp = [0u8; KV_IN_BUF];
                tmp[..len].copy_from_slice(&exec.scratch[..len]);
                on_kv_response(exec, &tmp[..len]);
            } else if mt == MSG_KV_PENDING && len == wire::KV_PENDING_LEN {
                on_kv_pending(exec, dev_millis(sys));
            }
        }
        // Cross-range 2PC outcome from txn_coordinator (only wired in a
        // two-range relational graph; -1 elsewhere and skipped).
        if exec.txn_result_in >= 0 {
            if let Some((mt, len)) = read_envelope(
                &mut exec.txn_result_inbox,
                sys,
                exec.txn_result_in,
                &mut exec.scratch[..ENVELOPE_HDR + SCRATCH_BUF],
            ) {
                if mt == MSG_TXN_SUBMIT_RESULT {
                    let mut tmp = [0u8; SCRATCH_BUF];
                    tmp[..len].copy_from_slice(&exec.scratch[..len]);
                    on_txn_result(exec, &tmp[..len]);
                }
            }
        }
        // A held refusal keeps new statements on their channel: one that
        // had to be refused too would have nowhere to be answered from.
        let pg_req = if exec.rej_held == 0 {
            read_envelope(
                &mut exec.pg_inbox,
                sys,
                exec.pg_in,
                &mut exec.scratch[..ENVELOPE_HDR + SCRATCH_BUF],
            )
        } else {
            None
        };
        if let Some((mt, len)) = pg_req {
            if mt == MSG_SQL_REQUEST {
                let mut tmp = [0u8; SCRATCH_BUF];
                tmp[..len].copy_from_slice(&exec.scratch[..len]);
                on_sql_request(exec, false, &tmp[..len]);
            }
        }
        let mysql_req = if exec.rej_held == 0 {
            read_envelope(
                &mut exec.mysql_inbox,
                sys,
                exec.mysql_in,
                &mut exec.scratch[..ENVELOPE_HDR + SCRATCH_BUF],
            )
        } else {
            None
        };
        if let Some((mt, len)) = mysql_req {
            if mt == MSG_SQL_REQUEST {
                let mut tmp = [0u8; SCRATCH_BUF];
                tmp[..len].copy_from_slice(&exec.scratch[..len]);
                on_sql_request(exec, true, &tmp[..len]);
            }
        }

        // Watchdog: a statement in flight whose KV reply never arrived is
        // aborted so the executor does not wedge behind it. `now == 0`
        // means the platform has no monotonic clock — then the watchdog
        // simply never fires, which is safer than aborting on a fabricated
        // duration. `busy()` guarantees `inflight_since_ms` was armed by
        // the `kv_send` that entered the current phase.
        if exec.busy() {
            let now = dev_millis(sys);
            if now != 0 && now.saturating_sub(exec.inflight_since_ms) > WEDGE_TIMEOUT_MS {
                exec.m_stmt_timeouts = exec.m_stmt_timeouts.wrapping_add(1);
                exec.unproven = false;
                // The coordinator has the transaction, and may commit it yet.
                let code = if exec.phase == P_TXN_COORD {
                    sql_exec::ERR_OUTCOME_UNKNOWN
                } else {
                    ERR_TIMEOUT
                };
                reply_simple(exec, code, TAG_EMPTY, 0);
            }
        }

        exec.step_ctr = exec.step_ctr.wrapping_add(1);
        if exec.step_ctr.is_multiple_of(5000) {
            telemetry::emit_counters(
                sys,
                &[
                    exec.m_statements,
                    exec.m_rows_returned,
                    exec.m_rows_written,
                    exec.m_errors,
                    exec.m_queue_rejects,
                ],
            );
        }
    }
    StepReturn::Continue
}
