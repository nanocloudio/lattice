//! SQL execution wire and key composition.
//!
//! Dual-target facade shared by `relational_executor` and both
//! connectors. Three concerns, all of them boundary definitions rather
//! than logic:
//!
//! 1. **KV user-key composition** — how a relational key reaches a
//!    keyspace-unaware KV path.
//! 2. **The SQL request/response envelope** — what a connector sends
//!    the executor and what comes back.
//! 3. **Typed result values** — why rows come back TYPED rather than as
//!    text.
//!
//! ## Why keys carry their keyspace inline
//!
//! `internal_key` owns a `(tenant, database, keyspace)` identity triple,
//! but the KV request envelope has no field for it: the KV path was
//! built for Redis/etcd/Memcached, which have one flat keyspace each,
//! and the worker encodes every user key at `(0, 0, 0)`.
//!
//! Rather than widen that envelope — which would touch every anchor,
//! the router, the worker and the batch format for the benefit of one
//! caller — a relational key carries its keyspace as a four-byte
//! big-endian PREFIX of the user key. The properties that matters for
//! are preserved exactly: relational keys cannot collide with a Redis
//! key (no Redis client can send a key beginning with those bytes by
//! accident, and `0x8000_00xx` sorts above ordinary ASCII keys), keys of
//! one keyspace sort together, and a keyspace prefix is a valid scan
//! bound. What is NOT preserved is tenancy — this composition pins
//! tenant and database to 0 — and that is recorded here rather than
//! implied: multi-tenant relational storage needs the envelope widened,
//! and until then a second tenant would share one namespace.
//!
//! ## Why result rows are typed, not text
//!
//! Each connector owns its own result encoding, and the two
//! genuinely differ: PostgreSQL renders a boolean as `t`/`f`, MySQL as
//! `1`/`0`. If the executor produced text, one of those renderings would
//! have to win and the other connector would be re-parsing text to fix
//! it. So the executor returns values in the shared plain encoding with
//! their logical type, and each connector formats. Formatting is the
//! connector's job; deciding WHAT the value is, is not.

// `sql_core` is mounted HERE rather than alongside this file, and
// re-exports `relational` through it, so a consumer that needs both gets
// ONE copy of each. A `#[path]` mount is a fresh module tree every time:
// mounting `relational.rs` from two siblings produces two distinct
// `ColumnDescriptor` types that will not unify, and the error surfaces
// far from the cause. One mount point, one type.
#[path = "sql_core.rs"]
pub mod sql_core;

pub use sql_core::relational;

use relational::{ColumnDescriptor, LogicalType, TYPE_WIRE_LEN};

// ── KV user-key composition ───────────────────────────────────────────

/// Width of the keyspace prefix on a relational KV user key.
pub const KEYSPACE_PREFIX_LEN: usize = 4;

/// Compose a relational KV user key: `[keyspace:u32 BE][body…]`.
///
/// Big-endian so the prefix is order-preserving, and fixed-width so it
/// is prefix-unambiguous — both are what let `[keyspace]` and
/// `[keyspace][table_id]` be used directly as range-scan bounds.
pub fn kv_key(out: &mut [u8], keyspace: u32, body: &[u8]) -> Option<usize> {
    let need = KEYSPACE_PREFIX_LEN + body.len();
    if out.len() < need {
        return None;
    }
    out[0..KEYSPACE_PREFIX_LEN].copy_from_slice(&keyspace.to_be_bytes());
    out[KEYSPACE_PREFIX_LEN..need].copy_from_slice(body);
    Some(need)
}

/// The exclusive upper bound for a scan of every key under `prefix`.
///
/// Increments the last byte that is not `0xFF`, dropping the trailing
/// `0xFF` run. That is the immediate successor of the prefix in
/// lexicographic order, so `[prefix, successor)` is exactly the set of
/// keys the prefix covers.
///
/// Returns `None` when the prefix is all `0xFF` — which has no
/// successor, and therefore means "unbounded above". A caller must pass
/// an empty `end` in that case rather than substituting a bound, because
/// any concrete bound would be wrong in one direction or the other.
pub fn prefix_successor(prefix: &[u8], out: &mut [u8]) -> Option<usize> {
    if prefix.len() > out.len() {
        return None;
    }
    let mut n = prefix.len();
    while n > 0 {
        if prefix[n - 1] != 0xFF {
            out[..n].copy_from_slice(&prefix[..n]);
            out[n - 1] += 1;
            return Some(n);
        }
        n -= 1;
    }
    None
}

// ── Request / response envelope ───────────────────────────────────────

/// Fixed head of a `MSG_SQL_REQUEST` payload:
/// `[corr_id:u64][dialect:u8][tenant_id:u32][conn_id:u8][session:u32]
///  [kind:u8][sql_len:u16]`.
pub const SQL_REQUEST_HEAD: usize = 8 + 1 + 4 + 1 + 4 + 1 + 2;

/// `kind` byte of a request: a statement to run, or notice that the
/// session is over.
///
/// `conn_id` is a connection SLOT, and the next client to connect gets
/// the slot the last one left. Whatever the executor holds for a client
/// between statements — an open transaction, its autocommit setting —
/// therefore belongs to `(dialect, conn_id, session)`, where `session`
/// is the connector's count of connections accepted, and a connector
/// sends `SESSION_END` when one goes away so that nothing is held for a
/// client that cannot come back for it. An end carries no text and gets
/// no answer.
pub const KIND_STATEMENT: u8 = 0;
pub const KIND_SESSION_END: u8 = 1;

/// Fixed head of a `MSG_SQL_RESPONSE` payload:
/// `[corr_id:u64][conn_id:u8][outcome:u8][tag:u8][affected:u64]
///  [col_count:u16][session_state:u8]`.
pub const SQL_RESPONSE_HEAD: usize = 8 + 1 + 1 + 1 + 8 + 2 + 1;
const SESSION_STATE_AT: usize = SQL_RESPONSE_HEAD - 1;

/// `session_state` bits: what the statement left the session in. Both
/// protocols report it with every answer and clients act on it, and only
/// the executor knows it — a failed COMMIT closes a transaction, and with
/// autocommit off an INSERT opens one.
pub const SESSION_IN_TRANSACTION: u8 = 1;
pub const SESSION_MANUAL_COMMIT: u8 = 2;

/// `dialect` byte values: the connector whose protocol carried the text.
pub const DIALECT_POSTGRES: u8 = 0;
pub const DIALECT_MYSQL: u8 = 1;

/// What kind of statement completed. The connector maps this to its own
/// protocol's completion notice — `CommandComplete("INSERT 0 3")` for
/// PostgreSQL, an OK packet with an affected-rows count for MySQL. The
/// executor does not build either string, because those strings are
/// exactly the result encoding the connector owns.
pub const TAG_EMPTY: u8 = 0;
pub const TAG_CREATE_TABLE: u8 = 1;
pub const TAG_DROP_TABLE: u8 = 2;
pub const TAG_INSERT: u8 = 3;
pub const TAG_SELECT: u8 = 4;
pub const TAG_BEGIN: u8 = 5;
pub const TAG_COMMIT: u8 = 6;
pub const TAG_ROLLBACK: u8 = 7;
pub const TAG_SET: u8 = 8;
pub const TAG_SHOW: u8 = 9;
pub const TAG_CREATE_INDEX: u8 = 10;
pub const TAG_DROP_INDEX: u8 = 11;
pub const TAG_DELETE: u8 = 12;
pub const TAG_UPDATE: u8 = 13;
pub const TAG_ALTER: u8 = 14;

/// `outcome` byte: 0 is success, anything else is an error code the
/// connector maps to a SQLSTATE / MySQL error number.
///
/// Codes 1..=31 mirror `sql_core::SqlError` — conditions the front end
/// detects without touching the store. Codes from 32 up are EXECUTION
/// conditions, which the front end cannot know: whether a table exists
/// is a fact about the catalog, not about the statement.
///
/// The split matters to a connector, because the two halves map to
/// different SQLSTATE classes: a front-end code is a syntax or type
/// error (class 42), an execution code is an integrity or resource
/// condition (classes 23, 53, 57). Collapsing them into one opaque
/// "error" would force every client to read the message text to find out
/// what happened.
pub const OUTCOME_OK: u8 = 0;

/// Front-end codes, one per `sql_core::SqlError` variant.
pub const ERR_TOO_LONG: u8 = 1;
pub const ERR_UNEXPECTED_END: u8 = 2;
pub const ERR_SYNTAX: u8 = 3;
pub const ERR_NAME_TOO_LONG: u8 = 4;
pub const ERR_LITERAL_TOO_LONG: u8 = 5;
pub const ERR_TOO_MANY_ITEMS: u8 = 6;
pub const ERR_UNTERMINATED_LITERAL: u8 = 7;
pub const ERR_UNKNOWN_TYPE: u8 = 8;
pub const ERR_UNKNOWN_COLUMN: u8 = 9;
pub const ERR_TYPE_MISMATCH: u8 = 10;
pub const ERR_ARITY_MISMATCH: u8 = 11;
pub const ERR_NOT_NULL: u8 = 12;
pub const ERR_MISSING_PRIMARY_KEY: u8 = 13;
pub const ERR_DUPLICATE_COLUMN: u8 = 14;
pub const ERR_UNSUPPORTED: u8 = 15;

/// Execution codes.
pub const ERR_NO_SUCH_TABLE: u8 = 32;
pub const ERR_TABLE_EXISTS: u8 = 33;
/// The KV path refused or faulted. Distinct from every other code
/// because it is the one that is not the client's fault, and a client
/// should retry it rather than rewrite its statement.
pub const ERR_STORE: u8 = 34;
/// The result set did not fit the response buffer. Reported rather than
/// truncated: a short result set is indistinguishable from a complete
/// one to the client.
pub const ERR_RESULT_TOO_LARGE: u8 = 35;
/// Too many statements in flight. A load condition, not a defect —
/// named so a client can back off rather than assume its SQL is wrong.
pub const ERR_BUSY: u8 = 36;
/// A row already exists at the primary key an INSERT computed.
pub const ERR_DUPLICATE_KEY: u8 = 37;
/// A stored descriptor or row failed to decode. A corruption signal, and
/// never confused with "absent": absent is a legitimate state, a row
/// that exists but cannot be read is not.
pub const ERR_CORRUPT: u8 = 38;
/// A statement's KV round-trip never completed within the executor's
/// watchdog deadline. The single serializing executor aborts the stuck
/// statement and reclaims its slot rather than wedging every session
/// behind one lost or never-arriving KV reply — the liveness backstop.
/// A client should retry, exactly as for `ERR_BUSY`.
pub const ERR_TIMEOUT: u8 = 39;
/// The transaction met another one that has not decided yet. Nothing was
/// written; running it again is the cure, and the codes both protocols
/// answer it with make a driver do so.
pub const ERR_SERIALIZATION: u8 = 40;
/// The store took the write and cannot say whether it was applied, so
/// running it again may apply it twice.
pub const ERR_OUTCOME_UNKNOWN: u8 = 41;

/// A decoded `MSG_SQL_REQUEST`.
pub struct SqlRequest<'a> {
    pub corr_id: u64,
    pub dialect: u8,
    pub tenant_id: u32,
    pub conn_id: u8,
    pub session: u32,
    pub kind: u8,
    pub sql: &'a [u8],
}

/// Encode a `MSG_SQL_REQUEST` payload carrying a statement.
pub fn encode_sql_request(
    out: &mut [u8],
    corr_id: u64,
    dialect: u8,
    tenant_id: u32,
    conn_id: u8,
    session: u32,
    sql: &[u8],
) -> Option<usize> {
    let need = SQL_REQUEST_HEAD + sql.len();
    if out.len() < need || sql.len() > u16::MAX as usize {
        return None;
    }
    out[0..8].copy_from_slice(&corr_id.to_le_bytes());
    out[8] = dialect;
    out[9..13].copy_from_slice(&tenant_id.to_le_bytes());
    out[13] = conn_id;
    out[14..18].copy_from_slice(&session.to_le_bytes());
    out[18] = KIND_STATEMENT;
    out[19..21].copy_from_slice(&(sql.len() as u16).to_le_bytes());
    out[SQL_REQUEST_HEAD..need].copy_from_slice(sql);
    Some(need)
}

/// Encode a `MSG_SQL_REQUEST` payload ending `session`.
pub fn encode_session_end(out: &mut [u8], dialect: u8, conn_id: u8, session: u32) -> Option<usize> {
    let n = encode_sql_request(out, 0, dialect, 0, conn_id, session, &[])?;
    out[18] = KIND_SESSION_END;
    Some(n)
}

/// Decode a `MSG_SQL_REQUEST` payload. Fails closed on a truncated
/// body — a partially-read statement would execute something the client
/// did not send.
pub fn decode_sql_request(payload: &[u8]) -> Option<SqlRequest<'_>> {
    if payload.len() < SQL_REQUEST_HEAD {
        return None;
    }
    let sql_len = u16::from_le_bytes([payload[19], payload[20]]) as usize;
    if payload.len() < SQL_REQUEST_HEAD + sql_len {
        return None;
    }
    Some(SqlRequest {
        corr_id: u64::from_le_bytes(payload[0..8].try_into().ok()?),
        dialect: payload[8],
        tenant_id: u32::from_le_bytes(payload[9..13].try_into().ok()?),
        conn_id: payload[13],
        session: u32::from_le_bytes(payload[14..18].try_into().ok()?),
        kind: payload[18],
        sql: &payload[SQL_REQUEST_HEAD..SQL_REQUEST_HEAD + sql_len],
    })
}

/// Builds a `MSG_SQL_RESPONSE` payload incrementally.
///
/// Incremental because a result set arrives from the store one scan page
/// at a time, and the executor cannot know the row count until the last
/// page. The row count is therefore backfilled at [`finish`](Self::finish)
/// rather than declared up front — the alternative would be buffering
/// every row twice or emitting a count that could still change.
pub struct ResponseBuilder<'b> {
    buf: &'b mut [u8],
    len: usize,
    row_count: u16,
    row_count_at: usize,
    /// Set once a write did not fit. Sticky, so a caller that ignores one
    /// failed append cannot end up with a response that silently omits a
    /// row: `finish` refuses outright.
    overflow: bool,
}

impl<'b> ResponseBuilder<'b> {
    /// Start a response. `columns` is empty for a non-row statement.
    pub fn new(
        buf: &'b mut [u8],
        corr_id: u64,
        conn_id: u8,
        outcome: u8,
        tag: u8,
        affected: u64,
        columns: &[&ColumnDescriptor],
    ) -> Option<Self> {
        if buf.len() < SQL_RESPONSE_HEAD || columns.len() > u16::MAX as usize {
            return None;
        }
        buf[0..8].copy_from_slice(&corr_id.to_le_bytes());
        buf[8] = conn_id;
        buf[9] = outcome;
        buf[10] = tag;
        buf[11..19].copy_from_slice(&affected.to_le_bytes());
        buf[19..21].copy_from_slice(&(columns.len() as u16).to_le_bytes());
        buf[SESSION_STATE_AT] = 0;
        let mut len = SQL_RESPONSE_HEAD;
        for c in columns {
            // [type:TYPE_WIRE_LEN][name_len:u8][name…]
            let name = c.name.as_bytes();
            if len + TYPE_WIRE_LEN + 1 + name.len() > buf.len() || name.len() > u8::MAX as usize {
                return None;
            }
            len += c.ty.encode(buf.get_mut(len..)?)?;
            buf[len] = name.len() as u8;
            len += 1;
            buf[len..len + name.len()].copy_from_slice(name);
            len += name.len();
        }
        if len + 2 > buf.len() {
            return None;
        }
        let row_count_at = len;
        buf[len..len + 2].copy_from_slice(&0u16.to_le_bytes());
        len += 2;
        Some(Self {
            buf,
            len,
            row_count: 0,
            row_count_at,
            overflow: false,
        })
    }

    /// Append one already-plain-encoded value cell. `None` marks SQL
    /// NULL, which is distinct from a zero-length value — an empty
    /// string and a NULL are different answers.
    pub fn push_cell(&mut self, cell: Option<&[u8]>) -> bool {
        let payload = cell.unwrap_or(&[]);
        if self.len + 4 + payload.len() > self.buf.len() || payload.len() > u32::MAX as usize {
            self.overflow = true;
            return false;
        }
        let marker: u32 = match cell {
            None => NULL_CELL,
            Some(_) => payload.len() as u32,
        };
        self.buf[self.len..self.len + 4].copy_from_slice(&marker.to_le_bytes());
        self.len += 4;
        if cell.is_some() {
            self.buf[self.len..self.len + payload.len()].copy_from_slice(payload);
            self.len += payload.len();
        }
        true
    }

    /// Mark the end of a row. Call after the row's cells.
    pub fn end_row(&mut self) -> bool {
        if self.row_count == u16::MAX {
            self.overflow = true;
            return false;
        }
        self.row_count += 1;
        true
    }

    /// True once any append has failed. A caller checks this to stop
    /// scanning and report a bounded-result error rather than shipping a
    /// truncated result set.
    pub fn overflowed(&self) -> bool {
        self.overflow
    }

    pub fn rows(&self) -> u16 {
        self.row_count
    }

    /// Append an already-encoded row section and finish.
    ///
    /// This exists because a result set is assembled across MANY
    /// cooperative steps: each scan page arrives in its own
    /// `module_step`, and a `ResponseBuilder` borrows its output buffer
    /// mutably so it cannot be held in module state between them. The
    /// executor therefore stages cells in a plain byte buffer as pages
    /// arrive and hands the whole section over once, here.
    ///
    /// `rows` must be exactly `count` rows of `col_count` cells in the
    /// `push_cell` encoding. It is the caller's invariant because only
    /// the caller knows the column count it staged against; a mismatch
    /// would decode as a different result set rather than fail, so the
    /// executor stages and counts in one place.
    pub fn finish_with_rows(mut self, count: u16, rows: &[u8]) -> Option<usize> {
        if self.overflow || self.row_count != 0 {
            // A mix of staged and pushed rows would double-count.
            return None;
        }
        if self.len + rows.len() > self.buf.len() {
            return None;
        }
        self.buf[self.len..self.len + rows.len()].copy_from_slice(rows);
        self.len += rows.len();
        self.row_count = count;
        self.finish()
    }

    /// Backfill the row count and return the payload length. Refuses if
    /// anything overflowed: a truncated result set is indistinguishable
    /// from a complete one to the client, so it must not be sent.
    pub fn finish(self) -> Option<usize> {
        if self.overflow {
            return None;
        }
        self.buf[self.row_count_at..self.row_count_at + 2]
            .copy_from_slice(&self.row_count.to_le_bytes());
        Some(self.len)
    }
}

/// Cell length marker meaning SQL NULL. Distinct from `0`, which is a
/// present value of zero length.
pub const NULL_CELL: u32 = 0xFFFF_FFFF;

/// A decoded response header.
pub struct ResponseHeader {
    pub corr_id: u64,
    pub conn_id: u8,
    pub outcome: u8,
    pub tag: u8,
    pub affected: u64,
    pub col_count: u16,
    pub session_state: u8,
}

/// Stamp a finished response with the state its session is left in.
pub fn set_session_state(payload: &mut [u8], state: u8) {
    if let Some(b) = payload.get_mut(SESSION_STATE_AT) {
        *b = state;
    }
}

pub fn decode_response_header(payload: &[u8]) -> Option<ResponseHeader> {
    if payload.len() < SQL_RESPONSE_HEAD {
        return None;
    }
    Some(ResponseHeader {
        corr_id: u64::from_le_bytes(payload[0..8].try_into().ok()?),
        conn_id: payload[8],
        outcome: payload[9],
        tag: payload[10],
        affected: u64::from_le_bytes(payload[11..19].try_into().ok()?),
        col_count: u16::from_le_bytes([payload[19], payload[20]]),
        session_state: payload[SESSION_STATE_AT],
    })
}

/// One column of a decoded response.
#[derive(Clone, Copy)]
pub struct ResponseColumn<'a> {
    pub ty: LogicalType,
    pub name: &'a [u8],
}

/// Walk a response's column descriptors, calling `f` per column, and
/// return the offset where the row section begins.
pub fn walk_response_columns<'a>(
    payload: &'a [u8],
    col_count: u16,
    mut f: impl FnMut(ResponseColumn<'a>),
) -> Option<usize> {
    let mut at = SQL_RESPONSE_HEAD;
    for _ in 0..col_count {
        let ty = LogicalType::decode(payload.get(at..at + TYPE_WIRE_LEN)?)?;
        at += TYPE_WIRE_LEN;
        let nlen = *payload.get(at)? as usize;
        at += 1;
        let name = payload.get(at..at + nlen)?;
        at += nlen;
        f(ResponseColumn { ty, name });
    }
    Some(at)
}

/// Walk a response's rows starting at `at` (the offset
/// [`walk_response_columns`] returned), calling `f` once per cell with
/// `(row_index, col_index, cell)` where `cell` is `None` for NULL.
pub fn walk_response_rows<'a>(
    payload: &'a [u8],
    at: usize,
    col_count: u16,
    mut f: impl FnMut(u16, u16, Option<&'a [u8]>),
) -> Option<u16> {
    let row_count = u16::from_le_bytes([*payload.get(at)?, *payload.get(at + 1)?]);
    let mut p = at + 2;
    for r in 0..row_count {
        for c in 0..col_count {
            let marker = u32::from_le_bytes(payload.get(p..p + 4)?.try_into().ok()?);
            p += 4;
            if marker == NULL_CELL {
                f(r, c, None);
                continue;
            }
            let n = marker as usize;
            let cell = payload.get(p..p + n)?;
            p += n;
            f(r, c, Some(cell));
        }
    }
    Some(row_count)
}

// ── Aggregates ────────────────────────────────────────────────────────

/// A number being folded, kept in the family its column has. An integer
/// carried through `f64` loses its low digits past 2^53.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Num {
    Int(i128),
    Real(f64),
}

impl Num {
    pub fn to_f64(self) -> f64 {
        match self {
            // By halves: a module is linked without the library routine a
            // whole-width conversion calls.
            Self::Int(v) => {
                const HIGH: f64 = 18_446_744_073_709_551_616.0; // 2^64
                let m = v.unsigned_abs();
                let f = (m >> 64) as u64 as f64 * HIGH + m as u64 as f64;
                if v < 0 {
                    -f
                } else {
                    f
                }
            }
            Self::Real(v) => v,
        }
    }

    fn less(self, other: Self) -> bool {
        match (self, other) {
            (Self::Int(a), Self::Int(b)) => a < b,
            (a, b) => a.to_f64() < b.to_f64(),
        }
    }
}

/// One aggregate of one group. `sum`, `min` and `max` mean something only
/// once `count` is non-zero.
#[derive(Clone, Copy, Debug)]
pub struct Acc {
    pub count: u64,
    pub sum: Num,
    pub min: Num,
    pub max: Num,
}

impl Acc {
    pub const EMPTY: Self = Self {
        count: 0,
        sum: Num::Int(0),
        min: Num::Int(0),
        max: Num::Int(0),
    };

    /// Fold one non-NULL value in. An `i128` holds the sum of more `i64`s
    /// than a table can have rows.
    pub fn fold(&mut self, v: Num) {
        if self.count == 0 {
            (self.sum, self.min, self.max) = (v, v, v);
        } else {
            self.sum = match (self.sum, v) {
                (Num::Int(a), Num::Int(b)) => Num::Int(a.saturating_add(b)),
                (a, b) => Num::Real(a.to_f64() + b.to_f64()),
            };
            if v.less(self.min) {
                self.min = v;
            }
            if self.max.less(v) {
                self.max = v;
            }
        }
        self.count += 1;
    }
}
