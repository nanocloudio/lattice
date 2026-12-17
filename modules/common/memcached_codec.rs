//! Pure-logic Memcached (ASCII) codec — extracted from
//! `modules/app/memcached_stream_anchor/` so the same source compiles
//! into both the no_std PIC anchor and the host-side integration
//! tests at `tests/integration_memcache.rs`.
//!
//! What's here:
//!
//! - Line tokeniser (`parse_line`, `next_token`, `token_bytes`).
//! - Storage commands: their line (`parse_storage`), expiry and the
//!   store request they become (`storage_body`).
//! - Small ASCII helpers (`eq_ascii_ci`, `parse_u32_dec`,
//!   `parse_i64_dec`).
//! - `MemOp` enum identifying the originating memcached command —
//!   used by the anchor's per-corr_id inflight table so the reply
//!   formatter knows whether to emit `STORED` vs `DELETED` vs the
//!   numeric incr result.
//! - `encode_reply(send_buf, send_len, mem_op, key, result, revision, body)`
//!   translates a `KV_RESULT_*` code from `kv_state_worker` into the
//!   memcached wire byte sequence the client expects.
//! - Integer formatter (`itoa_u64`).
//!
//! What stays in the anchor: TCP NET_CMD I/O, slot table, AnchorState,
//! the reply order, and the per-command functions that send the
//! KV requests. Those tie into channel I/O
//! and slot lifecycle; they can't be host-testable in isolation.

#[path = "types.rs"]
pub mod types;

use types::{
    KV_RESULT_CAS_FAILED, KV_RESULT_INTEGER, KV_RESULT_NOT_FOUND, KV_RESULT_OK,
    KV_RESULT_WRONG_TYPE,
};

// ── Tokeniser ─────────────────────────────────────────────────────────

/// Tokens a line is cut into: every command but `get`/`gets` (whose keys
/// are walked with [`next_token`]) has fewer.
pub const MAX_TOKENS: usize = 8;
/// The longest key, memcached's own bound.
pub const MEMCACHED_KEY_MAX: usize = 250;

#[derive(Clone, Copy)]
pub struct Token {
    pub offset: u16,
    pub len: u16,
}

pub struct Line {
    /// The line's first [`MAX_TOKENS`] tokens.
    pub tokens: [Token; MAX_TOKENS],
    pub count: u8,
    /// Index just past the trailing `\r\n` of the parsed line.
    pub line_end: usize,
}

pub fn find_crlf(buf: &[u8]) -> Option<usize> {
    let mut i = 0;
    while i + 1 < buf.len() {
        if buf[i] == b'\r' && buf[i + 1] == b'\n' {
            return Some(i);
        }
        i += 1;
    }
    None
}

/// The token at or after `at` in `line` (its CRLF excluded): where it
/// starts and ends.
pub fn next_token(line: &[u8], at: usize) -> Option<(usize, usize)> {
    let blank = |b: &u8| *b == b' ' || *b == b'\t';
    let rest = line.get(at..)?;
    let start = at + rest.iter().position(|b| !blank(b))?;
    let end = line[start..]
        .iter()
        .position(blank)
        .map_or(line.len(), |n| start + n);
    Some((start, end))
}

/// Cut the first CRLF-terminated line in `buf` into tokens. `None` until
/// the whole line is present.
pub fn parse_line(buf: &[u8]) -> Option<Line> {
    let crlf_at = find_crlf(buf)?;
    let mut line = Line {
        tokens: [Token { offset: 0, len: 0 }; MAX_TOKENS],
        count: 0,
        line_end: crlf_at + 2,
    };
    let mut at = 0usize;
    for t in line.tokens.iter_mut() {
        let Some((start, end)) = next_token(&buf[..crlf_at], at) else {
            break;
        };
        *t = Token {
            offset: start as u16,
            len: (end - start) as u16,
        };
        line.count += 1;
        at = end;
    }
    Some(line)
}

pub fn token_bytes(buf: &[u8], t: Token) -> &[u8] {
    &buf[t.offset as usize..t.offset as usize + t.len as usize]
}

pub fn eq_ascii_ci(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    for i in 0..a.len() {
        if (a[i] | 0x20) != (b[i] | 0x20) {
            return false;
        }
    }
    true
}

pub fn parse_u32_dec(bytes: &[u8]) -> Option<u32> {
    parse_u64_dec(bytes).and_then(|n| u32::try_from(n).ok())
}

pub fn parse_u64_dec(bytes: &[u8]) -> Option<u64> {
    if bytes.is_empty() {
        return None;
    }
    let mut acc: u64 = 0;
    for &b in bytes {
        if !b.is_ascii_digit() {
            return None;
        }
        acc = acc.checked_mul(10)?.checked_add(u64::from(b - b'0'))?;
    }
    Some(acc)
}

pub fn parse_i64_dec(bytes: &[u8]) -> Option<i64> {
    if bytes.is_empty() {
        return None;
    }
    let (neg, rest) = if bytes[0] == b'-' {
        (true, &bytes[1..])
    } else {
        (false, bytes)
    };
    if rest.is_empty() {
        return None;
    }
    let mut acc: i64 = 0;
    for &b in rest {
        if !b.is_ascii_digit() {
            return None;
        }
        acc = acc.checked_mul(10)?.checked_add((b - b'0') as i64)?;
    }
    Some(if neg { -acc } else { acc })
}

// ── Storage commands ──────────────────────────────────────────────────

/// What a storage command's line asks.
#[derive(Clone, Copy)]
pub struct Storage {
    pub op: MemOp,
    pub key: Token,
    pub exptime: i64,
    /// The data block's length, its CRLF excluded.
    pub bytes: usize,
    pub noreply: bool,
}

/// A storage command's line, read.
pub enum StorageLine {
    Take(Storage),
    /// Malformed, or a command not served, with a data block of `bytes` to
    /// pass over.
    Refuse {
        bytes: usize,
        noreply: bool,
        cas: bool,
    },
    /// The data block's length is not known: what follows the line cannot
    /// be told from commands.
    Lost,
}

/// The storage command `cmd` names.
pub fn storage_op(cmd: &[u8]) -> Option<MemOp> {
    if eq_ascii_ci(cmd, b"set") {
        Some(MemOp::Set)
    } else if eq_ascii_ci(cmd, b"add") {
        Some(MemOp::Add)
    } else if eq_ascii_ci(cmd, b"replace") {
        Some(MemOp::Replace)
    } else if eq_ascii_ci(cmd, b"append") {
        Some(MemOp::Append)
    } else if eq_ascii_ci(cmd, b"prepend") {
        Some(MemOp::Prepend)
    } else if eq_ascii_ci(cmd, b"cas") {
        Some(MemOp::Cas)
    } else {
        None
    }
}

/// The line's last token is `noreply`.
pub fn is_noreply(buf: &[u8], line: &Line) -> bool {
    let n = (line.count as usize).min(MAX_TOKENS);
    n > 1 && token_bytes(buf, line.tokens[n - 1]) == b"noreply"
}

/// Read `<op> <key> <flags> <exptime> <bytes> [<cas>] [noreply]`. The flags
/// are checked and not kept: the store has no place for them.
pub fn parse_storage(buf: &[u8], line: &Line, op: MemOp) -> StorageLine {
    if line.count < 5 {
        return StorageLine::Lost;
    }
    let tok = |i: usize| token_bytes(buf, line.tokens[i]);
    let Some(bytes) = parse_u32_dec(tok(4)) else {
        return StorageLine::Lost;
    };
    let bytes = bytes as usize;
    let noreply = is_noreply(buf, line);
    let cas = op == MemOp::Cas;
    match (parse_u32_dec(tok(2)), parse_i64_dec(tok(3))) {
        (Some(_), Some(exptime)) if !cas && tok(1).len() <= MEMCACHED_KEY_MAX => {
            StorageLine::Take(Storage {
                op,
                key: line.tokens[1],
                exptime,
                bytes,
                noreply,
            })
        }
        _ => StorageLine::Refuse {
            bytes,
            noreply,
            cas,
        },
    }
}

/// The longest `exptime` counted from now; a larger one is a Unix time.
const EXPTIME_RELATIVE_MAX: i64 = 60 * 60 * 24 * 30;

/// `exptime` as the store takes it: milliseconds from now, 0 for never.
/// A negative one, or a Unix time already past, has expired: 1 ms.
pub fn expiry_ms(exptime: i64, unix_ms: u64) -> u64 {
    if exptime == 0 {
        0
    } else if exptime < 0 {
        1
    } else if exptime <= EXPTIME_RELATIVE_MAX {
        exptime as u64 * 1000
    } else {
        (exptime as u64)
            .saturating_mul(1000)
            .saturating_sub(unix_ms)
            .max(1)
    }
}

/// The store request a storage command becomes: its op, its body written
/// into `out`. `None`: `out` is short, or `op` stores nothing.
pub fn storage_body(
    op: MemOp,
    key: &[u8],
    value: &[u8],
    expiry_ms: u64,
    out: &mut [u8],
) -> Option<(u8, usize)> {
    let mut n = 0usize;
    let mut put = |b: &[u8]| append(out, &mut n, b);
    let whole = put(&(key.len() as u16).to_le_bytes())
        && put(key)
        && put(&(value.len() as u32).to_le_bytes())
        && put(value);
    let (kv_op, flags) = match op {
        MemOp::Set => (types::KV_OP_PUT, 0),
        MemOp::Add => (types::KV_OP_PUT, types::PUT_FLAG_NX),
        MemOp::Replace => (types::KV_OP_PUT, types::PUT_FLAG_XX),
        MemOp::Append => (types::KV_OP_APPEND, types::MODIFY_FLAG_MEMCACHED),
        MemOp::Prepend => (types::KV_OP_PREPEND, types::MODIFY_FLAG_MEMCACHED),
        _ => return None,
    };
    let whole =
        whole && put(&[flags]) && (kv_op != types::KV_OP_PUT || put(&expiry_ms.to_le_bytes()));
    whole.then_some((kv_op, n))
}

// ── Integer formatter ─────────────────────────────────────────────────

pub fn itoa_u64(mut n: u64, out: &mut [u8]) -> usize {
    if n == 0 {
        out[0] = b'0';
        return 1;
    }
    let mut buf = [0u8; 24];
    let mut idx = 24;
    while n > 0 {
        idx -= 1;
        buf[idx] = b'0' + (n % 10) as u8;
        n /= 10;
    }
    let digits = 24 - idx;
    out[..digits].copy_from_slice(&buf[idx..]);
    digits
}

// ── Send-buffer append helper ─────────────────────────────────────────

pub fn append(send: &mut [u8], send_len: &mut usize, bytes: &[u8]) -> bool {
    if bytes.len() > send.len() - *send_len {
        return false;
    }
    let n = *send_len;
    send[n..n + bytes.len()].copy_from_slice(bytes);
    *send_len = n + bytes.len();
    true
}

pub fn append_decimal_u64(send: &mut [u8], send_len: &mut usize, n: u64) -> bool {
    let mut buf = [0u8; 24];
    let written = itoa_u64(n, &mut buf);
    append(send, send_len, &buf[..written])
}

// ── MemOp + encode_reply ──────────────────────────────────────────────

/// Originating memcached command. The anchor stamps this into the
/// per-corr_id inflight table when forwarding so the reply formatter
/// knows how to translate the KV_RESULT_* code back to memcached wire.
///
/// Numeric values match the `InflightVal::op: u8` field stored in the
/// anchor's inflight table.
#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum MemOp {
    Get = 0,
    Gets = 1,
    Set = 2,
    Add = 3,
    Replace = 4,
    Append = 5,
    Prepend = 6,
    Cas = 7,
    Delete = 8,
    Incr = 9,
    Decr = 10,
    FlushAll = 11,
}

impl MemOp {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Get),
            1 => Some(Self::Gets),
            2 => Some(Self::Set),
            3 => Some(Self::Add),
            4 => Some(Self::Replace),
            5 => Some(Self::Append),
            6 => Some(Self::Prepend),
            7 => Some(Self::Cas),
            8 => Some(Self::Delete),
            9 => Some(Self::Incr),
            10 => Some(Self::Decr),
            11 => Some(Self::FlushAll),
            _ => None,
        }
    }
}

/// Says why a result no memcached reply word covers was not served, as a
/// `SERVER_ERROR` line: never a miss, `NOT_STORED` or `NOT_FOUND`, which
/// would tell the client something about its key.
fn refuse(sb: &mut [u8], sl: &mut usize, result: u8) {
    let _ = append(sb, sl, b"SERVER_ERROR ");
    let _ = match result {
        // A write past what its path carries, or a stored value past what
        // the anchor reads back (a manifest it could not expand).
        types::KV_RESULT_TOO_LARGE | types::KV_RESULT_MANIFEST => {
            append(sb, sl, b"object too large for cache")
        }
        // Connector and store built against different contracts.
        types::KV_RESULT_UNSUPPORTED => append(sb, sl, b"unsupported operation"),
        // A write the group did not take (no leader, a superseded
        // position): safe to send again.
        types::KV_RESULT_NO_LEADER => append(sb, sl, b"no leader: not stored"),
        // A forwarded write whose leader failed before confirming it: it
        // may have been stored.
        types::KV_RESULT_OUTCOME_UNKNOWN => {
            append(sb, sl, b"outcome unknown: the leader failed mid-write")
        }
        _ => append(sb, sl, b"not served, retry"),
    };
    let _ = append(sb, sl, b"\r\n");
}

/// A `KV_RESULT_INTEGER` body.
fn integer(body: &[u8]) -> Option<i64> {
    let mut n = [0u8; 8];
    n.copy_from_slice(body.get(..8)?);
    Some(i64::from_le_bytes(n))
}

/// Translate a KV result into the memcached wire reply for a given
/// originating `MemOp`. `key` and `body` are the key the request was
/// for and the body returned by `kv_store::apply` respectively;
/// `revision` is the new `mod_revision` from the worker (used as the
/// CAS token for `gets`). A `get` miss writes nothing: the `END` that
/// closes the batch is the caller's.
pub fn encode_reply(
    send_buf: &mut [u8],
    send_len: &mut usize,
    mem_op: MemOp,
    key: &[u8],
    result: u8,
    revision: u64,
    body: &[u8],
) {
    let sb = send_buf;
    let sl = send_len;
    match (mem_op, result) {
        (MemOp::Get | MemOp::Gets, KV_RESULT_OK) => {
            // VALUE <key> <flags=0> <bytes> [<cas>]\r\n<data>\r\n
            let _ = append(sb, sl, b"VALUE ");
            let _ = append(sb, sl, key);
            let _ = append(sb, sl, b" 0 ");
            let _ = append_decimal_u64(sb, sl, body.len() as u64);
            if matches!(mem_op, MemOp::Gets) {
                let _ = append(sb, sl, b" ");
                let _ = append_decimal_u64(sb, sl, revision);
            }
            let _ = append(sb, sl, b"\r\n");
            let _ = append(sb, sl, body);
            let _ = append(sb, sl, b"\r\n");
        }
        (MemOp::Get | MemOp::Gets, KV_RESULT_NOT_FOUND) => {}
        (MemOp::Set | MemOp::Add | MemOp::Replace, KV_RESULT_OK)
        | (MemOp::Append | MemOp::Prepend, KV_RESULT_INTEGER) => {
            let _ = append(sb, sl, b"STORED\r\n");
        }
        (MemOp::Add | MemOp::Replace, KV_RESULT_CAS_FAILED)
        | (MemOp::Append | MemOp::Prepend, KV_RESULT_NOT_FOUND) => {
            let _ = append(sb, sl, b"NOT_STORED\r\n");
        }
        (MemOp::Delete, KV_RESULT_INTEGER) if integer(body).is_some_and(|n| n > 0) => {
            let _ = append(sb, sl, b"DELETED\r\n");
        }
        (MemOp::Delete, KV_RESULT_INTEGER)
        | (MemOp::Delete | MemOp::Incr | MemOp::Decr, KV_RESULT_NOT_FOUND) => {
            let _ = append(sb, sl, b"NOT_FOUND\r\n");
        }
        (MemOp::Incr | MemOp::Decr, KV_RESULT_INTEGER) if body.len() >= 8 => {
            // An unsigned 64-bit number (`MODIFY_FLAG_MEMCACHED`).
            let _ = append_decimal_u64(sb, sl, integer(body).unwrap_or(0) as u64);
            let _ = append(sb, sl, b"\r\n");
        }
        (MemOp::Incr | MemOp::Decr, KV_RESULT_WRONG_TYPE) => {
            let _ = append(
                sb,
                sl,
                b"CLIENT_ERROR cannot increment or decrement non-numeric value\r\n",
            );
        }
        (MemOp::FlushAll, KV_RESULT_OK) => {
            let _ = append(sb, sl, b"OK\r\n");
        }
        _ => refuse(sb, sl, result),
    }
}

/// The room a hit's `VALUE` block and `END` take beyond key and value:
/// `VALUE `, ` 0 `, a length, ` ` and a CAS token, two CRLFs, `END\r\n`.
pub const GET_ANSWER_OVERHEAD: usize = 6 + 3 + 20 + 1 + 20 + 2 + 2 + 5;

/// A single-key `get`/`gets` answered whole: a hit's `VALUE` block and
/// the `END` that closes it, a miss `END` alone, a refusal its own
/// `SERVER_ERROR` line (which ends the answer). A hit that `send_buf`
/// has no room for is `SERVER_ERROR object too large for cache`, never
/// a `VALUE` cut short.
pub fn encode_get_answer(
    send_buf: &mut [u8],
    send_len: &mut usize,
    gets: bool,
    key: &[u8],
    result: u8,
    revision: u64,
    body: &[u8],
) {
    let start = *send_len;
    let room = send_buf.len().saturating_sub(start);
    if result == KV_RESULT_OK && key.len() + body.len() + GET_ANSWER_OVERHEAD > room {
        let _ = append(
            send_buf,
            send_len,
            b"SERVER_ERROR object too large for cache\r\n",
        );
        return;
    }
    let op = if gets { MemOp::Gets } else { MemOp::Get };
    encode_reply(send_buf, send_len, op, key, result, revision, body);
    let written = &send_buf[start..*send_len];
    if written.is_empty() || written.starts_with(b"VALUE ") {
        let _ = append(send_buf, send_len, b"END\r\n");
    }
}

// ── UDP framing ───────────────────────────────────────────────────────
//
// Every memcached UDP datagram, request and response, opens with an
// 8-byte frame header, big-endian:
//
//   `[request_id:u16][sequence:u16][total:u16][reserved:u16 = 0]`
//
// A request is one datagram (`sequence 0`, `total 1`). A response longer
// than one datagram is cut into `total` datagrams numbered `0..total`,
// each carrying the request's id; the client reassembles them by
// sequence number in whatever order they arrive. Nothing is retransmitted:
// a client missing a datagram times out and asks again, as with memcached.

/// The frame header every datagram opens with.
pub const UDP_FRAME_HEADER: usize = 8;
/// The largest datagram a reply is cut into, header included —
/// memcached's own `UDP_MAX_PAYLOAD_SIZE`, which clients size their
/// receive buffers to.
pub const UDP_DATAGRAM_MAX: usize = 1400;
/// Reply bytes one datagram carries.
pub const UDP_DATA_MAX: usize = UDP_DATAGRAM_MAX - UDP_FRAME_HEADER;

/// A datagram's frame header: `(request_id, sequence, total)`; `None`
/// when it is shorter than one.
pub fn udp_header(dgram: &[u8]) -> Option<(u16, u16, u16)> {
    if dgram.len() < UDP_FRAME_HEADER {
        return None;
    }
    Some((
        u16::from_be_bytes([dgram[0], dgram[1]]),
        u16::from_be_bytes([dgram[2], dgram[3]]),
        u16::from_be_bytes([dgram[4], dgram[5]]),
    ))
}

/// How many datagrams a reply of `len` bytes is cut into: at least one
/// (an empty reply is still answered); `None` past what `total` counts.
pub fn udp_datagrams(len: usize) -> Option<u16> {
    let n = if len == 0 {
        1
    } else {
        len.div_ceil(UDP_DATA_MAX)
    };
    u16::try_from(n).ok()
}

/// Datagram `seq` of `reply` into `out` (header, then its piece of the
/// reply): its length, or `None` when `seq` is past the last or `out`
/// is short.
pub fn udp_frame(request_id: u16, seq: u16, reply: &[u8], out: &mut [u8]) -> Option<usize> {
    let total = udp_datagrams(reply.len())?;
    if seq >= total {
        return None;
    }
    let from = seq as usize * UDP_DATA_MAX;
    let to = (from + UDP_DATA_MAX).min(reply.len());
    let piece = reply.get(from..to)?;
    let n = UDP_FRAME_HEADER + piece.len();
    let o = out.get_mut(..n)?;
    o[0..2].copy_from_slice(&request_id.to_be_bytes());
    o[2..4].copy_from_slice(&seq.to_be_bytes());
    o[4..6].copy_from_slice(&total.to_be_bytes());
    o[6..8].copy_from_slice(&0u16.to_be_bytes());
    o[UDP_FRAME_HEADER..].copy_from_slice(piece);
    Some(n)
}
