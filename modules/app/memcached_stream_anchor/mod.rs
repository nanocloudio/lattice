//! memcached_stream_anchor — Memcached ASCII TCP edge anchor.
//!
//! Continuity class: `drain_only`. CAS-token correctness comes from
//! `kv_state_worker`'s `mod_revision` plumbed through MSG_KV_RESPONSE,
//! not from connection continuity.
//!
//! ## What this module owns
//!
//! - TCP bind + accept against foundation/ip (same NET_CMD_* state
//!   machine as the redis anchor).
//! - Per-connection slots: the CRLF-line ASCII parser, the trailing data
//!   block of storage commands, and the replies owed. The router completes
//!   independent commands out of order and ASCII clients match replies by
//!   position, so every reply goes out through an `edge_queue::ReplyRing`
//!   in the order the commands came, found by correlation id.
//! - Inline commands: version, quit, stats.
//! - Real ops forwarded as MSG_KV_REQUEST envelopes on `kv_out`: get /
//!   gets (one request per key) / set / add / replace / append / prepend /
//!   delete / incr / decr / flush_all. `cas` is refused.
//! - Values past one replicated write: written as chunks and a manifest,
//!   read back through `kv_large` sessions.
//!
//! ## Wire shape recap (Memcached ASCII)
//!
//!   get  k1 [k2 ...]\r\n         → VALUE k flags bytes\r\n<data>\r\n…END\r\n
//!   gets k1 [k2 ...]\r\n         → VALUE k flags bytes cas\r\n<data>\r\n…END\r\n
//!   set  k flags exp bytes\r\n<data>\r\n  → STORED\r\n / NOT_STORED\r\n
//!   add  k flags exp bytes\r\n<data>\r\n  → STORED / NOT_STORED  (NX semantics)
//!   replace k flags exp bytes\r\n<data>\r\n → STORED / NOT_STORED  (XX semantics)
//!   delete k\r\n                → DELETED\r\n / NOT_FOUND\r\n
//!   incr k delta\r\n            → <new value>\r\n / NOT_FOUND\r\n
//!   decr k delta\r\n            → <new value>\r\n / NOT_FOUND\r\n
//!   flush_all\r\n               → OK\r\n
//!   version\r\n                 → VERSION 0.2.0\r\n
//!   stats\r\n                   → STAT k v\r\n… END\r\n
//!   quit\r\n                    → close

#![no_std]
#![allow(
    clippy::not_unsafe_ptr_arg_deref,
    reason = "memcached_stream_anchor's module_new and module_step dereference the state, \
              params and syscall-table pointers the runtime hands them; their validity is the \
              module ABI's contract, which also fixes their signatures"
)]
#![allow(
    clippy::duplicate_mod,
    reason = "memcached_stream_anchor reaches types.rs through more than one mount: its own \
              and a mounted core's, which must agree on one set of types"
)]
use core::ffi::c_void;

use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;

#[path = "../../common/types.rs"]
pub mod types;

#[path = "../../common/kv_large.rs"]
pub mod kv_large;

#[path = "../../common/wire.rs"]
pub mod wire;

#[path = "../../common/telemetry.rs"]
pub mod telemetry;

#[path = "../../common/collections.rs"]
pub mod collections;

#[path = "../../common/memcached_codec.rs"]
pub mod memcached_codec;

#[path = "../../common/conn_close.rs"]
pub mod conn_close;
#[path = "../../common/edge_queue.rs"]
pub mod edge_queue;
use edge_queue::{Fill, FrameQueue, ReplyRing};

#[path = "../../common/envelope.rs"]
pub mod envelope;
use envelope::{read_envelope, Inbox, ENVELOPE_HDR};

#[path = "../../../target/fluxor/clustor-common/wake.rs"]
pub mod wake;
use wake::Wake;

use memcached_codec::{
    append, append_decimal_u64, encode_get_answer, encode_reply, eq_ascii_ci, expiry_ms, find_crlf,
    is_noreply, next_token, parse_line, parse_storage, parse_u64_dec, storage_body, storage_op,
    token_bytes, Line, MemOp, Storage, StorageLine, GET_ANSWER_OVERHEAD, MEMCACHED_KEY_MAX,
};

use collections::InflightTable;
use types::{PROTO_MEMCACHED, REQ_SERIALIZABLE};
use wire::{MSG_KV_REQUEST, MSG_KV_RESPONSE};

// ── NET protocol constants ────────────────────────────────────────────
//
// The SDK's Stream Surface contract, reached through the `abi` mount.

use abi::contracts::net::net_proto::{
    conn_id, CMD_BIND as NET_CMD_BIND, CMD_SEND as NET_CMD_SEND, CONN_ID_LEN,
    MSG_ACCEPTED as NET_MSG_ACCEPTED, MSG_BOUND as NET_MSG_BOUND, MSG_CLOSED as NET_MSG_CLOSED,
    MSG_DATA as NET_MSG_DATA, MSG_ERROR as NET_MSG_ERROR,
};

// ── Capacities ────────────────────────────────────────────────────────

/// Active client slots.
const MAX_CONNS: usize = 64;
/// A storage command with a value at the point protocols' bound
/// (`kv_large::VALUE_MAX`), its line and its data block, arrives whole; a
/// `get` line is at most this long.
const RECV_BUF_SIZE: usize = kv_large::VALUE_MAX + 1024;
/// Bytes one NET send carries: a frame the net channel can always take
/// whole (a longer one is never taken, and the connection would stall).
const SEND_BUF_SIZE: usize = 4096;
/// Scratch for NET_CMD frames and KV envelopes: every envelope the
/// router writes (`wire::FRAME_PAYLOAD_MAX`) is read whole into it.
const SCRATCH_BUF_SIZE: usize = RECV_BUF_SIZE + 64;
const _: () = assert!(SCRATCH_BUF_SIZE >= wire::FRAME_PAYLOAD_MAX);
/// A storage command's op body.
const BODY_MAX: usize = 2 + MEMCACHED_KEY_MAX + 4 + kv_large::VALUE_MAX + 1 + 8;
/// A large value read back whole.
const LG_OUT: usize = kv_large::VALUE_MAX + 256;
/// The longest reply: a `VALUE` block of either, and its `END`.
const RENDER_MAX: usize = LG_OUT + MEMCACHED_KEY_MAX + GET_ANSWER_OVERHEAD;
const _: () = assert!(LG_OUT >= wire::KV_RESPONSE_BODY_MAX);

/// Commands a connection has in flight, one per key of a `get`; with no
/// room for another, what it sends waits in `recv_buf`.
const RING_DEPTH: usize = 64;
/// Reply bytes a connection holds in order: a few at the bound.
const RING_ARENA: usize = 4 * RENDER_MAX;
/// Keys of `get`s in flight, over every connection (a `VALUE` block names
/// its key). With none free, the next `get` key waits.
const MAX_INFLIGHT: usize = 256;

/// Large values read back at once; an answer that finds every session busy
/// is parked.
const LG_SESSIONS: usize = 4;
/// A session's exchange: the hash of the chunk it asks for.
const LG_SEND: usize = 64;
/// The conn byte of chunk exchanges (no slot index is this).
const LG_CHUNK_CONN: u8 = u8::MAX;
/// A session's exchange waiting for room on `kv_out`.
const LG_UNSENT: u64 = 1;
/// A session that has not finished in this long is abandoned; its
/// command is answered `SERVER_ERROR`.
const LG_STALL_MS: u64 = 30_000;
/// Answers waiting for a session, in bytes (each is a manifest).
const PARK_BYTES: usize = 8192;
/// A parked answer's head: slot, connection, command, revision.
const PARK_HEAD: usize = 1 + 2 + 8 + 8;
/// Requests waiting for room on `kv_out`, in bytes: a burst of large
/// values' chunks.
const OUTQ_BYTES: usize = 65536;

const DEFAULT_LISTEN_PORT: u16 = 11211;

fluxor_rt::define_params! {
    AnchorState;

    // TCP port the anchor binds for memcached clients.
    1, listen_port, u16, DEFAULT_LISTEN_PORT
        => |s, d, len| { s.listen_port = p_u16(d, len, 0, DEFAULT_LISTEN_PORT); };
}
const DEFAULT_TENANT: u32 = 0;
const SLOT_FREE: u16 = 0xFFFF;

// ── Slot ──────────────────────────────────────────────────────────────

#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Eq)]
enum SlotPhase {
    Open = 0,
    /// Nothing more is read; closed once every reply owed has gone out.
    Closing = 1,
}

/// A ring entry's tag: the command, and how its reply is written.
const TAG_OP: u8 = 0x1F;
/// Not the last key of its `get`: the `END` is not its to write.
const TAG_MORE: u8 = 0x40;
/// Answered with nothing.
const TAG_NOREPLY: u8 = 0x80;

struct Slot {
    conn_id: u16,
    phase: SlotPhase,
    recv_buf: [u8; RECV_BUF_SIZE],
    recv_len: usize,
    /// Bytes of `recv_buf` already used.
    recv_at: usize,
    /// Where in the line at `recv_at` the next key of a `get` partly issued
    /// is looked for; 0 for a line not begun.
    get_at: usize,
    /// Bytes still to pass over: a refused command's data block.
    swallow: usize,
    /// A command waits for room to be issued.
    paused: bool,
    /// The peer has finished sending. What it asked for is answered, then
    /// the connection is closed.
    peer_done: bool,
    send_buf: [u8; SEND_BUF_SIZE],
    send_len: usize,
    ring: ReplyRing<RING_DEPTH, RING_ARENA>,
    /// Since when (`dev_millis`) the next reply owed has been awaited
    /// without any release (0: it is not awaited); past [`STALL_MS`] (its
    /// response was lost) the connection is closed.
    stall_since_ms: u64,
}

impl Slot {
    /// The received bytes not yet used.
    fn recv(&self) -> &[u8] {
        self.recv_buf
            .get(self.recv_at..self.recv_len)
            .unwrap_or(&[])
    }

    /// Back to a free slot.
    fn reset(&mut self) {
        self.conn_id = SLOT_FREE;
        self.phase = SlotPhase::Open;
        self.recv_len = 0;
        self.recv_at = 0;
        self.get_at = 0;
        self.swallow = 0;
        self.paused = false;
        self.peer_done = false;
        self.send_len = 0;
        self.ring.reset();
        self.stall_since_ms = 0;
    }

    /// The replies owed can no longer be given in order: none is, and the
    /// connection closes.
    fn fail(&mut self) {
        self.ring.reset();
        self.phase = SlotPhase::Closing;
    }

    /// Release the replies ready in order into `send_buf`: true when any
    /// was.
    fn drain(&mut self) -> bool {
        let released = self.ring.drain(&mut self.send_buf, &mut self.send_len);
        if released {
            self.stall_since_ms = 0;
        }
        released
    }

    /// A reply already known, behind those of every command before it.
    fn push_reply(&mut self, reply: &[u8]) {
        if self.ring.push(reply) {
            return;
        }
        self.drain();
        if !self.ring.push(reply) {
            self.fail();
        }
    }

    /// The reply to the command `corr`, in its place. `failed`: an error,
    /// which ends the `get` it is part of.
    fn fill_reply(&mut self, corr: u64, reply: &[u8], failed: bool) {
        if self.ring.fill(corr, reply, failed) != Fill::NoRoom {
            return;
        }
        self.drain();
        if self.ring.fill(corr, reply, failed) == Fill::NoRoom
            && self
                .ring
                .fill(corr, b"SERVER_ERROR reply backlog full, retry\r\n", true)
                == Fill::NoRoom
        {
            self.fail();
        }
    }
}

/// A `get` key in flight, by the command's correlation id.
struct GetKey {
    slot: u8,
    len: u8,
    key: [u8; MEMCACHED_KEY_MAX],
}

/// One large value being read back, and the command it answers.
struct LgSlot {
    session: kv_large::Session,
    /// The exchange in flight; [`LG_UNSENT`] waiting for room; 0 = free.
    corr: u64,
    slot_idx: usize,
    conn_id: u16,
    /// The command, and its answer's revision.
    get_corr: u64,
    revision: u64,
    since_ms: u64,
    unsent_op: u8,
    unsent_len: usize,
    send: [u8; LG_SEND],
    out: [u8; LG_OUT],
}

// ── Anchor ────────────────────────────────────────────────────────────

#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Eq)]
enum AnchorPhase {
    Init = 0,
    WaitBound = 1,
    Listening = 2,
}

struct AnchorState {
    syscalls: *const SyscallTable,
    net_in: i32,
    net_out: i32,
    routed_in: i32,
    kv_out: i32,
    /// Each input's envelope reading (`common/envelope.rs`).
    net_inbox: Inbox,
    kv_inbox: Inbox,
    listen_port: u16,
    phase: AnchorPhase,
    /// The close the network channel has not taken.
    owed_close: conn_close::OwedClose,
    corr_seq: u64,
    /// Where the next pass over paused connections starts.
    resume_at: usize,
    // STATS counters (memcached `stats` command), accumulated over the
    // anchor's lifetime; `curr_connections` is computed from the slot table
    // on demand. They double as the module-scope metrics emitted on the
    // telemetry ring, in the manifest's `[observability] metrics` order.
    cmd_get: u64,
    cmd_set: u64,
    total_connections: u64,
    /// `dev_millis` of the last module-scope counter emit.
    counters_ms: u64,
    keys: InflightTable<GetKey, MAX_INFLIGHT>,
    slots: [Slot; MAX_CONNS],
    /// An inbound envelope is read whole into it, and outbound ones are
    /// built in it.
    scratch: [u8; ENVELOPE_HDR + SCRATCH_BUF_SIZE],
    /// A reply rendered before it takes its place in its slot's ring.
    reply: [u8; RENDER_MAX],
    lg: [LgSlot; LG_SESSIONS],
    /// Answers naming a large value that found every session busy, in
    /// order, each `[slot:1][conn:2][corr:8][revision:8][body]`.
    park: FrameQueue<PARK_BYTES>,
    /// Requests `kv_out` had no room for, in order: every request goes
    /// behind them, so a large value's chunks and its write reach the store
    /// in the order the connection sent them.
    outq: FrameQueue<OUTQ_BYTES>,
    /// Cuts a large value into its chunks, as the command is sent.
    uploader: kv_large::Uploader,
    /// A request being built.
    env: [u8; ENVELOPE_HDR + wire::KV_REQUEST_PAYLOAD_MAX],
}

impl AnchorState {
    fn init(&mut self, syscalls: *const SyscallTable) {
        self.syscalls = syscalls;
        self.net_in = -1;
        self.net_out = -1;
        self.routed_in = -1;
        self.kv_out = -1;
        self.net_inbox = Inbox::new();
        self.kv_inbox = Inbox::new();
        self.listen_port = DEFAULT_LISTEN_PORT;
        self.phase = AnchorPhase::Init;
        self.owed_close = conn_close::OwedClose::new();
        self.corr_seq = 0;
        self.resume_at = 0;
        self.cmd_get = 0;
        self.cmd_set = 0;
        self.total_connections = 0;
        self.counters_ms = 0;
        self.keys = InflightTable::new();
        for s in self.slots.iter_mut() {
            s.reset();
        }
        for l in self.lg.iter_mut() {
            l.corr = 0;
            l.session = kv_large::Session::new();
        }
        self.park.reset();
        self.outq.reset();
        self.uploader = kv_large::Uploader::new();
    }

    fn alloc_slot(&mut self, conn_id: u16) -> bool {
        let Some(s) = self.slots.iter_mut().find(|s| s.conn_id == SLOT_FREE) else {
            return false;
        };
        s.reset();
        s.conn_id = conn_id;
        self.total_connections += 1;
        true
    }

    fn find_slot(&self, conn_id: u16) -> Option<usize> {
        self.slots
            .iter()
            .position(|s| s.conn_id == conn_id && conn_id != SLOT_FREE)
    }

    /// Free a slot, and forget its commands: an answer still to come finds
    /// nothing, whoever holds the slot next.
    fn free_slot(&mut self, idx: usize) {
        self.slots[idx].reset();
        loop {
            let gone = self
                .keys
                .iter_entries()
                .find(|(_, k)| k.slot as usize == idx)
                .map(|(corr, _)| corr);
            let Some(corr) = gone else {
                return;
            };
            let _ = self.keys.remove(corr);
        }
    }

    fn next_corr(&mut self) -> u64 {
        // Top byte = protocol id; see redis_edge_anchor::next_corr for
        // why each anchor must namespace its own range.
        self.corr_seq = self.corr_seq.wrapping_add(1);
        if self.corr_seq == 0 {
            self.corr_seq = 1;
        }
        (u64::from(PROTO_MEMCACHED) << 56) | (self.corr_seq & 0x00FF_FFFF_FFFF_FFFF)
    }
}

// ── Requests ──────────────────────────────────────────────────────────

/// `MSG_KV_REQUEST`'s head:
/// `[corr:8][proto:1][tenant:4][conn:1][consistency:1][op:1][body_len:2]`.
const REQ_HEAD: usize = 8 + 1 + 4 + 1 + 1 + 1 + 2;
/// Where a request frame's op body starts.
const REQ_BODY: usize = ENVELOPE_HDR + REQ_HEAD;

/// What became of a request.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Sent {
    Yes,
    /// Neither `kv_out` nor `outq` has room.
    Busy,
    /// Longer than the router carries.
    TooLarge,
}

/// Send `op` under `corr`, behind any request already waiting; with no room
/// on `kv_out` it waits in `outq`.
///
/// `conn` is this anchor's SLOT INDEX (a caller-chosen routing slot the
/// router echoes) — not the net connection id, which is a u16 and does not
/// fit the byte.
fn send_request(
    anchor: &mut AnchorState,
    corr: u64,
    conn: u8,
    consistency: u8,
    op: u8,
    body: &[u8],
) -> Sent {
    flush_outq(anchor);
    let AnchorState {
        env,
        outq,
        syscalls,
        kv_out,
        ..
    } = &mut *anchor;
    let payload = REQ_HEAD + body.len();
    let Some(out) = env.get_mut(..ENVELOPE_HDR + payload) else {
        return Sent::TooLarge;
    };
    out[0] = MSG_KV_REQUEST;
    out[1..3].copy_from_slice(&(payload as u16).to_le_bytes());
    out[3..11].copy_from_slice(&corr.to_le_bytes());
    out[11] = PROTO_MEMCACHED;
    out[12..16].copy_from_slice(&DEFAULT_TENANT.to_le_bytes());
    out[16] = conn;
    out[17] = consistency;
    out[18] = op;
    out[19..21].copy_from_slice(&(body.len() as u16).to_le_bytes());
    out[REQ_BODY..].copy_from_slice(body);
    if outq.is_empty() && !syscalls.is_null() && *kv_out >= 0 {
        let n = out.len();
        if unsafe { ((**syscalls).channel_write)(*kv_out, out.as_mut_ptr(), n) } == n as i32 {
            return Sent::Yes;
        }
    }
    if outq.push(&[&*out]) {
        Sent::Yes
    } else {
        Sent::Busy
    }
}

/// Write waiting requests, in order, while `kv_out` takes them.
fn flush_outq(anchor: &mut AnchorState) {
    let (sys, kv_out) = (anchor.syscalls, anchor.kv_out);
    if sys.is_null() || kv_out < 0 {
        return;
    }
    while let Some(f) = anchor.outq.front() {
        let len = f.len();
        if unsafe { ((*sys).channel_write)(kv_out, f.as_mut_ptr(), len) } != len as i32 {
            return;
        }
        anchor.outq.pop();
    }
}

/// Send a write for the command `tag`, which takes its place in the
/// connection's replies: its response's, or a refusal.
fn issue(anchor: &mut AnchorState, slot_idx: usize, tag: u8, op: u8, body: &[u8]) {
    let corr = anchor.next_corr();
    let sent = send_request(
        anchor,
        corr,
        slot_idx as u8,
        types::REQ_LINEARIZABLE,
        op,
        body,
    );
    let slot = &mut anchor.slots[slot_idx];
    match sent {
        Sent::Yes => {
            if !slot.ring.reserve(corr, tag, false) {
                slot.fail();
            }
        }
        _ if tag & TAG_NOREPLY != 0 => {}
        Sent::Busy => slot.push_reply(b"SERVER_ERROR busy, retry\r\n"),
        Sent::TooLarge => slot.push_reply(b"SERVER_ERROR object too large for cache\r\n"),
    }
}

/// Send a large value's chunks (the write's op body in `body[..len]`), then
/// rewrite the body to name its manifest: `(op, length)`. `None` when
/// `kv_out` and `outq` together had no room — the write is not sent (chunks
/// already sent are unreferenced, and reclaimed).
fn upload_chunks(
    anchor: &mut AnchorState,
    op: u8,
    body: &mut [u8],
    len: usize,
) -> Option<(u8, usize)> {
    if !anchor
        .uploader
        .start(op, &body[..len], kv_large::ENTRY_BODY_MAX)
        .ok()?
    {
        return Some((op, len));
    }
    let mut chunk = [0u8; kv_large::CHUNK_REQUEST_MAX];
    while let Some(n) = anchor.uploader.next_chunk(&body[..len], &mut chunk).ok()? {
        // The chunk's reply is not awaited: the write after it, on the same
        // ordered path, is refused if the chunk did not land.
        let corr = anchor.next_corr();
        let sent = send_request(
            anchor,
            corr,
            LG_CHUNK_CONN,
            REQ_SERIALIZABLE,
            kv_large::UPLOAD_OP,
            &chunk[..n],
        );
        if sent != Sent::Yes {
            return None;
        }
    }
    let mut rewritten = [0u8; wire::KV_REQUEST_PAYLOAD_MAX];
    let (op, n) = anchor.uploader.rewrite(&body[..len], &mut rewritten).ok()?;
    body.get_mut(..n)?.copy_from_slice(&rewritten[..n]);
    Some((op, n))
}

// ── Commands ──────────────────────────────────────────────────────────

/// What [`run_one`] did with the bytes at the front of a connection's
/// receive buffer.
enum Ran {
    /// Used this many of them.
    Used(usize),
    /// The command is not whole yet.
    Partial,
    /// Waits for room to be issued.
    Wait,
}

/// Run the command at the front of `slot_idx`'s receive buffer.
fn run_one(anchor: &mut AnchorState, slot_idx: usize) -> Ran {
    let slot = &mut anchor.slots[slot_idx];
    if slot.get_at > 0 {
        return run_get(anchor, slot_idx);
    }
    let Some(line) = parse_line(slot.recv()) else {
        return Ran::Partial;
    };
    let end = line.line_end;
    if line.count == 0 {
        return Ran::Used(end);
    }
    let recv = slot.recv();
    let cmd = token_bytes(recv, line.tokens[0]);
    if let Some(op) = storage_op(cmd) {
        return run_storage(anchor, slot_idx, &line, op);
    }
    if eq_ascii_ci(cmd, b"get") || eq_ascii_ci(cmd, b"gets") {
        if line.count < 2 {
            slot.push_reply(b"ERROR\r\n");
            return Ran::Used(end);
        }
        return run_get(anchor, slot_idx);
    }
    let noreply = if is_noreply(recv, &line) {
        TAG_NOREPLY
    } else {
        0
    };
    let args = line.count as usize - 1 - usize::from(noreply != 0);
    if eq_ascii_ci(cmd, b"delete") {
        run_delete(anchor, slot_idx, &line, args, noreply);
    } else if eq_ascii_ci(cmd, b"incr") {
        run_incr(anchor, slot_idx, &line, args, MemOp::Incr, noreply);
    } else if eq_ascii_ci(cmd, b"decr") {
        run_incr(anchor, slot_idx, &line, args, MemOp::Decr, noreply);
    } else if eq_ascii_ci(cmd, b"flush_all") {
        // A flush later than now is not one this edge can keep.
        if args > 0 && token_bytes(recv, line.tokens[1]) != b"0" {
            complain(
                slot,
                noreply,
                b"SERVER_ERROR delayed flush not supported\r\n",
            );
        } else {
            issue(
                anchor,
                slot_idx,
                MemOp::FlushAll as u8 | noreply,
                types::KV_OP_FLUSH,
                &[],
            );
        }
    } else if eq_ascii_ci(cmd, b"version") {
        slot.push_reply(b"VERSION 0.2.0\r\n");
    } else if eq_ascii_ci(cmd, b"stats") {
        run_stats(anchor, slot_idx);
    } else if eq_ascii_ci(cmd, b"quit") {
        slot.phase = SlotPhase::Closing;
    } else {
        slot.push_reply(b"ERROR\r\n");
    }
    Ran::Used(end)
}

/// Answer a command that was not sent, unless it asked for no reply.
fn complain(slot: &mut Slot, noreply: u8, text: &[u8]) {
    if noreply == 0 {
        slot.push_reply(text);
    }
}

/// `get`/`gets`: one request and one place in the replies per key. The line
/// stays in the receive buffer until every key is issued, however many
/// steps that takes.
fn run_get(anchor: &mut AnchorState, slot_idx: usize) -> Ran {
    loop {
        let slot = &mut anchor.slots[slot_idx];
        let recv = slot.recv();
        let Some(line_len) = find_crlf(recv) else {
            return Ran::Partial;
        };
        let line = &recv[..line_len];
        let Some((start, end)) = next_token(line, 0) else {
            return Ran::Used(line_len + 2);
        };
        let op = if eq_ascii_ci(&line[start..end], b"gets") {
            MemOp::Gets
        } else {
            MemOp::Get
        };
        let Some((start, end)) = next_token(line, slot.get_at.max(end)) else {
            slot.get_at = 0;
            return Ran::Used(line_len + 2);
        };
        if end - start > MEMCACHED_KEY_MAX {
            // The last of the batch: the keys behind it are not read.
            slot.push_reply(b"CLIENT_ERROR bad command line format\r\n");
            slot.get_at = 0;
            return Ran::Used(line_len + 2);
        }
        let last = next_token(line, end).is_none();
        if anchor.keys.is_full() || !slot.ring.has_room() {
            return Ran::Wait;
        }
        let key = &line[start..end];
        let mut held = GetKey {
            slot: slot_idx as u8,
            len: key.len() as u8,
            key: [0; MEMCACHED_KEY_MAX],
        };
        held.key[..key.len()].copy_from_slice(key);
        let mut body = [0u8; 2 + MEMCACHED_KEY_MAX];
        body[..2].copy_from_slice(&(key.len() as u16).to_le_bytes());
        body[2..2 + key.len()].copy_from_slice(key);
        let n = 2 + key.len();
        let corr = anchor.next_corr();
        let sent = send_request(
            anchor,
            corr,
            slot_idx as u8,
            REQ_SERIALIZABLE,
            types::KV_OP_GET,
            &body[..n],
        );
        if sent != Sent::Yes {
            return Ran::Wait;
        }
        anchor.cmd_get += 1;
        let _ = anchor.keys.insert(corr, held);
        let slot = &mut anchor.slots[slot_idx];
        let more = if last { 0 } else { TAG_MORE };
        if !slot.ring.reserve(corr, op as u8 | more, !last) {
            slot.fail();
        }
        slot.get_at = end;
    }
}

/// `set`/`add`/`replace`/`append`/`prepend`, once the data block is whole.
fn run_storage(anchor: &mut AnchorState, slot_idx: usize, line: &Line, op: MemOp) -> Ran {
    let slot = &mut anchor.slots[slot_idx];
    let recv = slot.recv();
    let cmd = match parse_storage(recv, line, op) {
        StorageLine::Take(s) if s.bytes <= kv_large::VALUE_MAX => s,
        StorageLine::Take(Storage { bytes, noreply, .. }) => {
            if !noreply {
                slot.push_reply(b"SERVER_ERROR object too large for cache\r\n");
            }
            slot.swallow = bytes + 2;
            return Ran::Used(line.line_end);
        }
        StorageLine::Refuse {
            bytes,
            noreply,
            cas,
        } => {
            if !noreply {
                if cas {
                    slot.push_reply(b"SERVER_ERROR not yet supported\r\n");
                } else {
                    slot.push_reply(b"CLIENT_ERROR bad command line format\r\n");
                }
            }
            slot.swallow = bytes + 2;
            return Ran::Used(line.line_end);
        }
        StorageLine::Lost => {
            // Where the data block ends is not known, and what is in it
            // must not be run: the connection ends here.
            slot.push_reply(b"CLIENT_ERROR bad command line format\r\n");
            slot.phase = SlotPhase::Closing;
            return Ran::Used(line.line_end);
        }
    };
    let data = line.line_end;
    let used = data + cmd.bytes + 2;
    if recv.len() < used {
        return Ran::Partial;
    }
    let noreply = if cmd.noreply { TAG_NOREPLY } else { 0 };
    if &recv[data + cmd.bytes..used] != b"\r\n" {
        complain(slot, noreply, b"CLIENT_ERROR bad data chunk\r\n");
        return Ran::Used(used);
    }
    let sys = anchor.syscalls;
    let expiry = expiry_ms(cmd.exptime, unsafe { dev_unix_millis(&*sys) });
    let mut body = [0u8; BODY_MAX];
    let Some((kv_op, n)) = storage_body(
        op,
        token_bytes(recv, cmd.key),
        &recv[data..data + cmd.bytes],
        expiry,
        &mut body,
    ) else {
        complain(
            slot,
            noreply,
            b"SERVER_ERROR object too large for cache\r\n",
        );
        return Ran::Used(used);
    };
    anchor.cmd_set += 1;
    // A value too large for one write: its chunks go first, in order, and
    // the write after them, naming its manifest.
    let carried = if kv_large::carries_large(kv_op, &body[..n], kv_large::ENTRY_BODY_MAX) {
        upload_chunks(anchor, kv_op, &mut body, n)
    } else {
        Some((kv_op, n))
    };
    match carried {
        Some((kv_op, n)) => issue(anchor, slot_idx, op as u8 | noreply, kv_op, &body[..n]),
        None => complain(
            &mut anchor.slots[slot_idx],
            noreply,
            b"SERVER_ERROR busy, retry\r\n",
        ),
    }
    Ran::Used(used)
}

fn run_delete(anchor: &mut AnchorState, slot_idx: usize, line: &Line, args: usize, noreply: u8) {
    let slot = &mut anchor.slots[slot_idx];
    let recv = slot.recv();
    let key = token_bytes(recv, line.tokens[1]);
    // An old client sends a delay, which can only be 0.
    let delay_ok = args < 2 || token_bytes(recv, line.tokens[2]) == b"0";
    if args == 0 || args > 2 || !delay_ok || key.len() > MEMCACHED_KEY_MAX {
        complain(slot, noreply, b"CLIENT_ERROR bad command line format\r\n");
        return;
    }
    // [n_keys:u16 = 1][key_len:u16][key…]
    let mut body = [0u8; 4 + MEMCACHED_KEY_MAX];
    body[..2].copy_from_slice(&1u16.to_le_bytes());
    body[2..4].copy_from_slice(&(key.len() as u16).to_le_bytes());
    body[4..4 + key.len()].copy_from_slice(key);
    let n = 4 + key.len();
    issue(
        anchor,
        slot_idx,
        MemOp::Delete as u8 | noreply,
        types::KV_OP_DELETE,
        &body[..n],
    );
}

fn run_incr(
    anchor: &mut AnchorState,
    slot_idx: usize,
    line: &Line,
    args: usize,
    op: MemOp,
    noreply: u8,
) {
    let slot = &mut anchor.slots[slot_idx];
    let recv = slot.recv();
    let key = token_bytes(recv, line.tokens[1]);
    if args != 2 || key.len() > MEMCACHED_KEY_MAX {
        complain(slot, noreply, b"CLIENT_ERROR bad command line format\r\n");
        return;
    }
    let delta = parse_u64_dec(token_bytes(recv, line.tokens[2]));
    let Some(delta) = delta else {
        complain(
            slot,
            noreply,
            b"CLIENT_ERROR invalid numeric delta argument\r\n",
        );
        return;
    };
    // [key_len:u16][key…][delta:u64][flags:u8]
    let mut body = [0u8; 2 + MEMCACHED_KEY_MAX + 8 + 1];
    body[..2].copy_from_slice(&(key.len() as u16).to_le_bytes());
    body[2..2 + key.len()].copy_from_slice(key);
    let n = 2 + key.len() + 8 + 1;
    body[n - 9..n - 1].copy_from_slice(&delta.to_le_bytes());
    body[n - 1] = types::MODIFY_FLAG_MEMCACHED;
    let kv_op = if op == MemOp::Incr {
        types::KV_OP_INCR
    } else {
        types::KV_OP_DECR
    };
    issue(anchor, slot_idx, op as u8 | noreply, kv_op, &body[..n]);
}

/// `stats`: the counters the anchor keeps. Per-item cache stats
/// (get_hits/get_misses/bytes) live in kv_state_worker, not the edge, so
/// they are not reported here. Real clients (incl. the `memcache` crate's
/// `.stats()`) parse the whole `STAT k v` block into a map, so an honest
/// subset is a valid reply.
fn run_stats(anchor: &mut AnchorState, slot_idx: usize) {
    let open = anchor
        .slots
        .iter()
        .filter(|s| s.conn_id != SLOT_FREE)
        .count() as u64;
    let (gets, sets, total) = (anchor.cmd_get, anchor.cmd_set, anchor.total_connections);
    let AnchorState { reply, slots, .. } = &mut *anchor;
    let mut n = 0usize;
    let _ = append(reply, &mut n, b"STAT version 1.6.0-lattice\r\n");
    let mut stat = |name: &[u8], v: u64| {
        let _ = append(reply, &mut n, b"STAT ");
        let _ = append(reply, &mut n, name);
        let _ = append(reply, &mut n, b" ");
        let _ = append_decimal_u64(reply, &mut n, v);
        let _ = append(reply, &mut n, b"\r\n");
    };
    stat(b"pointer_size", 64);
    stat(b"curr_connections", open);
    stat(b"total_connections", total);
    stat(b"cmd_get", gets);
    stat(b"cmd_set", sets);
    let _ = append(reply, &mut n, b"END\r\n");
    slots[slot_idx].push_reply(&reply[..n]);
}

// ── Responses ─────────────────────────────────────────────────────────

/// Take the responses waiting on `routed_in`: true when the budget, not an
/// empty channel, stopped it.
unsafe fn poll_kv_in(anchor: &mut AnchorState) -> bool {
    let sys = anchor.syscalls;
    if anchor.routed_in < 0 || sys.is_null() {
        return false;
    }
    const PER_TICK_KV_BUDGET: u32 = 32;
    for _ in 0..PER_TICK_KV_BUDGET {
        let poll = ((*sys).channel_poll)(anchor.routed_in, POLL_IN);
        if poll <= 0 || (poll as u32) & POLL_IN == 0 || !handle_kv_response(anchor) {
            return false;
        }
    }
    true
}

unsafe fn handle_kv_response(anchor: &mut AnchorState) -> bool {
    let sys = anchor.syscalls;
    let Some((msg_type, payload_len)) = read_envelope(
        &mut anchor.kv_inbox,
        &*sys,
        anchor.routed_in,
        &mut anchor.scratch,
    ) else {
        return false;
    };
    // [corr:8][conn:1][result:1][revision:8][body_len:2][body…]
    const RESP_HEAD: usize = 8 + 1 + 1 + 8 + 2;
    if msg_type != MSG_KV_RESPONSE || payload_len < RESP_HEAD {
        // Taken and passed over: the next one is read.
        return true;
    }
    let p = &anchor.scratch[..payload_len];
    let corr = u64::from_le_bytes([p[0], p[1], p[2], p[3], p[4], p[5], p[6], p[7]]);
    let slot_idx = p[8] as usize;
    let result = p[9];
    let revision = u64::from_le_bytes([p[10], p[11], p[12], p[13], p[14], p[15], p[16], p[17]]);
    let body_len = u16::from_le_bytes([p[18], p[19]]) as usize;
    if RESP_HEAD + body_len > payload_len {
        return true;
    }
    // Out of `scratch`, which the handlers below build frames in.
    let mut body = [0u8; wire::KV_RESPONSE_BODY_MAX];
    let n = body_len.min(body.len());
    body[..n].copy_from_slice(&anchor.scratch[RESP_HEAD..RESP_HEAD + n]);
    let body = &body[..n];

    if corr > LG_UNSENT {
        if let Some(i) = anchor.lg.iter().position(|l| l.corr == corr) {
            lg_reply(anchor, i, result, body);
            return true;
        }
    }
    // The command's own place, by its `corr`: none when its connection has
    // gone, whoever holds the slot now.
    let Some(tag) = anchor.slots.get(slot_idx).and_then(|s| s.ring.tag(corr)) else {
        return true;
    };
    let op = MemOp::from_u8(tag & TAG_OP);
    if result == types::KV_RESULT_MANIFEST
        && !body.is_empty()
        && matches!(op, Some(MemOp::Get | MemOp::Gets))
    {
        if anchor.park.is_empty() && lg_expand(anchor, slot_idx, corr, revision, body) {
            return true;
        }
        let mut head = [0u8; PARK_HEAD];
        head[0] = slot_idx as u8;
        head[1..3].copy_from_slice(&anchor.slots[slot_idx].conn_id.to_le_bytes());
        head[3..11].copy_from_slice(&corr.to_le_bytes());
        head[11..19].copy_from_slice(&revision.to_le_bytes());
        if anchor.park.push(&[&head, body]) {
            return true;
        }
        let _ = anchor.keys.remove(corr);
        anchor.slots[slot_idx].fill_reply(
            corr,
            b"SERVER_ERROR large values backlogged, retry\r\n",
            true,
        );
        return true;
    }
    answer(anchor, slot_idx, corr, result, revision, body);
    true
}

/// Answer the command `corr` of `slot_idx`, in its place.
fn answer(
    anchor: &mut AnchorState,
    slot_idx: usize,
    corr: u64,
    result: u8,
    revision: u64,
    body: &[u8],
) {
    let held = anchor.keys.remove(corr);
    let AnchorState { slots, reply, .. } = &mut *anchor;
    let slot = &mut slots[slot_idx];
    let Some(tag) = slot.ring.tag(corr) else {
        return;
    };
    let mut n = 0usize;
    let mut failed = false;
    match MemOp::from_u8(tag & TAG_OP) {
        _ if tag & TAG_NOREPLY != 0 => {}
        Some(op @ (MemOp::Get | MemOp::Gets)) => {
            let key = held
                .as_ref()
                .and_then(|k| k.key.get(..k.len as usize))
                .unwrap_or(&[]);
            if tag & TAG_MORE != 0 {
                encode_reply(reply, &mut n, op, key, result, revision, body);
            } else {
                encode_get_answer(
                    reply,
                    &mut n,
                    op == MemOp::Gets,
                    key,
                    result,
                    revision,
                    body,
                );
            }
            failed = reply[..n].starts_with(b"SERVER_ERROR");
        }
        Some(op) => encode_reply(reply, &mut n, op, &[], result, revision, body),
        None => {}
    }
    slot.fill_reply(corr, &reply[..n], failed);
}

// ── Large values read back ────────────────────────────────────────────

/// Read back the large value a `get`'s answer names (`body`, its manifest)
/// through a free session: `false` when none is free.
fn lg_expand(
    anchor: &mut AnchorState,
    slot_idx: usize,
    corr: u64,
    revision: u64,
    body: &[u8],
) -> bool {
    let Some(i) = anchor.lg.iter().position(|l| l.corr == 0) else {
        return false;
    };
    let conn_id = anchor.slots[slot_idx].conn_id;
    let l = &mut anchor.lg[i];
    l.corr = LG_UNSENT;
    l.slot_idx = slot_idx;
    l.conn_id = conn_id;
    l.get_corr = corr;
    l.revision = revision;
    l.since_ms = unsafe { dev_millis(&*anchor.syscalls) };
    let act = l.session.expand(
        types::KV_OP_GET,
        &[],
        types::KV_RESULT_MANIFEST,
        body,
        &mut l.send,
        &mut l.out,
    );
    lg_act(anchor, i, act);
    true
}

/// Carry out what session `i` asks: its next exchange, or its answer.
fn lg_act(anchor: &mut AnchorState, i: usize, act: Result<kv_large::Act, kv_large::LargeError>) {
    match act {
        Ok(kv_large::Act::Send(op, n)) => lg_send(anchor, i, op, n),
        Ok(kv_large::Act::Done(result, n)) => lg_finish(anchor, i, result, n),
        Err(kv_large::LargeError::Overflow) => lg_finish(anchor, i, types::KV_RESULT_TOO_LARGE, 0),
        Ok(kv_large::Act::AsIs) | Err(_) => lg_finish(anchor, i, types::KV_RESULT_INTERNAL, 0),
    }
}

/// Send session `i`'s exchange (`op`, its `send[..n]`); with no room it
/// waits for [`lg_step`].
fn lg_send(anchor: &mut AnchorState, i: usize, op: u8, n: usize) {
    let corr = anchor.next_corr();
    let body = anchor.lg[i].send;
    let body = body.get(..n).unwrap_or(&[]);
    let sent = send_request(anchor, corr, LG_CHUNK_CONN, REQ_SERIALIZABLE, op, body);
    let l = &mut anchor.lg[i];
    if sent == Sent::Yes {
        l.corr = corr;
    } else {
        l.corr = LG_UNSENT;
        l.unsent_op = op;
        l.unsent_len = n;
    }
}

/// A reply to session `i`'s exchange.
fn lg_reply(anchor: &mut AnchorState, i: usize, result: u8, body: &[u8]) {
    let l = &mut anchor.lg[i];
    let act = l
        .session
        .reply(&[], &[], result, body, &mut l.send, &mut l.out);
    lg_act(anchor, i, act);
}

/// Answer session `i`'s command with `out[..n]`, and free the session. A
/// connection gone meanwhile is answered by no one.
fn lg_finish(anchor: &mut AnchorState, i: usize, result: u8, n: usize) {
    let l = &mut anchor.lg[i];
    l.corr = 0;
    l.session.reset();
    let (slot_idx, conn_id) = (l.slot_idx, l.conn_id);
    let (corr, revision) = (l.get_corr, l.revision);
    if anchor.slots[slot_idx].conn_id == conn_id {
        let mut out = [0u8; LG_OUT];
        let n = n.min(LG_OUT);
        out[..n].copy_from_slice(&anchor.lg[i].out[..n]);
        answer(anchor, slot_idx, corr, result, revision, &out[..n]);
    }
}

/// Each step: send what waited for room, abandon reads that never came
/// back, and give freed sessions to parked answers. Reports each read's
/// stall deadline to `w`.
fn lg_step(anchor: &mut AnchorState, w: &mut Wake) {
    flush_outq(anchor);
    if anchor.lg.iter().any(|l| l.corr != 0) {
        let now = w.now();
        for i in 0..LG_SESSIONS {
            let l = &anchor.lg[i];
            if l.corr == 0 {
                continue;
            }
            if now.saturating_sub(l.since_ms) > LG_STALL_MS {
                lg_finish(anchor, i, types::KV_RESULT_INTERNAL, 0);
            } else if l.corr == LG_UNSENT {
                let (op, n) = (l.unsent_op, l.unsent_len);
                lg_send(anchor, i, op, n);
            }
        }
        for l in anchor.lg.iter() {
            if l.corr != 0 {
                w.after(l.since_ms, LG_STALL_MS + 1);
            }
        }
    }
    while anchor.lg.iter().any(|l| l.corr == 0) {
        let Some(p) = anchor.park.front() else {
            break;
        };
        let slot_idx = p[0] as usize;
        let conn_id = u16::from_le_bytes([p[1], p[2]]);
        let mut word = [0u8; 8];
        word.copy_from_slice(&p[3..11]);
        let corr = u64::from_le_bytes(word);
        word.copy_from_slice(&p[11..19]);
        let revision = u64::from_le_bytes(word);
        let mut body = [0u8; PARK_BYTES];
        let n = p.len() - PARK_HEAD;
        body[..n].copy_from_slice(&p[PARK_HEAD..]);
        anchor.park.pop();
        if anchor.slots[slot_idx].conn_id == conn_id {
            let _ = lg_expand(anchor, slot_idx, corr, revision, &body[..n]);
        }
    }
}

// ── NET-side handling ─────────────────────────────────────────────────

/// Take the frames waiting on `net_in`: true when the budget, not an empty
/// channel or an owed close, stopped it.
unsafe fn poll_net_in(anchor: &mut AnchorState) -> bool {
    let sys = anchor.syscalls;
    if anchor.net_in < 0 || sys.is_null() {
        return false;
    }
    // Nothing more is read while a close is owed: the channel that has no
    // room for it would have none for the next (its drain steps the
    // module again).
    if !anchor.owed_close.settled(&*sys, anchor.net_out) {
        return false;
    }
    // Several frames a step: a client emits multiple TCP segments per
    // logical command (header line, value, trailing CRLF).
    const PER_TICK_NET_BUDGET: u32 = 32;
    for _ in 0..PER_TICK_NET_BUDGET {
        let poll = ((*sys).channel_poll)(anchor.net_in, POLL_IN);
        if poll <= 0 || (poll as u32) & POLL_IN == 0 {
            return false;
        }
        let Some((msg_type, payload_len)) = read_envelope(
            &mut anchor.net_inbox,
            &*sys,
            anchor.net_in,
            &mut anchor.scratch[..SCRATCH_BUF_SIZE],
        ) else {
            return false;
        };
        // Out of `scratch`, which the handlers below build frames in.
        let mut tmp = [0u8; SCRATCH_BUF_SIZE];
        tmp[..payload_len].copy_from_slice(&anchor.scratch[..payload_len]);
        dispatch_net_frame(anchor, msg_type, &tmp[..payload_len]);
        if !anchor.owed_close.settled(&*sys, anchor.net_out) {
            return false;
        }
    }
    true
}

/// One frame from the network. `net_in` is broadcast to every anchor, so a
/// frame is this anchor's only by its port (BOUND and ACCEPTED carry
/// `[conn_id:u16 LE][local_port:u16 LE]`) or by a connection it holds.
unsafe fn dispatch_net_frame(anchor: &mut AnchorState, msg_type: u8, payload: &[u8]) {
    if payload.len() < CONN_ID_LEN {
        return;
    }
    let id = conn_id(payload);
    let ours =
        payload.len() < 4 || u16::from_le_bytes([payload[2], payload[3]]) == anchor.listen_port;
    match msg_type {
        NET_MSG_BOUND => {
            if anchor.phase == AnchorPhase::WaitBound && ours {
                anchor.phase = AnchorPhase::Listening;
            }
        }
        NET_MSG_ACCEPTED => {
            if ours && !anchor.alloc_slot(id) {
                let net_out = anchor.net_out;
                anchor.owed_close.close(&*anchor.syscalls, net_out, id);
            }
        }
        NET_MSG_DATA => {
            if let Some(idx) = anchor.find_slot(id) {
                handle_client_data(anchor, idx, &payload[CONN_ID_LEN..]);
            }
        }
        // An error for a connection of another module on the channel (a
        // peer dial that failed) is not this anchor's: it keeps listening.
        NET_MSG_CLOSED | NET_MSG_ERROR => {
            if let Some(idx) = anchor.find_slot(id) {
                if msg_type == NET_MSG_CLOSED && conn_close::peer_finished(payload) {
                    anchor.slots[idx].peer_done = true;
                    return;
                }
                anchor.free_slot(idx);
                let net_out = anchor.net_out;
                anchor.owed_close.close(&*anchor.syscalls, net_out, id);
            }
        }
        _ => {}
    }
}

unsafe fn net_send_bind(anchor: &mut AnchorState) -> bool {
    let sys = anchor.syscalls;
    if sys.is_null() || anchor.net_out < 0 {
        return false;
    }
    let port = abi::contracts::net::net_proto::bind(anchor.listen_port, 0);
    net_write_frame(
        &*sys,
        anchor.net_out,
        NET_CMD_BIND,
        port.as_ptr(),
        port.len(),
        anchor.scratch.as_mut_ptr(),
        SCRATCH_BUF_SIZE,
    ) > 0
}

/// Send slot `idx`'s pending bytes: `false` when the channel had no room.
unsafe fn net_send_data(anchor: &mut AnchorState, idx: usize) -> bool {
    let (sys, net_out) = (anchor.syscalls, anchor.net_out);
    if sys.is_null() || net_out < 0 {
        return false;
    }
    let AnchorState { slots, scratch, .. } = anchor;
    let slot = &slots[idx];
    let data = &slot.send_buf[..slot.send_len];
    let payload_len = CONN_ID_LEN + data.len();
    scratch[0] = NET_CMD_SEND;
    scratch[1..NET_FRAME_HDR].copy_from_slice(&(payload_len as u16).to_le_bytes());
    scratch[NET_FRAME_HDR..NET_FRAME_HDR + CONN_ID_LEN]
        .copy_from_slice(&slot.conn_id.to_le_bytes());
    scratch[NET_FRAME_HDR + CONN_ID_LEN..][..data.len()].copy_from_slice(data);
    let total = NET_FRAME_HDR + payload_len;
    ((*sys).channel_write)(net_out, scratch.as_mut_ptr(), total) == total as i32
}

/// Take received bytes and run the commands they complete. The buffer holds
/// one command at its bound: more than it has room for is taken a piece at
/// a time, as the commands before it are used.
fn handle_client_data(anchor: &mut AnchorState, slot_idx: usize, data: &[u8]) {
    let mut rest = data;
    while !rest.is_empty() {
        let slot = &mut anchor.slots[slot_idx];
        if slot.phase == SlotPhase::Closing {
            // Nothing after a `quit`, or on a connection that failed, is run.
            return;
        }
        let n = rest.len().min(RECV_BUF_SIZE - slot.recv_len);
        if n == 0 {
            slot.push_reply(b"SERVER_ERROR receive buffer full\r\n");
            slot.phase = SlotPhase::Closing;
            return;
        }
        let (now, later) = rest.split_at(n);
        slot.recv_buf[slot.recv_len..slot.recv_len + n].copy_from_slice(now);
        slot.recv_len += n;
        rest = later;
        process_slot(anchor, slot_idx);
    }
}

/// Run the whole commands in a slot's receive buffer, while there is room to
/// issue each; the rest wait for [`resume_paused`].
fn process_slot(anchor: &mut AnchorState, slot_idx: usize) {
    loop {
        let slot = &mut anchor.slots[slot_idx];
        slot.paused = false;
        let skip = slot.swallow.min(slot.recv_len - slot.recv_at);
        slot.swallow -= skip;
        slot.recv_at += skip;
        if slot.phase == SlotPhase::Closing || slot.recv_at >= slot.recv_len {
            break;
        }
        if !slot.ring.has_room() {
            slot.drain();
            if !slot.ring.has_room() {
                slot.paused = true;
                break;
            }
        }
        match run_one(anchor, slot_idx) {
            Ran::Used(n) => anchor.slots[slot_idx].recv_at += n,
            Ran::Partial => break,
            Ran::Wait => {
                anchor.slots[slot_idx].paused = true;
                break;
            }
        }
    }
    // What is left moves down once, not after every command.
    let slot = &mut anchor.slots[slot_idx];
    if slot.recv_at > 0 {
        slot.recv_buf.copy_within(slot.recv_at..slot.recv_len, 0);
        slot.recv_len -= slot.recv_at;
        slot.recv_at = 0;
    }
}

/// Run the commands that waited for room, starting one connection on from
/// the last pass: each is first in turn.
fn resume_paused(anchor: &mut AnchorState) {
    for n in 0..MAX_CONNS {
        let i = (anchor.resume_at + n) % MAX_CONNS;
        if anchor.slots[i].paused {
            process_slot(anchor, i);
        }
    }
    anchor.resume_at = (anchor.resume_at + 1) % MAX_CONNS;
}

/// Milliseconds a connection's next reply may be awaited before the
/// connection is closed: the response was lost (a router drop, a
/// force-settle). Set well above the slowest legitimate op; restarted on
/// every release.
const STALL_MS: u64 = 8192;

/// Send each connection's replies, and close the ones that are done. A
/// Closing slot is closed once every reply it owes has gone out, and is
/// kept until the close itself is written. Reports to `w` a stall's
/// deadline, and the next pass when replies were left to send or a
/// release made room a paused connection waits for.
unsafe fn flush_slots(anchor: &mut AnchorState, w: &mut Wake) {
    let now = w.now();
    for i in 0..MAX_CONNS {
        let conn_id = anchor.slots[i].conn_id;
        if conn_id == SLOT_FREE {
            continue;
        }
        // Release replies, then send, while each round sends something.
        let mut rounds = 0;
        let mut released = false;
        loop {
            if rounds == 4 {
                w.again();
                break;
            }
            rounds += 1;
            released |= anchor.slots[i].drain();
            if anchor.slots[i].send_len == 0 || !net_send_data(anchor, i) {
                break;
            }
            anchor.slots[i].send_len = 0;
        }
        let slot = &mut anchor.slots[i];
        w.again_if(released && slot.paused);
        if slot.ring.head_waiting() {
            if slot.stall_since_ms == 0 {
                slot.stall_since_ms = now.max(1);
            } else if now.saturating_sub(slot.stall_since_ms) > STALL_MS {
                slot.fail();
                slot.stall_since_ms = 0;
            }
            if slot.stall_since_ms != 0 {
                w.after(slot.stall_since_ms, STALL_MS + 1);
            }
        } else {
            slot.stall_since_ms = 0;
        }
        if (slot.phase == SlotPhase::Closing || (slot.peer_done && !slot.paused))
            && slot.send_len == 0
            && slot.ring.is_empty()
            && !anchor.syscalls.is_null()
            && conn_close::send_close(&*anchor.syscalls, anchor.net_out, conn_id)
        {
            anchor.free_slot(i);
        }
    }
}

// ── Module ABI ────────────────────────────────────────────────────────

fluxor_rt::module_facts! {
    state: AnchorState,
    records: [in 0 NET_IN_ACCEPTS_RECORD = SCRATCH_BUF_SIZE, out 0 NET_OUT_MAX_RECORD = NET_FRAME_HDR + CONN_ID_LEN + SEND_BUF_SIZE],
}

#[no_mangle]
#[link_section = ".text.module_new"]
pub extern "C" fn module_new(
    in_chan: i32,
    out_chan: i32,
    _ctrl_chan: i32,
    params: *const u8,
    params_len: usize,
    state: *mut u8,
    state_size: usize,
    syscalls: *const c_void,
) -> i32 {
    if state.is_null() || syscalls.is_null() {
        return -1;
    }
    if state_size < core::mem::size_of::<AnchorState>() {
        return -1;
    }
    let sys_ptr = syscalls.cast::<SyscallTable>();
    let anchor = unsafe { &mut *state.cast::<AnchorState>() };
    anchor.init(sys_ptr);
    if !params.is_null() && params_len >= 4 {
        unsafe { parse_tlv(anchor, params, params_len) };
    }
    // Manifest ports: in net_in[0], routed_in[1]; out net_out[0], kv_out[1].
    anchor.net_in = in_chan;
    anchor.net_out = out_chan;
    unsafe {
        let sys = &*sys_ptr;
        anchor.routed_in = dev_channel_port(sys, 0, 1);
        anchor.kv_out = dev_channel_port(sys, 1, 1);
    }
    0
}

#[no_mangle]
#[link_section = ".text.module_step"]
pub extern "C" fn module_step(state: *mut u8) -> StepReturn {
    if state.is_null() {
        return StepReturn::error(-1);
    }
    let anchor = unsafe { &mut *state.cast::<AnchorState>() };
    unsafe {
        if anchor.syscalls.is_null() {
            return StepReturn::Continue;
        }
        let sys = &*anchor.syscalls;
        let mut w = Wake::new(dev_millis(sys));
        if anchor.phase == AnchorPhase::Init && net_send_bind(anchor) {
            anchor.phase = AnchorPhase::WaitBound;
        }
        w.again_if(poll_net_in(anchor));
        w.again_if(poll_kv_in(anchor));
        lg_step(anchor, &mut w);
        resume_paused(anchor);
        flush_slots(anchor, &mut w);

        // Emit module-scope counters on the telemetry ring while it is
        // collected.
        if telemetry::counters_due(sys, w.now(), &mut anchor.counters_ms) {
            telemetry::emit_counters(
                sys,
                &[anchor.cmd_get, anchor.cmd_set, anchor.total_connections],
            );
        }
        if let Some(at) = telemetry::counters_next_ms(sys, anchor.counters_ms) {
            w.at(at);
        }
        w.arm(sys);
    }
    StepReturn::Continue
}
