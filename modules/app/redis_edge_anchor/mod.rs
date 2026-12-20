//! redis_edge_anchor — RESP2 stream anchor for Redis-compatible clients.
//!
//! Continuity classes:
//! - Command traffic (GET, SET, DEL, INCR, …): `drain_only`. Sticky
//!   routing is an optimisation, not a guarantee; CAS correctness comes
//!   from `kv_state_worker` revision fences, not connection continuity.
//! - Pub/sub: `edge_anchored`. A subscriber connection is a
//!   SessionCtrlV1 session whose subscription state lives in
//!   `pubsub_worker` and can be handed off to a standby without the
//!   subscriber missing messages.
//!
//! ## What this module owns
//!
//! - TCP bind + accept against foundation/ip (NET_CMD_BIND /
//!   NET_MSG_BOUND / NET_MSG_ACCEPTED).
//! - Per-connection slot table with RESP2 parser state. Replies leave in
//!   the order their commands were issued (`edge_queue::ReplyRing`),
//!   inline ones included. RESP3 negotiation via HELLO is recognised; framing is
//!   RESP2.
//! - Inline session commands: PING, ECHO, QUIT, COMMAND, CLIENT, HELLO,
//!   AUTH, SELECT, RESET. AUTH validates against the configured
//!   `requirepass` param (empty => open server); until it has, only
//!   AUTH, HELLO, QUIT and RESET run. MULTI and its family are refused.
//! - The pub/sub session layer (`psa`): it mints a session for a
//!   subscriber connection, forwards SUBSCRIBE / PUBLISH to the serving
//!   `pubsub_worker`, relays the worker's message pushes back to the
//!   client, and relays a handoff between the active worker and a
//!   standby. The transport, the RESP codec and the ingress hold buffer
//!   stay here.
//!
//! ## What this module forwards
//!
//! Every non-inline command (GET, SET, DEL, INCR, MGET, …) is wrapped
//! in a `MSG_KV_REQUEST` envelope on `kv_out`. Responses arrive on
//! `kv_in` as `MSG_KV_RESPONSE` naming the slot and the command's
//! `corr_id`; the anchor RESP-encodes the result into that command's
//! place in the slot's replies, and ships it via NET_CMD_SEND. Two
//! commands take several exchanges: an EXISTS of several keys one for
//! each, their counts added up (`Gather`), and a KEYS one for each page
//! (`ScanJob`).

#![no_std]
#![allow(
    clippy::not_unsafe_ptr_arg_deref,
    reason = "redis_edge_anchor's module_new and module_step dereference the state, params and \
              syscall-table pointers the runtime hands them; their validity is the module \
              ABI's contract, which also fixes their signatures"
)]
#![allow(
    clippy::duplicate_mod,
    reason = "redis_edge_anchor reaches types.rs through more than one mount: its own and a \
              mounted core's, which must agree on one set of types"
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

#[path = "../../common/redis_codec.rs"]
pub mod redis_codec;

#[path = "../../common/conn_close.rs"]
pub mod conn_close;
#[path = "../../common/edge_queue.rs"]
pub mod edge_queue;

#[path = "../../common/pubsub_core.rs"]
pub mod pubsub_core;

#[path = "../../common/telemetry.rs"]
pub mod telemetry;

#[path = "../../common/session_anchor.rs"]
pub mod session_anchor;

#[path = "../../common/envelope.rs"]
pub mod envelope;

#[path = "../../../target/fluxor/clustor-common/wake.rs"]
pub mod wake;
use wake::Wake;
#[path = "../../common/secret_param.rs"]
pub mod secret_param;
use envelope::{read_envelope, Inbox, ENVELOPE_HDR};

use edge_queue::{Fill, FrameQueue, ReplyRing};
use redis_codec::{
    allowed_unauthenticated, enc_array_header, enc_bulk, enc_error, enc_integer, enc_line_text,
    enc_null_bulk, enc_raw, enc_simple_str, eq_ascii_ci, filter_scan, itoa, parse_i64, parse_one,
    scan_pattern, Argv, Built, ParseStep, ReplyShape,
};
use session_anchor::session_core::session_ctrl as sc;
use session_anchor::session_core::{session_app_id, CLASS_PUBSUB};
use session_anchor::{AnchorAction, SessionAnchor, Target};

/// Write one `[msg][len:2 LE][payload…]` envelope to `chan`.
unsafe fn write_env(sys: *const SyscallTable, chan: i32, msg: u8, payload: &[u8]) -> bool {
    if sys.is_null() || chan < 0 || payload.len() > u16::MAX as usize {
        return false;
    }
    let mut buf = [0u8; SCRATCH_BUF_SIZE + 3];
    let total = 3 + payload.len();
    if total > buf.len() {
        return false;
    }
    buf[0] = msg;
    buf[1] = (payload.len() & 0xFF) as u8;
    buf[2] = ((payload.len() >> 8) & 0xFF) as u8;
    buf[3..total].copy_from_slice(payload);
    ((*sys).channel_write)(chan, buf.as_mut_ptr(), total) == total as i32
}

/// A `SessionAnchor` sink over the two worker control channels.
macro_rules! ps_sink {
    ($a:expr) => {{
        let sys = $a.syscalls;
        let c0 = $a.pubsub_out;
        let c1 = $a.pubsub_out2;
        move |t: Target, m: u8, p: &[u8]| -> bool {
            let chan = match t {
                Target::Worker(w) => {
                    if w == 0 {
                        c0
                    } else if w == 1 {
                        c1
                    } else {
                        -1
                    }
                }
                Target::Directory => -1,
            };
            unsafe { write_env(sys, chan, m, p) }
        }
    }};
}

use types::PROTO_REDIS;
use wire::{MSG_KV_REQUEST, MSG_KV_RESPONSE};
use wire::{
    MSG_PUBSUB_CTRL, MSG_PUBSUB_MSG, MSG_PUBSUB_PUBLISH, MSG_PUBSUB_PUBLISHED,
    PUBSUB_CTRL_PSUBSCRIBE, PUBSUB_CTRL_PUNSUBSCRIBE, PUBSUB_CTRL_SUBSCRIBE,
    PUBSUB_CTRL_UNSUBSCRIBE, PUBSUB_KIND_MESSAGE, PUBSUB_KIND_PMESSAGE, PUBSUB_KIND_PSUBSCRIBE,
    PUBSUB_KIND_PUNSUBSCRIBE, PUBSUB_KIND_SUBSCRIBE, PUBSUB_KIND_UNSUBSCRIBE,
};

// ── NET protocol constants (foundation/ip Stream Surface v1) ──────────
//
// The SDK's Stream Surface contract, reached through the `abi` mount.

use abi::contracts::net::net_proto::{
    conn_id, CMD_BIND as NET_CMD_BIND, CMD_SEND as NET_CMD_SEND, CONN_ID_LEN,
    MSG_ACCEPTED as NET_MSG_ACCEPTED, MSG_BOUND as NET_MSG_BOUND, MSG_CLOSED as NET_MSG_CLOSED,
    MSG_DATA as NET_MSG_DATA, MSG_ERROR as NET_MSG_ERROR,
};

// ── Per-slot capacities ───────────────────────────────────────────────

/// Active client slots. Sized for the bare-metal Pi 5 deployment
/// (`configs/bare-metal-pi5.yaml`) where concurrent client connection
/// count is the throughput axis. 64 slots × ~8 KiB per slot ≈ 512 KiB
/// of state arena — comfortable for the 8 GB Pi 5.
const MAX_CONNS: usize = 64;

/// Per-slot recv buffer (partial RESP frames accumulate here): a command
/// carrying a value at the point protocols' bound (`kv_large::VALUE_MAX`)
/// with its key and framing arrives whole.
const RECV_BUF_SIZE: usize = kv_large::VALUE_MAX + 1024;

/// Per-slot send buffer (RESP-encoded responses awaiting wire delivery).
/// A reply longer than it streams through it, in pieces.
const SEND_BUF_SIZE: usize = 4096;

/// Scratch for NET_CMD frames and KV envelopes: every envelope the
/// router writes (`wire::FRAME_PAYLOAD_MAX`) is read whole into it — one
/// it could not hold would be discarded, and its command never answered —
/// and a command body built from a whole recv buffer fits it.
const SCRATCH_BUF_SIZE: usize = RECV_BUF_SIZE + 32;
const _: () = assert!(SCRATCH_BUF_SIZE >= wire::FRAME_PAYLOAD_MAX);

/// Room one reply is rendered into: a store answer at its bound (a
/// `KV_RESPONSE_BODY_MAX` page of keys, an expanded large value), every
/// element framed — RESP framing at most doubles an element's
/// length-prefixed form — so a rendering never stops part-way (a reply
/// cut mid-array is one its client waits on forever).
const RENDER_MAX: usize = 2 * max_usize(wire::KV_RESPONSE_BODY_MAX, RLG_OUT) + 64;

const fn max_usize(a: usize, b: usize) -> usize {
    if a > b {
        a
    } else {
        b
    }
}

// `MAX_ARGS` (the per-command argv cap) lives in `redis_codec.rs`
// alongside the parser that enforces it. The anchor's pubsub caps below
// are anchor-specific session state and stay here.

/// PubSub subscription cap per slot.
const MAX_SUBS: usize = 16;

const DEFAULT_LISTEN_PORT: u16 = 6379;
const DEFAULT_TENANT: u32 = 0;

/// Max configured `requirepass` length. 128 bytes covers redis password
/// conventions with room to spare.
const REQUIREPASS_MAX: usize = 128;

fluxor_rt::define_params! {
    AnchorState;

    // TCP port the anchor binds for RESP clients. Overridable so
    // multi-replica localhost bring-up (L2: 3× fluxor-linux, one
    // anchor each) doesn't collide on 6379.
    1, listen_port, u16, 6379
        => |s, d, len| { s.listen_port = p_u16(d, len, 0, 6379); };

    // Server password (redis `requirepass`). Empty => no auth required
    // (open/anonymous). When set, unauthenticated conns get NOAUTH on
    // every command except AUTH/HELLO/QUIT/RESET, and AUTH validates
    // against it in constant time.
    2, requirepass, blob, 0
        => |s, d, len| {
            // One entry of the self-delimiting blob: kept whole or
            // refused at construction (`secret_param`).
            let entry = core::slice::from_raw_parts(d, len);
            s.secret.take(&mut s.requirepass, entry);
        };
}

/// u16 conn-id sentinel: the ip stack's ids are monotone u16s, so
/// 0xFFFF is unreachable long before the tables bind.
const SLOT_FREE: u16 = 0xFFFF;

// ── Per-connection reply order ────────────────────────────────────────
//
// The router completes independent commands of one connection out of order
// (its per-key dependency barrier keeps only dependent ones in sequence),
// so each command takes its place in the slot's `ReplyRing` as it is
// issued and replies leave from the head only.

/// Replies one connection may be owed at once. The command loop forwards
/// a whole receive burst before any response drains; a pipeline deeper
/// than this waits, unparsed, in the receive buffer.
const RO_DEPTH: usize = 256;

/// Bytes a connection's replies hold while they wait: for an earlier
/// reply, or for room in `send_buf`. Holds
/// every large-value answer that can complete out of order (one per
/// session, each up to a whole reply) and room for the rest; an answer
/// that still finds no room is answered BUSY (retryable) in its place.
const RO_ARENA: usize = RLG_SESSIONS * (RLG_OUT + 64) + RENDER_MAX;
/// Commands at once whose answer is several exchanges' counts added up: a
/// PUBLISH (a count from each pub/sub worker) or an EXISTS of several keys.
const GATHERS: usize = 16;
/// `SCAN … MATCH` and `KEYS` commands at once.
const SCAN_JOBS: usize = 4;
/// Longest pattern one keeps.
const PATTERN_MAX: usize = 256;
/// The keys a KEYS answers, framed: one reply, with its array header.
const KEYS_OUT: usize = RENDER_MAX - 64;

// ── Slot ──────────────────────────────────────────────────────────────

#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Eq)]
enum SlotPhase {
    Open = 0,
    Closing = 1,
}

#[repr(C)]
struct Slot {
    conn_id: u16,
    phase: SlotPhase,
    protocol: u8,
    auth: u8,

    db_index: u16,
    tenant: u32,

    in_pubsub: bool,
    sub_count: u16,
    /// SessionCtrlV1 app id for this connection's pub/sub session
    /// (0 = not attached). `session_id = [anchor_id][pubsub_session]`.
    pubsub_session: u64,

    recv_buf: [u8; RECV_BUF_SIZE],
    recv_len: usize,

    send_buf: [u8; SEND_BUF_SIZE],
    send_len: usize,

    /// Bytes of `recv_buf` already parsed.
    recv_at: usize,
    /// Whole commands wait in `recv_buf` for the ring to have room.
    paused: bool,
    /// The peer has finished sending. What it asked for is answered, then
    /// the connection is closed.
    peer_done: bool,

    ring: ReplyRing<RO_DEPTH, RO_ARENA>,
    /// Since when (`dev_millis`) the next reply owed has been awaited
    /// without any release (0: it is not awaited). A lost response would
    /// otherwise stall the connection for good; past [`RO_STALL_MS`] it is
    /// closed.
    ro_stall_since_ms: u64,
}

impl Slot {
    /// The received bytes not yet parsed: what an `Argv`'s views index.
    fn recv(&self) -> &[u8] {
        self.recv_buf
            .get(self.recv_at..self.recv_len)
            .unwrap_or(&[])
    }

    /// The state a RESET returns to, and a new connection starts in.
    fn reset_session(&mut self) {
        self.protocol = 2;
        self.auth = 0;
        self.db_index = 0;
        self.tenant = DEFAULT_TENANT;
        self.in_pubsub = false;
        self.sub_count = 0;
        self.pubsub_session = 0;
    }

    /// Back to a free slot.
    fn reset(&mut self) {
        self.reset_session();
        self.conn_id = SLOT_FREE;
        self.phase = SlotPhase::Open;
        self.recv_at = 0;
        self.recv_len = 0;
        self.paused = false;
        self.peer_done = false;
        self.send_len = 0;
        self.ring.reset();
        self.ro_stall_since_ms = 0;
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
            self.ro_stall_since_ms = 0;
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

    /// The reply to the command `corr`, in its place. One whose command is
    /// not awaited here (of a connection since gone) is dropped.
    fn fill_reply(&mut self, corr: u64, reply: &[u8]) {
        if self.ring.fill(corr, reply, false) != Fill::NoRoom {
            return;
        }
        self.drain();
        if self.ring.fill(corr, reply, false) == Fill::NoRoom
            && self
                .ring
                .fill(corr, b"-BUSY reply backlog full, retry\r\n", false)
                == Fill::NoRoom
        {
            self.fail();
        }
    }
}

/// A reply being rendered. Every reply fits whole (`RENDER_MAX`).
struct Reply {
    buf: [u8; RENDER_MAX],
    len: usize,
}

impl Reply {
    fn clear(&mut self) {
        self.len = 0;
    }
    fn bytes(&self) -> &[u8] {
        self.buf.get(..self.len).unwrap_or(&[])
    }
    fn raw(&mut self, b: &[u8]) {
        let _ = enc_raw(&mut self.buf, &mut self.len, b);
    }
    fn text(&mut self, b: &[u8]) {
        let _ = enc_line_text(&mut self.buf, &mut self.len, b);
    }
    fn error(&mut self, b: &[u8]) {
        let _ = enc_error(&mut self.buf, &mut self.len, b);
    }
    fn simple(&mut self, b: &[u8]) {
        let _ = enc_simple_str(&mut self.buf, &mut self.len, b);
    }
    fn integer(&mut self, n: i64) {
        let _ = enc_integer(&mut self.buf, &mut self.len, n);
    }
    fn bulk(&mut self, b: &[u8]) {
        let _ = enc_bulk(&mut self.buf, &mut self.len, b);
    }
    fn null(&mut self) {
        let _ = enc_null_bulk(&mut self.buf, &mut self.len);
    }
    fn array(&mut self, n: i64) {
        let _ = enc_array_header(&mut self.buf, &mut self.len, n);
    }
}

/// Constant-time byte-slice equality. Used for password comparison so a
/// match doesn't leak position-of-first-difference timing. Differing
/// lengths are unequal (and compared in constant time within `a`).
fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for i in 0..a.len() {
        diff |= a[i] ^ b[i];
    }
    diff == 0
}

/// True iff `pass` matches the configured `requirepass`. Always false
/// when no password is configured — an unconfigured server has no valid
/// AUTH credential (callers gate on `requirepass_len` for open access).
fn requirepass_matches(anchor: &AnchorState, pass: &[u8]) -> bool {
    let n = anchor.requirepass_len as usize;
    n != 0 && ct_eq(pass, &anchor.requirepass[..n])
}

// ── Anchor ────────────────────────────────────────────────────────────

#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Eq)]
enum AnchorPhase {
    Init = 0,
    WaitBound = 1,
    Listening = 2,
}

/// Subscriber sessions the anchor can front.
const PS_MAX: usize = 64;

/// One command answered with the sum of several exchanges' counts. Its
/// place in the reply order is held under `corr`, its exchanges are
/// `corr..corr + span`.
#[derive(Clone, Copy)]
struct Gather {
    active: bool,
    slot: usize,
    corr: u64,
    span: u64,
    remaining: u8,
    count: i64,
    /// The first exchange's refusal, which answers the command
    /// (`KV_RESULT_OK`: none).
    refusal: u8,
}

impl Gather {
    const fn free() -> Self {
        Self {
            active: false,
            slot: 0,
            corr: 0,
            span: 0,
            remaining: 0,
            count: 0,
            refusal: types::KV_RESULT_OK,
        }
    }
}

/// A SCAN or KEYS whose keys are filtered by a pattern as each page comes
/// back; a KEYS asks for pages until the last.
struct ScanJob {
    active: bool,
    slot: usize,
    /// The command's place in the reply order.
    ro_corr: u64,
    /// The page being read.
    corr: u64,
    keys: bool,
    pattern: [u8; PATTERN_MAX],
    pattern_len: usize,
    count: usize,
    len: usize,
    out: [u8; KEYS_OUT],
}

#[repr(C)]
struct AnchorState {
    syscalls: *const SyscallTable,

    // Ports — discovered in module_new via dev_channel_port.
    net_in: i32,
    net_out: i32,
    kv_in: i32,
    kv_out: i32,
    auth_request_out: i32,
    auth_decision_in: i32,
    /// Pub/sub worker channels (SessionCtrlV1 + MSG_PUBSUB_*). Worker 0
    /// is the one new subscriber sessions attach to; worker 1 is the
    /// standby a handoff moves sessions onto.
    pubsub_out: i32,
    pubsub_in: i32,
    pubsub_out2: i32,
    pubsub_in2: i32,
    /// MSG_SESSION_RELOCATE from session_relocator.
    relocate_in: i32,
    /// Each input's envelope reading (`common/envelope.rs`).
    net_inbox: Inbox,
    kv_inbox: Inbox,
    pubsub_inbox: Inbox,
    pubsub_inbox2: Inbox,
    relocate_inbox: Inbox,

    listen_port: u16,
    phase: AnchorPhase,
    _pad0: u8,

    server_conn_id: u16,
    _pad1: [u8; 3],

    corr_seq: u64,
    /// Monotonic pub/sub session ids (app-id half of the session id).
    pubsub_seq: u64,
    /// This anchor's 8-byte SessionCtrlV1 identity.
    anchor_id: [u8; 8],
    /// The session layer for subscriber connections: identity, the
    /// worker each is bound to, and the handoff relay that moves one
    /// between workers without dropping the subscriber.
    psa: SessionAnchor<PS_MAX>,
    gathers: [Gather; GATHERS],
    scans: [ScanJob; SCAN_JOBS],
    /// The close the network channel has not taken.
    owed_close: conn_close::OwedClose,

    // Configured AUTH password (redis `requirepass`). `requirepass_len`
    // == 0 means no auth is required and the server is open to
    // anonymous clients. See `handle_auth`.
    requirepass: [u8; REQUIREPASS_MAX],
    requirepass_len: u8,
    /// The `requirepass` param's bytes as they arrive; a secret that cannot be
    /// kept whole (longer than `REQUIREPASS_MAX`) refuses the anchor at
    /// construction.
    secret: secret_param::SecretTake,
    _pad2: [u8; 7],

    // Monotonic counters emitted on the telemetry ring at
    // `telemetry::COUNTERS_PERIOD_MS`; ids follow the manifest `[observability]
    // metrics` order (0=commands, 1=forwarded, 2=net_errors,
    // 3=auth_failures).
    m_commands: u64,
    m_forwarded: u64,
    m_net_errors: u64,
    m_auth_failures: u64,
    /// `dev_millis` of the last module-scope counter emit.
    counters_ms: u64,

    slots: [Slot; MAX_CONNS],
    /// Outbound envelopes are built here; an inbound envelope is read
    /// whole into it (header room, then the payload).
    scratch: [u8; ENVELOPE_HDR + SCRATCH_BUF_SIZE],
    /// A reply rendered before it takes its place in its slot's ring.
    reply: Reply,
    /// Commands carried through the large-value layer, one envelope for
    /// their exchanges, and a reply waiting for a session.
    lg: [RLgSlot; RLG_SESSIONS],
    lg_env: [u8; 3 + wire::KV_REQUEST_PAYLOAD_MAX],
    /// Answers holding a large value that found every session busy, in
    /// order, each `[slot:1][conn:2][ro_corr:8][op:1][result:1][body]`.
    park: FrameQueue<PARK_BYTES>,
    /// Requests `kv_out` had no room for, in order: every request goes
    /// behind them, so a large value's chunks and its write reach the store
    /// in the order the connection sent them.
    outq: FrameQueue<OUTQ_BYTES>,
    /// Cuts a large value into its chunks, as the command is sent.
    uploader: kv_large::Uploader,
}

// ── Large values ──────────────────────────────────────────────────────

/// Answers holding a large value expanded at once (GET, MGET, GETSET);
/// one that finds every session busy is parked.
const RLG_SESSIONS: usize = 4;
/// Requests waiting for room on `kv_out`, in bytes: a burst of large
/// values' chunks.
const OUTQ_BYTES: usize = 65536;
/// A command's op body, as `forward_to_router` builds it.
const RLG_BODY: usize = SCRATCH_BUF_SIZE - 64;
/// The body marked, and each exchange sent.
const RLG_WORK: usize = kv_large::mark_room(RLG_BODY);
/// An answer's body, expanded: one value at the point protocols' bound
/// (`kv_large::VALUE_MAX`), or an MGET's values together within it. A
/// larger one is answered `ERR value too large`, never cut.
const RLG_OUT: usize = kv_large::VALUE_MAX + 64;
/// A session's exchange waiting for room on `kv_out`.
const LG_UNSENT: u64 = 1;
/// The conn byte of chunk exchanges: no slot index is this. Content is
/// immutable, so they take no connection's order and no read fence.
const LG_CHUNK_CONN: u8 = u8::MAX;
/// A session that has not finished in this long is abandoned; its reply
/// is an error.
const LG_STALL_MS: u64 = 30_000;

struct RLgSlot {
    session: kv_large::Session,
    /// The exchange in flight; [`LG_UNSENT`] waiting; 0 = free.
    corr: u64,
    slot_idx: usize,
    conn_id: u16,
    /// The reorder-ring entry the answer fills.
    ro_corr: u64,
    tenant: u32,
    consistency: u8,
    since_ms: u64,
    unsent_op: u8,
    unsent_len: usize,
    req_len: usize,
    req: [u8; RLG_BODY],
    work: [u8; RLG_WORK],
    send: [u8; RLG_WORK],
    out: [u8; RLG_OUT],
}

/// Answers waiting for a session, in bytes. Replies keep flowing while
/// they wait (the sessions' own fetches come back on the same channel).
const PARK_BYTES: usize = 32768;
/// A parked answer's head: slot, connection, reorder entry, op, result.
const PARK_HEAD: usize = 1 + 2 + 8 + 1 + 1;

impl AnchorState {
    fn init(&mut self, syscalls: *const SyscallTable) {
        self.syscalls = syscalls;
        self.net_in = -1;
        self.net_out = -1;
        self.kv_in = -1;
        self.kv_out = -1;
        self.auth_request_out = -1;
        self.auth_decision_in = -1;
        self.pubsub_out = -1;
        self.pubsub_in = -1;
        self.pubsub_out2 = -1;
        self.pubsub_in2 = -1;
        self.relocate_in = -1;
        self.net_inbox = Inbox::new();
        self.kv_inbox = Inbox::new();
        self.pubsub_inbox = Inbox::new();
        self.pubsub_inbox2 = Inbox::new();
        self.relocate_inbox = Inbox::new();

        self.listen_port = DEFAULT_LISTEN_PORT;
        self.phase = AnchorPhase::Init;
        self._pad0 = 0;
        self.server_conn_id = 0;
        self._pad1 = [0; 3];
        self.corr_seq = 0;
        self.pubsub_seq = 0;
        self.anchor_id = [0; 8];
        self.gathers = [Gather::free(); GATHERS];
        for j in self.scans.iter_mut() {
            j.active = false;
        }
        self.owed_close = conn_close::OwedClose::new();
        self.reply.clear();
        // psa is (re)initialised in module_new once anchor_id and the
        // wired worker set are known.
        self.requirepass = [0; REQUIREPASS_MAX];
        self.requirepass_len = 0;
        self.secret = secret_param::SecretTake::new();
        self._pad2 = [0; 7];
        self.m_commands = 0;
        self.m_forwarded = 0;
        self.m_net_errors = 0;
        self.m_auth_failures = 0;
        self.counters_ms = 0;

        for slot in self.slots.iter_mut() {
            slot.reset();
        }
        for l in self.lg.iter_mut() {
            l.corr = 0;
            l.session.reset();
        }
        self.park.reset();
        self.outq.reset();
    }

    fn alloc_slot(&mut self, conn_id: u16) -> Option<usize> {
        for (i, slot) in self.slots.iter_mut().enumerate() {
            if slot.conn_id == SLOT_FREE {
                slot.reset();
                slot.conn_id = conn_id;
                return Some(i);
            }
        }
        None
    }

    fn find_slot(&self, conn_id: u16) -> Option<usize> {
        for (i, slot) in self.slots.iter().enumerate() {
            if slot.conn_id == conn_id {
                return Some(i);
            }
        }
        None
    }

    /// End the slot's pub/sub session, if it has one.
    fn detach_pubsub(&mut self, idx: usize) {
        let app = self.slots[idx].pubsub_session;
        if app == 0 {
            return;
        }
        if let Some(sess) = self.psa.find_app(CLASS_PUBSUB, app) {
            let mut sink = ps_sink!(self);
            self.psa.detach(sess, sc::DETACH_CLIENT_GONE, &mut sink);
        }
        self.slots[idx].pubsub_session = 0;
    }

    fn free_slot(&mut self, idx: usize) {
        if idx >= MAX_CONNS {
            return;
        }
        // A subscriber that drops takes its pub/sub session with it.
        self.detach_pubsub(idx);
        for g in self.gathers.iter_mut().filter(|g| g.slot == idx) {
            g.active = false;
        }
        for j in self.scans.iter_mut().filter(|j| j.slot == idx) {
            j.active = false;
        }
        self.slots[idx].reset();
    }

    fn next_corr(&mut self) -> u64 {
        // Top byte = protocol id. Each anchor namespaces its own
        // corr_id range so the shared router inflight table (keyed by
        // full u64) can't collide across anchors. PROTO_REDIS = 0x02
        // → ids land in 0x02_00_00_00_00_00_00_01 .. 0x02_FF_FF_FF_FF_FF_FF_FF.
        self.corr_seq = self.corr_seq.wrapping_add(1);
        if self.corr_seq == 0 {
            self.corr_seq = 1;
        }
        (u64::from(PROTO_REDIS) << 56) | (self.corr_seq & 0x00FF_FFFF_FFFF_FFFF)
    }
}

// ── Command dispatch ──────────────────────────────────────────────────

#[derive(Clone, Copy, PartialEq, Eq)]
enum Dispatch {
    /// The reply, if any, is in `anchor.reply`; the caller gives it its
    /// place.
    Handled,
    /// The command has taken its place in the reply order, and its reply
    /// fills it later.
    Forwarded,
}

/// Copy the command name (capped at 32 bytes) out of recv_buf so the
/// dispatcher can drop the recv_buf borrow before mutating the slot.
fn copy_cmd_name(slot: &Slot, argv: &Argv) -> ([u8; 32], usize) {
    let name = argv.arg(slot.recv(), 0);
    let mut out = [0u8; 32];
    let len = name.len().min(32);
    out[..len].copy_from_slice(&name[..len]);
    (out, len)
}

/// Refuse a command with `text`.
fn refuse(anchor: &mut AnchorState, text: &[u8]) -> Dispatch {
    anchor.reply.error(text);
    Dispatch::Handled
}

fn dispatch(anchor: &mut AnchorState, slot_idx: usize, argv: &Argv) -> Dispatch {
    anchor.reply.clear();
    if argv.count == 0 {
        return Dispatch::Handled;
    }
    anchor.m_commands += 1;

    let (cmd_buf, cmd_len) = copy_cmd_name(&anchor.slots[slot_idx], argv);
    let cmd = &cmd_buf[..cmd_len];

    // Ahead of every command, whoever answers it.
    if anchor.requirepass_len > 0
        && anchor.slots[slot_idx].auth != 1
        && !allowed_unauthenticated(cmd)
    {
        return refuse(anchor, b"NOAUTH Authentication required.");
    }

    // Inline session commands.
    if eq_ascii_ci(cmd, b"PING") {
        if argv.count >= 2 {
            let AnchorState { slots, reply, .. } = anchor;
            reply.bulk(argv.arg(slots[slot_idx].recv(), 1));
        } else {
            anchor.reply.simple(b"PONG");
        }
        return Dispatch::Handled;
    }
    if eq_ascii_ci(cmd, b"ECHO") {
        if argv.count < 2 {
            return refuse(anchor, b"ERR wrong number of arguments for 'echo'");
        }
        let AnchorState { slots, reply, .. } = anchor;
        reply.bulk(argv.arg(slots[slot_idx].recv(), 1));
        return Dispatch::Handled;
    }
    if eq_ascii_ci(cmd, b"QUIT") {
        // Closed once this and every reply owed before it has gone out.
        anchor.reply.simple(b"OK");
        anchor.slots[slot_idx].phase = SlotPhase::Closing;
        return Dispatch::Handled;
    }
    if eq_ascii_ci(cmd, b"COMMAND") {
        anchor.reply.array(0);
        return Dispatch::Handled;
    }
    if eq_ascii_ci(cmd, b"CLIENT") {
        return handle_client(anchor, slot_idx, argv);
    }
    if eq_ascii_ci(cmd, b"HELLO") {
        return handle_hello(anchor, slot_idx, argv);
    }
    if eq_ascii_ci(cmd, b"AUTH") {
        return handle_auth(anchor, slot_idx, argv);
    }
    if eq_ascii_ci(cmd, b"SELECT") {
        return handle_select(anchor, slot_idx, argv);
    }
    if eq_ascii_ci(cmd, b"RESET") {
        // The session starts over; the replies owed and the commands
        // received behind this one stand.
        anchor.detach_pubsub(slot_idx);
        anchor.slots[slot_idx].reset_session();
        anchor.reply.simple(b"RESET");
        return Dispatch::Handled;
    }
    if eq_ascii_ci(cmd, b"MULTI")
        || eq_ascii_ci(cmd, b"EXEC")
        || eq_ascii_ci(cmd, b"DISCARD")
        || eq_ascii_ci(cmd, b"WATCH")
        || eq_ascii_ci(cmd, b"UNWATCH")
    {
        // The anchor runs each command as it arrives and has no
        // transaction to queue commands into; answering `QUEUED` and then
        // `EXEC` would tell a client that writes happened that never did.
        // A client needing several writes applied together uses the etcd
        // `Txn` or a SQL transaction.
        anchor.reply.raw(b"-ERR ");
        anchor.reply.text(cmd);
        anchor
            .reply
            .raw(b" is not supported: this server runs no Redis transactions\r\n");
        return Dispatch::Handled;
    }
    if eq_ascii_ci(cmd, b"LATTICE.RELOCATE") {
        // Ops / test hook: drain the current active pub/sub worker onto
        // the standby. `session_relocator` drives this from a placement
        // event in production; this makes it triggerable from a client.
        let target: u8 = if argv.count >= 2 {
            parse_i64(argv.arg(anchor.slots[slot_idx].recv(), 1)).unwrap_or(1) as u8
        } else {
            1
        };
        if !anchor.psa.relocate(target) {
            return refuse(
                anchor,
                b"ERR relocation refused: one is in progress or the target is not wired",
            );
        }
        anchor.reply.simple(b"OK");
        return Dispatch::Handled;
    }
    if eq_ascii_ci(cmd, b"LATTICE.RELOCATING") {
        // Ops / test hook: 1 while a relocation is moving sessions.
        anchor.reply.integer(i64::from(anchor.psa.relocating()));
        return Dispatch::Handled;
    }
    if eq_ascii_ci(cmd, b"LATTICE.RELOCATED") {
        // Ops / test hook: relocations completed, and the last one's
        // sessions moved and stayed.
        anchor.reply.array(3);
        anchor.reply.integer(i64::from(anchor.psa.relocations));
        anchor.reply.integer(i64::from(anchor.psa.last_moved));
        anchor.reply.integer(i64::from(anchor.psa.last_stayed));
        return Dispatch::Handled;
    }
    if eq_ascii_ci(cmd, b"PUBLISH") {
        return handle_publish(anchor, slot_idx, argv);
    }
    if eq_ascii_ci(cmd, b"SUBSCRIBE")
        || eq_ascii_ci(cmd, b"PSUBSCRIBE")
        || eq_ascii_ci(cmd, b"UNSUBSCRIBE")
        || eq_ascii_ci(cmd, b"PUNSUBSCRIBE")
    {
        return handle_subscribe_family(anchor, slot_idx, cmd, argv);
    }
    if eq_ascii_ci(cmd, b"EXISTS") && argv.count > 2 {
        return forward_exists(anchor, slot_idx, argv);
    }
    forward_to_router(anchor, slot_idx, cmd, argv)
}

fn handle_client(anchor: &mut AnchorState, slot_idx: usize, argv: &Argv) -> Dispatch {
    if argv.count < 2 {
        return refuse(anchor, b"ERR wrong number of arguments for 'client'");
    }
    let AnchorState { slots, reply, .. } = anchor;
    let slot = &slots[slot_idx];
    let sub = argv.arg(slot.recv(), 1);
    if eq_ascii_ci(sub, b"GETNAME") {
        reply.null();
    } else if eq_ascii_ci(sub, b"SETNAME")
        || eq_ascii_ci(sub, b"NO-EVICT")
        || eq_ascii_ci(sub, b"NO-TOUCH")
        || eq_ascii_ci(sub, b"REPLY")
    {
        reply.simple(b"OK");
    } else if eq_ascii_ci(sub, b"ID") {
        reply.integer(i64::from(slot.conn_id));
    } else {
        reply.error(b"ERR unknown CLIENT subcommand");
    }
    Dispatch::Handled
}

fn handle_hello(anchor: &mut AnchorState, slot_idx: usize, argv: &Argv) -> Dispatch {
    // `HELLO [protover [AUTH username password] [SETNAME name]]`. Without
    // an AUTH clause the connection keeps the authentication it has.
    let mut new_protocol = anchor.slots[slot_idx].protocol;
    let mut proto_bad = false;
    let mut auth_ok = anchor.requirepass_len == 0 || anchor.slots[slot_idx].auth == 1;
    let mut offered = false;
    {
        let recv = anchor.slots[slot_idx].recv();
        // protover is optional; only validated when it parses numeric.
        if let Some(n) = parse_i64(argv.arg(recv, 1)) {
            if n == 2 || n == 3 {
                new_protocol = n as u8;
            } else {
                proto_bad = true;
            }
        }
        let mut i = 2usize;
        while i < argv.count as usize {
            if eq_ascii_ci(argv.arg(recv, i), b"AUTH") && i + 2 < argv.count as usize {
                offered = true;
                auth_ok = anchor.requirepass_len == 0
                    || requirepass_matches(anchor, argv.arg(recv, i + 2));
                i += 3;
                continue;
            }
            i += 1;
        }
    }

    if proto_bad {
        return refuse(anchor, b"NOPROTO unsupported protocol version");
    }
    if !auth_ok && !offered {
        return refuse(
            anchor,
            b"NOAUTH HELLO must be called with the client already authenticated, otherwise the HELLO <proto> AUTH <user> <pass> option can be used to authenticate the client and select the RESP protocol version at the same time",
        );
    }
    if !auth_ok {
        anchor.m_auth_failures += 1;
        return refuse(
            anchor,
            b"WRONGPASS invalid username-password pair or user is disabled.",
        );
    }

    let AnchorState { slots, reply, .. } = anchor;
    let slot = &mut slots[slot_idx];
    slot.protocol = new_protocol;
    slot.auth = 1;

    reply.array(7 * 2);
    reply.bulk(b"server");
    reply.bulk(b"lattice");
    reply.bulk(b"version");
    reply.bulk(b"0.2.0");
    reply.bulk(b"proto");
    reply.integer(i64::from(new_protocol));
    reply.bulk(b"id");
    reply.integer(i64::from(slot.conn_id));
    reply.bulk(b"mode");
    reply.bulk(b"standalone");
    reply.bulk(b"role");
    reply.bulk(b"master");
    reply.bulk(b"modules");
    reply.array(0);
    Dispatch::Handled
}

/// `AUTH password` or `AUTH username password`. Validates against the
/// configured `requirepass` in constant time. Matches real-redis
/// semantics: an unconfigured server rejects AUTH outright rather than
/// silently accepting any password. Username, if supplied, is ignored —
/// single-password auth only; ACL users are handled by `auth_manager`.
fn handle_auth(anchor: &mut AnchorState, slot_idx: usize, argv: &Argv) -> Dispatch {
    if argv.count < 2 {
        return refuse(anchor, b"ERR wrong number of arguments for 'auth' command");
    }
    if anchor.requirepass_len == 0 {
        return refuse(
            anchor,
            b"ERR Client sent AUTH, but no password is set. Did you mean AUTH <username> <password>?",
        );
    }
    // Password is the final argument (`AUTH pass` or `AUTH user pass`).
    let pass = argv.arg(anchor.slots[slot_idx].recv(), argv.count as usize - 1);
    if !requirepass_matches(anchor, pass) {
        anchor.m_auth_failures += 1;
        return refuse(
            anchor,
            b"WRONGPASS invalid username-password pair or user is disabled.",
        );
    }
    anchor.slots[slot_idx].auth = 1;
    anchor.reply.simple(b"OK");
    Dispatch::Handled
}

fn handle_select(anchor: &mut AnchorState, slot_idx: usize, argv: &Argv) -> Dispatch {
    if argv.count < 2 {
        return refuse(anchor, b"ERR wrong number of arguments for 'select'");
    }
    let Some(idx) = parse_i64(argv.arg(anchor.slots[slot_idx].recv(), 1)) else {
        return refuse(anchor, b"ERR invalid DB index");
    };
    if !(0..=15).contains(&idx) {
        return refuse(anchor, b"ERR DB index is out of range");
    }
    anchor.slots[slot_idx].db_index = idx as u16;
    anchor.reply.simple(b"OK");
    Dispatch::Handled
}

// ── SessionCtrlV1 pub/sub session layer ───────────────────────────────
//
// A subscriber connection is a session (`session_id =
// [anchor_id:8][conn_generation:8]`), fronted by `SessionAnchor`. The
// anchor keeps the transport and the RESP codec; `pubsub_worker` owns
// the subscription list and the PUBLISH match, so a subscriber survives
// a worker move (the handoff relay lives in `SessionAnchor`). Command
// traffic (GET/SET/…) on the same connection is not a session and stays
// drain_only.

/// Number of wired pub/sub workers (1 or 2).
fn ps_worker_count(anchor: &AnchorState) -> u8 {
    let mut n = 0u8;
    if anchor.pubsub_out >= 0 {
        n += 1;
    }
    if anchor.pubsub_out2 >= 0 {
        n += 1;
    }
    n
}

/// Attach a pub/sub session for this connection if it has none, and
/// return its `app_id` (0 when no worker is wired).
fn ensure_pubsub_session(anchor: &mut AnchorState, slot_idx: usize) -> u64 {
    if anchor.pubsub_out < 0 {
        return 0;
    }
    if anchor.slots[slot_idx].pubsub_session == 0 {
        anchor.pubsub_seq = anchor.pubsub_seq.wrapping_add(1);
        if anchor.pubsub_seq == 0 {
            anchor.pubsub_seq = 1;
        }
        let app = anchor.pubsub_seq;
        let conn_id = anchor.slots[slot_idx].conn_id;
        let mut sink = ps_sink!(anchor);
        // Every session taken (or no worker active): the connection keeps
        // none, and its next SUBSCRIBE tries again.
        if anchor
            .psa
            .attach(CLASS_PUBSUB, app, conn_id, 0, &mut sink)
            .is_ok()
        {
            anchor.slots[slot_idx].pubsub_session = app;
        }
    }
    anchor.slots[slot_idx].pubsub_session
}

/// Forward a SUBSCRIBE-family command to the subscriber's worker via
/// the session layer. The worker's per-channel acks (delivered as
/// `MSG_PUBSUB_MSG`) drive the RESP reply, so the anchor emits none.
fn handle_subscribe_family(
    anchor: &mut AnchorState,
    slot_idx: usize,
    cmd: &[u8],
    argv: &Argv,
) -> Dispatch {
    let is_sub = eq_ascii_ci(cmd, b"SUBSCRIBE") || eq_ascii_ci(cmd, b"PSUBSCRIBE");
    let is_psub = eq_ascii_ci(cmd, b"PSUBSCRIBE") || eq_ascii_ci(cmd, b"PUNSUBSCRIBE");
    let ctrl = if is_sub {
        if is_psub {
            PUBSUB_CTRL_PSUBSCRIBE
        } else {
            PUBSUB_CTRL_SUBSCRIBE
        }
    } else if is_psub {
        PUBSUB_CTRL_PUNSUBSCRIBE
    } else {
        PUBSUB_CTRL_UNSUBSCRIBE
    };
    let n_names = (argv.count as usize).saturating_sub(1);
    if is_sub && n_names == 0 {
        // The worker acknowledges names: with none there would be no reply.
        return refuse(anchor, b"ERR wrong number of arguments for 'subscribe'");
    }

    // No worker wired: keep the connection usable with a local ack
    // (non-durable subscription, but the connection still works).
    if anchor.pubsub_out < 0 {
        return local_subscribe_ack(anchor, slot_idx, is_sub, is_psub, argv);
    }
    let recv = anchor.slots[slot_idx].recv();
    if (1..=n_names).any(|i| argv.arg(recv, i).len() > pubsub_core::SUB_NAME_MAX) {
        return refuse(anchor, b"ERR channel or pattern name too long");
    }

    let app = ensure_pubsub_session(anchor, slot_idx);
    let Some(sess) = anchor.psa.find_app(CLASS_PUBSUB, app) else {
        if !is_sub {
            // Nothing subscribed: answered as a connection with no
            // subscriptions is.
            return local_subscribe_ack(anchor, slot_idx, is_sub, is_psub, argv);
        }
        return refuse(anchor, b"ERR no pub/sub session is free; try again later");
    };

    // MSG_PUBSUB_CTRL: [session_header:20 (stamped by forward)]
    //                  [ctrl:1][count:1] then names. Every name an `Argv`
    // holds, at its bound, fits.
    const CTRL_MAX: usize =
        sc::SESSION_HEADER + 2 + redis_codec::MAX_ARGS * (2 + pubsub_core::SUB_NAME_MAX);
    const _: () = assert!(CTRL_MAX <= pubsub_core::FRAME_MAX);
    let mut body = [0u8; CTRL_MAX];
    let mut end = sc::SESSION_HEADER; // forward overwrites the header
    body[end] = ctrl;
    body[end + 1] = n_names as u8;
    end += 2;
    for i in 1..=n_names {
        let name = argv.arg(anchor.slots[slot_idx].recv(), i);
        body[end..end + 2].copy_from_slice(&(name.len() as u16).to_le_bytes());
        end += 2;
        body[end..end + name.len()].copy_from_slice(name);
        end += name.len();
    }
    let mut sink = ps_sink!(anchor);
    if !anchor
        .psa
        .forward(sess, MSG_PUBSUB_CTRL, &body[..end], &mut sink)
    {
        // The worker's channel refused it: the worker's acks are the
        // reply, so none would come — answered here instead.
        return refuse(anchor, b"ERR pub/sub worker busy; try again later");
    }
    if is_sub {
        anchor.slots[slot_idx].in_pubsub = true;
    }
    Dispatch::Handled
}

/// Local (worker-less) subscribe acknowledgement — kept only for graphs
/// that do not wire a pub/sub worker.
fn local_subscribe_ack(
    anchor: &mut AnchorState,
    slot_idx: usize,
    is_sub: bool,
    is_psub: bool,
    argv: &Argv,
) -> Dispatch {
    let AnchorState { slots, reply, .. } = anchor;
    let slot = &mut slots[slot_idx];
    for i in 1..argv.count as usize {
        if is_sub {
            slot.sub_count = slot.sub_count.saturating_add(1).min(MAX_SUBS as u16);
        } else {
            slot.sub_count = slot.sub_count.saturating_sub(1);
        }
        let kind: &[u8] = if is_sub {
            if is_psub {
                b"psubscribe"
            } else {
                b"subscribe"
            }
        } else if is_psub {
            b"punsubscribe"
        } else {
            b"unsubscribe"
        };
        reply.array(3);
        reply.bulk(kind);
        reply.bulk(argv.arg(slot.recv(), i));
        reply.integer(i64::from(slot.sub_count));
    }
    slot.in_pubsub = slot.sub_count > 0;
    Dispatch::Handled
}

/// Take the command's place in the reply order, filled with the sum of the
/// `expected` answers its exchanges `corr..corr + span` bring. `false`:
/// every `Gather` is taken.
fn gather_begin(
    anchor: &mut AnchorState,
    slot_idx: usize,
    corr: u64,
    span: u64,
    expected: u8,
) -> bool {
    let Some(g) = anchor.gathers.iter_mut().find(|g| !g.active) else {
        return false;
    };
    if !anchor.slots[slot_idx].ring.reserve(corr, 0, false) {
        return false;
    }
    *g = Gather {
        active: true,
        slot: slot_idx,
        corr,
        span,
        remaining: expected,
        count: 0,
        refusal: types::KV_RESULT_OK,
    };
    true
}

/// The answer to one exchange of a gathered command: its count, or the
/// result that refused it. `false`: `corr` is no gathered command's.
fn gather_answer(anchor: &mut AnchorState, corr: u64, count: Result<i64, u8>) -> bool {
    let AnchorState {
        gathers,
        slots,
        reply,
        ..
    } = anchor;
    let Some(g) = gathers
        .iter_mut()
        .find(|g| g.active && corr.wrapping_sub(g.corr) < g.span)
    else {
        return false;
    };
    match count {
        Ok(n) => g.count += n,
        Err(result) if g.refusal == types::KV_RESULT_OK => g.refusal = result,
        Err(_) => {}
    }
    g.remaining = g.remaining.saturating_sub(1);
    if g.remaining == 0 {
        g.active = false;
        let total = g.count.to_le_bytes();
        let (result, body): (u8, &[u8]) = if g.refusal == types::KV_RESULT_OK {
            (types::KV_RESULT_INTEGER, &total)
        } else {
            (g.refusal, &[])
        };
        answer(&mut slots[g.slot], reply, g.corr, result, body);
    }
    true
}

/// Broadcast a PUBLISH to every wired worker (a subscriber may sit on
/// either during a handoff) and reserve an ordered reply slot for the
/// summed receiver count.
fn handle_publish(anchor: &mut AnchorState, slot_idx: usize, argv: &Argv) -> Dispatch {
    if argv.count != 3 {
        return refuse(anchor, b"ERR wrong number of arguments for 'publish'");
    }
    if ps_worker_count(anchor) == 0 {
        anchor.reply.integer(0);
        return Dispatch::Handled;
    }
    let corr = anchor.next_corr();
    // [corr:8][channel_len:2][channel][message_len:2][message]
    let mut env = [0u8; pubsub_core::FRAME_MAX];
    let recv = anchor.slots[slot_idx].recv();
    let (channel, message) = (argv.arg(recv, 1), argv.arg(recv, 2));
    if channel.len() + message.len() > pubsub_core::PUBLISH_MAX {
        return refuse(anchor, b"ERR message too large");
    }
    env[..8].copy_from_slice(&corr.to_le_bytes());
    let mut end = 8usize;
    for field in [channel, message] {
        env[end..end + 2].copy_from_slice(&(field.len() as u16).to_le_bytes());
        end += 2;
        env[end..end + field.len()].copy_from_slice(field);
        end += field.len();
    }
    if !anchor.gathers.iter().any(|g| !g.active) {
        return refuse(anchor, b"BUSY too many commands in flight, retry");
    }

    let sys = anchor.syscalls;
    let mut sent = 0u8;
    for chan in [anchor.pubsub_out, anchor.pubsub_out2] {
        if chan >= 0 && unsafe { write_env(sys, chan, MSG_PUBSUB_PUBLISH, &env[..end]) } {
            sent += 1;
        }
    }
    if sent == 0 {
        return refuse(anchor, b"BUSY pubsub worker backpressured");
    }
    // A `Gather` is free and the ring has room (`process_slot` dispatches
    // nothing without it).
    let _ = gather_begin(anchor, slot_idx, corr, 1, sent);
    Dispatch::Forwarded
}

/// EXISTS over several keys: one op for each key, since each key may be
/// another range's, and the counts added up (a key named twice counts
/// twice, as Redis counts it).
fn forward_exists(anchor: &mut AnchorState, slot_idx: usize, argv: &Argv) -> Dispatch {
    if anchor.kv_out < 0 {
        return refuse(anchor, b"ERR router not wired");
    }
    if !anchor.gathers.iter().any(|g| !g.active) {
        return refuse(anchor, b"BUSY too many commands in flight, retry");
    }
    let keys = argv.count as usize - 1;
    let tenant = anchor.slots[slot_idx].tenant;
    let mut first = 0u64;
    for i in 1..=keys {
        // Consecutive: nothing else takes one in between.
        let corr = anchor.next_corr();
        if i == 1 {
            first = corr;
        }
        let AnchorState { slots, scratch, .. } = anchor;
        let key = argv.arg(slots[slot_idx].recv(), i);
        let Some(total) = put_request_head(
            scratch,
            corr,
            tenant,
            slot_idx as u8,
            types::REQ_SERIALIZABLE,
            types::KV_OP_EXISTS,
            2 + key.len(),
        ) else {
            return refuse(anchor, b"ERR key too long");
        };
        scratch[REQ_BODY..REQ_BODY + 2].copy_from_slice(&(key.len() as u16).to_le_bytes());
        scratch[REQ_BODY + 2..total].copy_from_slice(key);
        if !kv_write(anchor, Frame::Scratch(total)) {
            // The answers to those already sent find nothing waiting.
            return refuse(anchor, b"BUSY router backpressured");
        }
    }
    let _ = gather_begin(anchor, slot_idx, first, keys as u64, keys as u8);
    anchor.m_forwarded += 1;
    Dispatch::Forwarded
}

/// Drain one envelope from worker `worker_idx`'s reply channel.
unsafe fn poll_pubsub_worker(anchor: &mut AnchorState, worker_idx: u8) -> bool {
    let chan = if worker_idx == 0 {
        anchor.pubsub_in
    } else {
        anchor.pubsub_in2
    };
    if chan < 0 {
        return false;
    }
    let sys = anchor.syscalls;
    if sys.is_null() {
        return false;
    }
    let poll = ((*sys).channel_poll)(chan, POLL_IN);
    if poll <= 0 || (poll as u32) & POLL_IN == 0 {
        return false;
    }
    let inbox = if worker_idx == 0 {
        &mut anchor.pubsub_inbox
    } else {
        &mut anchor.pubsub_inbox2
    };
    let Some((mt, len)) = read_envelope(inbox, &*sys, chan, &mut anchor.scratch) else {
        return false;
    };
    if len == 0 {
        return true;
    }
    if mt == MSG_PUBSUB_PUBLISHED {
        handle_published(anchor, len);
    } else if mt == MSG_PUBSUB_MSG {
        deliver_pubsub_msg(anchor, len);
    } else if (0x70..=0x9F).contains(&mt) {
        // SessionCtrlV1 frame from this worker: drive the handoff relay.
        let mut tmp = [0u8; SCRATCH_BUF_SIZE];
        tmp[..len].copy_from_slice(&anchor.scratch[..len]);
        let mut sink = ps_sink!(anchor);
        let action = anchor.psa.on_frame(worker_idx, mt, &tmp[..len], &mut sink);
        if let AnchorAction::Detached(_) | AnchorAction::Lost(_) = action {
            // The session ended: clear the client slot that still names it.
            for sl in anchor.slots.iter_mut() {
                if sl.conn_id != SLOT_FREE
                    && sl.pubsub_session != 0
                    && anchor
                        .psa
                        .find_app(CLASS_PUBSUB, sl.pubsub_session)
                        .is_none()
                {
                    sl.pubsub_session = 0;
                    sl.in_pubsub = false;
                }
            }
        }
    }
    true
}

/// A worker's receiver count for a broadcast PUBLISH.
fn handle_published(anchor: &mut AnchorState, len: usize) {
    if len < 12 {
        return;
    }
    let mut corr = [0u8; 8];
    corr.copy_from_slice(&anchor.scratch[..8]);
    let mut count = [0u8; 4];
    count.copy_from_slice(&anchor.scratch[8..12]);
    let _ = gather_answer(
        anchor,
        u64::from_le_bytes(corr),
        Ok(i64::from(u32::from_le_bytes(count))),
    );
}

/// RESP-encode a `MSG_PUBSUB_MSG` push and append it to the subscriber
/// connection named by its session id.
fn deliver_pubsub_msg(anchor: &mut AnchorState, len: usize) {
    const HEAD: usize = sc::SESSION_HEADER + 1 + 4;
    let AnchorState {
        scratch,
        slots,
        reply,
        psa,
        ..
    } = anchor;
    let Some(msg) = scratch.get(..len).filter(|m| m.len() >= HEAD) else {
        return;
    };
    let mut sid = [0u8; 16];
    sid.copy_from_slice(&msg[..16]);
    let app = session_app_id(&sid);
    let kind = msg[sc::SESSION_HEADER];
    let c = &msg[sc::SESSION_HEADER + 1..HEAD];
    let count = u32::from_le_bytes([c[0], c[1], c[2], c[3]]);
    let field = |at: usize| -> Option<&[u8]> {
        let n = u16::from_le_bytes([*msg.get(at)?, *msg.get(at + 1)?]) as usize;
        msg.get(at + 2..at + 2 + n)
    };
    let Some(channel) = field(HEAD) else {
        return;
    };
    let at = HEAD + 2 + channel.len();
    let Some(pattern) = field(at) else {
        return;
    };
    let Some(message) = field(at + 2 + pattern.len()) else {
        return;
    };

    // Count the relay so the delivery cursor matches the worker's
    // out_produced at the next handoff.
    if let Some(sess) = psa.find_app(CLASS_PUBSUB, app) {
        psa.relayed(sess);
    }
    let Some(slot) = slots
        .iter_mut()
        .find(|s| s.conn_id != SLOT_FREE && s.pubsub_session == app)
    else {
        return;
    };
    if slot.phase == SlotPhase::Closing {
        return;
    }

    reply.clear();
    let (label, arity): (&[u8], i64) = match kind {
        PUBSUB_KIND_SUBSCRIBE => (b"subscribe", 3),
        PUBSUB_KIND_UNSUBSCRIBE => (b"unsubscribe", 3),
        PUBSUB_KIND_PSUBSCRIBE => (b"psubscribe", 3),
        PUBSUB_KIND_PUNSUBSCRIBE => (b"punsubscribe", 3),
        PUBSUB_KIND_MESSAGE => (b"message", 3),
        PUBSUB_KIND_PMESSAGE => (b"pmessage", 4),
        _ => return,
    };
    if arity == 3 && kind != PUBSUB_KIND_MESSAGE && count == pubsub_core::SUB_REFUSED {
        reply.error(b"ERR too many subscriptions on this connection");
        slot.push_reply(reply.bytes());
        return;
    }
    reply.array(arity);
    reply.bulk(label);
    if kind == PUBSUB_KIND_PMESSAGE {
        reply.bulk(pattern);
    }
    reply.bulk(channel);
    if kind == PUBSUB_KIND_MESSAGE || kind == PUBSUB_KIND_PMESSAGE {
        reply.bulk(message);
    } else {
        reply.integer(i64::from(count));
        slot.sub_count = count as u16;
        if count == 0 {
            slot.in_pubsub = false;
        }
    }
    // Behind the replies owed. A subscriber that does not read what it
    // subscribed to outgrows its ring and is closed.
    slot.push_reply(reply.bytes());
}

/// Drain one operator relocation command and drive the session handoff.
unsafe fn poll_relocate_in(anchor: &mut AnchorState) -> bool {
    if anchor.relocate_in < 0 {
        return false;
    }
    let sys = anchor.syscalls;
    if sys.is_null() {
        return false;
    }
    let poll = ((*sys).channel_poll)(anchor.relocate_in, POLL_IN);
    if poll <= 0 || (poll as u32) & POLL_IN == 0 {
        return false;
    }
    let Some((mt, len)) = read_envelope(
        &mut anchor.relocate_inbox,
        &*sys,
        anchor.relocate_in,
        &mut anchor.scratch,
    ) else {
        return false;
    };
    // MSG_SESSION_RELOCATE: [target_worker:1]
    if mt == wire::MSG_SESSION_RELOCATE && len >= 1 {
        let target = anchor.scratch[0];
        let _ = anchor.psa.relocate(target);
    }
    true
}

/// Drive the session handoff machine at the clock `w` measures from, and
/// report its next deadline.
fn ps_step(anchor: &mut AnchorState, w: &mut Wake) {
    if ps_worker_count(anchor) == 0 {
        return;
    }
    let mut sink = ps_sink!(anchor);
    let _ = anchor.psa.step(&mut sink);
    if let Some(at) = anchor.psa.next_due_ms() {
        w.at(at);
    }
}

// ── Router envelope builder ───────────────────────────────────────────

/// `MSG_KV_REQUEST`'s head:
/// `[corr:8][proto:1][tenant:4][conn:1][consistency:1][op:1][body_len:2]`.
const REQ_HEAD: usize = 8 + 1 + 4 + 1 + 1 + 1 + 2;
/// Where a request frame's op body starts.
const REQ_BODY: usize = ENVELOPE_HDR + REQ_HEAD;

/// Write the envelope and head of a request whose op body is `body_len`
/// bytes, which the caller puts at [`REQ_BODY`]: the frame's length, or
/// `None` when it is longer than `out` or than the router carries (it would
/// drop one longer, and the command would never be answered).
///
/// `conn` is this anchor's SLOT INDEX (a caller-chosen routing slot the
/// router echoes) — not the net connection id, which is a u16 and does not
/// fit the byte.
fn put_request_head(
    out: &mut [u8],
    corr: u64,
    tenant: u32,
    conn: u8,
    consistency: u8,
    op: u8,
    body_len: usize,
) -> Option<usize> {
    let payload = REQ_HEAD + body_len;
    let total = ENVELOPE_HDR + payload;
    if total > out.len() || payload > wire::KV_REQUEST_PAYLOAD_MAX {
        return None;
    }
    out[0] = MSG_KV_REQUEST;
    out[1..3].copy_from_slice(&(payload as u16).to_le_bytes());
    out[3..11].copy_from_slice(&corr.to_le_bytes());
    out[11] = PROTO_REDIS;
    out[12..16].copy_from_slice(&tenant.to_le_bytes());
    out[16] = conn;
    out[17] = consistency;
    out[18] = op;
    out[19..21].copy_from_slice(&(body_len as u16).to_le_bytes());
    Some(total)
}

fn forward_to_router(
    anchor: &mut AnchorState,
    slot_idx: usize,
    cmd: &[u8],
    argv: &Argv,
) -> Dispatch {
    if anchor.kv_out < 0 {
        return refuse(anchor, b"ERR router not wired");
    }

    let mut body = [0u8; RLG_BODY];
    let recv = anchor.slots[slot_idx].recv();
    let shape = ReplyShape::of(recv, cmd, argv);
    let built = redis_codec::build_op_body(recv, cmd, argv, &mut body);
    let (op, consistency, body_len) = match built {
        Built::Ok {
            op,
            consistency,
            body_len,
        } => (op, consistency, body_len),
        Built::BadArgs(msg) => return refuse(anchor, msg),
        Built::Unknown => {
            anchor.reply.raw(b"-ERR unknown command '");
            anchor.reply.text(cmd);
            anchor.reply.raw(b"'\r\n");
            return Dispatch::Handled;
        }
    };

    // A value past the point protocols' bound: refused before any chunk
    // is sent, as every point edge refuses it.
    if !kv_large::values_within(op, &body[..body_len], kv_large::VALUE_MAX) {
        return refuse(anchor, b"ERR value too large");
    }
    // A filtered walk keeps its pattern until its last page.
    let scan = match scan_pattern(recv, cmd, argv) {
        None => None,
        Some(p) if p.len() > PATTERN_MAX => {
            return refuse(anchor, b"ERR pattern too long");
        }
        Some(_) => match anchor.scans.iter().position(|j| !j.active) {
            Some(j) => Some(j),
            None => return refuse(anchor, b"BUSY too many scans in flight, retry"),
        },
    };
    let corr = anchor.next_corr();
    // A value too large for one write: its chunks go first, in order, and
    // the command after them (rewritten to name its manifest).
    let (op, body_len) = if kv_large::carries_large(op, &body[..body_len], kv_large::ENTRY_BODY_MAX)
    {
        match upload_chunks(anchor, slot_idx, op, &mut body, body_len) {
            Some(r) => r,
            None => return refuse(anchor, b"BUSY router backpressured"),
        }
    } else {
        (op, body_len)
    };
    let tenant = anchor.slots[slot_idx].tenant;

    // A read that may meet a large value goes marked (an MGET; a SET that
    // answers the value it replaced): the answer says which values are
    // manifests, never refusing the whole command.
    let marked = anchor
        .scratch
        .get_mut(REQ_BODY..)
        .and_then(|o| kv_large::mark_read(op, &body[..body_len], o));
    let body_len = match marked {
        Some(n) => n,
        None => {
            match anchor.scratch.get_mut(REQ_BODY..REQ_BODY + body_len) {
                Some(d) => d.copy_from_slice(&body[..body_len]),
                None => return refuse(anchor, b"ERR command too large"),
            }
            body_len
        }
    };
    let conn = slot_idx as u8;
    let Some(total) = put_request_head(
        &mut anchor.scratch,
        corr,
        tenant,
        conn,
        consistency,
        op,
        body_len,
    ) else {
        return refuse(anchor, b"ERR command too large");
    };
    if !kv_write(anchor, Frame::Scratch(total)) {
        return refuse(anchor, b"BUSY router backpressured");
    }
    // The command's place in the reply order, filled by `corr` when its
    // response arrives. `process_slot` dispatches only with room for it.
    if !anchor.slots[slot_idx]
        .ring
        .reserve(corr, shape as u8, false)
    {
        anchor.slots[slot_idx].fail();
        return Dispatch::Forwarded;
    }
    if let Some(j) = scan {
        let AnchorState { scans, slots, .. } = anchor;
        let job = &mut scans[j];
        let pattern = scan_pattern(slots[slot_idx].recv(), cmd, argv).unwrap_or(&[]);
        job.active = true;
        job.slot = slot_idx;
        job.ro_corr = corr;
        job.corr = corr;
        job.keys = eq_ascii_ci(cmd, b"KEYS");
        job.pattern[..pattern.len()].copy_from_slice(pattern);
        job.pattern_len = pattern.len();
        job.count = 0;
        job.len = 0;
    }
    anchor.m_forwarded += 1;
    Dispatch::Forwarded
}

/// A page of scan job `i`, at `scratch[off..off + len]`: its matching keys
/// kept, and the command answered — or, for a KEYS, the next page asked for.
fn scan_page(anchor: &mut AnchorState, i: usize, result: u8, off: usize, len: usize) {
    let corr = anchor.next_corr();
    let AnchorState {
        scans,
        slots,
        reply,
        scratch,
        ..
    } = &mut *anchor;
    let job = &mut scans[i];
    let slot = &mut slots[job.slot];
    let body = scratch.get(off..off + len).unwrap_or(&[]);
    if result != types::KV_RESULT_SCAN_CURSOR {
        job.active = false;
        answer(slot, reply, job.ro_corr, result, body);
        return;
    }
    let pattern = &job.pattern[..job.pattern_len];
    let page = filter_scan(
        body,
        |key| pubsub_core::glob_match(pattern, key),
        &mut job.out,
        &mut job.len,
    );
    let Some((cursor, kept)) = page else {
        job.active = false;
        slot.fill_reply(
            job.ro_corr,
            b"-ERR the keys do not fit one reply: use SCAN with MATCH\r\n",
        );
        return;
    };
    job.count += kept;
    if !job.keys || cursor == 0 {
        job.active = false;
        reply.clear();
        if !job.keys {
            let mut digits = [0u8; 24];
            let n = itoa(cursor as i64, &mut digits);
            reply.array(2);
            reply.bulk(&digits[..n]);
        }
        reply.array(job.count as i64);
        reply.raw(&job.out[..job.len]);
        slot.fill_reply(job.ro_corr, reply.bytes());
        return;
    }
    // [cursor:8][limit:2]
    let mut next = [0u8; 10];
    next[..8].copy_from_slice(&cursor.to_le_bytes());
    next[8..].copy_from_slice(&u16::MAX.to_le_bytes());
    let head = put_request_head(
        scratch,
        corr,
        slot.tenant,
        job.slot as u8,
        types::REQ_SERIALIZABLE,
        types::KV_OP_SCAN,
        next.len(),
    );
    job.corr = corr;
    // Progress: the reply is awaited afresh.
    slot.ro_stall_since_ms = 0;
    let Some(total) = head else {
        return;
    };
    scratch[REQ_BODY..total].copy_from_slice(&next);
    if !kv_write(anchor, Frame::Scratch(total)) {
        let AnchorState { scans, slots, .. } = anchor;
        scans[i].active = false;
        slots[scans[i].slot].fill_reply(scans[i].ro_corr, b"-BUSY router backpressured\r\n");
    }
}

// ── KV response decoder ───────────────────────────────────────────────

/// Returns true iff it drained the full per-tick budget with input still
/// ready — i.e. productive work happened AND more remains, the "Burst" signal.
unsafe fn poll_kv_in(anchor: &mut AnchorState) -> bool {
    if anchor.kv_in < 0 {
        return false;
    }
    let sys = anchor.syscalls;
    if sys.is_null() {
        return false;
    }
    const PER_TICK_KV_BUDGET: u32 = 32;
    let mut processed: u32 = 0;
    while processed < PER_TICK_KV_BUDGET {
        let poll = ((*sys).channel_poll)(anchor.kv_in, POLL_IN);
        if poll <= 0 || (poll as u32) & POLL_IN == 0 {
            return false; // drained → no re-pass needed
        }
        if !handle_kv_response(anchor) {
            return false; // couldn't make progress (backpressure/error)
        }
        processed += 1;
    }
    true // hit the budget with more queued → Burst
}

unsafe fn handle_kv_response(anchor: &mut AnchorState) -> bool {
    let sys = anchor.syscalls;
    let Some((msg_type, payload_len)) = read_envelope(
        &mut anchor.kv_inbox,
        &*sys,
        anchor.kv_in,
        &mut anchor.scratch,
    ) else {
        return false;
    };
    if msg_type != MSG_KV_RESPONSE {
        return true; // unknown envelope on kv_in: taken and passed over
    }
    // [corr:8][conn_id:1][result:1][revision:8][body_len:2]
    const RESP_HEAD: usize = 8 + 1 + 1 + 8 + 2;
    if payload_len < RESP_HEAD {
        return true;
    }

    let p = &anchor.scratch[..payload_len];
    let corr = u64::from_le_bytes([p[0], p[1], p[2], p[3], p[4], p[5], p[6], p[7]]);
    // The head's conn byte is the SLOT INDEX this anchor stamped on
    // the request (the router echoes it).
    let slot_idx = p[8] as usize;
    let result = p[9];
    let body_len = u16::from_le_bytes([p[18], p[19]]) as usize;
    let body_off = RESP_HEAD;
    if body_off + body_len > payload_len {
        return true;
    }

    // An exchange of a command that takes several.
    if corr > LG_UNSENT {
        if let Some(i) = anchor.lg.iter().position(|l| l.corr == corr) {
            lg_reply(anchor, i, result, body_off, body_len);
            return true;
        }
    }
    if let Some(i) = anchor.scans.iter().position(|j| j.active && j.corr == corr) {
        scan_page(anchor, i, result, body_off, body_len);
        return true;
    }
    let count = if result == types::KV_RESULT_INTEGER && body_len >= 8 {
        let mut n = [0u8; 8];
        n.copy_from_slice(&anchor.scratch[body_off..body_off + 8]);
        Ok(i64::from_le_bytes(n))
    } else {
        Err(result)
    };
    if gather_answer(anchor, corr, count) {
        return true;
    }

    // The command's own place, by its `corr`: none when its connection has
    // gone, whoever holds the slot now.
    let Some(tag) = anchor.slots.get(slot_idx).and_then(|s| s.ring.tag(corr)) else {
        return true;
    };

    // A marked answer (an MGET's; a manifest for a value): unmarked here,
    // or — holding a large value — expanded through a session.
    let marked_op = match result {
        types::KV_RESULT_ARRAY => Some(types::KV_OP_MGET),
        types::KV_RESULT_MANIFEST if body_len > 0 => {
            // The value a write replaced is laid out as its answer is.
            let replaced = tag == ReplyShape::Previous as u8;
            Some(if replaced {
                types::KV_OP_PUT
            } else {
                types::KV_OP_GET
            })
        }
        _ => None,
    };
    let AnchorState {
        slots,
        reply,
        scratch,
        ..
    } = &mut *anchor;
    let slot = &mut slots[slot_idx];
    let body = &scratch[body_off..body_off + body_len];
    let Some(op) = marked_op else {
        answer(slot, reply, corr, result, body);
        return true;
    };
    let mut out = [0u8; RLG_OUT];
    match kv_large::unmark(op, &[], result, body, &mut out) {
        Ok(Some((r, n))) => answer(slot, reply, corr, r, &out[..n]),
        Ok(None) => lg_expand(anchor, slot_idx, corr, op, result, body_off, body_len),
        Err(_) => answer(slot, reply, corr, types::KV_RESULT_INTERNAL, &[]),
    }
    true
}

/// Answer the command `corr` of `slot`, in its place.
fn answer(slot: &mut Slot, reply: &mut Reply, corr: u64, result: u8, body: &[u8]) {
    let Some(tag) = slot.ring.tag(corr) else {
        return;
    };
    reply.clear();
    redis_codec::encode_reply_as(
        ReplyShape::from_u8(tag),
        &mut reply.buf,
        &mut reply.len,
        result,
        body,
    );
    slot.fill_reply(corr, reply.bytes());
}

/// A request frame to write to `kv_out`: in `scratch`, or in `lg_env`.
enum Frame {
    Scratch(usize),
    Lg(usize),
}

/// Write a request to `kv_out` behind any already waiting; with no room
/// it waits in `outq`. `false`: not even `outq` has room.
fn kv_write(anchor: &mut AnchorState, frame: Frame) -> bool {
    flush_outq(anchor);
    let AnchorState {
        scratch,
        lg_env,
        outq,
        syscalls,
        kv_out,
        ..
    } = &mut *anchor;
    let bytes: &mut [u8] = match frame {
        Frame::Scratch(n) => &mut scratch[..n],
        Frame::Lg(n) => &mut lg_env[..n],
    };
    if outq.is_empty() && !syscalls.is_null() && *kv_out >= 0 {
        let n = bytes.len();
        if unsafe { ((**syscalls).channel_write)(*kv_out, bytes.as_mut_ptr(), n) } == n as i32 {
            return true;
        }
    }
    outq.push(&[&*bytes])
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

/// Send a large value's chunks (the command's op body in `body[..len]`),
/// then rewrite the body to name its manifest: `(op, length)`. `None`
/// when `kv_out` and `outq` together had no room — the command is not
/// sent (chunks already sent are unreferenced, and reclaimed).
fn upload_chunks(
    anchor: &mut AnchorState,
    slot_idx: usize,
    op: u8,
    body: &mut [u8],
    len: usize,
) -> Option<(u8, usize)> {
    let tenant = anchor.slots[slot_idx].tenant;
    if !anchor
        .uploader
        .start(op, &body[..len], kv_large::ENTRY_BODY_MAX)
        .ok()?
    {
        return Some((op, len));
    }
    let mut chunk = [0u8; kv_large::CHUNK_REQUEST_MAX];
    while let Some(n) = anchor.uploader.next_chunk(&body[..len], &mut chunk).ok()? {
        // The chunk's reply is not awaited: the command after it, on the
        // same ordered path, is refused if the chunk did not land.
        let corr = anchor.next_corr();
        let total = put_request_head(
            &mut anchor.lg_env,
            corr,
            tenant,
            LG_CHUNK_CONN,
            types::REQ_SERIALIZABLE,
            kv_large::UPLOAD_OP,
            n,
        )?;
        anchor.lg_env[REQ_BODY..total].copy_from_slice(&chunk[..n]);
        if !kv_write(anchor, Frame::Lg(total)) {
            return None;
        }
    }
    let mut rewritten = [0u8; RLG_BODY];
    let (op, n) = anchor.uploader.rewrite(&body[..len], &mut rewritten).ok()?;
    body.get_mut(..n)?.copy_from_slice(&rewritten[..n]);
    Some((op, n))
}

/// `lg_expand`'s `off` for an answer replayed from the park (in
/// `scratch[0..]`): it takes a free session even with others parked.
const PARK_REPLAY: usize = usize::MAX;

/// Park an answer (at `scratch[off..off + len]`) until a session frees.
#[allow(
    clippy::too_many_arguments,
    reason = "one parked answer: each argument is one of its head fields"
)]
fn park(
    anchor: &mut AnchorState,
    slot_idx: usize,
    conn_id: u16,
    ro_corr: u64,
    op: u8,
    result: u8,
    off: usize,
    len: usize,
) -> bool {
    let AnchorState { park, scratch, .. } = &mut *anchor;
    let Some(body) = scratch.get(off..off + len) else {
        return false;
    };
    let mut head = [0u8; PARK_HEAD];
    head[0] = slot_idx as u8;
    head[1..3].copy_from_slice(&conn_id.to_le_bytes());
    head[3..11].copy_from_slice(&ro_corr.to_le_bytes());
    head[11] = op;
    head[12] = result;
    park.push(&[&head, body])
}

/// Expand an answer holding a large value (at `scratch[off..off + len]`)
/// through a session; with none free, park it.
fn lg_expand(
    anchor: &mut AnchorState,
    slot_idx: usize,
    ro_corr: u64,
    op: u8,
    result: u8,
    off: usize,
    len: usize,
) {
    let conn_id = anchor.slots[slot_idx].conn_id;
    // Behind answers already waiting, or with no session free: parked.
    let free = anchor.lg.iter().position(|l| l.corr == 0);
    let Some(i) = free.filter(|_| anchor.park.is_empty() || off == PARK_REPLAY) else {
        if !park(anchor, slot_idx, conn_id, ro_corr, op, result, off, len) {
            anchor.slots[slot_idx].fill_reply(ro_corr, b"-BUSY large values backlogged, retry\r\n");
        }
        return;
    };
    let off = if off == PARK_REPLAY { 0 } else { off };
    let now = unsafe { dev_millis(&*anchor.syscalls) };
    let tenant = anchor.slots[slot_idx].tenant;
    let act = {
        let AnchorState { lg, scratch, .. } = &mut *anchor;
        let l = &mut lg[i];
        l.slot_idx = slot_idx;
        l.conn_id = conn_id;
        l.ro_corr = ro_corr;
        l.tenant = tenant;
        l.consistency = types::REQ_SERIALIZABLE;
        l.since_ms = now;
        l.req_len = 0;
        l.corr = LG_UNSENT;
        let reply = scratch.get(off..off + len).unwrap_or(&[]);
        let RLgSlot {
            session, send, out, ..
        } = l;
        session.expand(op, &[], result, reply, send, out)
    };
    lg_act(anchor, i, act, None);
}

/// Carry out what session `i` asks: its next exchange, or its answer.
/// `as_is`: the reply that ended it, at `scratch[off..off + len]`.
fn lg_act(
    anchor: &mut AnchorState,
    i: usize,
    act: Result<kv_large::Act, kv_large::LargeError>,
    as_is: Option<(u8, usize, usize)>,
) {
    match act {
        Ok(kv_large::Act::Send(op, n)) => lg_send(anchor, i, op, n),
        Ok(kv_large::Act::Done(result, n)) => {
            let mut out = [0u8; RLG_OUT];
            let n = n.min(RLG_OUT);
            out[..n].copy_from_slice(&anchor.lg[i].out[..n]);
            lg_finish(anchor, i, result, &out[..n]);
        }
        Ok(kv_large::Act::AsIs) => {
            let Some((result, off, len)) = as_is else {
                lg_finish(anchor, i, types::KV_RESULT_INTERNAL, &[]);
                return;
            };
            let mut out = [0u8; RLG_OUT];
            let n = len.min(RLG_OUT);
            out[..n].copy_from_slice(&anchor.scratch[off..off + n]);
            lg_finish(anchor, i, result, &out[..n]);
        }
        Err(kv_large::LargeError::Overflow) => {
            lg_finish(anchor, i, types::KV_RESULT_TOO_LARGE, &[])
        }
        Err(_) => lg_finish(anchor, i, types::KV_RESULT_INTERNAL, &[]),
    }
}

/// Send session `i`'s exchange (`op`, its `send[..n]`); with no room on
/// `kv_out` it waits for [`lg_step`].
fn lg_send(anchor: &mut AnchorState, i: usize, op: u8, n: usize) {
    let corr = anchor.next_corr();
    let chunk = op == kv_large::UPLOAD_OP || op == kv_large::FETCH_OP;
    let (conn, consistency) = if chunk {
        (LG_CHUNK_CONN, types::REQ_SERIALIZABLE)
    } else {
        (anchor.lg[i].slot_idx as u8, anchor.lg[i].consistency)
    };
    let tenant = anchor.lg[i].tenant;
    let total = {
        let AnchorState { lg, lg_env, .. } = &mut *anchor;
        let total = put_request_head(lg_env, corr, tenant, conn, consistency, op, n);
        if let (Some(total), Some(body)) = (total, lg[i].send.get(..n)) {
            lg_env[REQ_BODY..total].copy_from_slice(body);
            total
        } else {
            0
        }
    };
    if total == 0 {
        lg_finish(anchor, i, types::KV_RESULT_TOO_LARGE, &[]);
        return;
    }
    let written = kv_write(anchor, Frame::Lg(total));
    let l = &mut anchor.lg[i];
    if written {
        l.corr = corr;
    } else {
        l.corr = LG_UNSENT;
        l.unsent_op = op;
        l.unsent_len = n;
    }
}

/// A reply to session `i`'s exchange, at `scratch[off..off + len]`.
fn lg_reply(anchor: &mut AnchorState, i: usize, result: u8, off: usize, len: usize) {
    let act = {
        let AnchorState { lg, scratch, .. } = &mut *anchor;
        let body = scratch.get(off..off + len).unwrap_or(&[]);
        let RLgSlot {
            session,
            req,
            req_len,
            work,
            send,
            out,
            ..
        } = &mut lg[i];
        session.reply(&req[..*req_len], work, result, body, send, out)
    };
    lg_act(anchor, i, act, Some((result, off, len)));
}

/// Answer session `i`'s command and free the session. A connection gone
/// meanwhile is answered by no one.
fn lg_finish(anchor: &mut AnchorState, i: usize, result: u8, body: &[u8]) {
    let (slot_idx, conn_id, ro_corr) = (
        anchor.lg[i].slot_idx,
        anchor.lg[i].conn_id,
        anchor.lg[i].ro_corr,
    );
    anchor.lg[i].corr = 0;
    anchor.lg[i].session.reset();
    if anchor.slots[slot_idx].conn_id == conn_id {
        let AnchorState { slots, reply, .. } = anchor;
        answer(&mut slots[slot_idx], reply, ro_corr, result, body);
    }
}

/// Each step: resend exchanges that found no room, abandon ones that
/// never came back, give a freed session to a parked answer, then to a
/// connection waiting for one.
fn lg_step(anchor: &mut AnchorState, now: u64) {
    flush_outq(anchor);
    if anchor.lg.iter().any(|l| l.corr != 0) {
        for i in 0..RLG_SESSIONS {
            let l = &anchor.lg[i];
            if l.corr == 0 {
                continue;
            }
            if now.saturating_sub(l.since_ms) > LG_STALL_MS {
                lg_finish(anchor, i, types::KV_RESULT_INTERNAL, &[]);
            } else if l.corr == LG_UNSENT {
                let (op, n) = (l.unsent_op, l.unsent_len);
                lg_send(anchor, i, op, n);
            }
        }
    }
    // Parked answers, in order, into the sessions free.
    while anchor.lg.iter().any(|l| l.corr == 0) {
        // Through the scratch the reply path reads answers from.
        let AnchorState { park, scratch, .. } = &mut *anchor;
        let Some(p) = park.front() else {
            break;
        };
        let slot_idx = p[0] as usize;
        let conn_id = u16::from_le_bytes([p[1], p[2]]);
        let mut ro_corr = [0u8; 8];
        ro_corr.copy_from_slice(&p[3..11]);
        let (op, result) = (p[11], p[12]);
        let len = p.len() - PARK_HEAD;
        scratch[..len].copy_from_slice(&p[PARK_HEAD..]);
        park.pop();
        if anchor.slots[slot_idx].conn_id == conn_id {
            let ro_corr = u64::from_le_bytes(ro_corr);
            lg_expand(anchor, slot_idx, ro_corr, op, result, PARK_REPLAY, len);
        }
    }
}

// ── NET-side handling ─────────────────────────────────────────────────

/// Returns true iff it drained the full per-tick budget with input still
/// ready (productive work + more pending) — the Burst signal.
unsafe fn poll_net_in(anchor: &mut AnchorState) -> bool {
    if anchor.net_in < 0 {
        return false;
    }
    let sys = anchor.syscalls;
    if sys.is_null() {
        return false;
    }
    // Drain up to PER_TICK_NET_BUDGET frames per step. A single tick that
    // processes only one frame caps the anchor's throughput at
    // (tick_hz / segments_per_op) — too low for clients that split a
    // logical command into multiple TCP segments.
    const PER_TICK_NET_BUDGET: u32 = 32;
    // Nothing more is read while a close is owed: the channel that has no
    // room for it would have none for the next.
    if !anchor.owed_close.settled(&*sys, anchor.net_out) {
        return false;
    }
    let mut processed: u32 = 0;
    while processed < PER_TICK_NET_BUDGET {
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
        // Copy payload out of scratch so we can mutate slots without
        // aliasing scratch (the slot table and scratch share AnchorState).
        let mut tmp = [0u8; SCRATCH_BUF_SIZE];
        tmp[..payload_len].copy_from_slice(&anchor.scratch[..payload_len]);
        let payload = &tmp[..payload_len];

        dispatch_net_frame(anchor, msg_type, payload);
        processed += 1;
        if !anchor.owed_close.settled(&*sys, anchor.net_out) {
            return false;
        }
    }
    true // hit the budget with more queued → Burst
}

unsafe fn dispatch_net_frame(anchor: &mut AnchorState, msg_type: u8, payload: &[u8]) {
    let sys = anchor.syscalls;
    match msg_type {
        NET_MSG_BOUND => {
            // Multi-anchor graphs share `net_out` (broadcast); the
            // BOUND frame carries `[conn_id:1][local_port:2 LE]` so
            // we only claim the listener whose port matches ours.
            // Skip otherwise — another anchor on this channel will.
            // BOUND payload: [conn_id:u16 LE][local_port:u16 LE].
            if anchor.phase == AnchorPhase::WaitBound && payload.len() >= 4 {
                let port = u16::from_le_bytes([payload[2], payload[3]]);
                if port == anchor.listen_port {
                    anchor.server_conn_id = conn_id(payload);
                    anchor.phase = AnchorPhase::Listening;
                    dev_log(&*sys, 3, b"[redis_anc] bound".as_ptr(), 17);
                }
            } else if anchor.phase == AnchorPhase::WaitBound && payload.len() >= CONN_ID_LEN {
                // Single-anchor provider (no port in payload): claim
                // the first BOUND we see.
                anchor.server_conn_id = conn_id(payload);
                anchor.phase = AnchorPhase::Listening;
                dev_log(&*sys, 3, b"[redis_anc] bound".as_ptr(), 17);
            }
        }
        NET_MSG_ACCEPTED => {
            // Per-port filter: ACCEPTED carries the parent listener's
            // local_port at payload[2..4]. Only claim conn_ids whose
            // listener port matches ours so we don't double-allocate
            // against another anchor sharing `net_out`.
            if payload.len() >= 4 {
                let port = u16::from_le_bytes([payload[2], payload[3]]);
                if port != anchor.listen_port {
                    // Belongs to another anchor on this broadcast channel.
                    return;
                }
            }
            if payload.len() >= CONN_ID_LEN {
                let new_id = conn_id(payload);
                if anchor.alloc_slot(new_id).is_some() {
                    dev_log(&*sys, 3, b"[redis_anc] accepted".as_ptr(), 20);
                } else {
                    anchor.owed_close.close(&*sys, anchor.net_out, new_id);
                    dev_log(
                        &*sys,
                        2,
                        b"[redis_anc] slots full: closed new client".as_ptr(),
                        41,
                    );
                }
            }
        }
        NET_MSG_DATA => {
            if payload.len() > CONN_ID_LEN {
                let conn_id = conn_id(payload);
                let data_slice = &payload[CONN_ID_LEN..];
                if let Some(idx) = anchor.find_slot(conn_id) {
                    handle_client_data(anchor, idx, data_slice);
                }
            }
        }
        NET_MSG_CLOSED => {
            if payload.len() >= CONN_ID_LEN {
                let conn_id = conn_id(payload);
                if let Some(idx) = anchor.find_slot(conn_id) {
                    if conn_close::peer_finished(payload) {
                        anchor.slots[idx].peer_done = true;
                        return;
                    }
                    anchor.free_slot(idx);
                    anchor.owed_close.close(&*sys, anchor.net_out, conn_id);
                    dev_log(&*sys, 3, b"[redis_anc] client closed".as_ptr(), 25);
                }
            }
        }
        NET_MSG_ERROR => {
            // MSG_ERROR is BROADCAST to every anchor sharing linux_net's
            // net_out, so it also carries errors for conns this anchor
            // does not own — notably peer_router's outbound-dial failures
            // on a Raft-dialing node. Reacting to a foreign error would
            // stop redis from accepting clients on that node, so only an
            // error for a conn this anchor owns is handled: free that
            // client slot and keep listening. Errors for other conns
            // (peer dials, http) are ignored.
            if payload.len() >= CONN_ID_LEN {
                let conn_id = conn_id(payload);
                if let Some(idx) = anchor.find_slot(conn_id) {
                    anchor.free_slot(idx);
                    anchor.owed_close.close(&*sys, anchor.net_out, conn_id);
                    anchor.m_net_errors += 1;
                    dev_log(&*sys, 2, b"[redis_anc] client net error".as_ptr(), 27);
                }
            }
        }
        _ => { /* unknown opcode — ignore */ }
    }
}

unsafe fn net_send_bind_pic(anchor: &mut AnchorState) -> bool {
    let sys = anchor.syscalls;
    let out_chan = anchor.net_out;
    if sys.is_null() || out_chan < 0 {
        return false;
    }
    let port = abi::contracts::net::net_proto::bind(anchor.listen_port, 0);
    let scratch = anchor.scratch.as_mut_ptr();
    let wrote = net_write_frame(
        &*sys,
        out_chan,
        NET_CMD_BIND,
        port.as_ptr(),
        port.len(),
        scratch,
        SCRATCH_BUF_SIZE,
    );
    wrote > 0
}

/// Send slot `idx`'s pending bytes: `false` when the channel had no room.
unsafe fn net_send_data_pic(anchor: &mut AnchorState, idx: usize) -> bool {
    let sys = anchor.syscalls;
    let out_chan = anchor.net_out;
    if sys.is_null() || out_chan < 0 {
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
    let n = ((*sys).channel_write)(out_chan, scratch.as_mut_ptr(), total);
    n == total as i32
}

/// Take received bytes and run the commands they complete. The buffer holds
/// one command at its bound: more than it has room for is taken a piece at
/// a time, as the commands before it are parsed out of it.
fn handle_client_data(anchor: &mut AnchorState, slot_idx: usize, data: &[u8]) {
    let mut rest = data;
    while !rest.is_empty() {
        let slot = &mut anchor.slots[slot_idx];
        if slot.phase == SlotPhase::Closing {
            // Nothing after a QUIT, or a connection that failed, is run.
            return;
        }
        let n = rest.len().min(RECV_BUF_SIZE - slot.recv_len);
        if n == 0 {
            slot.push_reply(b"-ERR receive buffer full\r\n");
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

/// Run the whole commands in a slot's receive buffer, while its reply ring
/// has room for each; the rest wait for [`resume_paused`].
fn process_slot(anchor: &mut AnchorState, slot_idx: usize) {
    loop {
        let slot = &mut anchor.slots[slot_idx];
        slot.paused = false;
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
        match parse_one(slot.recv()) {
            ParseStep::Incomplete => break,
            ParseStep::Error(reply) => {
                slot.push_reply(reply);
                slot.phase = SlotPhase::Closing;
            }
            ParseStep::Ready { consumed, argv } => {
                let outcome = dispatch(anchor, slot_idx, &argv);
                let AnchorState { slots, reply, .. } = &mut *anchor;
                let slot = &mut slots[slot_idx];
                if outcome == Dispatch::Handled && reply.len > 0 {
                    slot.push_reply(reply.bytes());
                }
                slot.recv_at += consumed;
            }
        }
    }
    // What is left moves down once, not after every command.
    let slot = &mut anchor.slots[slot_idx];
    if slot.recv_at > 0 {
        let from = slot.recv_at.min(slot.recv_len);
        slot.recv_buf.copy_within(from..slot.recv_len, 0);
        slot.recv_len -= from;
        slot.recv_at = 0;
    }
}

/// Run the commands that waited for room in their connection's ring.
fn resume_paused(anchor: &mut AnchorState) {
    for i in 0..MAX_CONNS {
        if anchor.slots[i].paused {
            process_slot(anchor, i);
        }
    }
}

/// Flush pending send_buf bytes for each slot as NET_CMD_SEND frames.
/// A Closing slot is closed once every reply it owes has gone out, and is
/// kept until the close itself is written. Reports to `w` the next pass
/// when replies were left to send or a release made room a paused
/// connection waits for.
unsafe fn flush_slots(anchor: &mut AnchorState, w: &mut Wake) {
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
            let n = anchor.slots[i].send_len;
            if n == 0 || !net_send_data_pic(anchor, i) {
                break;
            }
            anchor.slots[i].send_len = 0;
        }
        let slot = &anchor.slots[i];
        w.again_if(released && slot.paused);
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
    match anchor.secret.finished() {
        Some(n) => anchor.requirepass_len = n as u8,
        None => anchor.requirepass_len = 0,
    }
    if anchor.secret.finished().is_none() {
        let m = b"[redis_anc] requirepass longer than the anchor holds: refusing to start";
        // SAFETY: the loader's syscall table, checked non-null above.
        unsafe { dev_log(&*sys_ptr, 1, m.as_ptr(), m.len()) };
        return -1;
    }

    anchor.net_in = in_chan;
    anchor.net_out = out_chan;

    // Discover additional ports.
    // input order  (manifest): net_in[0], kv_in[1], auth_decision[2],
    //   pubsub_in[4], pubsub_in2[5], relocate_in[6]
    // output order (manifest): net_out[0], kv_out[1], auth_request[2],
    //   pubsub_out[4], pubsub_out2[5]
    unsafe {
        let sys = &*sys_ptr;
        anchor.kv_in = dev_channel_port(sys, 0, 1);
        anchor.auth_decision_in = dev_channel_port(sys, 0, 2);
        anchor.pubsub_in = dev_channel_port(sys, 0, 4);
        anchor.pubsub_in2 = dev_channel_port(sys, 0, 5);
        anchor.relocate_in = dev_channel_port(sys, 0, 6);
        anchor.kv_out = dev_channel_port(sys, 1, 1);
        anchor.auth_request_out = dev_channel_port(sys, 1, 2);
        anchor.pubsub_out = dev_channel_port(sys, 1, 4);
        anchor.pubsub_out2 = dev_channel_port(sys, 1, 5);
    }
    // The session layer: worker 0 always the active target; worker 1 the
    // standby if wired. Directory not used (the anchor mints identity).
    {
        let wired = [anchor.pubsub_out >= 0, anchor.pubsub_out2 >= 0];
        anchor.psa.init(anchor.anchor_id, wired, false);
        // Say HELLO to each wired worker so it learns the anchor id.
        let mut sink = ps_sink!(anchor);
        anchor.psa.hello(&mut sink);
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

    match anchor.phase {
        AnchorPhase::Init => unsafe {
            if net_send_bind_pic(anchor) {
                anchor.phase = AnchorPhase::WaitBound;
            }
        },
        AnchorPhase::WaitBound | AnchorPhase::Listening => { /* event-driven below */ }
    }

    let more = unsafe {
        if anchor.syscalls.is_null() {
            return StepReturn::Continue;
        }
        let sys = &*anchor.syscalls;
        let mut w = Wake::new(dev_millis(sys));
        // Every handoff deadline the session layer sets this step is
        // measured from now.
        anchor.psa.set_now(w.now());
        // Burst-on-productive-work: if an input loop drained its full
        // per-step budget with more still queued, return `StepReturn::Burst`
        // so the scheduler re-passes and the whole pipeline drains this
        // tick instead of one frame a tick. This is what lets the graph
        // batch under load.
        let m_net = poll_net_in(anchor);
        let m_kv = poll_kv_in(anchor);
        let m_ps0 = poll_pubsub_worker(anchor, 0);
        let m_ps1 = poll_pubsub_worker(anchor, 1);
        let m_rel = poll_relocate_in(anchor);
        ps_step(anchor, &mut w);
        lg_step(anchor, w.now());
        let m_ps = m_ps0 || m_ps1 || m_rel;
        resume_paused(anchor);
        ro_stall_sweep(anchor, &mut w);
        flush_slots(anchor, &mut w);
        // Each large-value exchange's stall deadline.
        for l in anchor.lg.iter() {
            if l.corr != 0 {
                w.after(l.since_ms, LG_STALL_MS + 1);
            }
        }

        // Emit module-scope counters on the telemetry ring while it is
        // collected. ids follow the manifest `[observability] metrics`
        // order.
        if telemetry::counters_due(sys, w.now(), &mut anchor.counters_ms) {
            telemetry::emit_counters(
                sys,
                &[
                    anchor.m_commands,
                    anchor.m_forwarded,
                    anchor.m_net_errors,
                    anchor.m_auth_failures,
                ],
            );
        }
        if let Some(at) = telemetry::counters_next_ms(sys, anchor.counters_ms) {
            w.at(at);
        }
        let more = m_net || m_kv || m_ps;
        if !more {
            w.arm(sys);
        }
        more
    };
    if more {
        StepReturn::Burst
    } else {
        StepReturn::Continue
    }
}

/// Milliseconds a connection's next reply may be awaited before the
/// connection is closed: the response was lost (a router drop, a
/// force-settle). Set well above the slowest legitimate op (a quorum write
/// + fence is tens of milliseconds); restarted on every release.
const RO_STALL_MS: u64 = 8192;

/// Watchdog over the replies owed, reporting each awaited head's deadline
/// to `w`. Runs after response draining so a connection answered this step
/// is not penalised.
fn ro_stall_sweep(anchor: &mut AnchorState, w: &mut Wake) {
    let now = w.now();
    for slot in anchor.slots.iter_mut() {
        // A ready head waits only for the network to take its bytes: not a
        // stall.
        if slot.conn_id == SLOT_FREE || !slot.ring.head_waiting() {
            slot.ro_stall_since_ms = 0;
            continue;
        }
        if slot.ro_stall_since_ms == 0 {
            slot.ro_stall_since_ms = now.max(1);
        } else if now.saturating_sub(slot.ro_stall_since_ms) > RO_STALL_MS {
            slot.fail();
            slot.ro_stall_since_ms = 0;
            continue;
        }
        w.after(slot.ro_stall_since_ms, RO_STALL_MS + 1);
    }
}
