//! doc_wire_anchor — the document model's canonical wire over TCP.
//!
//! A client sends `[len:u32 LE][MSG_DOC_REQUEST payload]` frames and reads
//! `[len:u32 LE][MSG_DOC_RESPONSE payload]` frames back; the payloads are
//! exactly `modules/common/doc_exec.rs`'s. There is no dialect: the client
//! states canonical operations over canonical trees and reads canonical
//! answers, so tools, tests, and graphs that already speak the document
//! wire reach `document_executor` without translating twice.
//!
//! The anchor frames and forwards; it validates nothing a request says
//! (the executor refuses a malformed one) beyond the frame. Requests are
//! forwarded as they arrive — the executor queues and answers busy — and
//! the request's `conn` is the anchor's: the number of the session, which
//! routes the answer back; a client correlates by `corr`. No two sessions
//! share a number, so an answer for one that has closed is dropped rather
//! than sent to the next client. A session that followed a watch is
//! reported ended, or the executor would follow it for ever.
//!
//! With `message = 1` the frames carry the JSON document wire
//! (`MSG_JSON_DOC_REQUEST` / `MSG_JSON_DOC_RESPONSE`, `doc_json.rs`) to
//! `doc_json_dialect` instead: the same head and framing, JSON bodies.
//!
//! No authentication: bind it where only trusted peers reach.

#![no_std]
#![allow(
    clippy::not_unsafe_ptr_arg_deref,
    reason = "doc_wire_anchor's module_new and module_step dereference the state, params and \
              syscall-table pointers the runtime hands them; their validity is the module \
              ABI's contract, which also fixes their signatures"
)]
use core::ffi::c_void;

use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;

#[path = "../../common/types.rs"]
pub mod types;

#[path = "../../common/wire.rs"]
pub mod wire;

#[path = "../../common/doc_exec.rs"]
pub mod doc_exec;

#[path = "../../common/telemetry.rs"]
pub mod telemetry;

#[path = "../../../target/fluxor/clustor-common/wake.rs"]
pub mod wake;
use wake::Wake;

#[path = "../../common/conn_close.rs"]
pub mod conn_close;
use conn_close::{peer_finished, send_close, OwedClose};
#[path = "../../common/envelope.rs"]
pub mod envelope;
use envelope::{read_envelope, Inbox, ENVELOPE_HDR};

use abi::contracts::net::net_proto::{
    conn_id, CMD_BIND as NET_CMD_BIND, CMD_SEND as NET_CMD_SEND, CONN_ID_LEN,
    MSG_ACCEPTED as NET_MSG_ACCEPTED, MSG_BOUND as NET_MSG_BOUND, MSG_CLOSED as NET_MSG_CLOSED,
    MSG_DATA as NET_MSG_DATA, MSG_ERROR as NET_MSG_ERROR,
};
use doc_exec::{
    conn_at, encode_session_end, DOC_REQUEST_HEAD, DOC_REQUEST_MAX, DOC_RESPONSE_HEAD,
    DOC_RESPONSE_MAX, OP_SESSION_END, REQUEST_CONN_AT, REQUEST_FLAGS_AT, REQUEST_OP_AT,
    RESPONSE_CONN_AT,
};
use wire::{MSG_DOC_REQUEST, MSG_DOC_RESPONSE, MSG_JSON_DOC_REQUEST, MSG_JSON_DOC_RESPONSE};

/// Sessions.
const MAX_CONNS: usize = 8;
/// A session's inbound bytes: one whole request frame, or — streaming a
/// large one — a part not yet whole and the net frame that completes it.
const RECV_BUF: usize = 4 + DOC_REQUEST_MAX + wire::FRAME_PAYLOAD_MAX;
/// A session's unsent bytes: one whole answer frame, or a part of a
/// larger one beside what is still going out.
const SEND_BUF: usize = 2 * (4 + DOC_RESPONSE_MAX);
/// The largest frame this wire carries: MongoDB's message bound. A frame
/// past one channel frame streams to the executor as `wire::MSG_PART`
/// parts (one session at a time), whose build decides what it takes.
const WIRE_FRAME_MAX: usize = 16777216;
/// The most answer bytes one `CMD_SEND` carries: what one channel frame
/// holds beside the connection id — a frame past its channel can never be written, and
/// the session would stall at the first full chunk.
const NET_CHUNK: usize = wire::FRAME_PAYLOAD_MAX - CONN_ID_LEN;
const SLOT_FREE: u16 = 0xFFFF;
const DEFAULT_LISTEN_PORT: u16 = 27100;

const PHASE_INIT: u8 = 0;
const PHASE_WAIT_BOUND: u8 = 1;
const PHASE_LISTENING: u8 = 2;

#[repr(C)]
struct Slot {
    conn_id: u16,
    /// The session's number on the document wire.
    session: u32,
    /// A session of this slot that ended following a watch or part-way
    /// through a large request, still to be reported (0: none). The slot takes no client until it has been.
    ended: u32,
    closing: bool,
    /// The peer has finished sending. What it asked for is answered, then
    /// the connection is closed.
    peer_done: bool,
    /// Requests forwarded and not answered. Nothing says when a followed
    /// watch has been answered, so one counts for nothing: its session is
    /// closed when its peer finishes.
    owing: u32,
    follows: bool,
    /// Streaming a large request: its bytes still to come (the frame's
    /// length prefix already consumed).
    up_left: usize,
    /// Its length, its stream (`wire::MSG_PART`) and its `corr`.
    up_total: usize,
    up_stream: u32,
    up_corr: u64,
    /// What is still to come of a large request that was answered before
    /// it had all arrived (refused, or given up): dropped as it comes.
    skip: usize,
    recv_len: usize,
    recv: [u8; RECV_BUF],
    send_len: usize,
    send: [u8; SEND_BUF],
}

fluxor_rt::define_params! {
    AnchorState;

    1, listen_port, u16, 27100
        => |s, d, len| { s.listen_port = p_u16(d, len, 0, 27100); };
    2, message, u8, 0
        => |s, d, len| { s.json = p_u8(d, len, 0, 0) == 1; };
}

#[repr(C)]
struct AnchorState {
    syscalls: *const SyscallTable,
    net_in: i32,
    net_out: i32,
    exec_in: i32,
    exec_out: i32,
    /// Each input's envelope reading (`common/envelope.rs`).
    net_inbox: Inbox,
    /// A connection's close the network channel had no room for; nothing
    /// more is read from the network until it has gone.
    owed: OwedClose,
    exec_inbox: Inbox,
    listen_port: u16,
    /// Frames carry the JSON document wire rather than the canonical one.
    json: bool,
    phase: u8,
    slots: [Slot; MAX_CONNS],
    /// The last session number given.
    session_seq: u32,
    env: [u8; wire::ENVELOPE_HDR + DOC_RESPONSE_MAX],
    net: [u8; NET_FRAME_HDR + CONN_ID_LEN + NET_CHUNK],
    /// The last stream number given to a large request.
    up_seq: u32,
    /// The large answer streaming to a session, and one part the session
    /// had no room for (nothing more is read from the executor until it
    /// goes).
    down_session: u32,
    down_stream: u32,
    down_active: bool,
    down_hold: [u8; wire::FRAME_PAYLOAD_MAX],
    down_hold_len: usize,
    m_sessions: u64,
    m_requests: u64,
    m_answers: u64,
    m_refused: u64,
    /// `dev_millis` of the last module-scope counters emit.
    counters_ms: u64,
}

unsafe fn net_send(a: &mut AnchorState, cmd: u8, conn: u16, data: &[u8]) -> bool {
    let sys = a.syscalls;
    if sys.is_null() || a.net_out < 0 || data.len() > NET_CHUNK {
        return false;
    }
    let payload = CONN_ID_LEN + data.len();
    let n = &mut a.net;
    n[0] = cmd;
    n[1] = (payload & 0xFF) as u8;
    n[2] = (payload >> 8) as u8;
    n[NET_FRAME_HDR..NET_FRAME_HDR + 2].copy_from_slice(&conn.to_le_bytes());
    n[NET_FRAME_HDR + CONN_ID_LEN..NET_FRAME_HDR + payload].copy_from_slice(data);
    let total = NET_FRAME_HDR + payload;
    ((*sys).channel_write)(a.net_out, n.as_mut_ptr(), total) == total as i32
}

unsafe fn net_bind(a: &mut AnchorState) -> bool {
    let sys = a.syscalls;
    if sys.is_null() || a.net_out < 0 {
        return false;
    }
    let port = abi::contracts::net::net_proto::bind(a.listen_port, 0);
    let n = &mut a.net;
    n[0] = NET_CMD_BIND;
    n[1] = port.len() as u8;
    n[2] = 0;
    n[NET_FRAME_HDR..NET_FRAME_HDR + port.len()].copy_from_slice(&port);
    let total = NET_FRAME_HDR + port.len();
    ((*sys).channel_write)(a.net_out, n.as_mut_ptr(), total) == total as i32
}

/// Send what a session has queued, a net frame at a time, keeping what
/// the channel does not take.
fn flush(a: &mut AnchorState, i: usize) {
    while a.slots[i].send_len > 0 {
        let n = a.slots[i].send_len.min(NET_CHUNK);
        let conn = a.slots[i].conn_id;
        let mut chunk = [0u8; NET_CHUNK];
        chunk[..n].copy_from_slice(&a.slots[i].send[..n]);
        if !unsafe { net_send(a, NET_CMD_SEND, conn, &chunk[..n]) } {
            return;
        }
        let s = &mut a.slots[i];
        let rest = s.send_len - n;
        let mut k = 0;
        while k < rest {
            s.send[k] = s.send[n + k];
            k += 1;
        }
        s.send_len = rest;
    }
}

/// Forward every whole request frame a session has received.
fn drain(a: &mut AnchorState, i: usize) {
    loop {
        let s = &mut a.slots[i];
        if s.skip > 0 {
            let n = s.skip.min(s.recv_len);
            s.skip -= n;
            shift(s, n);
            if s.skip > 0 {
                return;
            }
        }
        if s.up_left > 0 {
            if !stream_up(a, i) {
                return;
            }
            continue;
        }
        if s.recv_len < 4 {
            return;
        }
        let len = u32::from_le_bytes([s.recv[0], s.recv[1], s.recv[2], s.recv[3]]) as usize;
        if len > DOC_REQUEST_MAX && (DOC_REQUEST_HEAD..=WIRE_FRAME_MAX).contains(&len) {
            // A large request: streamed as it arrives. Several sessions may
            // at once; the receiver refuses what it has no room for.
            a.up_seq = a.up_seq.wrapping_add(1);
            let stream = a.up_seq;
            let s = &mut a.slots[i];
            s.up_stream = stream;
            s.up_total = len;
            s.up_left = len;
            shift(s, 4);
            continue;
        }
        if !(DOC_REQUEST_HEAD..=DOC_REQUEST_MAX).contains(&len) {
            // Not a frame this wire carries: the session is unrecoverable.
            a.slots[i].closing = true;
            a.m_refused = a.m_refused.wrapping_add(1);
            return;
        }
        if s.recv_len < 4 + len {
            return;
        }
        let at = wire::ENVELOPE_HDR;
        a.env[at..at + len].copy_from_slice(&a.slots[i].recv[4..4 + len]);
        if a.env[at + REQUEST_OP_AT] == OP_SESSION_END {
            // The anchor's to say, not a client's.
            a.slots[i].closing = true;
            a.m_refused = a.m_refused.wrapping_add(1);
            return;
        }
        // `conn` is the anchor's: it routes the answer back.
        let session = a.slots[i].session.to_le_bytes();
        a.env[at + REQUEST_CONN_AT..at + REQUEST_OP_AT].copy_from_slice(&session);
        a.env[0] = request_type(a);
        a.env[1] = (len & 0xFF) as u8;
        a.env[2] = (len >> 8) as u8;
        let total = at + len;
        let sent = unsafe {
            let sys = a.syscalls;
            !sys.is_null()
                && ((*sys).channel_write)(a.exec_out, a.env.as_mut_ptr(), total) == total as i32
        };
        if !sent {
            // The executor's channel is full: keep the frame and retry on a
            // later step.
            return;
        }
        forwarded(a, i, a.env[at + REQUEST_FLAGS_AT]);
        let s = &mut a.slots[i];
        let rest = s.recv_len - 4 - len;
        let mut k = 0;
        while k < rest {
            s.recv[k] = s.recv[4 + len + k];
            k += 1;
        }
        s.recv_len = rest;
    }
}

/// Whether every session has room for one more net frame.
fn net_room(a: &AnchorState) -> bool {
    a.slots
        .iter()
        .all(|s| s.conn_id == SLOT_FREE || s.recv_len + wire::FRAME_PAYLOAD_MAX <= RECV_BUF)
}

/// The message a request frame is forwarded as.
fn request_type(a: &AnchorState) -> u8 {
    if a.json {
        MSG_JSON_DOC_REQUEST
    } else {
        MSG_DOC_REQUEST
    }
}

/// Drop `n` bytes from the front of a session's inbound buffer.
fn shift(s: &mut Slot, n: usize) {
    let rest = s.recv_len.saturating_sub(n);
    let mut k = 0;
    while k < rest {
        s.recv[k] = s.recv[n + k];
        k += 1;
    }
    s.recv_len = rest;
}

/// Send the next part of session `i`'s large request: a full part's worth
/// once it has arrived, or the last. `false` when it must wait (bytes not
/// here yet, or the executor's channel full).
fn stream_up(a: &mut AnchorState, i: usize) -> bool {
    let avail = a.slots[i].recv_len.min(a.slots[i].up_left);
    let n = avail.min(wire::PART_BYTES_MAX);
    if n == 0 || (n < wire::PART_BYTES_MAX && n < a.slots[i].up_left) {
        return false;
    }
    let payload = wire::PART_HEAD + n;
    let at = wire::ENVELOPE_HDR;
    let rt = request_type(a);
    let (total, stream) = (a.slots[i].up_total, a.slots[i].up_stream);
    let off = total - a.slots[i].up_left;
    let e = &mut a.env;
    e[0] = wire::MSG_PART;
    e[1..3].copy_from_slice(&(payload as u16).to_le_bytes());
    e[at..at + 4].copy_from_slice(&stream.to_le_bytes());
    e[at + 4..at + 8].copy_from_slice(&(off as u32).to_le_bytes());
    e[at + 8..at + 12].copy_from_slice(&(total as u32).to_le_bytes());
    e[at + 12] = rt;
    let b = at + wire::PART_HEAD;
    e[b..b + n].copy_from_slice(&a.slots[i].recv[..n]);
    // `conn` is the anchor's: it routes the answer back. The first part is
    // a whole one, so it holds the head.
    if off == 0 {
        let s = &mut a.slots[i];
        e[b + REQUEST_CONN_AT..b + REQUEST_OP_AT].copy_from_slice(&s.session.to_le_bytes());
        s.up_corr = s.recv[..8].try_into().map_or(0, u64::from_le_bytes);
    }
    let total = at + payload;
    let sent = unsafe {
        let sys = a.syscalls;
        !sys.is_null()
            && ((*sys).channel_write)(a.exec_out, a.env.as_mut_ptr(), total) == total as i32
    };
    if !sent {
        return false;
    }
    let s = &mut a.slots[i];
    s.up_left -= n;
    shift(s, n);
    if s.up_left == 0 {
        // A request that follows is never this large (`FOLLOW_REQ_MAX`).
        forwarded(a, i, 0);
    }
    true
}

/// A part of a large answer: to the session its first part names, the
/// frame's length first. `false` when the session has no room yet (the
/// part is kept, and nothing more is read until it goes).
fn on_answer_part(a: &mut AnchorState, p: &[u8]) -> bool {
    let rd = |at: usize| -> usize {
        p.get(at..at + 4)
            .and_then(|b| b.try_into().ok())
            .map_or(0, |b: [u8; 4]| u32::from_le_bytes(b) as usize)
    };
    let (stream, off, total) = (rd(0) as u32, rd(4), rd(8));
    let Some(bytes) = p.get(wire::PART_HEAD..) else {
        return true;
    };
    if off == 0 {
        let Some(session) = conn_at(bytes, RESPONSE_CONN_AT) else {
            return true;
        };
        a.down_session = session;
        a.down_stream = stream;
        a.down_active = true;
    } else if !a.down_active || stream != a.down_stream {
        return true;
    }
    // Found for every part: the session can end between two of them.
    let Some(i) = session_slot(a, a.down_session) else {
        a.down_active = off + bytes.len() < total;
        return true;
    };
    let prefix = if off == 0 { 4 } else { 0 };
    let s = &mut a.slots[i];
    if s.send_len + prefix + bytes.len() > SEND_BUF {
        return false;
    }
    let at = s.send_len;
    if off == 0 {
        s.send[at..at + 4].copy_from_slice(&(total as u32).to_le_bytes());
    }
    s.send[at + prefix..at + prefix + bytes.len()].copy_from_slice(bytes);
    s.send_len += prefix + bytes.len();
    if off + bytes.len() >= total {
        a.down_active = false;
        answer_queued(a, i);
    }
    flush(a, i);
    true
}

/// The slot of the open session numbered `session`.
fn session_slot(a: &AnchorState, session: u32) -> Option<usize> {
    a.slots
        .iter()
        .position(|s| s.conn_id != SLOT_FREE && s.session == session)
}

/// An answer from the executor: to the session its `conn` names.
fn on_answer(a: &mut AnchorState, payload: &[u8]) {
    if payload.len() < DOC_RESPONSE_HEAD {
        return;
    }
    let Some(i) = conn_at(payload, RESPONSE_CONN_AT).and_then(|n| session_slot(a, n)) else {
        return;
    };
    let s = &mut a.slots[i];
    if s.up_left > 0 && payload[..8] == s.up_corr.to_le_bytes() {
        // The large request still going up is answered already: nothing
        // waits for the rest of it.
        s.skip = s.up_left;
        s.up_left = 0;
        forwarded(a, i, 0);
    }
    let s = &mut a.slots[i];
    if s.send_len + 4 + payload.len() > SEND_BUF {
        // The client is not reading its answers: close it rather than
        // drop one silently.
        s.closing = true;
        return;
    }
    let at = s.send_len;
    s.send[at..at + 4].copy_from_slice(&(payload.len() as u32).to_le_bytes());
    s.send[at + 4..at + 4 + payload.len()].copy_from_slice(payload);
    s.send_len += 4 + payload.len();
    answer_queued(a, i);
    flush(a, i);
}

/// Give connection `id` back to the transport.
unsafe fn release(a: &mut AnchorState, id: u16) {
    if let Some(sys) = a.syscalls.as_ref() {
        a.owed.close(sys, a.net_out, id);
    }
}

fn free_slot(a: &mut AnchorState, i: usize) {
    let s = &mut a.slots[i];
    s.conn_id = SLOT_FREE;
    if s.follows || s.up_left > 0 {
        s.ended = s.session;
    }
}

/// Report the sessions that ended following a watch or uploading; what the executor's
/// channel refuses waits for the next step.
unsafe fn report_ended(a: &mut AnchorState) {
    let Some(sys) = a.syscalls.as_ref() else {
        return;
    };
    let msg = request_type(a);
    for i in 0..MAX_CONNS {
        if a.slots[i].ended == 0 {
            continue;
        }
        let end = encode_session_end(a.slots[i].ended);
        let total = wire::ENVELOPE_HDR + end.len();
        wire::write_envelope_hdr(&mut a.env, msg, end.len());
        a.env[wire::ENVELOPE_HDR..total].copy_from_slice(&end);
        if (sys.channel_write)(a.exec_out, a.env.as_mut_ptr(), total) != total as i32 {
            return;
        }
        a.slots[i].ended = 0;
    }
}

/// Whether a session whose peer has finished sending has had its answers.
/// What is left of its input is then not a whole frame, or the rest of one
/// that will not come.
fn answered(a: &AnchorState, i: usize) -> bool {
    let s = &a.slots[i];
    let waiting = if s.up_left > 0 {
        s.recv_len >= s.up_left.min(wire::PART_BYTES_MAX)
    } else {
        s.recv_len >= 4 && {
            let len = u32::from_le_bytes([s.recv[0], s.recv[1], s.recv[2], s.recv[3]]) as usize;
            s.recv_len >= 4 + len
        }
    };
    (s.owing == 0 || s.follows) && !waiting && s.send_len == 0
}

/// A request of session `i` went to the executor; `flags` are its own.
fn forwarded(a: &mut AnchorState, i: usize, flags: u8) {
    a.m_requests = a.m_requests.wrapping_add(1);
    let s = &mut a.slots[i];
    s.owing = s.owing.saturating_add(1);
    s.follows |= flags & doc_exec::FLAG_FOLLOW != 0;
}

/// An answer to session `i` is queued whole.
fn answer_queued(a: &mut AnchorState, i: usize) {
    a.m_answers = a.m_answers.wrapping_add(1);
    let s = &mut a.slots[i];
    s.owing = s.owing.saturating_sub(1);
}

unsafe fn on_net(a: &mut AnchorState, msg: u8, p: &[u8]) {
    match msg {
        NET_MSG_BOUND => {
            if a.phase == PHASE_WAIT_BOUND
                && (p.len() < 4 || u16::from_le_bytes([p[2], p[3]]) == a.listen_port)
            {
                a.phase = PHASE_LISTENING;
            }
        }
        NET_MSG_ACCEPTED => {
            if p.len() >= 4 && u16::from_le_bytes([p[2], p[3]]) != a.listen_port {
                return;
            }
            if p.len() < CONN_ID_LEN {
                return;
            }
            let id = conn_id(p);
            // A slot just left is free once its end is reported.
            report_ended(a);
            let free = |s: &Slot| s.conn_id == SLOT_FREE && s.ended == 0;
            match a.slots.iter().position(free) {
                Some(i) => {
                    // 0 is a requester with no connections.
                    a.session_seq = a.session_seq.wrapping_add(1).max(1);
                    let s = &mut a.slots[i];
                    s.conn_id = id;
                    s.session = a.session_seq;
                    s.closing = false;
                    s.peer_done = false;
                    s.owing = 0;
                    s.follows = false;
                    s.recv_len = 0;
                    s.send_len = 0;
                    s.up_left = 0;
                    s.skip = 0;
                    a.m_sessions = a.m_sessions.wrapping_add(1);
                }
                None => {
                    release(a, id);
                }
            }
        }
        NET_MSG_DATA => {
            if p.len() <= CONN_ID_LEN {
                return;
            }
            let id = conn_id(p);
            let data = &p[CONN_ID_LEN..];
            let Some(i) = a.slots.iter().position(|s| s.conn_id == id) else {
                return;
            };
            let s = &mut a.slots[i];
            if s.closing {
                return;
            }
            if s.recv_len + data.len() > RECV_BUF {
                s.closing = true;
                return;
            }
            s.recv[s.recv_len..s.recv_len + data.len()].copy_from_slice(data);
            s.recv_len += data.len();
            drain(a, i);
        }
        NET_MSG_CLOSED | NET_MSG_ERROR => {
            if p.len() >= CONN_ID_LEN {
                let id = conn_id(p);
                if let Some(i) = a.slots.iter().position(|s| s.conn_id == id) {
                    if msg == NET_MSG_CLOSED && peer_finished(p) {
                        a.slots[i].peer_done = true;
                        return;
                    }
                    free_slot(a, i);
                    release(a, id);
                }
            }
        }
        _ => {}
    }
}

fluxor_rt::module_facts! {
    state: AnchorState,
    records: [in 0 NET_IN_ACCEPTS_RECORD = ENVELOPE_HDR + RECV_BUF, out 0 NET_OUT_MAX_RECORD = NET_FRAME_HDR + CONN_ID_LEN + NET_CHUNK],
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
    if state.is_null() || syscalls.is_null() || state_size < core::mem::size_of::<AnchorState>() {
        return -1;
    }
    let sys_ptr = syscalls.cast::<SyscallTable>();
    let a = unsafe { &mut *state.cast::<AnchorState>() };
    a.syscalls = sys_ptr;
    a.net_inbox = Inbox::new();
    a.owed = OwedClose::new();
    a.exec_inbox = Inbox::new();
    a.listen_port = DEFAULT_LISTEN_PORT;
    a.phase = PHASE_INIT;
    for s in a.slots.iter_mut() {
        s.conn_id = SLOT_FREE;
        s.session = 0;
        s.ended = 0;
        s.closing = false;
        s.peer_done = false;
        s.owing = 0;
        s.follows = false;
        s.recv_len = 0;
        s.send_len = 0;
        s.up_left = 0;
        s.skip = 0;
    }
    a.session_seq = 0;
    a.down_active = false;
    a.down_hold_len = 0;
    if !params.is_null() && params_len >= 4 {
        unsafe { parse_tlv(a, params, params_len) };
    }
    // inputs: net_in[0], exec_in[1]; outputs: net_out[0], exec_out[1]
    a.net_in = in_chan;
    a.net_out = out_chan;
    unsafe {
        let sys = &*sys_ptr;
        a.exec_in = dev_channel_port(sys, 0, 1);
        a.exec_out = dev_channel_port(sys, 1, 1);
    }
    if a.exec_in < 0 || a.exec_out < 0 {
        return -1;
    }
    0
}

#[no_mangle]
#[link_section = ".text.module_step"]
pub extern "C" fn module_step(state: *mut u8) -> StepReturn {
    if state.is_null() {
        return StepReturn::error(-1);
    }
    let a = unsafe { &mut *state.cast::<AnchorState>() };
    let sys_ptr = a.syscalls;
    if sys_ptr.is_null() {
        return StepReturn::error(-1);
    }
    if a.phase == PHASE_INIT && unsafe { net_bind(a) } {
        a.phase = PHASE_WAIT_BOUND;
    }
    // Input left on a channel this step: a read loop that ran to its
    // bound, or a channel held back (no session room, a held answer part)
    // until something this step may have cleared. Bytes left unread do
    // not step the module again by themselves.
    let mut net_more = true;
    let mut net_held = false;
    let mut exec_more = true;
    let mut exec_held = false;
    unsafe {
        let sys = &*sys_ptr;
        for _ in 0..8 {
            // A session that cannot take one more net frame holds the
            // transport: the bytes wait in the socket, and TCP windows the
            // peer down, rather than arriving where there is no room.
            // A close the channel has not taken holds it too.
            if !net_room(a) || !a.owed.settled(sys, a.net_out) {
                net_more = false;
                net_held = true;
                break;
            }
            let mut buf = [0u8; ENVELOPE_HDR + RECV_BUF];
            let Some((msg, len)) = read_envelope(&mut a.net_inbox, sys, a.net_in, &mut buf) else {
                net_more = false;
                break;
            };
            let p = &buf[..len];
            on_net(a, msg, p);
        }
        // A held answer part first; nothing more is read until it goes.
        retry_held_part(a);
        for _ in 0..4 {
            if a.down_hold_len > 0 {
                exec_more = false;
                exec_held = true;
                break;
            }
            let mut buf = [0u8; ENVELOPE_HDR + DOC_RESPONSE_MAX];
            let Some((msg, len)) = read_envelope(&mut a.exec_inbox, sys, a.exec_in, &mut buf)
            else {
                exec_more = false;
                break;
            };
            let p = &buf[..len];
            if msg == MSG_DOC_RESPONSE || msg == MSG_JSON_DOC_RESPONSE {
                on_answer(a, p);
            } else if msg == wire::MSG_PART && !on_answer_part(a, p) {
                a.down_hold[..p.len()].copy_from_slice(p);
                a.down_hold_len = p.len();
            }
        }
    }
    for i in 0..MAX_CONNS {
        if a.slots[i].conn_id == SLOT_FREE {
            continue;
        }
        if !a.slots[i].closing {
            flush(a, i);
            drain(a, i);
        }
        let s = &a.slots[i];
        if s.closing || (s.peer_done && answered(a, i)) {
            // The slot remembers the close until it is sent.
            if unsafe { send_close(&*sys_ptr, a.net_out, s.conn_id) } {
                free_slot(a, i);
            }
        }
    }
    // The sessions flushed above may have made room for the held part.
    if a.down_hold_len > 0 {
        retry_held_part(a);
    }
    unsafe { report_ended(a) };
    unsafe {
        let sys = &*sys_ptr;
        let now = dev_millis(sys);
        if telemetry::counters_due(sys, now, &mut a.counters_ms) {
            telemetry::emit_counters(sys, &[a.m_sessions, a.m_requests, a.m_answers, a.m_refused]);
        }
        let again = net_more
            || exec_more
            || (net_held && net_room(a) && a.owed.settled(sys, a.net_out))
            || (exec_held && a.down_hold_len == 0);
        arm_wake(a, sys, now, again);
    }
    StepReturn::Continue
}

/// Hand the held answer part to its session again.
fn retry_held_part(a: &mut AnchorState) {
    if a.down_hold_len == 0 {
        return;
    }
    let mut part = [0u8; wire::FRAME_PAYLOAD_MAX];
    let n = a.down_hold_len;
    part[..n].copy_from_slice(&a.down_hold[..n]);
    if on_answer_part(a, &part[..n]) {
        a.down_hold_len = 0;
    }
}

/// Arm the next step. Writes to `net_in` / `exec_in` and outputs that
/// drain after a refused write step the anchor; this adds the next pass
/// when `again` (input this step left readable) and the counters' period
/// while telemetry is collected.
unsafe fn arm_wake(a: &AnchorState, sys: &SyscallTable, now: u64, again: bool) {
    let mut w = Wake::new(now);
    w.again_if(again);
    if let Some(at) = telemetry::counters_next_ms(sys, a.counters_ms) {
        w.at(at);
    }
    w.arm(sys);
}
