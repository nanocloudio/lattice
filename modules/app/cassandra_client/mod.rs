//! Cassandra CQL connector — a GENUINE per-protocol Fluxor foundation module.
//! CQL is a stream-multiplexed binary FRAME protocol: every frame carries a
//! stream id so many in-flight queries share one connection, and the connection
//! opens with a negotiation — the client sends STARTUP, the server answers READY
//! (open) or AUTHENTICATE, which forces a PLAIN AUTH_RESPONSE / AUTH_SUCCESS
//! exchange. A staged negotiation with a reply-dependent branch over a
//! stream-tagged frame layer is a stateful session, not request/reply.
//!
//! Protocol logic in the host-tested `cql_core.rs`; this file is the I/O pump:
//! connect -> STARTUP -> READY | (AUTHENTICATE -> AUTH_RESPONSE -> AUTH_SUCCESS).
//!
//! Ports:  net_in/net_out (transport), status_out (session status).
//! Params: `authority` (`host[:port]`, port 9042 when omitted), `user`, `pass` (used only if the
//!         server sends AUTHENTICATE).

#![no_std]
#![allow(
    clippy::not_unsafe_ptr_arg_deref,
    reason = "cassandra_client's module_new, module_step and module_drain dereference the \
              state, params and syscall-table pointers the runtime hands them; their validity \
              is the module ABI's contract, which also fixes their signatures"
)]
use core::ffi::c_void;

use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;

include!("../../common/cql_core.rs");

#[path = "../../common/conn_close.rs"]
pub mod conn_close;
#[path = "../../common/envelope.rs"]
pub mod envelope;
use envelope::{read_envelope, Inbox};

#[path = "../../common/authority.rs"]
pub mod authority;
use authority::{Authority, PORT_CASSANDRA};

#[path = "../../../target/fluxor/clustor-common/wake.rs"]
pub mod wake;
use wake::Wake;

use abi::contracts::net::net_proto::{
    conn_id, connected_parts, error_parts, RequesterTag, CMD_CONNECT_TO as NET_CMD_CONNECT_TO,
    CMD_SEND as NET_CMD_SEND, CONNECT_TO_MAX, CONN_ID_LEN, MSG_CLOSED as NET_MSG_CLOSED,
    MSG_CONNECTED as NET_MSG_CONNECTED, MSG_DATA as NET_MSG_DATA, MSG_ERROR as NET_MSG_ERROR,
    REQUESTER_TAG_NONE,
};

/// `conn_id` while there is no connection: 0 is one the transport gives out.
const NO_CONN: u16 = u16::MAX;
const NET_BUF: usize = 2048;
const REQ_BUF: usize = 512;
const ACC_BUF: usize = 8192;
const NAME_BUF: usize = 128;
const CONNECT_TIMEOUT_MS: u64 = 10_000;
const REPLY_TIMEOUT_MS: u64 = 15_000;
/// Wait after a failed session before dialling again.
const RECONNECT_BACKOFF_MS: u64 = 1_000;

#[repr(C)]
struct CqlState {
    syscalls: *const SyscallTable,
    net_in: i32,
    /// The transport input's envelope reading (`common/envelope.rs`).
    net_inbox: Inbox,
    /// The close the network channel has not taken.
    owed_close: conn_close::OwedClose,
    net_out: i32,
    status_out: i32,

    authority: Authority,
    user: [u8; NAME_BUF],
    user_len: u16,
    pass: [u8; NAME_BUF],
    pass_len: u16,

    phase: CPhase,
    conn_id: u16,
    tag: RequesterTag,
    started_ms: u64,
    /// `dev_millis` before which a failed session is not dialled again.
    retry_at_ms: u64,
    draining: u8,

    req: [u8; REQ_BUF],
    req_len: u16,
    req_sent: u16,
    acc: [u8; ACC_BUF],
    acc_len: u32,

    nbuf: [u8; NET_BUF],
    ready: u32,
    errors: u32,
}

fluxor_rt::define_params! {
    CqlState;

    // Tag 1 is retired.
    // The peer, `host[:port]`; the port defaults to 9042.
    4, authority, str, 0 => |s, d, len| {
        if len > 0 {
            s.authority.set(core::slice::from_raw_parts(d, len));
        }
    };
    2, user, str, 0 => |s, d, len| {
        let mut i = 0usize;
        while i < len && (s.user_len as usize) < NAME_BUF {
            s.user[s.user_len as usize] = *d.add(i); s.user_len += 1; i += 1;
        }
    };
    3, pass, str, 0 => |s, d, len| {
        let mut i = 0usize;
        while i < len && (s.pass_len as usize) < NAME_BUF {
            s.pass[s.pass_len as usize] = *d.add(i); s.pass_len += 1; i += 1;
        }
    };
}

fluxor_rt::module_facts! {
    state: CqlState,
    records: [in 0 NET_IN_ACCEPTS_RECORD = NET_BUF, out 0 NET_OUT_MAX_RECORD = NET_BUF],
}

#[no_mangle]
#[link_section = ".text.module_drain"]
pub extern "C" fn module_drain(state: *mut u8) -> i32 {
    unsafe {
        (*(state as *mut CqlState)).draining = 1;
        0
    }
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
    unsafe {
        if syscalls.is_null() || state.is_null() {
            return -1;
        }
        if state_size < core::mem::size_of::<CqlState>() {
            return -2;
        }
        let s = &mut *(state as *mut CqlState);
        let sys = &*(syscalls as *const SyscallTable);
        s.syscalls = sys;
        s.net_in = in_chan;
        s.net_inbox = Inbox::new();
        s.owed_close = conn_close::OwedClose::new();
        s.net_out = out_chan;
        s.status_out = dev_channel_port(sys, 1, 1);
        s.authority.clear();
        s.user_len = 0;
        s.pass_len = 0;
        s.phase = CPhase::Disconnected;
        s.conn_id = NO_CONN;
        s.tag = dev_requester_tag(sys);
        s.started_ms = 0;
        s.retry_at_ms = 0;
        s.draining = 0;
        s.req_len = 0;
        s.req_sent = 0;
        s.acc_len = 0;
        s.ready = 0;
        s.errors = 0;
        parse_tlv(s, params, params_len);
        if !s.authority.adopt(PORT_CASSANDRA) {
            let m = b"[cassandra] refusing to construct: authority (host[:port]) is required";
            dev_log(sys, 2, m.as_ptr(), m.len());
            return -1;
        }
        dev_log(sys, 3, b"[cql] init".as_ptr(), 10);
        0
    }
}

unsafe fn emit_status(s: &mut CqlState, text: &[u8]) {
    let sys = &*s.syscalls;
    if s.status_out >= 0 {
        let poll = (sys.channel_poll)(s.status_out, 0x02);
        if poll > 0 && (poll as u32 & 0x02) != 0 {
            (sys.channel_write)(s.status_out, text.as_ptr(), text.len());
        }
    }
}

unsafe fn feed(s: &mut CqlState, sys: &SyscallTable, ev: CEv, now: u64) {
    let (action, next) = cql_transition(s.phase, ev);
    match action {
        CAct::Connect => {
            let mut payload = [0u8; CONNECT_TO_MAX];
            let n = s.authority.connect_record(&mut payload, s.tag);
            if n > 0 {
                net_write_frame(
                    sys,
                    s.net_out,
                    NET_CMD_CONNECT_TO,
                    payload.as_ptr(),
                    n,
                    s.nbuf.as_mut_ptr(),
                    NET_BUF,
                );
            }
            s.started_ms = now;
        }
        CAct::SendStartup => {
            let mut out = [0u8; REQ_BUF];
            if let Some(n) = cql_startup(&mut out) {
                s.req[..n].copy_from_slice(&out[..n]);
                s.req_len = n as u16;
                s.req_sent = 0;
                s.started_ms = now;
                s.acc_len = 0;
            }
        }
        CAct::SendAuthResponse => {
            let ul = s.user_len as usize;
            let pl = s.pass_len as usize;
            let mut u = [0u8; NAME_BUF];
            u[..ul].copy_from_slice(&s.user[..ul]);
            let mut pw = [0u8; NAME_BUF];
            pw[..pl].copy_from_slice(&s.pass[..pl]);
            let mut out = [0u8; REQ_BUF];
            if let Some(n) = cql_auth_response(&u[..ul], &pw[..pl], &mut out) {
                s.req[..n].copy_from_slice(&out[..n]);
                s.req_len = n as u16;
                s.req_sent = 0;
                s.started_ms = now;
            }
        }
        CAct::Fail => {
            if s.conn_id != NO_CONN {
                s.owed_close.close(sys, s.net_out, s.conn_id);
            }
            s.conn_id = NO_CONN;
            s.acc_len = 0;
            s.req_len = 0;
            s.req_sent = 0;
            s.errors = s.errors.wrapping_add(1);
            s.retry_at_ms = now.saturating_add(RECONNECT_BACKOFF_MS);
            emit_status(s, b"cassandra: connect failed\n");
        }
        CAct::None => {}
    }
    if next == CPhase::Ready && s.phase != CPhase::Ready {
        s.ready = s.ready.wrapping_add(1);
        emit_status(s, b"cassandra: session ready\n");
    }
    s.phase = next;
}

#[no_mangle]
#[link_section = ".text.module_step"]
pub extern "C" fn module_step(state: *mut u8) -> StepReturn {
    unsafe {
        let s = &mut *(state as *mut CqlState);
        let sys = &*s.syscalls;
        let now = dev_millis(sys);

        if s.phase == CPhase::Disconnected
            && s.draining == 0
            && s.authority.is_set()
            && now >= s.retry_at_ms
        {
            feed(s, sys, CEv::Start, now);
        }

        if s.net_in >= 0 {
            loop {
                // Nothing more is read while a close is owed: the channel that
                // has no room for it would have none for the next.
                if !s.owed_close.settled(sys, s.net_out) {
                    break;
                }
                let poll = (sys.channel_poll)(s.net_in, 0x01);
                if poll <= 0 || (poll as u32 & 0x01) == 0 {
                    break;
                }
                let Some((msg, plen)) = read_envelope(&mut s.net_inbox, sys, s.net_in, &mut s.nbuf)
                else {
                    break;
                };
                let payload = s.nbuf.as_ptr();
                let pl = core::slice::from_raw_parts(payload, plen);
                match msg {
                    NET_MSG_CONNECTED if s.phase == CPhase::Connecting => {
                        if let Some(c) = connected_parts(pl) {
                            let (id, tag) = (c.conn_id, c.requester_tag);
                            if tag == s.tag || tag == REQUESTER_TAG_NONE {
                                s.conn_id = id;
                                feed(s, sys, CEv::Connected, now);
                            }
                        }
                    }
                    NET_MSG_DATA if s.phase != CPhase::Disconnected => {
                        if plen > CONN_ID_LEN && conn_id(pl) == s.conn_id {
                            let data_len = plen - CONN_ID_LEN;
                            let space = ACC_BUF - s.acc_len as usize;
                            let take = if data_len < space { data_len } else { space };
                            core::ptr::copy_nonoverlapping(
                                payload.add(CONN_ID_LEN),
                                s.acc.as_mut_ptr().add(s.acc_len as usize),
                                take,
                            );
                            s.acc_len += take as u32;
                            // Process every complete frame. A `while let`
                            // here would hold the `s.acc` borrow from the
                            // scrutinee across the body (2021 temporary
                            // scope), colliding with the compaction below.
                            #[allow(
                                clippy::while_let_loop,
                                reason = "a while-let would hold the s.acc borrow from the scrutinee across the body's in-place compaction (2021 temporary scope)"
                            )]
                            loop {
                                let f = match cql_parse_frame(&s.acc[..s.acc_len as usize]) {
                                    Some(f) => f,
                                    None => break,
                                };
                                if let Some(ev) = cql_classify(f.opcode) {
                                    feed(s, sys, ev, now);
                                }
                                let total = f.total;
                                let rem = s.acc_len as usize - total;
                                let mut k = 0usize;
                                while k < rem {
                                    s.acc[k] = s.acc[total + k];
                                    k += 1;
                                }
                                s.acc_len = rem as u32;
                                if s.acc_len == 0 {
                                    break;
                                }
                            }
                        }
                    }
                    NET_MSG_CLOSED if s.phase != CPhase::Disconnected => {
                        if plen >= CONN_ID_LEN && conn_id(pl) == s.conn_id {
                            feed(s, sys, CEv::PeerClosed, now);
                        }
                    }
                    NET_MSG_ERROR => {
                        // A tagged error is a connect-phase failure and is
                        // ours by tag alone; an untagged one belongs to an
                        // established connection and routes by conn id.
                        if let Some((id, _errno, tag)) = error_parts(pl) {
                            let ours = if tag == REQUESTER_TAG_NONE {
                                (s.phase == CPhase::Connecting)
                                    || (s.phase != CPhase::Disconnected && id == s.conn_id)
                            } else {
                                s.phase == CPhase::Connecting && tag == s.tag
                            };
                            if ours {
                                feed(s, sys, CEv::NetError, now);
                            }
                        }
                    }
                    _ => {}
                }
            }
        }

        if s.conn_id != NO_CONN && s.req_sent < s.req_len {
            let max_chunk = NET_BUF - NET_FRAME_HDR - CONN_ID_LEN;
            while s.req_sent < s.req_len {
                let poll = (sys.channel_poll)(s.net_out, 0x02);
                if poll <= 0 || (poll as u32 & 0x02) == 0 {
                    break;
                }
                let remaining = (s.req_len - s.req_sent) as usize;
                let chunk = if remaining < max_chunk {
                    remaining
                } else {
                    max_chunk
                };
                let total_payload = chunk + CONN_ID_LEN;
                s.nbuf[0] = NET_CMD_SEND;
                s.nbuf[1] = (total_payload & 0xff) as u8;
                s.nbuf[2] = (total_payload >> 8) as u8;
                s.nbuf[NET_FRAME_HDR..NET_FRAME_HDR + CONN_ID_LEN]
                    .copy_from_slice(&s.conn_id.to_le_bytes());
                core::ptr::copy_nonoverlapping(
                    s.req.as_ptr().add(s.req_sent as usize),
                    s.nbuf.as_mut_ptr().add(NET_FRAME_HDR + CONN_ID_LEN),
                    chunk,
                );
                (sys.channel_write)(s.net_out, s.nbuf.as_ptr(), NET_FRAME_HDR + total_payload);
                s.req_sent += chunk as u16;
            }
        }

        if !matches!(s.phase, CPhase::Disconnected | CPhase::Ready) {
            let budget = if s.phase == CPhase::Connecting {
                CONNECT_TIMEOUT_MS
            } else {
                REPLY_TIMEOUT_MS
            };
            if now.wrapping_sub(s.started_ms) > budget {
                feed(s, sys, CEv::NetError, now);
            }
        }

        if s.draining == 1 && matches!(s.phase, CPhase::Disconnected | CPhase::Ready) {
            if s.conn_id != NO_CONN {
                s.owed_close.close(sys, s.net_out, s.conn_id);
                s.conn_id = NO_CONN;
            }
            if s.owed_close.settled(sys, s.net_out) {
                return StepReturn::Done;
            }
        }
        arm_wake(s, sys, now);
        StepReturn::Continue
    }
}

/// The next step: the redial after a failed session's backoff, the connect
/// or reply timeout while one is awaited; inputs and drained outputs wake
/// the rest.
unsafe fn arm_wake(s: &CqlState, sys: &SyscallTable, now: u64) {
    let mut w = Wake::new(now);
    match s.phase {
        CPhase::Disconnected => {
            if s.draining == 0 && s.authority.is_set() {
                w.at(s.retry_at_ms);
            }
        }
        CPhase::Ready => {}
        CPhase::Connecting => w.after(s.started_ms, CONNECT_TIMEOUT_MS + 1),
        _ => w.after(s.started_ms, REPLY_TIMEOUT_MS + 1),
    }
    w.arm(sys);
}
