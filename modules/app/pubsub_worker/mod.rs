//! pubsub_worker — Redis pub/sub session state as a movable worker.
//!
//! Redis pub/sub has no cursor, so a message published while a
//! subscriber is disconnected is lost and undetectable. Holding the
//! subscription state in a worker that can be handed off — not in the
//! anchor's per-connection slot — is what lets it survive a worker
//! move. A subscriber connection is a session
//! (`session_id = [anchor_id:8][conn_generation:8]`); its subscription
//! list crosses a worker move in the handoff blob, so a maintenance
//! window does not drop the subscriber's messages.
//!
//! The anchor keeps the transport, the RESP codec and the ingress hold
//! buffer; command traffic on the same connection is unaffected and
//! stays `drain_only`.
//!
//! Ports:
//! - **`ctrl_in`** — from the redis anchor: SessionCtrlV1 frames
//!   (`0x70..=0x9F`), the session-scoped `MSG_PUBSUB_CTRL`
//!   subscribe/unsubscribe, and the connectionless `MSG_PUBSUB_PUBLISH`.
//! - **`ctrl_out`** — everything back to the anchor on one ordered
//!   channel: SessionCtrlV1 replies (`MSG_SC_*`), `MSG_PUBSUB_MSG`
//!   pushes toward subscribers, and `MSG_PUBSUB_PUBLISHED` receiver
//!   counts back to publishers. One channel keeps message pushes
//!   ordered ahead of a handoff's `EXPORT_BEGIN`, which the
//!   delivery-cursor check relies on.

#![no_std]
#![allow(
    clippy::not_unsafe_ptr_arg_deref,
    reason = "pubsub_worker's module_new and module_step dereference the state, params and \
              syscall-table pointers the runtime hands them; their validity is the module \
              ABI's contract, which also fixes their signatures"
)]

use core::ffi::c_void;

use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;

#[path = "../../common/wire.rs"]
pub mod wire;

#[path = "../../common/pubsub_core.rs"]
pub mod pubsub_core;

#[path = "../../common/session_worker.rs"]
pub mod session_worker;

#[path = "../../common/telemetry.rs"]
pub mod telemetry;

#[path = "../../common/edge_queue.rs"]
pub mod edge_queue;

#[path = "../../common/envelope.rs"]
pub mod envelope;

#[path = "../../../target/fluxor/clustor-common/wake.rs"]
pub mod wake;
use envelope::{read_envelope, Inbox, ENVELOPE_HDR};
use wake::Wake;

use edge_queue::FrameQueue;
use pubsub_core::{SubTable, SUB_REFUSED};
use session_worker::session_core::session_ctrl as sc;
use session_worker::session_core::{worker_id, SessionId, CLASS_PUBSUB};
use session_worker::{SessionWorker, WorkerAction};
use wire::{
    MSG_PUBSUB_CTRL, MSG_PUBSUB_MSG, MSG_PUBSUB_PUBLISH, MSG_PUBSUB_PUBLISHED,
    PUBSUB_CTRL_PSUBSCRIBE, PUBSUB_CTRL_PUNSUBSCRIBE, PUBSUB_CTRL_SUBSCRIBE,
    PUBSUB_CTRL_UNSUBSCRIBE, PUBSUB_KIND_MESSAGE, PUBSUB_KIND_PMESSAGE, PUBSUB_KIND_PSUBSCRIBE,
    PUBSUB_KIND_PUNSUBSCRIBE, PUBSUB_KIND_SUBSCRIBE, PUBSUB_KIND_UNSUBSCRIBE,
};

const SCRATCH_BUF_SIZE: usize = pubsub_core::FRAME_MAX;
const MAX_SESSIONS: usize = 128;
/// Replies waiting for room on `ctrl_out`. Nothing is read from `ctrl_in`
/// while any waits, so this holds what one input answers at most: an
/// acknowledgement for each name a SUBSCRIBE carries, or an export.
const OUTQ_BYTES: usize = 8192;
/// Envelopes taken off `ctrl_in` in one step; more waiting step the
/// module again in the next pass.
const FRAMES_PER_STEP: u32 = 64;

/// A PUBLISH part way through its fan-out: `ctrl_out` had no room for the
/// delivery to session `next`. Its payload stays in `publish` and the
/// fan-out goes on from there; nothing is read meanwhile, so every session
/// sees messages in the order published and none is passed over.
struct Fanout {
    active: bool,
    len: usize,
    next: usize,
    receivers: u32,
}

#[repr(C)]
struct PubsubState {
    syscalls: *const SyscallTable,

    ctrl_in: i32,
    /// `ctrl_in`'s envelope reading (`common/envelope.rs`).
    ctrl_inbox: Inbox,
    /// Replies, session frames and message pushes alike, so the anchor
    /// relays every message before it sees EXPORT_BEGIN: the handoff's
    /// cursor check depends on that order.
    ctrl_out: i32,
    outq: FrameQueue<OUTQ_BYTES>,
    fanout: Fanout,
    publish: [u8; SCRATCH_BUF_SIZE],

    worker_ordinal: u8,

    m_subs: u64,
    m_published: u64,
    m_delivered: u64,
    /// `dev_millis` of the last module-scope counter emit.
    counters_ms: u64,

    subs: [SubTable; MAX_SESSIONS],
    sw: SessionWorker<MAX_SESSIONS>,
    /// An envelope read whole: header room, then the payload.
    scratch: [u8; ENVELOPE_HDR + SCRATCH_BUF_SIZE],
}

fluxor_rt::define_params! {
    PubsubState;

    1, worker_id, u8, 0
        => |s, d, len| { s.worker_ordinal = p_u8(d, len, 0, 0); };
}

impl PubsubState {
    fn init(&mut self, syscalls: *const SyscallTable) {
        self.syscalls = syscalls;
        self.ctrl_in = -1;
        self.ctrl_inbox = Inbox::new();
        self.ctrl_out = -1;
        self.outq.reset();
        self.fanout = Fanout {
            active: false,
            len: 0,
            next: 0,
            receivers: 0,
        };
        self.worker_ordinal = 0;
        self.m_subs = 0;
        self.m_published = 0;
        self.m_delivered = 0;
        self.counters_ms = 0;
        let mut i = 0;
        while i < MAX_SESSIONS {
            self.subs[i] = SubTable::new();
            i += 1;
        }
        self.sw.init(worker_id(CLASS_PUBSUB, 0));
    }
}

/// Write one envelope to `chan`: `false` when it had no room.
unsafe fn write_envelope(sys: &SyscallTable, chan: i32, msg_type: u8, payload: &[u8]) -> bool {
    let mut buf = [0u8; SCRATCH_BUF_SIZE + ENVELOPE_HDR];
    let total = ENVELOPE_HDR + payload.len();
    if chan < 0 || total > buf.len() {
        return false;
    }
    buf[0] = msg_type;
    buf[1..ENVELOPE_HDR].copy_from_slice(&(payload.len() as u16).to_le_bytes());
    buf[ENVELOPE_HDR..total].copy_from_slice(payload);
    (sys.channel_write)(chan, buf.as_mut_ptr(), total) == total as i32
}

/// Send one envelope to the anchor, behind any that wait; with no room on
/// the channel it waits in `outq`.
fn send(
    syscalls: *const SyscallTable,
    chan: i32,
    outq: &mut FrameQueue<OUTQ_BYTES>,
    msg_type: u8,
    payload: &[u8],
) -> bool {
    if syscalls.is_null() || chan < 0 {
        return false;
    }
    // SAFETY: the module's syscall table, checked non-null.
    if outq.is_empty() && unsafe { write_envelope(&*syscalls, chan, msg_type, payload) } {
        return true;
    }
    let len = (payload.len() as u16).to_le_bytes();
    outq.push(&[&[msg_type], &len, payload])
}

/// Write waiting envelopes, in order, while `ctrl_out` takes them: `true`
/// once none is left.
fn flush_outq(st: &mut PubsubState) -> bool {
    let (sys, chan) = (st.syscalls, st.ctrl_out);
    if sys.is_null() || chan < 0 {
        return st.outq.is_empty();
    }
    while let Some(f) = st.outq.front() {
        let n = f.len();
        // SAFETY: the module's syscall table, checked non-null; `f` is `n`
        // readable bytes.
        if unsafe { ((*sys).channel_write)(chan, f.as_mut_ptr(), n) } != n as i32 {
            return false;
        }
        st.outq.pop();
    }
    true
}

// ── Session control ───────────────────────────────────────────────────

fn handle_session_frame(st: &mut PubsubState, msg_type: u8, payload: &[u8]) {
    let (sys, chan) = (st.syscalls, st.ctrl_out);
    let PubsubState { sw, outq, subs, .. } = st;
    let mut sink = |m: u8, p: &[u8]| send(sys, chan, outq, m, p);
    let action = sw.handle_frame(msg_type, payload, &mut sink);
    match action {
        WorkerAction::Attached(idx) => {
            subs[idx] = SubTable::new();
        }
        WorkerAction::Detached(idx, _, _) | WorkerAction::ImportDiscarded(idx, _) => {
            subs[idx] = SubTable::new();
        }
        WorkerAction::Drain(idx) => {
            let mut blob = [0u8; SCRATCH_BUF_SIZE];
            let n = subs[idx].export(&mut blob);
            if sw.declare_drained(idx, &mut sink) {
                let _ = sw.export(idx, &blob[..n], &mut sink);
            }
        }
        WorkerAction::Imported(idx) => {
            match SubTable::import(sw.import_blob()) {
                Some(t) => subs[idx] = t,
                None => sw.forget(idx),
            }
            sw.import_applied(idx);
        }
        WorkerAction::None
        | WorkerAction::Resumed(_, _)
        | WorkerAction::Reinstated(_)
        | WorkerAction::EpochBumped(_, _) => {}
    }
}

// ── Data plane ────────────────────────────────────────────────────────

fn handle_ctrl(st: &mut PubsubState, payload: &[u8]) {
    // [session_id:16][epoch:4][ctrl:1][count:1] then count × [len:2][name…]
    if payload.len() < sc::SESSION_HEADER + 2 {
        return;
    }
    let sid = session_worker::sid_of(payload);
    let epoch = sc::epoch(payload);
    let Some(idx) = st.sw.admit(&sid, epoch) else {
        return; // fenced
    };
    st.sw.consumed(idx);
    let ctrl = payload[sc::SESSION_HEADER];
    let count = payload[sc::SESSION_HEADER + 1] as usize;
    let is_pattern = matches!(ctrl, PUBSUB_CTRL_PSUBSCRIBE | PUBSUB_CTRL_PUNSUBSCRIBE);
    let is_sub = matches!(ctrl, PUBSUB_CTRL_SUBSCRIBE | PUBSUB_CTRL_PSUBSCRIBE);
    let ack_kind = match ctrl {
        PUBSUB_CTRL_SUBSCRIBE => PUBSUB_KIND_SUBSCRIBE,
        PUBSUB_CTRL_UNSUBSCRIBE => PUBSUB_KIND_UNSUBSCRIBE,
        PUBSUB_CTRL_PSUBSCRIBE => PUBSUB_KIND_PSUBSCRIBE,
        PUBSUB_CTRL_PUNSUBSCRIBE => PUBSUB_KIND_PUNSUBSCRIBE,
        _ => return,
    };

    if count == 0 && !is_sub {
        // Unsubscribe-all of this kind.
        let n = st.subs[idx].remove_all(is_pattern);
        emit_ack(st, idx, &sid, epoch, ack_kind, n as u32, &[]);
        return;
    }

    let mut at = sc::SESSION_HEADER + 2;
    let mut i = 0;
    while i < count {
        if at + 2 > payload.len() {
            break;
        }
        let len = u16::from_le_bytes([payload[at], payload[at + 1]]) as usize;
        at += 2;
        if at + len > payload.len() {
            break;
        }
        let name = &payload[at..at + len];
        at += len;
        let after = if is_sub {
            match st.subs[idx].add(name, is_pattern) {
                Some(n) => {
                    st.m_subs = st.m_subs.wrapping_add(1);
                    n as u32
                }
                // Not subscribed, and said so: an acknowledgement would
                // have the client wait for messages that never come.
                None => SUB_REFUSED,
            }
        } else {
            st.subs[idx].remove(name, is_pattern) as u32
        };
        // One acknowledgement per name, carrying the running count —
        // exactly Redis's per-channel subscribe/unsubscribe reply.
        emit_ack(st, idx, &sid, epoch, ack_kind, after, name);
        i += 1;
    }
}

fn emit_ack(
    st: &mut PubsubState,
    idx: usize,
    sid: &SessionId,
    epoch: u32,
    kind: u8,
    count: u32,
    channel: &[u8],
) {
    st.sw.produced(idx);
    let PubsubState {
        scratch,
        outq,
        syscalls,
        ctrl_out,
        ..
    } = st;
    let body = build_msg(scratch, sid, epoch, kind, count, channel, &[], &[]);
    let _ = send(*syscalls, *ctrl_out, outq, MSG_PUBSUB_MSG, body);
}

/// The channel and message of a PUBLISH payload:
/// `[corr:8][channel_len:2][channel…][message_len:2][message…]`.
fn publish_parts(payload: &[u8]) -> Option<(&[u8], &[u8])> {
    let field = |at: usize| -> Option<&[u8]> {
        let n = u16::from_le_bytes([*payload.get(at)?, *payload.get(at + 1)?]) as usize;
        payload.get(at + 2..at + 2 + n)
    };
    let channel = field(8)?;
    Some((channel, field(10 + channel.len())?))
}

/// Begin a PUBLISH's fan-out.
fn handle_publish(st: &mut PubsubState, payload: &[u8]) {
    let fits =
        publish_parts(payload).is_some_and(|(c, m)| c.len() + m.len() <= pubsub_core::PUBLISH_MAX);
    if !fits {
        // The anchor refuses one this long before it is sent.
        return;
    }
    st.m_published = st.m_published.wrapping_add(1);
    st.publish[..payload.len()].copy_from_slice(payload);
    st.fanout = Fanout {
        active: true,
        len: payload.len(),
        next: 0,
        receivers: 0,
    };
    step_fanout(st);
}

/// Deliver the PUBLISH in `publish` to each session from `fanout.next` on,
/// while `ctrl_out` takes the deliveries; after the last, answer the
/// publisher its receiver count.
fn step_fanout(st: &mut PubsubState) {
    if !st.fanout.active || st.syscalls.is_null() {
        return;
    }
    let PubsubState {
        publish,
        fanout,
        subs,
        sw,
        scratch,
        outq,
        syscalls,
        ctrl_out,
        m_delivered,
        ..
    } = st;
    let payload = &publish[..fanout.len];
    if let Some((channel, message)) = publish_parts(payload) {
        while fanout.next < MAX_SESSIONS {
            let i = fanout.next;
            let pattern = if sw.slots[i].in_service() {
                subs[i].delivery_for(channel)
            } else {
                None
            };
            if let Some(pattern) = pattern {
                let kind = if pattern.is_empty() {
                    PUBSUB_KIND_MESSAGE
                } else {
                    PUBSUB_KIND_PMESSAGE
                };
                let body = build_msg(
                    scratch,
                    sw.slots[i].session_id(),
                    sw.slots[i].epoch(),
                    kind,
                    0,
                    channel,
                    pattern,
                    message,
                );
                // SAFETY: the module's syscall table, checked non-null.
                if !unsafe { write_envelope(&**syscalls, *ctrl_out, MSG_PUBSUB_MSG, body) } {
                    return;
                }
                sw.produced(i);
                *m_delivered = m_delivered.wrapping_add(1);
                fanout.receivers += 1;
            }
            fanout.next += 1;
        }
    }
    // Receiver count back to the publisher.
    let mut reply = [0u8; 12];
    reply[..8].copy_from_slice(&payload[..8]);
    reply[8..].copy_from_slice(&fanout.receivers.to_le_bytes());
    fanout.active = false;
    let _ = send(*syscalls, *ctrl_out, outq, MSG_PUBSUB_PUBLISHED, &reply);
}

/// Build a `MSG_PUBSUB_MSG` body into `buf`, returning the slice.
///   [session_id:16][epoch:4][kind:1][count:4]
///   [channel_len:2][channel…][pattern_len:2][pattern…]
///   [message_len:2][message…]
#[allow(
    clippy::too_many_arguments,
    reason = "MSG_PUBSUB_MSG's fields, in wire order"
)]
fn build_msg<'a>(
    buf: &'a mut [u8],
    sid: &SessionId,
    epoch: u32,
    kind: u8,
    count: u32,
    channel: &[u8],
    pattern: &[u8],
    message: &[u8],
) -> &'a [u8] {
    sc::put_session_header(buf, sid, epoch);
    let mut n = sc::SESSION_HEADER;
    buf[n] = kind;
    n += 1;
    buf[n..n + 4].copy_from_slice(&count.to_le_bytes());
    n += 4;
    for field in [channel, pattern, message] {
        let l = field.len().min(u16::MAX as usize);
        buf[n..n + 2].copy_from_slice(&(l as u16).to_le_bytes());
        n += 2;
        buf[n..n + l].copy_from_slice(&field[..l]);
        n += l;
    }
    &buf[..n]
}

// ── Module ABI ────────────────────────────────────────────────────────

fluxor_rt::module_facts! { state: PubsubState }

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
    if state_size < core::mem::size_of::<PubsubState>() {
        return -1;
    }
    let sys_ptr = syscalls.cast::<SyscallTable>();
    let st = unsafe { &mut *state.cast::<PubsubState>() };
    st.init(sys_ptr);
    if !params.is_null() && params_len >= 4 {
        unsafe { parse_tlv(st, params, params_len) };
    }
    st.sw
        .init(worker_id(CLASS_PUBSUB, u16::from(st.worker_ordinal)));

    // inputs: ctrl_in[0]; outputs: ctrl_out[0].
    st.ctrl_in = in_chan;
    st.ctrl_out = out_chan;
    0
}

#[no_mangle]
#[link_section = ".text.module_step"]
pub extern "C" fn module_step(state: *mut u8) -> StepReturn {
    if state.is_null() {
        return StepReturn::error(-1);
    }
    let st = unsafe { &mut *state.cast::<PubsubState>() };
    unsafe {
        let sys_ptr = st.syscalls;
        if sys_ptr.is_null() {
            return StepReturn::Continue;
        }
        let sys = &*sys_ptr;
        // What the anchor has not taken yet goes before anything new is
        // read. A refused write stops the loop: the drain steps it again.
        let mut w = Wake::new(dev_millis(sys));
        let mut budget = FRAMES_PER_STEP;
        loop {
            let clear = flush_outq(st);
            if clear {
                step_fanout(st);
            }
            if !clear || st.fanout.active {
                break;
            }
            if budget == 0 {
                w.again();
                break;
            }
            let Some((mt, len)) =
                read_envelope(&mut st.ctrl_inbox, sys, st.ctrl_in, &mut st.scratch)
            else {
                break;
            };
            budget -= 1;
            let mut tmp = [0u8; SCRATCH_BUF_SIZE];
            tmp[..len].copy_from_slice(&st.scratch[..len]);
            if (0x70..=0x9F).contains(&mt) {
                handle_session_frame(st, mt, &tmp[..len]);
            } else if mt == MSG_PUBSUB_CTRL {
                handle_ctrl(st, &tmp[..len]);
            } else if mt == MSG_PUBSUB_PUBLISH {
                handle_publish(st, &tmp[..len]);
            }
        }

        if telemetry::counters_due(sys, w.now(), &mut st.counters_ms) {
            telemetry::emit_counters(sys, &[st.m_subs, st.m_published, st.m_delivered]);
        }
        if let Some(at) = telemetry::counters_next_ms(sys, st.counters_ms) {
            w.at(at);
        }
        w.arm(sys);
    }
    StepReturn::Continue
}
