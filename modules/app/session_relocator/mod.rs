//! session_relocator — turns a placement decision into a worker
//! relocation on the edge anchors.
//!
//! A placement event advances the cluster placement epoch and *causes
//! affected sessions to rebind*; it does not itself stamp any session's
//! epoch. This module is that cause. On a `MSG_PLACEMENT_EPOCH_EVENT` (or an operator
//! `MSG_SESSION_RELOCATE` command on `cmd_in`) it emits
//! `MSG_SESSION_RELOCATE{target_worker}` to each wired anchor, which
//! drives a per-session SessionCtrlV1 handoff from the source worker
//! onto the target — each rebind advancing only that session's epoch.
//!
//! It carries no session state: the anchor owns the handoff machine,
//! the workers own the movable state, and the directory owns the
//! binding. The relocator only decides *when* and *to which worker*.
//!
//! Ports:
//! - **`epoch_events`** — `MSG_PLACEMENT_EPOCH_EVENT` from substrate
//!   `control_plane`.
//! - **`cmd_in`** — operator `MSG_SESSION_RELOCATE` (a manual drain of
//!   a worker for maintenance).
//! - **`relocate_out`** — `MSG_SESSION_RELOCATE` to the anchors.

#![no_std]
#![allow(
    clippy::not_unsafe_ptr_arg_deref,
    reason = "session_relocator's module_new and module_step dereference the state, params and \
              syscall-table pointers the runtime hands them; their validity is the module \
              ABI's contract, which also fixes their signatures"
)]

use core::ffi::c_void;

use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;

#[path = "../../common/wire.rs"]
pub mod wire;

#[path = "../../common/session_core.rs"]
pub mod session_core;

#[path = "../../common/telemetry.rs"]
pub mod telemetry;

#[path = "../../common/envelope.rs"]
pub mod envelope;

#[path = "../../../target/fluxor/clustor-common/wake.rs"]
pub mod wake;
use envelope::{read_envelope, Inbox, ENVELOPE_HDR};
use wake::Wake;

use session_core::placement_event_epoch;
use wire::{MSG_PLACEMENT_EPOCH_EVENT, MSG_SESSION_RELOCATE};

const SCRATCH_BUF_SIZE: usize = 256;

#[repr(C)]
struct RelocatorState {
    syscalls: *const SyscallTable,

    epoch_events_in: i32,
    cmd_in: i32,
    /// Each input's envelope reading (`common/envelope.rs`).
    epoch_events_inbox: Inbox,
    cmd_inbox: Inbox,
    relocate_out: i32,

    /// The worker the next placement event moves sessions ONTO. It
    /// alternates: a graph has an active worker and a standby, and a
    /// placement event drains whichever is currently active onto the
    /// other. Starts at 1 (drain worker 0 onto worker 1 first).
    next_target: u8,
    /// Placement epoch we last acted on (monotonic guard).
    last_epoch: u32,

    m_relocations: u64,
    /// `dev_millis` of the last module-scope counter emit.
    counters_ms: u64,
    /// Test/bring-up self-trigger: emit one relocation this many ms after
    /// the first step (0 = disabled). Production drives relocation from
    /// placement events, not this.
    fire_after_ms: u64,
    /// When the self-trigger fires (`dev_millis`); 0 until the first step.
    fire_at_ms: u64,
    fired: bool,

    /// An envelope read whole: header room, then the payload.
    scratch: [u8; ENVELOPE_HDR + SCRATCH_BUF_SIZE],
}

fluxor_rt::define_params! {
    RelocatorState;

    // Number of anchor workers to alternate between (2 by default).
    1, workers, u8, 2
        => |s, d, len| { let _ = p_u8(d, len, 0, 2); let _ = s; };

    // Self-fire this many ms after the first step (0 = disabled).
    // Bring-up / tests.
    2, fire_after_ms, u32, 0
        => |s, d, len| { s.fire_after_ms = p_u32(d, len, 0, 0) as u64; };
}

impl RelocatorState {
    fn init(&mut self, syscalls: *const SyscallTable) {
        self.syscalls = syscalls;
        self.epoch_events_in = -1;
        self.cmd_in = -1;
        self.epoch_events_inbox = Inbox::new();
        self.cmd_inbox = Inbox::new();
        self.relocate_out = -1;
        self.next_target = 1;
        self.last_epoch = 0;
        self.m_relocations = 0;
        self.counters_ms = 0;
        self.fire_after_ms = 0;
        self.fire_at_ms = 0;
        self.fired = false;
    }
}

fn emit_relocate(st: &mut RelocatorState, target: u8) {
    let mut buf = [0u8; 4];
    buf[0] = MSG_SESSION_RELOCATE;
    buf[1] = 1;
    buf[2] = 0;
    buf[3] = target;
    unsafe {
        let sys = st.syscalls;
        if !sys.is_null() && st.relocate_out >= 0 {
            let _ = ((*sys).channel_write)(st.relocate_out, buf.as_mut_ptr(), 4);
        }
    }
    st.m_relocations = st.m_relocations.wrapping_add(1);
    // Next placement event drains the other way.
    st.next_target ^= 1;
}

fluxor_rt::module_facts! { state: RelocatorState }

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
    if state_size < core::mem::size_of::<RelocatorState>() {
        return -1;
    }
    let sys_ptr = syscalls.cast::<SyscallTable>();
    let st = unsafe { &mut *state.cast::<RelocatorState>() };
    st.init(sys_ptr);
    if !params.is_null() && params_len >= 4 {
        unsafe { parse_tlv(st, params, params_len) };
    }

    // inputs: epoch_events[0], cmd_in[1]; outputs: relocate_out[0], metrics[1]
    st.epoch_events_in = in_chan;
    st.relocate_out = out_chan;
    unsafe {
        let sys = &*sys_ptr;
        st.cmd_in = dev_channel_port(sys, 0, 1);
    }
    0
}

#[no_mangle]
#[link_section = ".text.module_step"]
pub extern "C" fn module_step(state: *mut u8) -> StepReturn {
    if state.is_null() {
        return StepReturn::error(-1);
    }
    let st = unsafe { &mut *state.cast::<RelocatorState>() };
    unsafe {
        let sys_ptr = st.syscalls;
        if sys_ptr.is_null() {
            return StepReturn::Continue;
        }
        let sys = &*sys_ptr;

        while let Some((mt, len)) = read_envelope(
            &mut st.epoch_events_inbox,
            sys,
            st.epoch_events_in,
            &mut st.scratch,
        ) {
            if mt == MSG_PLACEMENT_EPOCH_EVENT {
                let mut tmp = [0u8; SCRATCH_BUF_SIZE];
                tmp[..len].copy_from_slice(&st.scratch[..len]);
                if let Some(e) = placement_event_epoch(mt, &tmp[..len]) {
                    if e > st.last_epoch {
                        st.last_epoch = e;
                        let target = st.next_target;
                        emit_relocate(st, target);
                    }
                }
            }
        }
        while let Some((mt, len)) =
            read_envelope(&mut st.cmd_inbox, sys, st.cmd_in, &mut st.scratch)
        {
            // Operator-driven drain: the command names the target worker.
            if mt == MSG_SESSION_RELOCATE && len >= 1 {
                let target = st.scratch[0];
                emit_relocate(st, target);
            }
        }

        let now = dev_millis(sys);
        let armed = !st.fired && st.fire_after_ms != 0;
        if armed && st.fire_at_ms == 0 {
            st.fire_at_ms = now.saturating_add(st.fire_after_ms);
        }
        if armed && now >= st.fire_at_ms {
            st.fired = true;
            let target = st.next_target;
            emit_relocate(st, target);
        }
        if telemetry::counters_due(sys, now, &mut st.counters_ms) {
            telemetry::emit_counters(sys, &[st.m_relocations]);
        }
        // With no input wired and the self-trigger spent (or off), nothing
        // can ask for a relocation again.
        if st.epoch_events_in < 0 && st.cmd_in < 0 && (st.fired || st.fire_after_ms == 0) {
            return StepReturn::Done;
        }
        arm_wake(st, sys, now);
    }
    StepReturn::Continue
}

/// Arm the next step: the self-trigger while it is pending, and the
/// counter line while telemetry is collected. Inputs wake the rest.
unsafe fn arm_wake(st: &RelocatorState, sys: &SyscallTable, now: u64) {
    let mut w = Wake::new(now);
    if !st.fired && st.fire_after_ms != 0 {
        w.at(st.fire_at_ms);
    }
    if let Some(at) = telemetry::counters_next_ms(sys, st.counters_ms) {
        w.at(at);
    }
    w.arm(sys);
}
