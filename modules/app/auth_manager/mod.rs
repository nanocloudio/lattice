//! auth_manager — adapter-facing auth and identity translation.
//!
//! Minimal implementation. Maintains a static principal
//! table keyed by `(protocol, credential bytes)` and answers
//! `MSG_AUTH_REQUEST` envelopes with `MSG_AUTH_DECISION`. Real
//! deployments would source the table from a CP-Raft principal
//! manifest; today we ship with an in-memory list seeded at
//! `module_new` via `params` so tests can drive it deterministically.
//!
//! Wire shapes (see `modules/common/wire.rs`):
//!
//!   MSG_AUTH_REQUEST  payload:
//!     `[protocol:u8][tenant_id:u32 LE][cred_len:u16 LE][cred…]`
//!
//!   MSG_AUTH_DECISION payload:
//!     `[decision:u8][principal_len:u8][principal…]`
//!     `decision`: 0 = deny, 1 = allow.

#![no_std]

use core::ffi::c_void;

use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;

#[path = "../../common/types.rs"]
pub mod types;

#[path = "../../common/wire.rs"]
pub mod wire;

use wire::{MSG_AUTH_DECISION, MSG_AUTH_REQUEST};

#[path = "../../common/auth_table.rs"]
pub mod auth_table;
use auth_table::{decide, AuthTable};

#[path = "../../common/telemetry.rs"]
pub mod telemetry;

#[path = "../../common/envelope.rs"]
pub mod envelope;
use envelope::{read_envelope, Inbox, ENVELOPE_HDR};

#[path = "../../../target/fluxor/clustor-common/wake.rs"]
pub mod wake;
use wake::Wake;

/// Requests answered in one step; a step that answers this many is
/// stepped again for the rest.
const REQUESTS_PER_STEP: u32 = 16;

#[repr(C)]
struct AuthState {
    syscalls: *const SyscallTable,
    in_chan: i32,
    /// The input's envelope reading (`common/envelope.rs`).
    in_inbox: Inbox,
    out_chan: i32,
    // Dedicated `metrics` output port (output index 3), discovered in
    // module_new; -1 when unwired.
    _pad: i32,
    // Module-scope counters (ids follow manifest `[observability] metrics`).
    m_requests: u64,
    m_allows: u64,
    m_denies: u64,
    /// `dev_millis` of the last counters emit.
    counters_ms: u64,
    table: AuthTable,
}

impl AuthState {
    fn init(&mut self, sys: *const SyscallTable) {
        self.syscalls = sys;
        self.in_chan = -1;
        self.in_inbox = Inbox::new();
        self.out_chan = -1;
        self._pad = 0;
        self.m_requests = 0;
        self.m_allows = 0;
        self.m_denies = 0;
        self.counters_ms = 0;
        self.table.init();
    }
}

unsafe fn write_envelope(sys: &SyscallTable, chan: i32, mt: u8, body: &[u8]) -> bool {
    if chan < 0 || body.len() > u16::MAX as usize {
        return false;
    }
    let mut buf = [0u8; 256];
    let total = 3 + body.len();
    if total > buf.len() {
        return false;
    }
    buf[0] = mt;
    buf[1] = (body.len() & 0xFF) as u8;
    buf[2] = ((body.len() >> 8) & 0xFF) as u8;
    buf[3..total].copy_from_slice(body);
    (sys.channel_write)(chan, buf.as_mut_ptr(), total) == total as i32
}

fluxor_rt::module_facts! { state: AuthState }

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
    if state_size < core::mem::size_of::<AuthState>() {
        return -1;
    }
    let s = unsafe { &mut *state.cast::<AuthState>() };
    s.init(syscalls.cast::<SyscallTable>());
    s.in_chan = in_chan;
    s.out_chan = out_chan;
    // Dedicated telemetry port (output index 3: auth_decision,
    // decision_request, audit, metrics).
    0
}

#[no_mangle]
#[link_section = ".text.module_step"]
pub extern "C" fn module_step(state: *mut u8) -> StepReturn {
    if state.is_null() {
        return StepReturn::error(-1);
    }
    let s = unsafe { &mut *state.cast::<AuthState>() };
    let sys = s.syscalls;
    if sys.is_null() {
        return StepReturn::Continue;
    }
    let mut scratch = [0u8; ENVELOPE_HDR + 256];
    let mut taken = 0u32;
    unsafe {
        while taken < REQUESTS_PER_STEP {
            let Some((mt, len)) = read_envelope(&mut s.in_inbox, &*sys, s.in_chan, &mut scratch)
            else {
                break;
            };
            taken += 1;
            if mt == MSG_AUTH_REQUEST && len >= 7 {
                let protocol = scratch[0];
                let _tenant = u32::from_le_bytes([scratch[1], scratch[2], scratch[3], scratch[4]]);
                let cred_len = u16::from_le_bytes([scratch[5], scratch[6]]) as usize;
                if 7 + cred_len <= len {
                    let cred = &scratch[7..7 + cred_len];
                    let mut out = [0u8; 64];
                    if let Some(n) = decide(&s.table, protocol, cred, &mut out) {
                        s.m_requests += 1;
                        if out[0] == 1 {
                            s.m_allows += 1;
                        } else {
                            s.m_denies += 1;
                        }
                        let _ = write_envelope(&*sys, s.out_chan, MSG_AUTH_DECISION, &out[..n]);
                    }
                }
            }
        }

        // Observability: emit module-scope counters on the metrics port at a
        // coarse cadence (no-op until wired). ids follow manifest order.
        let now = dev_millis(&*sys);
        if telemetry::counters_due(&*sys, now, &mut s.counters_ms) {
            telemetry::emit_counters(&*sys, &[s.m_requests, s.m_allows, s.m_denies]);
        }
        let mut w = Wake::new(now);
        w.again_if(taken == REQUESTS_PER_STEP);
        if let Some(at) = telemetry::counters_next_ms(&*sys, s.counters_ms) {
            w.at(at);
        }
        w.arm(&*sys);
    }
    StepReturn::Continue
}
