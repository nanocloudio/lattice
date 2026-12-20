//! Partition demultiplexer — dense partition hosting.
//!
//! In `partition_fanout` mode the `kv_request_router` keeps partition 0
//! on its direct ports and prefixes every frame bound for a higher
//! partition with `[partition_id:u16 LE]`, writing it to a single
//! multiplexed output. This module strips the tag and forwards the frame
//! to `part<partition_id>_out`, so N partitions cost the router ONE
//! output port instead of N — lifting the 2-partition ceiling that the
//! fluxor 16-output-port cap otherwise imposes on the keyed data path.
//!
//! Purely mechanical and stateless per frame: read one envelope, take the
//! partition id off the front of its payload, re-emit the SAME envelope
//! type with the remaining payload on the owning egress. A tag naming a
//! partition this instance does not serve (out of range or unwired) is
//! dropped and counted — never folded onto a wrong partition, which would
//! corrupt another range's log or store.

#![no_std]
#![allow(
    clippy::not_unsafe_ptr_arg_deref,
    reason = "partition_demux's module_new and module_step dereference the state, params and \
              syscall-table pointers the runtime hands them; their validity is the module \
              ABI's contract, which also fixes their signatures"
)]
use core::ffi::c_void;

use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;

#[path = "../../common/wire.rs"]
pub mod wire;

#[path = "../../common/telemetry.rs"]
pub mod telemetry;

#[path = "../../common/envelope.rs"]
pub mod envelope;
use envelope::{read_envelope, Inbox, ENVELOPE_HDR};

#[path = "../../../target/fluxor/clustor-common/wake.rs"]
pub mod wake;
use wake::Wake;

const ENV_BUF: usize = 4096;
/// Egress ports part0_out..part7_out.
const MAX_LOCAL_PARTITIONS: usize = 8;

fluxor_rt::define_params! {
    DemuxState;

    // Partitions this instance serves (1..=8). A tag at or above this is
    // dropped: the port for it is not wired.
    1, n_partitions, u8, 2
        => |s, d, len| { s.n_partitions = p_u8(d, len, 0, 2); };
}

#[repr(C)]
struct DemuxState {
    syscalls: *const SyscallTable,
    tagged_in: i32,
    /// `tagged_in`'s envelope reading (`common/envelope.rs`).
    tagged_inbox: Inbox,
    outs: [i32; MAX_LOCAL_PARTITIONS],
    n_partitions: u8,
    /// `dev_millis` of the last counters emit.
    counters_ms: u64,
    m_routed: u64,
    m_dropped: u64,
    env: [u8; ENV_BUF],
}

impl DemuxState {
    fn init(&mut self, sys: *const SyscallTable) {
        self.syscalls = sys;
        self.tagged_in = -1;
        self.tagged_inbox = Inbox::new();
        self.outs = [-1; MAX_LOCAL_PARTITIONS];
        self.n_partitions = 2;
        self.counters_ms = 0;
        self.m_routed = 0;
        self.m_dropped = 0;
        self.env = [0; ENV_BUF];
    }
}

fluxor_rt::module_facts! { state: DemuxState }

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
    if state_size < core::mem::size_of::<DemuxState>() {
        return -1;
    }
    let sys_ptr = syscalls.cast::<SyscallTable>();
    let s = unsafe { &mut *state.cast::<DemuxState>() };
    s.init(sys_ptr);
    if !params.is_null() && params_len >= 4 {
        unsafe { parse_tlv(s, params, params_len) };
    }
    s.tagged_in = in_chan;
    // Egress ports: part0_out is the module's primary output (out_chan);
    // part1_out..part7_out follow on output group 1.
    s.outs[0] = out_chan;
    unsafe {
        let sys = &*sys_ptr;
        for i in 1..MAX_LOCAL_PARTITIONS {
            s.outs[i] = dev_channel_port(sys, 1, i as u8);
        }
        // metrics is the output AFTER the 8 partition egresses.
    }
    if s.n_partitions == 0 || s.n_partitions as usize > MAX_LOCAL_PARTITIONS {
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
    let s = unsafe { &mut *state.cast::<DemuxState>() };
    let sys_ptr = s.syscalls;
    if sys_ptr.is_null() {
        return StepReturn::error(-1);
    }

    // Fan a bounded number of frames per step so one busy demux cannot
    // starve the scheduler; a step that hit the bound is stepped again.
    let mut more = false;
    unsafe {
        let sys = &*sys_ptr;
        for i in 0..16 {
            more = i == 15;
            let mut scratch = [0u8; ENVELOPE_HDR + ENV_BUF];
            let Some((msg, len)) =
                read_envelope(&mut s.tagged_inbox, sys, s.tagged_in, &mut scratch)
            else {
                more = false;
                break;
            };
            let payload = &scratch[..len];
            if payload.len() < 2 {
                s.m_dropped = s.m_dropped.wrapping_add(1);
                continue;
            }
            let pid = u16::from_le_bytes([payload[0], payload[1]]) as usize;
            let body = &payload[2..];
            if pid >= s.n_partitions as usize || pid >= MAX_LOCAL_PARTITIONS || s.outs[pid] < 0 {
                // A tag we cannot serve is dropped, never re-homed: folding
                // it onto another partition would corrupt that range.
                s.m_dropped = s.m_dropped.wrapping_add(1);
                continue;
            }
            let at = wire::ENVELOPE_HDR;
            if at + body.len() > s.env.len() {
                s.m_dropped = s.m_dropped.wrapping_add(1);
                continue;
            }
            s.env[at..at + body.len()].copy_from_slice(body);
            if write_envelope(sys, s.outs[pid], msg, body.len(), &mut s.env) {
                s.m_routed = s.m_routed.wrapping_add(1);
            } else {
                s.m_dropped = s.m_dropped.wrapping_add(1);
            }
        }
    }

    unsafe {
        let sys = &*sys_ptr;
        let now = dev_millis(sys);
        if telemetry::counters_due(sys, now, &mut s.counters_ms) {
            telemetry::emit_counters(sys, &[s.m_routed, s.m_dropped]);
        }
        arm_wake(s, sys, now, more);
    }
    StepReturn::Continue
}

/// The next step: the next pass while frames are left unread, else the
/// counters' window while telemetry is collected, else the next write.
unsafe fn arm_wake(s: &DemuxState, sys: &SyscallTable, now: u64, more: bool) {
    let mut w = Wake::new(now);
    w.again_if(more);
    if let Some(at) = telemetry::counters_next_ms(sys, s.counters_ms) {
        w.at(at);
    }
    w.arm(sys);
}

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
    env[0] = msg_type;
    env[1] = (payload_len & 0xFF) as u8;
    env[2] = ((payload_len >> 8) & 0xFF) as u8;
    let total = wire::ENVELOPE_HDR + payload_len;
    (sys.channel_write)(chan, env.as_mut_ptr(), total) == total as i32
}
