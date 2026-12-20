//! compaction_coordinator — retention floors and the MVCC GC floor.
//!
//! Two jobs, kept apart because they carry different authority (see
//! `modules/common/compaction_floor.rs`):
//!
//! 1. **Floors for `durability`**. Keeps, per kpg, the lowest of the floors
//!    its sources declared (`MSG_RETENTION_FLOOR`) and of its committed GC
//!    floor, and emits it as `MSG_COMPACTION_FLOOR`: when it moves, again
//!    within every republish period, and as `u64::MAX` once nothing holds
//!    the kpg any more.
//!
//! 2. **The MVCC GC floor**. Collects fenced `MSG_RETENTION_CLAIM` records,
//!    computes a candidate floor and **proposes** it. It never advances the
//!    floor locally: only a `MSG_GC_FLOOR_COMMITTED` record coming back
//!    through consensus does, and `kv_state_worker` reclaims behind that
//!    same record and nothing else. The worker sends the last one again
//!    after a restart; a repeat changes nothing.
//!
//! The operator's claim is made here from `operator_retain_revisions`: it
//! is configuration, counted back from the revision the active-read claim
//! names. Its default retains everything, so a graph that has not opted
//! into GC proposes nothing.
//!
//! Wire shapes (`modules/common/wire.rs`):
//!   in  MSG_RETENTION_FLOOR   `[source:u8][kpg_id:u16 LE][floor:u64 LE]`
//!   in  MSG_RETENTION_CLAIM   encoded `RetentionClaim`
//!   in  MSG_GC_FLOOR_COMMITTED encoded `GcFloorRecord`
//!   out MSG_COMPACTION_FLOOR  `[kpg_id:u16 LE][floor_revision:u64 LE]`
//!   out MSG_GC_FLOOR_PROPOSE  encoded `GcFloorRecord`, or the same record
//!       as a gateway proposal (`propose_wrap`)

#![no_std]
#![allow(
    clippy::not_unsafe_ptr_arg_deref,
    reason = "compaction_coordinator's module_new and module_step dereference the state, \
              params and syscall-table pointers the runtime hands them; their validity is the \
              module ABI's contract, which also fixes their signatures"
)]
use core::ffi::c_void;

use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;

#[path = "../../common/types.rs"]
pub mod types;

#[path = "../../common/wire.rs"]
pub mod wire;

use wire::{
    write_record_proposal, MSG_COMPACTION_FLOOR, MSG_GC_FLOOR_COMMITTED, MSG_GC_FLOOR_PROPOSE,
    MSG_RETENTION_CLAIM, MSG_RETENTION_FLOOR, RECORD_PROPOSAL_HDR,
};

#[path = "../../common/compaction_floor.rs"]
pub mod compaction_floor;
use compaction_floor::{
    ClaimTable, FloorBlocked, FloorTable, GcFloorRecord, RetentionClaim, DEFAULT_REQUIRED_SOURCES,
    GC_FLOOR_WIRE_LEN, REPUBLISH_MS,
};

#[path = "../../common/telemetry.rs"]
pub mod telemetry;

#[path = "../../common/envelope.rs"]
pub mod envelope;
use envelope::{read_envelope, Inbox, ENVELOPE_HDR};

#[path = "../../../target/fluxor/clustor-common/wake.rs"]
pub mod wake;
use wake::Wake;

/// How often the GC floor is evaluated. A proposal is a consensus round
/// trip, so one per claim update would buy nothing.
const EVALUATE_MS: u64 = 1_000;

/// Scratch large enough for the biggest inbound payload.
const SCRATCH: usize = 64;

fluxor_rt::define_params! {
    CompState;

    // How many revisions below the active-read claim (the revision the
    // state worker needs no history below) the operator wants kept. The
    // default keeps everything, so GC is inert until a deployment opts in.
    1, operator_retain_revisions, u32, 0xFFFF_FFFF
        => |s, d, len| { s.operator_retain_revisions = p_u32(d, len, 0, 0xFFFF_FFFF); };

    // Identity stamped into proposed floor records so a committed
    // record names who decided it.
    2, proposer_id, u32, 1
        => |s, d, len| { s.proposer_id = p_u32(d, len, 0, 1); };

    // Bit set of claim sources that MUST be fresh before the floor may
    // advance (see `compaction_floor::source_bit`). Default = the two
    // sources that exist today: active-read (bit 0) + operator (bit 1).
    3, required_sources, u8, 3
        => |s, d, len| { s.required_sources = p_u8(d, len, 0, 3); };

    // 1 = propose through `gateway.client_requests`
    // (`wire::write_record_proposal`); the committed record comes back on
    // `gc_committed` from `kv_state_worker.records_out`. 0 = bare
    // `MSG_GC_FLOOR_PROPOSE` envelopes.
    4, propose_wrap, u32, 0
        => |s, d, len| { s.propose_wrap = p_u32(d, len, 0, 0); };
}

#[repr(C)]
struct CompState {
    syscalls: *const SyscallTable,
    in_chan: i32,
    out_chan: i32,
    // Additional inputs, discovered in module_new; -1 when unwired.
    watch_floor_in: i32,
    lease_floor_in: i32,
    claims_in: i32,
    gc_committed_in: i32,
    /// Each input's envelope reading (`common/envelope.rs`).
    in_inbox: Inbox,
    watch_floor_inbox: Inbox,
    lease_floor_inbox: Inbox,
    claims_inbox: Inbox,
    gc_committed_inbox: Inbox,
    logged_claim: bool,
    logged_prop: bool,
    logged_commit: bool,
    // GC proposals (output index 1).
    gc_propose_out: i32,

    // Params.
    operator_retain_revisions: u32,
    proposer_id: u32,
    required_sources: u8,
    _pad: [u8; 3],
    propose_wrap: u32,

    // Telemetry counters (ids follow manifest `[observability] metrics`).
    m_updates: u64,
    m_floors_emitted: u64,
    m_claims: u64,
    m_proposals: u64,
    m_commits: u64,
    m_blocked: u64,
    /// `dev_millis` of the last counters emit.
    counters_ms: u64,
    evaluate_at_ms: u64,
    floors: FloorTable,
    claims: ClaimTable,
}

impl CompState {
    fn init(&mut self, sys: *const SyscallTable) {
        self.syscalls = sys;
        self.in_chan = -1;
        self.out_chan = -1;
        self.watch_floor_in = -1;
        self.lease_floor_in = -1;
        self.claims_in = -1;
        self.gc_committed_in = -1;
        self.in_inbox = Inbox::new();
        self.watch_floor_inbox = Inbox::new();
        self.lease_floor_inbox = Inbox::new();
        self.claims_inbox = Inbox::new();
        self.gc_committed_inbox = Inbox::new();
        self.logged_claim = false;
        self.logged_prop = false;
        self.logged_commit = false;
        self.gc_propose_out = -1;
        self.operator_retain_revisions = u32::MAX;
        self.propose_wrap = 0;
        self.proposer_id = 1;
        self.required_sources = DEFAULT_REQUIRED_SOURCES;
        self._pad = [0; 3];
        self.m_updates = 0;
        self.m_floors_emitted = 0;
        self.m_claims = 0;
        self.m_proposals = 0;
        self.m_commits = 0;
        self.m_blocked = 0;
        self.counters_ms = 0;
        self.evaluate_at_ms = 0;
        self.floors = FloorTable::new();
        self.claims.init(DEFAULT_REQUIRED_SOURCES);
    }
}

unsafe fn write_envelope(sys: &SyscallTable, chan: i32, mt: u8, body: &[u8]) -> bool {
    if chan < 0 || body.len() > SCRATCH {
        return false;
    }
    let mut buf = [0u8; 3 + SCRATCH];
    let total = 3 + body.len();
    buf[0] = mt;
    buf[1] = (body.len() & 0xFF) as u8;
    buf[2] = ((body.len() >> 8) & 0xFF) as u8;
    buf[3..total].copy_from_slice(body);
    (sys.channel_write)(chan, buf.as_mut_ptr(), total) == total as i32
}

fluxor_rt::module_facts! { state: CompState }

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
    if state_size < core::mem::size_of::<CompState>() {
        return -1;
    }
    let s = unsafe { &mut *state.cast::<CompState>() };
    s.init(syscalls.cast::<SyscallTable>());
    if !params.is_null() && params_len >= 4 {
        unsafe { parse_tlv(s, params, params_len) };
    }
    s.claims.init(s.required_sources);
    s.in_chan = in_chan;
    s.out_chan = out_chan;
    unsafe {
        let sys = &*syscalls.cast::<SyscallTable>();
        s.watch_floor_in = dev_channel_port(sys, 0, 1);
        s.lease_floor_in = dev_channel_port(sys, 0, 2);
        s.claims_in = dev_channel_port(sys, 0, 3);
        s.gc_committed_in = dev_channel_port(sys, 0, 4);
        s.gc_propose_out = dev_channel_port(sys, 1, 1);
    }
    0
}

/// Handle one decoded envelope from any inbound port. Message TYPE, not
/// port, decides the meaning — a claim source and a floor declaration
/// can share a channel without ambiguity.
unsafe fn handle(s: &mut CompState, sys: &SyscallTable, mt: u8, body: &[u8]) {
    match (mt, body) {
        (MSG_RETENTION_FLOOR, [source, k0, k1, f0, f1, f2, f3, f4, f5, f6, f7, ..]) => {
            s.m_updates += 1;
            let kpg_id = u16::from_le_bytes([*k0, *k1]);
            let floor = u64::from_le_bytes([*f0, *f1, *f2, *f3, *f4, *f5, *f6, *f7]);
            if !s.floors.declare(*source, kpg_id, floor) {
                log(sys, b"[coor] floor not kept");
            }
        }
        (MSG_RETENTION_CLAIM, _) => {
            if RetentionClaim::decode(body).is_some_and(|c| s.claims.observe_claim(&c)) {
                s.m_claims += 1;
                if !s.logged_claim {
                    s.logged_claim = true;
                    log(sys, b"[coor] claim");
                }
            }
        }
        // The committed decision: the one path that advances anything.
        (MSG_GC_FLOOR_COMMITTED, _) => {
            let Some(rec) = GcFloorRecord::decode(body) else {
                return;
            };
            if let Some(floor) = s.claims.observe_committed_floor(&rec) {
                s.m_commits += 1;
                if !s.logged_commit {
                    s.logged_commit = true;
                    log(sys, b"[coor] committed");
                }
                if !s.floors.commit(rec.kpg_id, floor) {
                    log(sys, b"[coor] floor not kept");
                }
            }
        }
        _ => {}
    }
}

fn log(sys: &SyscallTable, what: &[u8]) {
    // SAFETY: `sys` is the runtime's table; the line is this module's.
    unsafe { dev_log(sys, 3, what.as_ptr(), what.len()) };
}

/// Tell `durability` the next floor that moved or is due. One the channel
/// refuses stays due.
/// Tell every floor that is due. True when all were told; false when the
/// channel refused one (its drain wakes the module for the rest).
unsafe fn tell_floor(s: &mut CompState, sys: &SyscallTable, now_ms: u64) -> bool {
    while let Some((kpg_id, floor)) = s.floors.due(now_ms) {
        let mut out = [0u8; 10];
        out[0..2].copy_from_slice(&kpg_id.to_le_bytes());
        out[2..10].copy_from_slice(&floor.to_le_bytes());
        if !write_envelope(sys, s.out_chan, MSG_COMPACTION_FLOOR, &out) {
            return false;
        }
        s.floors.told(kpg_id, floor, now_ms);
        s.m_floors_emitted += 1;
    }
    true
}

/// When a floor told at or before `now_ms` is next due to be told again:
/// the least time for which [`FloorTable::due`] answers, found by halving
/// the [`REPUBLISH_MS`] after `now_ms` within which every told floor falls
/// due. `None` while no floor is held. Asked only once none is due at
/// `now_ms`.
fn floor_due_ms(floors: &mut FloorTable, now_ms: u64) -> Option<u64> {
    let mut hi = now_ms.saturating_add(REPUBLISH_MS);
    floors.due(hi)?;
    let mut lo = now_ms;
    while hi - lo > 1 {
        let mid = lo + (hi - lo) / 2;
        if floors.due(mid).is_some() {
            hi = mid;
        } else {
            lo = mid;
        }
    }
    Some(hi)
}

/// Write one GC floor proposal on `gc_propose_out`, bare or as a gateway
/// proposal (`propose_wrap`). The wrapped record's type is the committed
/// one: what the log hands back is what was proposed, byte for byte.
unsafe fn write_gc_proposal(s: &CompState, sys: &SyscallTable, record: &[u8]) -> bool {
    if s.propose_wrap == 0 {
        return write_envelope(sys, s.gc_propose_out, MSG_GC_FLOOR_PROPOSE, record);
    }
    let mut buf = [0u8; RECORD_PROPOSAL_HDR + GC_FLOOR_WIRE_LEN];
    s.gc_propose_out >= 0
        && write_record_proposal(&mut buf, MSG_GC_FLOOR_COMMITTED, record)
            .is_some_and(|n| (sys.channel_write)(s.gc_propose_out, buf.as_mut_ptr(), n) == n as i32)
}

/// Restate the operator's claim, then try to propose a floor for every kpg
/// we hold claims for.
unsafe fn evaluate(s: &mut CompState, sys: &SyscallTable, now_ms: u64) {
    s.claims.claim_operator(s.operator_retain_revisions);
    for i in 0..usize::from(s.claims.len) {
        let Some(kpg_id) = s.claims.entries.get(i).map(|e| e.kpg_id) else {
            return;
        };
        match s.claims.plan_propose(kpg_id, now_ms, s.proposer_id) {
            Ok(rec) => {
                let mut buf = [0u8; GC_FLOOR_WIRE_LEN];
                if rec.encode(&mut buf).is_some() && write_gc_proposal(s, sys, &buf) {
                    s.m_proposals += 1;
                    if !s.logged_prop {
                        s.logged_prop = true;
                        log(sys, b"[coor] proposed");
                    }
                } else {
                    s.claims.unpropose(kpg_id);
                }
            }
            Err(FloorBlocked::NoAdvance { .. }) | Err(FloorBlocked::ProposalOutstanding) => {}
            Err(_) => s.m_blocked += 1,
        }
    }
}

#[no_mangle]
#[link_section = ".text.module_step"]
pub extern "C" fn module_step(state: *mut u8) -> StepReturn {
    if state.is_null() {
        return StepReturn::error(-1);
    }
    let s = unsafe { &mut *state.cast::<CompState>() };
    let sys = s.syscalls;
    if sys.is_null() {
        return StepReturn::Continue;
    }
    let mut scratch = [0u8; ENVELOPE_HDR + SCRATCH];
    unsafe {
        let sysr = &*sys;
        // One envelope per wired input per step — bounded work, and no
        // input can starve another; a step that read one is stepped again
        // for what is left.
        let mut more = false;
        for input in 0..5 {
            let (chan, inbox) = match input {
                0 => (s.in_chan, &mut s.in_inbox),
                1 => (s.watch_floor_in, &mut s.watch_floor_inbox),
                2 => (s.lease_floor_in, &mut s.lease_floor_inbox),
                3 => (s.claims_in, &mut s.claims_inbox),
                _ => (s.gc_committed_in, &mut s.gc_committed_inbox),
            };
            if let Some((mt, len)) = read_envelope(inbox, sysr, chan, &mut scratch) {
                handle(s, sysr, mt, &scratch[..len]);
                more = true;
            }
        }

        let now_ms = dev_millis(sysr);
        let told = tell_floor(s, sysr, now_ms);
        if now_ms >= s.evaluate_at_ms {
            s.evaluate_at_ms = now_ms.saturating_add(EVALUATE_MS);
            evaluate(s, sysr, now_ms);
        }

        // Counters, at a coarse cadence. Ids follow manifest order.
        if telemetry::counters_due(sysr, now_ms, &mut s.counters_ms) {
            telemetry::emit_counters(
                sysr,
                &[
                    s.m_updates,
                    s.m_floors_emitted,
                    s.m_claims,
                    s.m_proposals,
                    s.m_commits,
                    s.m_blocked,
                ],
            );
        }

        // The next step: input left unread, the next floor to tell again,
        // the next evaluation while a claim is held (nothing to plan
        // without one), and the counters' window while telemetry is
        // collected.
        let mut w = Wake::new(now_ms);
        w.again_if(more);
        if told {
            if let Some(at) = floor_due_ms(&mut s.floors, now_ms) {
                w.at(at);
            }
        }
        if s.claims.len > 0 {
            w.at(s.evaluate_at_ms);
        }
        if let Some(at) = telemetry::counters_next_ms(sysr, s.counters_ms) {
            w.at(at);
        }
        w.arm(sysr);
    }
    StepReturn::Continue
}
