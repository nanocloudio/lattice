//! timestamp_allocator — the replicated MVCC timestamp authority.
//!
//! # Core invariant: durability before issuance
//!
//! **A timestamp interval is handed out only after the high water
//! covering it has been durably committed.** Nothing this module has
//! merely *proposed* is issuable. Concretely, `try_issue` cuts only from
//! `[issued_high_water, committed_high_water)`, and
//! `committed_high_water` moves for exactly one reason: a record arrived
//! on `committed_state`.
//!
//! The failure this prevents is not hypothetical. If the allocator
//! granted from an advance it had only proposed, and that proposal were
//! lost to a leadership change before commit, the next allocator would
//! recover a lower high water and re-issue the very same timestamps —
//! two different writes at one MVCC timestamp, which is silent
//! corruption of every snapshot read taken afterwards. Deterministic
//! apply (from prior state plus committed command) and
//! durability honesty (nothing claims durability before the durable
//! proof) are
//! the same rule seen from the two ends.
//!
//! So the request path is:
//!
//! ```text
//!   request → covered by the committed reserve?
//!             ├─ yes → grant immediately, advance issued_high_water
//!             └─ no  → HOLD the request in a bounded queue,
//!                      propose a high-water advance,
//!                      wait for it on committed_state,
//!                      then grant.
//! ```
//!
//! and there is no fourth branch. A full hold queue is a typed
//! `REJECT_QUEUE_FULL`, not a grant from thin air —
//! exhaustion produces bounded backpressure or typed failure, never a
//! weaker consistency mode.
//!
//! # Restart and leadership change
//!
//! On init the allocator knows **nothing** — not even that it is the
//! same process that ran a second ago. It starts `Unestablished` and
//! answers every request with `REJECT_NOT_READY`. Only committed records
//! establish it, and because those records belong to a previous
//! incarnation, folding them in adopts the high water but *no reserve*
//! (`issued_high_water` is snapped up to `committed_high_water`) and
//! bumps this allocator's epoch strictly past every epoch it saw. Its
//! first grant therefore cannot happen until its own, epoch-bumped
//! advance has committed. That is "move beyond every previously
//! issued interval" made structural rather than checked.
//!
//! # Bounds
//!
//! Fixed hold queue (`HOLD_CAPACITY`), no allocation, at most one
//! inbound message consumed and at most one outbound envelope written
//! per step, one advance proposal outstanding at a time.
//!
//! Ports:  in  0 `lease_request`, 1 `committed_state`
//!         out 0 `lease_grant`, 1 `propose_out`, 2 `metrics`
//! Params: `allocator_id`, `advance_chunk`.
//!
//! Record format, succession rules, and the reserve state machine live
//! in `modules/common/mvcc.rs` and are host-tested in
//! `tests/contract_mvcc.rs`; this file is the I/O pump over them.

#![no_std]
#![allow(
    clippy::not_unsafe_ptr_arg_deref,
    reason = "timestamp_allocator's module_new and module_step dereference the state, params \
              and syscall-table pointers the runtime hands them; their validity is the module \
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

#[path = "../../common/mvcc.rs"]
pub mod mvcc;

use mvcc::{
    encode_grant, encode_reject, IssueError, LeaseRequest, ReservePhase, ReserveState,
    TimestampLease, DEFAULT_ADVANCE_CHUNK, LEASE_GRANT_WIRE_LEN, LEASE_REJECT_WIRE_LEN,
    LEASE_REQUEST_WIRE_LEN, LEASE_WIRE_LEN, MSG_TS_LEASE, MSG_TS_LEASE_GRANT, MSG_TS_LEASE_REJECT,
    MSG_TS_LEASE_REQUEST, MSG_WAL_REPLAY_COMPLETE, REJECT_QUEUE_FULL,
};

#[path = "../../common/telemetry.rs"]
pub mod telemetry;

#[path = "../../common/envelope.rs"]
pub mod envelope;
use envelope::{read_envelope, Inbox, ENVELOPE_HDR};

#[path = "../../../target/fluxor/clustor-common/wake.rs"]
pub mod wake;
use wake::Wake;

/// Requests held while an advance commits. Fixed; overflow is a typed
/// reject, never a grow.
const HOLD_CAPACITY: usize = 32;

/// Scratch big enough for the largest inbound payload (a 40-byte lease
/// record) with headroom.
const SCRATCH: usize = 64;

/// How long an advance may go uncommitted before it is proposed again.
/// Longer than a commit takes on a healthy cluster, so a copy is sent only
/// when the first one is likely lost; a copy that was not needed commits
/// and changes nothing.
const ADVANCE_RESEND_MS: u64 = 2_000;

/// Expiry stamped into granted leases.
///
/// Deliberately zero in v1: the only clock this module could read is a
/// LOCAL one, and a locally sampled value written into a replicated
/// record is exactly the non-determinism deterministic apply forbids
/// and
/// `mvcc::HYBRID_NOT_ENABLED` warns about. Lease expiry becomes real
/// when it can be driven from the replicated tick source
/// (`ttl_scheduler`'s `MSG_LEASE_TICK`) — a later slice. Until
/// then a zero expiry means "no administrative deadline", and nothing in
/// the ordering path ever reads the field anyway.
const LEASE_EXPIRY_NONE: u64 = 0;

#[repr(C)]
struct AllocState {
    syscalls: *const SyscallTable,
    // in 0 / out 0 (module_new args), remaining ports discovered by index.
    request_in: i32,
    grant_out: i32,
    committed_in: i32,
    propose_out: i32,
    /// Each input's envelope reading (`common/envelope.rs`).
    request_inbox: Inbox,
    committed_inbox: Inbox,

    // ── params ──
    allocator_id: u32,
    advance_chunk: u32,
    /// Auto-grant target: `issued_to` identity for the
    /// unsolicited worker leases this allocator proposes as replicated
    /// `MSG_TS_LEASE_GRANT` records. `0` = auto-grant disabled
    /// (request/reply only).
    auto_grant_to: u32,
    /// Timestamps per auto-granted lease.
    auto_grant_size: u32,
    /// Milliseconds between bootstrap probes while `Unestablished`, and
    /// between reserve top-up checks once established. Grants
    /// themselves are demand-driven (the worker requests on
    /// `lease_request` when low), so an idle graph proposes nothing
    /// after the initial establishment + first grant.
    auto_grant_interval_ms: u32,
    /// Wrap outbound proposals in clustor's `MSG_CLIENT_PROPOSAL`
    /// envelope with `LATTICE_RECORD_TAG` (`1`, for graphs whose
    /// `propose_out` is wired to `gateway.client_requests`), or emit
    /// bare records (`0`, the contract-test surface).
    propose_wrap: u32,

    /// `dev_millis` at which the auto-grant/bootstrap cadence next acts
    /// (0: not started; the first is one interval after the first step).
    auto_at_ms: u64,

    // ── Metric counters (ids follow manifest `[observability] metrics`) ──
    m_grants: u64,
    m_proposals: u64,
    m_holds: u64,
    m_rejects: u64,
    /// `dev_millis` of the last counters emit.
    counters_ms: u64,

    /// When the outstanding advance was last proposed, device-local
    /// milliseconds. It only paces the resend and reaches no record.
    proposed_ms: u64,

    // ── the reserve state machine ──
    reserve: ReserveState,

    // Bounded FIFO of held requests: `hold[head .. head+len)` modulo
    // capacity. FIFO because a starved requester must eventually be
    // served; LIFO would let a busy stream indefinitely postpone one.
    hold: [LeaseRequest; HOLD_CAPACITY],
    hold_head: u16,
    hold_len: u16,
}

impl AllocState {
    fn init(&mut self, sys: *const SyscallTable) {
        self.syscalls = sys;
        self.request_in = -1;
        self.grant_out = -1;
        self.committed_in = -1;
        self.propose_out = -1;
        self.request_inbox = Inbox::new();
        self.committed_inbox = Inbox::new();
        self.allocator_id = 1;
        self.advance_chunk = DEFAULT_ADVANCE_CHUNK as u32;
        self.auto_grant_to = 0;
        self.auto_grant_size = DEFAULT_ADVANCE_CHUNK as u32;
        self.auto_grant_interval_ms = 2000;
        self.propose_wrap = 0;
        self.auto_at_ms = 0;
        self.m_grants = 0;
        self.m_proposals = 0;
        self.m_holds = 0;
        self.m_rejects = 0;
        self.counters_ms = 0;
        self.proposed_ms = 0;
        self.reserve.init(1);
        self.hold = [LeaseRequest {
            corr_id: 0,
            requester: 0,
            size: 0,
        }; HOLD_CAPACITY];
        self.hold_head = 0;
        self.hold_len = 0;
    }

    /// Push one request onto the hold queue. `false` at capacity — the
    /// caller answers with `REJECT_QUEUE_FULL`.
    fn hold_push(&mut self, req: LeaseRequest) -> bool {
        if self.hold_len as usize >= HOLD_CAPACITY {
            return false;
        }
        let idx = (self.hold_head as usize + self.hold_len as usize) % HOLD_CAPACITY;
        self.hold[idx] = req;
        self.hold_len += 1;
        true
    }

    /// Oldest held request, without removing it.
    fn hold_peek(&self) -> Option<LeaseRequest> {
        if self.hold_len == 0 {
            return None;
        }
        Some(self.hold[self.hold_head as usize])
    }

    fn hold_pop(&mut self) {
        if self.hold_len == 0 {
            return;
        }
        self.hold_head = ((self.hold_head as usize + 1) % HOLD_CAPACITY) as u16;
        self.hold_len -= 1;
    }
}

fluxor_rt::define_params! {
    AllocState;

    // Allocator identity (leases carry identities). Distinct per
    // allocator instance; a change of identity in the committed record
    // is what a successor detects as a leadership change, so two live
    // allocators sharing an id would be indistinguishable in the log.
    1, allocator_id, u32, 1
        => |s, d, len| { s.allocator_id = p_u32(d, len, 0, 1); };

    // Timestamps reserved per high-water advance. Larger = fewer
    // consensus round trips per grant, more timestamps stranded by a
    // crash. Clamped to mvcc::MAX_LEASE_INTERVAL at use.
    2, advance_chunk, u32, 65536
        => |s, d, len| { s.advance_chunk = p_u32(d, len, 0, 65536); };

    // Auto-grant target identity: non-zero enables the
    // unsolicited replicated worker-lease loop (see AllocState docs).
    3, auto_grant_to, u32, 0
        => |s, d, len| { s.auto_grant_to = p_u32(d, len, 0, 0); };

    // Timestamps per auto-granted worker lease.
    4, auto_grant_size, u32, 65536
        => |s, d, len| { s.auto_grant_size = p_u32(d, len, 0, 65536); };

    // Milliseconds between auto-grant proposals / bootstrap probes.
    5, auto_grant_interval_ms, u32, 2000
        => |s, d, len| { s.auto_grant_interval_ms = p_u32(d, len, 0, 2000); };

    // 1 = wrap proposals for gateway.client_requests (see AllocState).
    6, propose_wrap, u32, 0
        => |s, d, len| { s.propose_wrap = p_u32(d, len, 0, 0); };
}

unsafe fn write_envelope(sys: &SyscallTable, chan: i32, mt: u8, body: &[u8]) -> bool {
    if chan < 0 || body.len() > SCRATCH {
        return false;
    }
    let mut buf = [0u8; SCRATCH + 3];
    let total = 3 + body.len();
    buf[0] = mt;
    buf[1] = (body.len() & 0xFF) as u8;
    buf[2] = ((body.len() >> 8) & 0xFF) as u8;
    buf[3..total].copy_from_slice(body);
    (sys.channel_write)(chan, buf.as_mut_ptr(), total) == total as i32
}

/// Emit one grant. Returns false if the frame could not be written.
unsafe fn send_grant(
    s: &mut AllocState,
    sys: &SyscallTable,
    corr_id: u64,
    lease: &TimestampLease,
) -> bool {
    let mut body = [0u8; LEASE_GRANT_WIRE_LEN];
    if encode_grant(corr_id, lease, &mut body).is_none() {
        return false;
    }
    let ok = write_envelope(sys, s.grant_out, MSG_TS_LEASE_GRANT, &body);
    if ok {
        s.m_grants += 1;
    }
    ok
}

/// Emit one typed rejection.
unsafe fn send_reject(s: &mut AllocState, sys: &SyscallTable, corr_id: u64, reason: u8) -> bool {
    let mut body = [0u8; LEASE_REJECT_WIRE_LEN];
    if encode_reject(corr_id, reason, &mut body).is_none() {
        return false;
    }
    let ok = write_envelope(sys, s.grant_out, MSG_TS_LEASE_REJECT, &body);
    if ok {
        s.m_rejects += 1;
    }
    ok
}

/// Write one record proposal on `propose_out` — bare (`[record_type]`
/// envelope, the contract-test surface) or, with `propose_wrap`,
/// wrapped for clustor's gateway as
/// `MSG_CLIENT_PROPOSAL [conn_id:u16=0][LATTICE_RECORD_TAG][record_type]
/// [record…]` so the committed entry body demuxes at
/// the state worker (see `wire::LATTICE_RECORD_TAG`).
unsafe fn write_record_proposal(
    s: &mut AllocState,
    sys: &SyscallTable,
    record_type: u8,
    record: &[u8],
) -> bool {
    if s.propose_wrap == 0 {
        return write_envelope(sys, s.propose_out, record_type, record);
    }
    let mut buf = [0u8; SCRATCH + 16];
    let Some(total) = wire::write_record_proposal(&mut buf, record_type, record) else {
        return false;
    };
    (sys.channel_write)(s.propose_out, buf.as_mut_ptr(), total) == total as i32
}

/// Propose a high-water advance large enough to serve `min_size`.
///
/// The proposal is only a proposal: `plan_advance` records it as
/// `pending_end` and moves the phase to `AwaitingCommit`, and nothing
/// about it becomes issuable until it returns on `committed_state`.
/// Returns true when an envelope was written.
unsafe fn propose_advance(s: &mut AllocState, sys: &SyscallTable, min_size: u64) -> bool {
    let chunk = s.advance_chunk as u64;
    let rec = match s.reserve.plan_advance(min_size, chunk) {
        Ok(r) => r,
        Err(_) => return false,
    };
    let mut body = [0u8; LEASE_WIRE_LEN];
    if rec.encode(&mut body).is_none() {
        return false;
    }
    if write_record_proposal(s, sys, MSG_TS_LEASE, &body) {
        s.proposed_ms = dev_millis(sys);
        s.m_proposals += 1;
        true
    } else {
        // The proposal never left. Roll the phase back so a later step
        // retries rather than waiting forever on a commit that can
        // never arrive.
        s.reserve.cancel_advance();
        false
    }
}

/// Propose the outstanding advance again once its commit is overdue.
/// Returns true when an envelope was written.
unsafe fn resend_overdue_advance(s: &mut AllocState, sys: &SyscallTable) -> bool {
    let Some(rec) = s.reserve.pending_advance() else {
        return false;
    };
    let now = dev_millis(sys);
    if now.saturating_sub(s.proposed_ms) < ADVANCE_RESEND_MS {
        return false;
    }
    let mut body = [0u8; LEASE_WIRE_LEN];
    if rec.encode(&mut body).is_none() || !write_record_proposal(s, sys, MSG_TS_LEASE, &body) {
        return false;
    }
    s.proposed_ms = now;
    s.m_proposals += 1;
    true
}

/// The auto-grant / bootstrap cadence: while
/// `Unestablished`, propose an establishment probe
/// (`ReserveState::plan_bootstrap`); once established, cut a worker
/// lease from the committed reserve and propose it as a replicated
/// `MSG_TS_LEASE_GRANT` record `[corr_id=0][lease:40]` — the state worker
/// reads it from the committed log and assigns per-write commit timestamps
/// from it in that order. When the reserve
/// cannot cover a lease, propose an advance instead and grant on a
/// later cadence tick.
unsafe fn auto_grant_tick(s: &mut AllocState, sys: &SyscallTable, now: u64) {
    if s.auto_grant_to == 0 || s.propose_out < 0 {
        return;
    }
    let interval = u64::from(s.auto_grant_interval_ms.max(1));
    if s.auto_at_ms == 0 {
        s.auto_at_ms = now.saturating_add(interval);
    }
    if now < s.auto_at_ms {
        return;
    }
    s.auto_at_ms = now.saturating_add(interval);
    match s.reserve.phase {
        ReservePhase::Unestablished => {
            let Ok(probe) = s.reserve.plan_bootstrap(s.advance_chunk as u64) else {
                return;
            };
            let mut body = [0u8; LEASE_WIRE_LEN];
            if probe.encode(&mut body).is_some()
                && write_record_proposal(s, sys, MSG_TS_LEASE, &body)
            {
                s.m_proposals += 1;
            }
        }
        // Once established, grants are DEMAND-driven: the worker asks
        // on `lease_request` when its reserve runs low, and `serve`
        // answers with a replicated grant record. The cadence's only
        // established-phase job is keeping enough committed reserve
        // that a request can be served without waiting a full
        // propose/commit round trip.
        ReservePhase::Ready => {
            let size = u64::from(s.auto_grant_size.max(1));
            if s.reserve.free() < size {
                propose_advance(s, sys, size);
            }
        }
        ReservePhase::AwaitingCommit => {}
    }
}

/// Serve one request that is not already queued. Returns true when an
/// envelope was written (a grant, a rejection, or an advance proposal).
unsafe fn serve(s: &mut AllocState, sys: &SyscallTable, req: LeaseRequest, queued: bool) -> bool {
    match s
        .reserve
        .try_issue(req.size as u64, req.requester, LEASE_EXPIRY_NONE)
    {
        // A worker lease (requester == auto_grant_to) is
        // not answered directly: it is proposed as a replicated
        // MSG_TS_LEASE_GRANT record so it reaches the state worker
        // in-band, in committed-log order. Everyone else gets the
        // classic direct grant on `lease_grant`.
        Ok(lease) if s.auto_grant_to != 0 && req.requester == s.auto_grant_to => {
            let mut body = [0u8; LEASE_GRANT_WIRE_LEN];
            let ok = encode_grant(0, &lease, &mut body).is_some()
                && write_record_proposal(s, sys, MSG_TS_LEASE_GRANT, &body);
            if ok {
                s.m_grants += 1;
            }
            // A grant that failed to write strands its interval —
            // holes are harmless; rolling back risks double issuance.
            ok
        }
        Ok(lease) => send_grant(s, sys, req.corr_id, &lease),
        Err(IssueError::Insufficient { .. }) | Err(IssueError::ProposalOutstanding) => {
            // NOT a licence to issue. Hold the request and get the high
            // water advanced durably first.
            if !queued && !s.hold_push(req) {
                return send_reject(s, sys, req.corr_id, REJECT_QUEUE_FULL);
            }
            if !queued {
                s.m_holds += 1;
            }
            propose_advance(s, sys, req.size as u64)
        }
        Err(e) => {
            // NotReady / BadRequest / Overflow: every one is a typed
            // refusal, and each has a reject reason by construction.
            let reason = e.reject_reason().unwrap_or(mvcc::REJECT_BAD_REQUEST);
            send_reject(s, sys, req.corr_id, reason)
        }
    }
}

fluxor_rt::module_facts! { state: AllocState }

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
    if state_size < core::mem::size_of::<AllocState>() {
        return -1;
    }
    unsafe {
        let s = &mut *state.cast::<AllocState>();
        let sys = &*syscalls.cast::<SyscallTable>();
        s.init(sys);
        s.request_in = in_chan;
        s.grant_out = out_chan;
        s.committed_in = dev_channel_port(sys, 0, 1);
        s.propose_out = dev_channel_port(sys, 1, 1);
        parse_tlv(s, params, params_len);
        // The reserve carries the allocator identity into every record
        // it produces, so it is (re)seeded after params are applied.
        // Phase stays `Unestablished`: params tell us who we are, not
        // what was already issued.
        s.reserve.init(s.allocator_id);
    }
    0
}

#[no_mangle]
#[link_section = ".text.module_step"]
pub extern "C" fn module_step(state: *mut u8) -> StepReturn {
    if state.is_null() {
        return StepReturn::error(-1);
    }
    let s = unsafe { &mut *state.cast::<AllocState>() };
    let sys = s.syscalls;
    if sys.is_null() {
        return StepReturn::Continue;
    }
    unsafe {
        let sys = &*sys;
        // One bounded action per step, in priority order:
        //   1. drain the oldest held request if the committed reserve
        //      now covers it (held requests are already-accepted work);
        //   2. otherwise fold in one committed record — this is what
        //      makes held work drainable, so it must never be starved
        //      by step 1, hence "acted" rather than an early return;
        //   3. otherwise propose an overdue advance again;
        //   4. otherwise accept one new request.
        let mut acted = drain_one_held(s, sys);
        if !acted {
            acted = pump_committed(s, sys);
        }
        if !acted {
            acted = resend_overdue_advance(s, sys);
        }
        if !acted {
            acted = pump_request(s, sys);
        }

        // The unsolicited worker-lease cadence runs
        // alongside the request/reply pump; it is time-driven, not
        // demand-driven, so it is checked every step regardless of
        // whether the pump acted.
        let now = dev_millis(sys);
        auto_grant_tick(s, sys, now);

        // Observability: emit module-scope counters on the metrics
        // port at a
        // coarse cadence (no-op until wired). ids follow manifest order;
        // `epoch` and `high_water` are levels, not rates.
        if telemetry::counters_due(sys, now, &mut s.counters_ms) {
            telemetry::emit_counters(
                sys,
                &[
                    s.m_grants,
                    s.m_proposals,
                    s.m_holds,
                    s.m_rejects,
                    s.reserve.epoch as u64,
                    s.reserve.committed_high_water,
                ],
            );
        }
        arm_wake(s, sys, now, acted);
    }
    StepReturn::Continue
}

/// The next step: the next pass after a step that acted (one bounded action
/// per step; more may be held or queued), the overdue advance's resend, the
/// auto-grant cadence while it has something to do (a probe while
/// unestablished, a top-up while the reserve is short), and the counters'
/// window while telemetry is collected.
unsafe fn arm_wake(s: &AllocState, sys: &SyscallTable, now: u64, acted: bool) {
    let mut w = Wake::new(now);
    w.again_if(acted);
    if s.reserve.pending_advance().is_some() {
        w.after(s.proposed_ms, ADVANCE_RESEND_MS);
    }
    if s.auto_grant_to != 0 && s.propose_out >= 0 {
        let owed = match s.reserve.phase {
            ReservePhase::Unestablished => true,
            ReservePhase::Ready => s.reserve.free() < u64::from(s.auto_grant_size.max(1)),
            ReservePhase::AwaitingCommit => false,
        };
        if owed {
            w.at(s.auto_at_ms);
        }
    }
    if let Some(at) = telemetry::counters_next_ms(sys, s.counters_ms) {
        w.at(at);
    }
    w.arm(sys);
}

/// Try to serve the oldest held request. Returns true when an envelope
/// was written; false (leaving the request queued) when the reserve
/// still cannot cover it and an advance is already in flight.
unsafe fn drain_one_held(s: &mut AllocState, sys: &SyscallTable) -> bool {
    let Some(req) = s.hold_peek() else {
        return false;
    };
    if s.reserve.phase == ReservePhase::Unestablished {
        return false;
    }
    // Peek at issuability before dequeuing: `serve` re-queues nothing.
    let free_enough = s.reserve.free() >= req.size as u64;
    if !free_enough {
        // Still waiting on durability. Propose if nothing is in flight;
        // otherwise take no action and let the committed pump run.
        if s.reserve.phase == ReservePhase::Ready {
            return propose_advance(s, sys, req.size as u64);
        }
        return false;
    }
    s.hold_pop();
    serve(s, sys, req, true)
}

/// Fold one committed record into the reserve. This is the only path
/// that advances the durable high water.
unsafe fn pump_committed(s: &mut AllocState, sys: &SyscallTable) -> bool {
    let mut scratch = [0u8; ENVELOPE_HDR + SCRATCH];
    let Some((mt, len)) = read_envelope(&mut s.committed_inbox, sys, s.committed_in, &mut scratch)
    else {
        return false;
    };
    if mt == MSG_WAL_REPLAY_COMPLETE {
        // Empty-history bootstrap. Safe ONLY because this port delivers
        // the newest committed record before this signal — see
        // `ReserveState::establish_empty_log` and the manifest's wiring
        // note. No-op on an allocator the records already established.
        s.reserve.establish_empty_log();
        return true;
    }
    if mt != MSG_TS_LEASE || len != LEASE_WIRE_LEN {
        return true; // consumed, ignored — fail closed on anything else
    }
    let Some(rec) = TimestampLease::decode(&scratch[..LEASE_WIRE_LEN]) else {
        return true;
    };
    // A record that breaks succession is DROPPED, never repaired and
    // never worked around from local state: the committed log is the
    // only authority for what was already issued.
    let _ = s.reserve.observe_committed(&rec);
    true
}

/// Accept one new lease request.
unsafe fn pump_request(s: &mut AllocState, sys: &SyscallTable) -> bool {
    let mut scratch = [0u8; ENVELOPE_HDR + SCRATCH];
    let Some((mt, len)) = read_envelope(&mut s.request_inbox, sys, s.request_in, &mut scratch)
    else {
        return false;
    };
    if mt != MSG_TS_LEASE_REQUEST || len != LEASE_REQUEST_WIRE_LEN {
        return true;
    }
    let Some(req) = LeaseRequest::decode(&scratch[..LEASE_REQUEST_WIRE_LEN]) else {
        return true;
    };
    serve(s, sys, req, false);
    true
}
