//! ttl_scheduler — deterministic expiry service.
//!
//! Consumes deterministic-time tick envelopes
//! from the substrate (or, in single-node mode, from a graph-
//! local emitter wired to `tick_in`), maintains a deadline queue
//! of lease + KV-record expiries via the dual-target
//! `ttl_scheduler::TtlQueue` facade, and emits expiration events
//! back into the KV path / lease manager.
//!
//! Two-way contract:
//!
//! - `tick_in` carries `MSG_LEASE_TICK { tick_ms: u64 }`. The
//!   module updates its `now_ms` and drains any expired entries.
//! - `tick_out` re-emits the same tick to `lease_manager` so the
//!   lease module can advance its own deadline scan.
//! - `lease_deadlines` carries `MSG_LEASE_CTRL` envelopes —
//!   lease_manager forwards its grant/keepalive deadlines here so
//!   the central queue knows about them. (Lease_manager keeps its
//!   own per-record bookkeeping for the wire response; ttl_scheduler
//!   keeps the centralized priority queue.)
//! - `kv_expiry` carries KV-record expiry registrations from
//!   `kv_state_worker` (SET with EX/PX): body is
//!   `[deadline_ms:u64 LE][key_hash:u64 LE]`.
//! - `expire_out` emits expired-record events back into the KV
//!   path. Body: `[kind:u8][payload:u64 LE]` where kind matches
//!   `EXPIRY_KIND_*`.

#![no_std]
#![allow(
    clippy::not_unsafe_ptr_arg_deref,
    reason = "ttl_scheduler's module_new and module_step dereference the state, params and \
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

#[path = "../../common/ttl_scheduler.rs"]
pub mod ttl_scheduler;

#[path = "../../common/telemetry.rs"]
pub mod telemetry;

#[path = "../../common/envelope.rs"]
pub mod envelope;

#[path = "../../../target/fluxor/clustor-common/wake.rs"]
pub mod wake;
use envelope::{read_envelope, Inbox, ENVELOPE_HDR};
use wake::Wake;

use ttl_scheduler::{ExpiryEntry, TtlQueue, EXPIRY_KIND_KV, EXPIRY_KIND_LEASE};
use wire::{MSG_LEASE_CTRL, MSG_LEASE_TICK, MSG_TTL_CLOCK_RESUME, MSG_TTL_REGISTER};

const SCRATCH_BUF_SIZE: usize = 4096;
const QUEUE_CAP: usize = 1024;

/// Expiry events emitted per step. A bound on WORK, not on how many
/// entries may expire: whatever is left over stays in the queue at its own
/// deadline and fires in the next pass.
const EXPIRE_PER_STEP: usize = 32;

/// Envelopes taken off one input in one step; more waiting step the module
/// again in the next pass.
const FRAMES_PER_STEP: u32 = 64;

/// Default milliseconds between proposed ticks. The clock's resolution
/// and the log's tick rate are the same number: shorter means finer
/// expiry granularity and more committed entries on an idle cluster.
const DEFAULT_TICK_INTERVAL_MS: u32 = 250;

/// Wire constant for `expire_out` body shape — re-use the
/// `MSG_RETENTION_FLOOR`-adjacent block in `wire.rs` (0xE0..). We
/// re-purpose 0xE2 for now since `MSG_COMPACTION_FLOOR` is 0xE1
/// and we don't want to collide.
const MSG_TTL_EXPIRED: u8 = 0xE2;

#[repr(C)]
struct TtlState {
    syscalls: *const SyscallTable,

    tick_in: i32,
    lease_deadlines_in: i32,
    kv_expiry_in: i32,
    /// Each input's envelope reading (`common/envelope.rs`).
    tick_inbox: Inbox,
    lease_deadlines_inbox: Inbox,
    kv_expiry_inbox: Inbox,
    expire_out: i32,
    tick_out: i32,
    propose_out: i32,

    /// Milliseconds between tick proposals (param `tick_interval_ms`).
    tick_interval_ms: u32,
    /// `1` = wrap a proposal for `gateway.client_requests`; `0` = emit
    /// the bare `MSG_LEASE_TICK` envelope (param `propose_wrap`).
    propose_wrap: u32,
    /// Local reading at which the last tick was proposed. The device
    /// timer is read here and nowhere else in the TTL path, and only to
    /// measure an INTERVAL — never to name a point in time. What the
    /// module proposes is the committed clock plus the interval that
    /// has passed since it last proposed.
    ///
    /// Naming a point in time would not survive: the device millisecond
    /// counter runs from process start, so a restarted node's readings
    /// are far below the clock the log already established, and every
    /// one of them would be discarded as backwards, freezing expiry for
    /// as long as the previous incarnation had been up.
    last_propose_ms: u64,
    /// Highest value this module has proposed. Proposals build on this
    /// rather than on `now_ms` so that a slow commit path makes the
    /// clock late, not slow — the latch takes the maximum, so the
    /// cluster catches up rather than losing the interval.
    proposed_ms: u64,

    /// Deterministic time advanced by the most recent tick.
    now_ms: u64,

    // Telemetry. Monotonic counters emitted on the telemetry ring
    // every `telemetry::COUNTERS_PERIOD_MS`; ids follow the manifest
    // `[observability] metrics` order (0=scheduled, 1=expired).
    m_scheduled: u64,
    m_expired: u64,
    /// Registrations the full queue could not keep (2=overflowed).
    m_overflowed: u64,
    /// `dev_millis` of the last module-scope counter emit.
    counters_ms: u64,
    /// The last tick proposal was refused: the output's drain, not the
    /// interval, steps the module to try again.
    propose_refused: bool,

    queue: TtlQueue<QUEUE_CAP>,
    /// KV deadlines given up by a full queue: the earliest and the latest
    /// (0: none). A table sweep is owed at each (see [`schedule`]).
    owed_from_ms: u64,
    owed_to_ms: u64,
    /// An envelope read whole: header room, then the payload.
    scratch: [u8; ENVELOPE_HDR + SCRATCH_BUF_SIZE],
}

impl TtlState {
    fn init(&mut self, syscalls: *const SyscallTable) {
        self.syscalls = syscalls;
        self.tick_in = -1;
        self.lease_deadlines_in = -1;
        self.kv_expiry_in = -1;
        self.tick_inbox = Inbox::new();
        self.lease_deadlines_inbox = Inbox::new();
        self.kv_expiry_inbox = Inbox::new();
        self.expire_out = -1;
        self.tick_out = -1;
        self.propose_out = -1;
        self.last_propose_ms = 0;
        self.proposed_ms = 0;
        self.now_ms = 0;
        self.m_scheduled = 0;
        self.m_expired = 0;
        self.m_overflowed = 0;
        self.counters_ms = 0;
        self.propose_refused = false;
        self.owed_from_ms = 0;
        self.owed_to_ms = 0;
        self.queue.init();
    }
}

fluxor_rt::define_params! {
    TtlState;

    // Milliseconds between proposed ticks. This is the clock's
    // resolution: a TTL cannot expire more precisely than one interval,
    // and every interval costs one committed entry even on an idle
    // cluster.
    1, tick_interval_ms, u32, DEFAULT_TICK_INTERVAL_MS
        => |s, d, len| { s.tick_interval_ms = p_u32(d, len, 0, DEFAULT_TICK_INTERVAL_MS); };

    // 1 = wrap the tick for `gateway.client_requests`, so it becomes an
    // entry every replica commits at the same log position. 0 = emit
    // the bare envelope, for a graph with no replication, where the
    // command channel itself is the order everything agrees on.
    2, propose_wrap, u32, 0
        => |s, d, len| { s.propose_wrap = p_u32(d, len, 0, 0); };
}

/// Propose the next tick once `tick_interval_ms` of local time has
/// passed since the last one.
///
/// The proposal is the cluster's current time plus the interval that
/// elapsed locally. Two consequences are the point of the design:
///
/// - Only an INTERVAL is taken from the device timer, so a node whose
///   timer starts at a different origin — every restarted node — still
///   proposes values that continue the clock the log established, and a
///   node whose wall clock is wrong cannot drag expiry anywhere.
/// - Cluster time advances only while some node is proposing and its
///   proposals are committing. A cluster that is down does not age its
///   TTLs; when it returns, expiry resumes from where the log left off.
///   Keys therefore outlive an outage rather than expiring unseen
///   during one, which is the safe direction for a store that answers
///   nothing while it is down.
///
/// A proposal is only a proposal. It becomes the time when it comes
/// back committed on `tick_in`, so a node that is not the leader
/// contributes nothing and simply follows.
unsafe fn maybe_propose_tick(sched: &mut TtlState) {
    if sched.propose_out < 0 || sched.syscalls.is_null() {
        return;
    }
    let sys = &*sched.syscalls;
    let now = dev_millis(sys);
    let interval = u64::from(sched.tick_interval_ms.max(1));
    let elapsed = if sched.last_propose_ms == 0 {
        interval
    } else {
        now.wrapping_sub(sched.last_propose_ms)
    };
    if elapsed < interval {
        return;
    }
    let base = if sched.proposed_ms > sched.now_ms {
        sched.proposed_ms
    } else {
        sched.now_ms
    };
    let value = base.saturating_add(elapsed);
    let body = value.to_le_bytes();
    let ok = if sched.propose_wrap == 0 {
        write_envelope(sys, sched.propose_out, MSG_LEASE_TICK, &body)
    } else {
        // `MSG_CLIENT_PROPOSAL [conn_id:u16=0][LATTICE_RECORD_TAG]
        // [MSG_LEASE_TICK][tick_ms:u64]` — the same record envelope
        // `timestamp_allocator` uses, so the committed entry demuxes at
        // the state worker with no new entry kind. Conn ids are
        // u16 on clustor's client surface; 0 = no client connection.
        let mut buf = [0u8; 32];
        let Some(total) = wire::write_record_proposal(&mut buf, MSG_LEASE_TICK, &body) else {
            return;
        };
        (sys.channel_write)(sched.propose_out, buf.as_mut_ptr(), total) == total as i32
    };
    sched.propose_refused = !ok;
    if ok {
        sched.last_propose_ms = now;
        sched.proposed_ms = value;
    }
}

unsafe fn write_envelope(sys: &SyscallTable, chan: i32, msg_type: u8, payload: &[u8]) -> bool {
    if chan < 0 || payload.len() > u16::MAX as usize {
        return false;
    }
    let mut buf = [0u8; SCRATCH_BUF_SIZE + 3];
    let total = 3 + payload.len();
    if total > buf.len() {
        return false;
    }
    buf[0] = msg_type;
    buf[1] = (payload.len() & 0xFF) as u8;
    buf[2] = ((payload.len() >> 8) & 0xFF) as u8;
    buf[3..total].copy_from_slice(payload);
    (sys.channel_write)(chan, buf.as_mut_ptr(), total) == total as i32
}

fn handle_tick(sched: &mut TtlState, payload: &[u8]) {
    if payload.len() < 8 {
        return;
    }
    let tick_ms = u64::from_le_bytes([
        payload[0], payload[1], payload[2], payload[3], payload[4], payload[5], payload[6],
        payload[7],
    ]);
    if tick_ms > sched.now_ms {
        sched.now_ms = tick_ms;
    }
    // Forward the tick to lease_manager so its own scan runs at
    // the same `now_ms`. The value is a latch on both sides, so a tick
    // the channel refuses is superseded by the next one rather than
    // lost: what would be lost is an EVENT, and this is a level.
    unsafe {
        let sys = sched.syscalls;
        if !sys.is_null() {
            let mut body = [0u8; 8];
            body.copy_from_slice(&sched.now_ms.to_le_bytes());
            let _ = write_envelope(&*sys, sched.tick_out, MSG_LEASE_TICK, &body);
        }
    }
}

/// Fire expired entries, popping each only once `expire_out` has taken it.
/// An expiry IS an event — nothing re-derives it — so an entry beyond this
/// step's budget, or one whose write is refused, stays queued at its
/// deadline and fires on a later step instead of vanishing. True when the
/// budget, not the clock or a refused write, stopped it: the next pass
/// goes on.
fn fire_due(sched: &mut TtlState) -> bool {
    let mut fired = 0usize;
    let now = sched.now_ms;
    let sys = sched.syscalls;
    let expire_out = sched.expire_out;
    fired += sched
        .queue
        .drain_due_while(now, EXPIRE_PER_STEP, |entry| unsafe {
            if expire_out < 0 {
                // No consumer is wired: there is nobody to retain it for,
                // and holding it would fill the queue against a channel
                // that will never drain.
                return true;
            }
            if sys.is_null() {
                return false;
            }
            emit_expired(&*sys, expire_out, entry)
        });
    sched.m_expired += fired as u64;
    // SAFETY: the module's own syscall table, checked inside.
    unsafe { sweep_owed(sched) };
    fired >= EXPIRE_PER_STEP && sched.queue.peek().is_some_and(|e| e.deadline_ms <= now)
}

/// Queue `entry`. A full queue keeps the soonest deadlines: the entry
/// expiring last — the new one, or the latest queued — is given up and
/// counted. A given-up KV deadline is owed a table sweep: the worker's
/// memory store reclaims every expired record on any expiry event, so a
/// sweep at the earliest and at the latest deadline given up reclaims each
/// of those records by its latest deadline, without naming them. (A lease
/// deadline here only mirrors `lease_manager`'s, which expires the lease
/// itself; giving one up costs nothing but the count.)
fn schedule(sched: &mut TtlState, entry: ExpiryEntry) {
    let Some(dropped) = sched.queue.insert_keeping_soonest(entry) else {
        sched.m_scheduled += 1;
        return;
    };
    if dropped != entry {
        sched.m_scheduled += 1;
    }
    sched.m_overflowed += 1;
    if dropped.kind == EXPIRY_KIND_KV {
        let d = dropped.deadline_ms.max(1);
        if sched.owed_from_ms == 0 || d < sched.owed_from_ms {
            sched.owed_from_ms = d;
        }
        if d > sched.owed_to_ms {
            sched.owed_to_ms = d;
        }
    }
}

/// The table sweep a full queue owes, once its earliest given-up deadline
/// has passed: one KV expiry event naming no record (key hash 0, which a
/// sweep reclaims only if it has expired anyway). Then the latest is owed,
/// if any later deadline was given up.
unsafe fn sweep_owed(sched: &mut TtlState) {
    if sched.owed_from_ms == 0 || sched.now_ms < sched.owed_from_ms {
        return;
    }
    if sched.expire_out < 0 || sched.syscalls.is_null() {
        sched.owed_from_ms = 0;
        sched.owed_to_ms = 0;
        return;
    }
    let sweep = ExpiryEntry::new(sched.owed_from_ms, EXPIRY_KIND_KV, 0);
    if !emit_expired(&*sched.syscalls, sched.expire_out, &sweep) {
        return;
    }
    if sched.owed_to_ms > sched.now_ms {
        sched.owed_from_ms = sched.owed_to_ms;
    } else {
        sched.owed_from_ms = 0;
    }
    sched.owed_to_ms = 0;
}

/// Write one expiry event: `[kind:1][payload:8]`. Returns whether the
/// channel took it — the caller leaves the entry queued if not.
unsafe fn emit_expired(sys: &SyscallTable, expire_out: i32, entry: &ExpiryEntry) -> bool {
    let mut body = [0u8; 9];
    body[0] = entry.kind;
    body[1..9].copy_from_slice(&entry.payload.to_le_bytes());
    write_envelope(sys, expire_out, MSG_TTL_EXPIRED, &body)
}

fn handle_lease_deadline(sched: &mut TtlState, payload: &[u8]) {
    // Lease manager forwards its grant/keepalive: same body as
    // `MSG_LEASE_CTRL`. We register the deadline in our central
    // queue so we can drive the scan from one place. For grant /
    // keepalive (`ctrl 0 / 2`) insert; for revoke (`ctrl 1`)
    // remove.
    if payload.len() < 17 {
        return;
    }
    let ctrl = payload[0];
    let lease_id = u64::from_le_bytes([
        payload[1], payload[2], payload[3], payload[4], payload[5], payload[6], payload[7],
        payload[8],
    ]);
    let ttl_ms = u32::from_le_bytes([payload[9], payload[10], payload[11], payload[12]]);
    match ctrl {
        0 | 2 => {
            // Grant or keepalive: (re)insert with `now + ttl`.
            let _ = sched.queue.remove(EXPIRY_KIND_LEASE, lease_id);
            let deadline = sched.now_ms.saturating_add(u64::from(ttl_ms));
            schedule(
                sched,
                ExpiryEntry::new(deadline, EXPIRY_KIND_LEASE, lease_id),
            );
        }
        1 => {
            let _ = sched.queue.remove(EXPIRY_KIND_LEASE, lease_id);
        }
        _ => {}
    }
}

/// Adopt a clock frontier a restored `kv_state_worker` restored from a
/// snapshot (`MSG_TTL_CLOCK_RESUME`, `[frontier_ms:u64]`).
///
/// The scheduler's `now_ms` and its queue live only in this arena, so a
/// restart re-enters at zero while the log's clock is wherever the
/// snapshot left it. Proposing from zero would put every proposal below
/// the committed frontier, where the worker's monotone latch discards
/// it, and cluster time would stand still for as long as the previous
/// incarnation had been up.
///
/// Latching it here is safe precisely because it changes only what this
/// module PROPOSES: a proposal is time only once it comes back
/// committed on `tick_in`, which is the same test every other tick
/// passes. `now_ms` moves too, so a deadline registered right behind
/// this message is measured against the restored frontier and not
/// against zero.
fn handle_clock_resume(sched: &mut TtlState, payload: &[u8]) {
    if payload.len() < 8 {
        return;
    }
    let frontier = u64::from_le_bytes([
        payload[0], payload[1], payload[2], payload[3], payload[4], payload[5], payload[6],
        payload[7],
    ]);
    if frontier > sched.now_ms {
        sched.now_ms = frontier;
    }
    if frontier > sched.proposed_ms {
        sched.proposed_ms = frontier;
    }
}

fn handle_kv_expiry(sched: &mut TtlState, payload: &[u8]) {
    // [deadline_ms:8][key_hash:8]
    if payload.len() < 16 {
        return;
    }
    let deadline = u64::from_le_bytes([
        payload[0], payload[1], payload[2], payload[3], payload[4], payload[5], payload[6],
        payload[7],
    ]);
    let key_hash = u64::from_le_bytes([
        payload[8],
        payload[9],
        payload[10],
        payload[11],
        payload[12],
        payload[13],
        payload[14],
        payload[15],
    ]);
    if deadline == 0 {
        // 0 means "cancel any pending expiry for this key".
        let _ = sched.queue.remove(EXPIRY_KIND_KV, key_hash);
    } else {
        let _ = sched.queue.remove(EXPIRY_KIND_KV, key_hash);
        schedule(sched, ExpiryEntry::new(deadline, EXPIRY_KIND_KV, key_hash));
    }
}

fluxor_rt::module_facts! { state: TtlState }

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
    if state_size < core::mem::size_of::<TtlState>() {
        return -1;
    }
    let sys_ptr = syscalls.cast::<SyscallTable>();
    let sched = unsafe { &mut *state.cast::<TtlState>() };
    sched.init(sys_ptr);

    // inputs: tick_in[0], lease_deadlines[1], kv_expiry[2]
    // outputs: expire_out[0], tick_out[1], metrics[2]
    sched.tick_in = in_chan;
    sched.expire_out = out_chan;
    unsafe {
        let sys = &*sys_ptr;
        sched.lease_deadlines_in = dev_channel_port(sys, 0, 1);
        sched.kv_expiry_in = dev_channel_port(sys, 0, 2);
        sched.tick_out = dev_channel_port(sys, 1, 1);
        sched.propose_out = dev_channel_port(sys, 1, 3);
    }
    // Guarded exactly as `kv_state_worker` guards its own: a graph that
    // declares no params passes a null pointer, and the TLV walk must
    // not be reached with one.
    if !params.is_null() && params_len >= 4 {
        unsafe { parse_tlv(sched, params, params_len) };
    } else {
        unsafe { set_defaults(sched) };
    }
    0
}

#[no_mangle]
#[link_section = ".text.module_step"]
pub extern "C" fn module_step(state: *mut u8) -> StepReturn {
    if state.is_null() {
        return StepReturn::error(-1);
    }
    let sched = unsafe { &mut *state.cast::<TtlState>() };
    unsafe {
        let sys_ptr = sched.syscalls;
        if sys_ptr.is_null() {
            return StepReturn::Continue;
        }
        let sys = &*sys_ptr;
        let mut w = Wake::new(dev_millis(sys));
        let mut budget = FRAMES_PER_STEP;
        while let Some((mt, len)) = (budget > 0)
            .then(|| {
                read_envelope(
                    &mut sched.tick_inbox,
                    sys,
                    sched.tick_in,
                    &mut sched.scratch,
                )
            })
            .flatten()
        {
            budget -= 1;
            if mt == MSG_LEASE_TICK {
                let mut tmp = [0u8; SCRATCH_BUF_SIZE];
                tmp[..len].copy_from_slice(&sched.scratch[..len]);
                handle_tick(sched, &tmp[..len]);
            }
        }
        w.again_if(budget == 0);
        let mut budget = FRAMES_PER_STEP;
        while let Some((mt, len)) = (budget > 0)
            .then(|| {
                read_envelope(
                    &mut sched.lease_deadlines_inbox,
                    sys,
                    sched.lease_deadlines_in,
                    &mut sched.scratch,
                )
            })
            .flatten()
        {
            budget -= 1;
            if mt == MSG_LEASE_CTRL {
                let mut tmp = [0u8; SCRATCH_BUF_SIZE];
                tmp[..len].copy_from_slice(&sched.scratch[..len]);
                handle_lease_deadline(sched, &tmp[..len]);
            }
        }
        w.again_if(budget == 0);
        let mut budget = FRAMES_PER_STEP;
        while let Some((mt, len)) = (budget > 0)
            .then(|| {
                read_envelope(
                    &mut sched.kv_expiry_inbox,
                    sys,
                    sched.kv_expiry_in,
                    &mut sched.scratch,
                )
            })
            .flatten()
        {
            budget -= 1;
            let mut tmp = [0u8; SCRATCH_BUF_SIZE];
            tmp[..len].copy_from_slice(&sched.scratch[..len]);
            if mt == MSG_TTL_REGISTER {
                handle_kv_expiry(sched, &tmp[..len]);
            } else if mt == MSG_TTL_CLOCK_RESUME {
                handle_clock_resume(sched, &tmp[..len]);
            }
        }
        w.again_if(budget == 0);
        // Expiry runs on the committed clock, which only a tick moves.
        w.again_if(fire_due(sched));
        maybe_propose_tick(sched);

        // Emit module-scope counters on the telemetry ring while it is
        // collected. ids follow the manifest `[observability] metrics`
        // order.
        if telemetry::counters_due(sys, w.now(), &mut sched.counters_ms) {
            telemetry::emit_counters(
                sys,
                &[sched.m_scheduled, sched.m_expired, sched.m_overflowed],
            );
        }
        arm_wake(sched, sys, &mut w);
    }
    StepReturn::Continue
}

/// Arm the next step: the next tick proposal (unless a refused one waits
/// on the output's drain) and the counter line while telemetry is
/// collected. Inputs wake the rest.
unsafe fn arm_wake(sched: &TtlState, sys: &SyscallTable, w: &mut Wake) {
    if sched.propose_out >= 0 && !sched.propose_refused {
        let interval = u64::from(sched.tick_interval_ms.max(1));
        if sched.last_propose_ms == 0 {
            w.again();
        } else {
            w.after(sched.last_propose_ms, interval);
        }
    }
    if let Some(at) = telemetry::counters_next_ms(sys, sched.counters_ms) {
        w.at(at);
    }
    w.arm(sys);
}
