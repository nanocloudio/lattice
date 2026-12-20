//! watch_registry — durable watch state owner and SessionCtrlV1
//! session worker.
//!
//! Owns the `WatchID → WatchRecord` table via the `watch_hub` facade
//! and answers Fluxor's session control plane for every watch it
//! fronts (`session_worker::SessionWorker`). One channel pair carries
//! both: SessionCtrlV1 frames (`0x70..=0x9F`) for attach / detach /
//! drain / export / resume, and the data-plane `MSG_WATCH_CTRL`
//! envelopes that define a watch or ping its progress, each opening
//! with the session header the anchor stamps.
//!
//! - **`ctrl_in`** — from the etcd anchor. Replies (`MSG_SC_*`) go
//!   back on **`ctrl_out`**.
//! - **`mutations`** — `MSG_WATCH_EVENT` from `kv_state_worker`; every
//!   in-service watch it matches gets a personalised copy on
//!   **`events_out`**.
//! - **`progress`** — `MSG_WATCH_PROGRESS` from `watch_fanout`: one
//!   ack per framed event, live or replayed, advances the watch's
//!   `last_sent_revision` and its delivery cursor in the same step; a
//!   `REPLAYED` ack closes a replay plan and counts the frames it sent;
//!   a `COMPACTED` ack ends a watch whose replay the fanout refused (the
//!   window compacted, or one it could not read whole). Acks reach every
//!   registry; only the one serving the watch counts them.
//! - **`in_epoch_events`** — the substrate's placement epoch. Held,
//!   never stamped into a session.
//!
//! Emits **`retention`** floors to `compaction_coordinator`, and
//! **`replay_plan`** to the fanout when a watch is owed history this
//! registry cannot deliver from what it has read itself (see below).
//!
//! ## Handoff
//!
//! `CMD_SC_DRAIN` takes a watch out of service at the registry's
//! mutation head; once no replay for it is open and every frame owed
//! toward the anchor has been acked (`WatchRecord::outbound_settled`)
//! the registry declares `DRAINED` and exports the record with its
//! cursors. The outbound cursor is the count of frames the fanout put
//! on the wire for the session — exactly what the anchor counts as it
//! reads them — so the anchor's cursor check holds precisely when it
//! has relayed everything this registry produced. The importing
//! registry holds the record dormant until `CMD_SC_RESUME` commits it
//! at the new epoch.
//!
//! A watch's position is a revision: the client has every event up to
//! the record's `last_sent_revision`, and after a drain settles that is
//! the cut it drained at. A record entering service — imported,
//! reinstated after a refused handoff, or defined from a past revision
//! — resumes from there (`enter_service`). What it missed while moving
//! this registry read too, and holds in its mutation tail
//! (`watch_hub::MutationTail`): those are emitted at once, ahead of
//! live matching. History older than the tail, or asked for by the
//! client, comes from a store replay bounded at this registry's
//! mutation head. While a replay is open nothing is matched live for the
//! watch; when it closes, what this registry read meanwhile follows from
//! the tail — or, if the tail no longer reaches back that far, from a
//! further replay, and so on — and live matching opens only once the
//! watch is caught up (`watch_hub::catch_up_step`). Events reach the
//! client in revision order; each owed event is delivered once, none is
//! skipped.

#![no_std]
#![allow(
    clippy::not_unsafe_ptr_arg_deref,
    reason = "watch_registry's module_new and module_step dereference the state, params and \
              syscall-table pointers the runtime hands them; their validity is the module \
              ABI's contract, which also fixes their signatures"
)]
#![allow(
    clippy::duplicate_mod,
    reason = "watch_registry reaches session_core.rs through more than one mount: its own and \
              a mounted core's, which must agree on one set of types"
)]
use core::ffi::c_void;

use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;

#[path = "../../common/types.rs"]
pub mod types;

#[path = "../../common/wire.rs"]
pub mod wire;

#[path = "../../common/watch_hub.rs"]
pub mod watch_hub;

#[path = "../../common/session_worker.rs"]
pub mod session_worker;

#[path = "../../common/telemetry.rs"]
pub mod telemetry;

#[path = "../../common/envelope.rs"]
pub mod envelope;
use envelope::{read_envelope, Chan, Inbox, ENVELOPE_HDR};

#[path = "../../../target/fluxor/clustor-common/wake.rs"]
pub mod wake;
use wake::Wake;

use session_worker::session_core::session_ctrl as sc;
use session_worker::session_core::{placement_event_epoch, worker_id, SessionId, CLASS_WATCH};
use session_worker::{SessionWorker, WorkerAction, WPHASE_DRAINING};
use watch_hub::{
    catch_up_step, match_event_from, CatchUp, MutationTail, WatchHub, WatchRecord, MAX_WATCHES,
    WATCH_EVENT_DELETE, WATCH_EVENT_PUT, WATCH_EXPORT_MAX, WATCH_PHASE_ACTIVE, WATCH_PHASE_DRAINED,
};
use wire::{
    MSG_PLACEMENT_EPOCH_EVENT, MSG_RETENTION_FLOOR, MSG_WATCH_CTRL, MSG_WATCH_EVENT,
    MSG_WATCH_PROGRESS, MSG_WATCH_REPLAY_PLAN, WATCH_CTRL_DEFINE, WATCH_CTRL_PROGRESS,
    WATCH_FRAME_OP_COMPACTED, WATCH_PROGRESS_COMPACTED, WATCH_PROGRESS_DELIVERED,
    WATCH_PROGRESS_REPLAYED,
};

/// One envelope in or out: the largest watch event behind its watch id
/// (`wire::WATCH_EVENT_MAX` + 8), with room to spare.
const SCRATCH_BUF_SIZE: usize = 8832;

/// Most mutations read ahead of a drain's cut (`catch_up_mutations`):
/// what one channel holds, so a backlog is read whole while a producer
/// that never pauses cannot hold the drain off.
const MUTATION_CATCH_UP: usize = 256;
/// Watches one mutation is matched against per batch (the hub is borrowed
/// while it matches; a batch's matches are emitted between batches), and
/// batches one mutation may take. Every batch is emitted; a mutation past
/// the batch budget resyncs the watches it did not reach rather than pass
/// them over (`handle_mutation`).
const MAX_MATCHES_PER_EVENT: usize = 32;
const MAX_MATCH_BATCHES: u32 = 64;
/// Rounds of one envelope per input taken in one step; more waiting step
/// the module again in the next pass.
const ROUNDS_PER_STEP: u32 = 64;

#[repr(C)]
struct RegistryState {
    syscalls: *const SyscallTable,

    // Inputs (manifest order: ctrl_in[0], mutations[1], progress[2],
    // in_epoch_events[3])
    ctrl_in: i32,
    mutations_in: i32,
    progress_in: i32,
    epoch_events_in: i32,
    /// Each input's envelope reading (`common/envelope.rs`).
    ctrl_inbox: Inbox,
    mutations_inbox: Inbox,
    progress_inbox: Inbox,
    epoch_events_inbox: Inbox,
    // Outputs (manifest order: ctrl_out[0], replay_plan[1],
    // retention[2], events_out[3], metrics[4])
    ctrl_out: i32,
    replay_plan_out: i32,
    retention_out: i32,
    events_out: i32,

    /// Small ordinal that names this registry among its siblings; the
    /// 8-byte `worker_id` the contract carries is derived from it.
    worker_ordinal: u8,

    // Monotonic counters emitted on the telemetry ring at
    // `telemetry::COUNTERS_PERIOD_MS`; ids follow the manifest `[observability]
    // metrics` order (0=registered, 1=cancelled, 2=resyncs).
    m_registered: u64,
    m_cancelled: u64,
    /// Watches ended with a COMPACTED frame this registry wrote itself
    /// (`resync_watch`, `refuse_define`).
    m_resyncs: u64,
    /// The watch whose refusal `events_out` has not taken (0: none).
    refusal_owed: u64,
    /// `dev_millis` of the last module-scope counter emit.
    counters_ms: u64,

    /// Highest revision read off `mutations`: every mutation at or below
    /// it has been matched against the in-service watches — but for one
    /// whose fan-out is pending (`fan_pending`).
    mutation_head: i64,
    /// The mutation at the head of `mutations` is part way through its
    /// fan-out: `events_out` had no room for the event of the watch at
    /// record `fan_from`. It stays on the channel (looked at, not taken)
    /// and its fan-out goes on from that record once there is room,
    /// `fan_batches` of its match-batch budget spent; nothing behind it
    /// is read meanwhile, so watches see mutations in the order read.
    fan_pending: bool,
    fan_from: usize,
    fan_batches: u32,

    hub: WatchHub,
    /// The most recent mutations read, for catching up a watch taken
    /// over from another registry (`enter_service`).
    tail: MutationTail,
    sw: SessionWorker<MAX_WATCHES>,
    /// An envelope read whole: header room, then the payload.
    scratch: [u8; ENVELOPE_HDR + SCRATCH_BUF_SIZE],
}

fluxor_rt::define_params! {
    RegistryState;

    // Which of the anchor's workers this instance is (0 = the one new
    // sessions attach to, 1 = the standby). Names the instance on the
    // control plane; a graph with one registry leaves it at 0.
    1, worker_id, u8, 0
        => |s, d, len| { s.worker_ordinal = p_u8(d, len, 0, 0); };
}

impl RegistryState {
    fn init(&mut self, syscalls: *const SyscallTable) {
        self.syscalls = syscalls;
        self.ctrl_in = -1;
        self.mutations_in = -1;
        self.progress_in = -1;
        self.epoch_events_in = -1;
        self.ctrl_inbox = Inbox::new();
        self.mutations_inbox = Inbox::new();
        self.progress_inbox = Inbox::new();
        self.epoch_events_inbox = Inbox::new();
        self.ctrl_out = -1;
        self.replay_plan_out = -1;
        self.retention_out = -1;
        self.events_out = -1;
        self.worker_ordinal = 0;
        self.m_registered = 0;
        self.m_cancelled = 0;
        self.m_resyncs = 0;
        self.refusal_owed = 0;
        self.counters_ms = 0;
        self.mutation_head = 0;
        self.fan_pending = false;
        self.fan_from = 0;
        self.fan_batches = 0;
        self.hub.init();
        self.tail.init();
        self.sw.init(worker_id(CLASS_WATCH, 0));
    }
}

// ── Helpers ───────────────────────────────────────────────────────────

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

fn slice4(buf: &[u8], at: usize) -> [u8; 4] {
    let mut out = [0u8; 4];
    if at + 4 <= buf.len() {
        out.copy_from_slice(&buf[at..at + 4]);
    }
    out
}

fn slice8(buf: &[u8], at: usize) -> [u8; 8] {
    let mut out = [0u8; 8];
    if at + 8 <= buf.len() {
        out.copy_from_slice(&buf[at..at + 8]);
    }
    out
}

/// A sink over `ctrl_out` for the worker core's replies.
macro_rules! ctrl_sink {
    ($reg:expr) => {{
        let sys = $reg.syscalls;
        let chan = $reg.ctrl_out;
        move |msg: u8, payload: &[u8]| -> bool {
            if sys.is_null() {
                return false;
            }
            unsafe { write_envelope(&*sys, chan, msg, payload) }
        }
    }};
}

// ── Session control ───────────────────────────────────────────────────

fn handle_session_frame(reg: &mut RegistryState, msg_type: u8, payload: &[u8]) {
    let mut sink = ctrl_sink!(reg);
    let action = reg.sw.handle_frame(msg_type, payload, &mut sink);
    match action {
        WorkerAction::None | WorkerAction::Attached(_) => {}
        WorkerAction::Detached(_, _, sid) | WorkerAction::ImportDiscarded(_, sid) => {
            drop_record(reg, &sid);
        }
        WorkerAction::Drain(idx) => {
            let sid = *reg.sw.slots[idx].session_id();
            catch_up_mutations(reg);
            // Settled already (nothing in flight)? Export right away.
            if begin_drain(reg, &sid) {
                try_export(reg, idx);
            }
        }
        WorkerAction::Imported(idx) => {
            let blob = reg.sw.import_blob();
            match WatchRecord::import(blob) {
                Some(rec) if reg.hub.adopt(rec).is_ok() => {}
                _ => {
                    // The transfer verified but the record does not
                    // fit here; the anchor will find no RESUMED and
                    // refuse, which returns the session to the exporter.
                    reg.sw.forget(idx);
                }
            }
            reg.sw.import_applied(idx);
        }
        WorkerAction::Resumed(idx, new_epoch) => {
            let sid = *reg.sw.slots[idx].session_id();
            if let Some(rec) = reg.hub.find_session_mut(&sid) {
                rec.binding.adopt_epoch(new_epoch);
                rec.binding.anchor_id = reg.sw.slots[idx].binding.anchor_id;
                rec.in_consumed = reg.sw.slots[idx].in_consumed;
            }
            enter_service(reg, &sid, true);
            emit_retention_floor(reg);
        }
        WorkerAction::Reinstated(idx) => {
            // Back in service from where it stopped matching, not from
            // its last delivered event (`settle_drain`). A record whose
            // drain was still waiting on a pending fan-out (`begin_drain`)
            // never left service: there is nothing to resume.
            let sid = *reg.sw.slots[idx].session_id();
            if reg
                .hub
                .find_session(&sid)
                .is_some_and(|r| r.phase != WATCH_PHASE_ACTIVE)
            {
                enter_service(reg, &sid, true);
            }
        }
        WorkerAction::EpochBumped(idx, new_epoch) => {
            let sid = *reg.sw.slots[idx].session_id();
            if let Some(rec) = reg.hub.find_session_mut(&sid) {
                rec.binding.adopt_epoch(new_epoch);
            }
        }
    }
}

/// Take `sid`'s record out of service at the registry's mutation head
/// (the drain's cut), once no mutation's fan-out is pending: a mutation
/// read but not yet matched against every watch lies at or below the
/// cut, and the record would neither be sent it here (draining, it
/// produces no events) nor by the importer (which resumes above the cut).
/// A pending fan-out is finished first, with the rest of its commit
/// behind it (the mutations of its revision), so the cut still falls
/// between whole commits. `false` while it cannot be: the record stays in
/// service, the session draining, and `try_export` asks again each step.
///
/// The cut is a revision: the importer resumes above it. With one worker
/// feeding `mutations` they arrive in revision order, so every revision at
/// or below it has been read. When several workers' streams fan into one
/// registry they interleave, and a revision at or below the cut read after
/// it — committed by one worker before another's higher one reached here —
/// is matched neither here nor by the importer: it is not delivered.
fn begin_drain(reg: &mut RegistryState, sid: &SessionId) -> bool {
    let in_service = reg
        .hub
        .find_session(sid)
        .is_some_and(|r| r.phase == WATCH_PHASE_ACTIVE);
    if in_service && reg.fan_pending {
        while reg.fan_pending || head_mutation_rev(reg).is_some_and(|r| r <= reg.mutation_head) {
            if !poll_mutation(reg) {
                if reg.fan_pending {
                    return false;
                }
                break;
            }
        }
    }
    let head = reg.mutation_head;
    if let Some(rec) = reg.hub.find_session_mut(sid) {
        rec.begin_drain(head);
    }
    true
}

/// Declare `idx` drained and export its record once every emitted
/// event has been acked. Called on DRAIN and again each step while
/// the session is draining.
fn try_export(reg: &mut RegistryState, idx: usize) {
    if reg.sw.slots[idx].phase != WPHASE_DRAINING {
        return;
    }
    let sid = *reg.sw.slots[idx].session_id();
    // A drain still waiting on a pending fan-out (`begin_drain`).
    let deferred = reg
        .hub
        .find_session(&sid)
        .is_some_and(|r| r.phase == WATCH_PHASE_ACTIVE);
    if deferred && !begin_drain(reg, &sid) {
        return;
    }
    let (settled, out_acked) = match reg.hub.find_session(&sid) {
        Some(rec) => (rec.outbound_settled(), rec.out_acked),
        // No record: nothing to move, export an empty blob so the
        // anchor's cursor check sees exactly what it delivered.
        None => (true, 0),
    };
    if !settled {
        return;
    }
    reg.sw.slots[idx].out_produced = out_acked;
    let mut sink = ctrl_sink!(reg);
    if !reg.sw.declare_drained(idx, &mut sink) {
        return;
    }
    let mut blob = [0u8; WATCH_EXPORT_MAX];
    let n = match reg.hub.find_session_mut(&sid) {
        Some(rec) => {
            rec.phase = WATCH_PHASE_DRAINED;
            rec.settle_drain();
            rec.in_consumed = reg.sw.slots[idx].in_consumed;
            rec.export(&mut blob)
        }
        None => 0,
    };
    let _ = reg.sw.export(idx, &blob[..n], &mut sink);
}

/// Put `sid`'s record in service here and deliver first what it is owed
/// from the mutations this registry has already read: every one above
/// the revision the client has everything up to
/// (`WatchRecord::enter_service`).
///
/// A session taken over from another registry (`from_tail`) missed only
/// what arrived while it moved, which this registry read and holds in
/// its mutation tail: those are matched against the watch and emitted
/// now, in the order read, ahead of anything matched live — and live
/// matching takes every mutation read from here on. Otherwise (the tail
/// no longer reaches back far enough, or a client asked for history
/// from a revision of its choosing) the store replays
/// `(from, mutation_head]`, live matching held off until that replay and
/// the catch-up it continues into are done (`continue_catch_up`).
/// Either way each owed mutation is delivered once, in revision order,
/// none skipped.
///
/// A client's history from at or above this registry's head may still
/// hold revisions this registry never read (written before it started):
/// with no cut of its own to bound it by, that replay runs up to the
/// store's present, which the fanout pins as it opens the window and
/// reports as it closes it.
///
/// A record reinstated while a replay it entered an earlier service with
/// is still open plans nothing: that replay's close catches it up.
fn enter_service(reg: &mut RegistryState, sid: &SessionId, from_tail: bool) {
    let head = reg.mutation_head;
    let Some(rec) = reg.hub.find_session_mut(sid) else {
        return;
    };
    let wid = rec.watch_id;
    let Some(from) = rec.enter_service() else {
        return;
    };
    if from >= head {
        if !from_tail {
            emit_replay_plan(reg, wid, from, 0);
        }
        return;
    }
    if from_tail && reg.tail.covers(from) {
        catch_up_from_tail(reg, wid, from, head);
        // Everything read up to the head is delivered from the tail (or
        // left to the replay it fell back to): a mutation at or below it
        // whose fan-out is still pending is not sent again live.
        if let Some(rec) = reg.hub.get_mut(wid) {
            rec.live_from = rec.live_from.max(head);
        }
        return;
    }
    emit_replay_plan(reg, wid, from, head);
}

/// The last replay open for `wid` closed with the client covered through
/// `covered`: deliver what this registry read meanwhile, from the tail or
/// a further replay, and open live matching once nothing is left
/// (`watch_hub::catch_up_step`).
fn continue_catch_up(reg: &mut RegistryState, wid: u64, covered: i64) {
    let Some(rec) = reg.hub.get(wid) else {
        return;
    };
    let active = rec.phase == WATCH_PHASE_ACTIVE;
    match catch_up_step(rec, covered, reg.mutation_head, &reg.tail) {
        CatchUp::Live(from) => {
            if let Some(rec) = reg.hub.get_mut(wid) {
                rec.live_from = from;
            }
        }
        CatchUp::Settled => {}
        CatchUp::Tail { from, to } => {
            catch_up_from_tail(reg, wid, from, to);
            if active {
                if let Some(rec) = reg.hub.get_mut(wid) {
                    rec.live_from = to;
                }
            }
        }
        CatchUp::Replay { from, to } => emit_replay_plan(reg, wid, from, to),
    }
}

/// Emit, for watch `wid`, each mutation in the tail in `(from, to]` that
/// it is owed.
///
/// One `events_out` may not hold them all: at the first the channel has no
/// room for, the rest of the window is left to a store replay from just
/// below that revision (`emit_replay_plan`, which holds live matching off
/// until it closes) — or, when part of that revision has already gone out
/// (a commit of several keys), which a replay would send again, the watch
/// is told to resync. Never passed over.
fn catch_up_from_tail(reg: &mut RegistryState, wid: u64, from: i64, to: i64) {
    let mut at = 0usize;
    let mut payload = [0u8; SCRATCH_BUF_SIZE];
    // The revision of the last mutation emitted.
    let mut emitted = from;
    while let Some((rev, p, next)) = reg.tail.entry(at) {
        at = next;
        let n = p.len();
        if rev <= from || rev > to || n > payload.len() {
            continue;
        }
        payload[..n].copy_from_slice(p);
        let Some((_, kind, key_at, key_len)) = parse_mutation(&payload[..n]) else {
            continue;
        };
        let owed = reg.hub.get(wid).is_some_and(|rec| {
            rev > rec.start_revision && rec.owes(0, kind, &payload[key_at..key_at + key_len])
        });
        if !owed {
            continue;
        }
        if emit_event(reg, wid, &payload[..n]) {
            emitted = rev;
            continue;
        }
        if emitted < rev {
            emit_replay_plan(reg, wid, rev - 1, to);
        } else if !resync_watch(reg, wid, rev) {
            end_resynced(reg, wid);
        }
        return;
    }
}

/// Read every mutation already waiting on `mutations` and match it
/// while the watches are still in service, so a drain's cut
/// (`mutation_head`) falls between whole commits: the mutations one
/// commit fans out (one revision, several keys) are written together,
/// and none of them is left on the channel unmatched below the cut.
/// Stops at a mutation whose fan-out `events_out` has no room for
/// (`fan_pending`).
fn catch_up_mutations(reg: &mut RegistryState) {
    let mut budget = MUTATION_CATCH_UP;
    while budget > 0 && poll_mutation(reg) {
        budget -= 1;
    }
}

/// The revision of the mutation at the head of `mutations`, left there.
fn head_mutation_rev(reg: &mut RegistryState) -> Option<i64> {
    let sys = reg.syscalls;
    if sys.is_null() || reg.mutations_in < 0 {
        return None;
    }
    // SAFETY: the module's syscall table, set at init.
    let sys = unsafe { &*sys };
    let handle = reg.mutations_in;
    let (mt, len) = reg
        .mutations_inbox
        .peek(&mut Chan { sys, handle }, &mut reg.scratch)?;
    if mt != MSG_WATCH_EVENT {
        return None;
    }
    let payload = reg.scratch.get(ENVELOPE_HDR..ENVELOPE_HDR + len)?;
    parse_mutation(payload).map(|(rev, _, _, _)| rev)
}

/// Match the mutation at the head of `mutations`, taking it off the
/// channel once its fan-out is whole: `true` when one was taken, `false`
/// when none is waiting or its fan-out is pending.
fn poll_mutation(reg: &mut RegistryState) -> bool {
    let sys = reg.syscalls;
    if sys.is_null() || reg.mutations_in < 0 {
        return false;
    }
    // SAFETY: the module's syscall table, set at init.
    let sys = unsafe { &*sys };
    let handle = reg.mutations_in;
    let Some((mt, len)) = reg
        .mutations_inbox
        .peek(&mut Chan { sys, handle }, &mut reg.scratch)
    else {
        return false;
    };
    if mt == MSG_WATCH_EVENT {
        let mut tmp = [0u8; SCRATCH_BUF_SIZE];
        tmp[..len].copy_from_slice(&reg.scratch[ENVELOPE_HDR..ENVELOPE_HDR + len]);
        if !handle_mutation(reg, &tmp[..len]) {
            return false;
        }
    }
    reg.mutations_inbox
        .take(&mut Chan { sys, handle }, len, &mut reg.scratch)
}

fn drop_record(reg: &mut RegistryState, sid: &SessionId) {
    let wid = reg.hub.find_session(sid).map(|r| r.watch_id);
    if let Some(wid) = wid {
        let _ = reg.hub.cancel(wid);
        reg.m_cancelled += 1;
        emit_retention_floor(reg);
    }
}

// ── Data plane ────────────────────────────────────────────────────────

fn handle_ctrl(reg: &mut RegistryState, payload: &[u8]) {
    // [session_id:16][epoch:4][ctrl:1]…
    if payload.len() < sc::SESSION_HEADER + 1 {
        return;
    }
    let sid = session_worker::sid_of(payload);
    let epoch = sc::epoch(payload);
    let Some(idx) = reg.sw.admit(&sid, epoch) else {
        // Stale, future or unknown: fenced.
        return;
    };
    reg.sw.consumed(idx);
    match payload[sc::SESSION_HEADER] {
        WATCH_CTRL_DEFINE => handle_define(reg, idx, &sid, &payload[sc::SESSION_HEADER + 1..]),
        WATCH_CTRL_PROGRESS => {
            // Per etcd a progress ping yields a no-op WatchResponse at
            // the current revision; without a current-revision input
            // there is nothing to frame. Consumed and counted.
        }
        _ => {}
    }
}

fn handle_define(reg: &mut RegistryState, idx: usize, sid: &SessionId, def: &[u8]) {
    // [watch_id:8][tenant:4][start_rev:8][filters:1][progress:1]
    // [key_len:2][key…][range_end_len:2][range_end…]
    if def.len() < 8 + 4 + 8 + 1 + 1 + 2 {
        return;
    }
    let watch_id = u64::from_le_bytes(slice8(def, 0));
    let tenant_id = u32::from_le_bytes(slice4(def, 8));
    // The client's start revision is INCLUSIVE (etcd's "from revision
    // N"; 0 = from now). The hub records the last revision already
    // seen, so a watch from N has seen N - 1.
    let from_rev = i64::from_le_bytes(slice8(def, 12));
    let start_rev = if from_rev > 0 { from_rev - 1 } else { 0 };
    let filters = def[20];
    let progress_notify = def[21] != 0;
    let key_len = u16::from_le_bytes([def[22], def[23]]) as usize;
    let key_off = 24;
    if key_off + key_len + 2 > def.len() {
        return;
    }
    let key = &def[key_off..key_off + key_len];
    let re_off = key_off + key_len;
    let range_end_len = u16::from_le_bytes([def[re_off], def[re_off + 1]]) as usize;
    let re_start = re_off + 2;
    if re_start + range_end_len > def.len() {
        return;
    }
    let range_end = &def[re_start..re_start + range_end_len];
    let anchor = reg.sw.slots[idx].binding.anchor_id;
    if reg
        .hub
        .register(
            watch_id,
            tenant_id,
            key,
            range_end,
            start_rev,
            filters,
            progress_notify,
            *sid,
            anchor,
        )
        .is_ok()
    {
        if let Some(rec) = reg.hub.find_session_mut(sid) {
            rec.in_consumed = reg.sw.slots[idx].in_consumed;
        }
        reg.m_registered += 1;
        // A watch from a past revision: the history since then up to
        // this registry's head is replayed (the fanout pages it, or
        // refuses it as compacted), and live matching starts above it.
        if from_rev > 0 {
            enter_service(reg, sid, false);
        }
        emit_retention_floor(reg);
    } else {
        // The anchor answered the client `created` as it forwarded the
        // define; a watch the hub cannot hold (its table full, a span past
        // `WATCH_KEY_MAX`, an id or session already held, an unknown
        // filter bit) is refused on the path a refused replay takes — a
        // COMPACTED frame for it, which the anchor answers by cancelling
        // the watch — never left silent.
        refuse_define(reg, idx, watch_id);
    }
}

/// Refuse a watch definition the hub would not take: a
/// `WATCH_FRAME_OP_COMPACTED` frame for `watch_id` at the registry's head
/// toward the fanout (forwarded to the anchor, which cancels the watch and
/// ends its session) and the session forgotten here. With no room for the
/// frame it is owed, and nothing more is read from the anchor until it has
/// gone.
fn refuse_define(reg: &mut RegistryState, idx: usize, watch_id: u64) {
    reg.m_resyncs = reg.m_resyncs.wrapping_add(1);
    reg.sw.forget(idx);
    reg.refusal_owed = watch_id;
    let _ = send_refusal(reg);
}

/// Write the refusal owed. `true` once none is.
fn send_refusal(reg: &mut RegistryState) -> bool {
    if reg.refusal_owed != 0 {
        let mut body = [0u8; 23];
        body[0..8].copy_from_slice(&reg.refusal_owed.to_le_bytes());
        body[10..18].copy_from_slice(&reg.mutation_head.to_le_bytes());
        body[18] = WATCH_FRAME_OP_COMPACTED;
        // SAFETY: the module's syscall table, set at init.
        if reg.events_out >= 0
            && !unsafe { write_envelope(&*reg.syscalls, reg.events_out, MSG_WATCH_EVENT, &body) }
        {
            return false;
        }
        reg.refusal_owed = 0;
    }
    true
}

/// Emit a replay plan for `watch_id` over `(from, to]` (`to` 0: up to the
/// store's present), counted open on its record until the fanout answers
/// it finished; live matching for the watch is held off until then.
///
/// A plan that cannot be written is never opened: the watch is told to
/// resync instead (`resync_watch`), as a plan the fanout refuses ends it.
/// Left in service, it would go on live past a window it never received.
///
/// The watch's key span is looked up here and shipped with the plan.
/// The fanout holds no watch table by design, so if the span did not
/// travel with the plan the only backfill it could perform would be a
/// full-keyspace scan filtered afterwards — one client reconnecting
/// would read the whole database.
fn emit_replay_plan(reg: &mut RegistryState, watch_id: u64, from: i64, to: i64) {
    let mut body = [0u8; 24 + 4 + watch_hub::WATCH_KEY_MAX];
    body[0..8].copy_from_slice(&watch_id.to_le_bytes());
    body[8..16].copy_from_slice(&(from as u64).to_le_bytes());
    body[16..24].copy_from_slice(&(to as u64).to_le_bytes());
    let mut n = 24usize;
    match reg.hub.get(watch_id) {
        Some(rec) => {
            let k = rec.key();
            let r = rec.range_end();
            body[n..n + 2].copy_from_slice(&(k.len() as u16).to_le_bytes());
            n += 2;
            body[n..n + k.len()].copy_from_slice(k);
            n += k.len();
            body[n..n + 2].copy_from_slice(&(r.len() as u16).to_le_bytes());
            n += 2;
            body[n..n + r.len()].copy_from_slice(r);
            n += r.len();
        }
        None => {
            body[n..n + 4].fill(0);
            n += 4;
        }
    }
    let sent = unsafe {
        let sys = reg.syscalls;
        !sys.is_null()
            && write_envelope(
                &*sys,
                reg.replay_plan_out,
                MSG_WATCH_REPLAY_PLAN,
                &body[..n],
            )
    };
    if sent {
        if let Some(rec) = reg.hub.get_mut(watch_id) {
            rec.begin_replay(from, to);
        }
    } else if !resync_watch(reg, watch_id, from) {
        // Neither the plan nor the resync frame fits its channel: the
        // watch cannot be served or told so; it ends here.
        end_resynced(reg, watch_id);
    }
}

fn emit_retention_floor(reg: &mut RegistryState) {
    let floor = match reg.hub.retention_floor() {
        Some(f) => f as u64,
        None => return,
    };
    // [source:1][kpg_id:2][floor_revision:8] = 11 bytes; source =
    // 0x01 (watch_registry).
    let mut body = [0u8; 11];
    body[0] = 0x01;
    body[1] = 0;
    body[2] = 0;
    body[3..11].copy_from_slice(&floor.to_le_bytes());
    unsafe {
        let sys = reg.syscalls;
        if !sys.is_null() {
            let _ = write_envelope(&*sys, reg.retention_out, MSG_RETENTION_FLOOR, &body);
        }
    }
}

// ── Mutation dispatcher ───────────────────────────────────────────────

/// Match mutation `payload` against every in-service watch and emit it to
/// each that matches: `true` once its fan-out is whole, `false` when
/// `events_out` ran out of room part way (`fan_pending`): the caller leaves
/// it on `mutations` and hands it here again, and the fan-out goes on from
/// the watch it stopped at. A malformed payload is `true` (nothing to do).
fn handle_mutation(reg: &mut RegistryState, payload: &[u8]) -> bool {
    let Some((revision, event_kind, key_at, key_len)) = parse_mutation(payload) else {
        return true;
    };
    if !reg.fan_pending {
        reg.mutation_head = reg.mutation_head.max(revision);
        reg.tail.push(revision, payload);
        reg.fan_from = 0;
        reg.fan_batches = 0;
    }
    let key = &payload[key_at..key_at + key_len];

    // Matches are gathered a batch at a time (the hub is borrowed while
    // it matches, the emit needs it back) and every batch is emitted, so
    // a key many watches cover reaches each of them. Past the batch
    // budget — a pathological fan-in — the rest are not passed over: each
    // is told to resync (a COMPACTED frame at this revision, which cancels
    // that watch so the client relists) and ended, so no watch silently
    // misses an event. A watch whose event (or resync) the channel has no
    // room for stops the fan-out there, to go on from it next step.
    loop {
        let mut matched = 0usize;
        let mut matched_ids = [0u64; MAX_MATCHES_PER_EVENT];
        let next = match_event_from(&reg.hub, reg.fan_from, 0, revision, event_kind, key, |m| {
            if matched == MAX_MATCHES_PER_EVENT {
                return false;
            }
            matched_ids[matched] = m.watch_id;
            matched += 1;
            true
        });
        reg.fan_batches = reg.fan_batches.saturating_add(1);
        let overflow = reg.fan_batches > MAX_MATCH_BATCHES;
        for &wid in &matched_ids[..matched] {
            let sent = if overflow {
                resync_watch(reg, wid, revision)
            } else {
                emit_event(reg, wid, payload)
            };
            if !sent {
                // Records never move while they live, so the watch is
                // found again at this index; its batch is matched afresh.
                if let Some(i) = reg.hub.records.iter().position(|r| r.watch_id == wid) {
                    reg.fan_from = i;
                    reg.fan_batches -= 1;
                    reg.fan_pending = true;
                    return false;
                }
            }
        }
        match next {
            Some(n) => reg.fan_from = n,
            None => break,
        }
    }
    reg.fan_pending = false;
    true
}

/// Tell watch `wid` to resync at `revision`: a `WATCH_FRAME_OP_COMPACTED`
/// frame toward the fanout (forwarded verbatim to the anchor, which
/// cancels that watch with `revision` as its compact revision; the client
/// relists) and the record ended, exactly as a replay the fanout refused
/// ends.
/// Wire shape on `events_out`: `[watch_id:8][kpg:2][rev:8][op:1]
/// [klen:2][vlen:2]`.
///
/// `false`, with nothing changed, when `events_out` has no room for the
/// frame: the caller offers it again later.
fn resync_watch(reg: &mut RegistryState, wid: u64, revision: i64) -> bool {
    let sys = reg.syscalls;
    if !sys.is_null() && reg.events_out >= 0 {
        let mut body = [0u8; 23];
        body[0..8].copy_from_slice(&wid.to_le_bytes());
        body[10..18].copy_from_slice(&revision.to_le_bytes());
        body[18] = WATCH_FRAME_OP_COMPACTED;
        // SAFETY: the module's syscall table, set at init.
        if !unsafe { write_envelope(&*sys, reg.events_out, MSG_WATCH_EVENT, &body) } {
            return false;
        }
    }
    end_resynced(reg, wid);
    true
}

/// End watch `wid` after its resync frame: the session forgotten and the
/// record dropped (the anchor ends the session from the frame).
fn end_resynced(reg: &mut RegistryState, wid: u64) {
    reg.m_resyncs = reg.m_resyncs.wrapping_add(1);
    let sid = reg.hub.get(wid).map(|r| r.binding.session_id);
    if let Some(sid) = sid {
        if let Some(idx) = reg.sw.find(&sid) {
            reg.sw.forget(idx);
        }
        drop_record(reg, &sid);
    }
}

/// A `MSG_WATCH_EVENT` payload from `kv_state_worker`
/// (`[kpg:2][revision:8][op:1][key_len:2][key…][value_len:2][value…]`)
/// as `(revision, event kind, key offset, key length)`; `None` when it
/// is short or not a put or delete.
fn parse_mutation(payload: &[u8]) -> Option<(i64, u8, usize, usize)> {
    if payload.len() < 2 + 8 + 1 + 2 {
        return None;
    }
    let revision = i64::from_le_bytes(slice8(payload, 2));
    let key_len = u16::from_le_bytes([payload[11], payload[12]]) as usize;
    let key_at = 13;
    if key_at + key_len > payload.len() {
        return None;
    }
    let kind = match payload[10] {
        // A manifest's put is a put to every filter; the frame keeps
        // its op.
        types::KV_OP_PUT | types::KV_OP_PUT_MANIFEST => WATCH_EVENT_PUT,
        types::KV_OP_DELETE => WATCH_EVENT_DELETE,
        _ => return None,
    };
    Some((revision, kind, key_at, key_len))
}

/// Emit mutation `payload` toward the fanout for watch `wid`, counted
/// as owed on its record. The watch id is prepended so the anchor can
/// route it to the right open stream. Wire shape on `events_out`
/// (consumed by watch_fanout and forwarded verbatim as MSG_WATCH_FRAME):
///
///   [watch_id:8][kpg:2][rev:8][op:1][klen:2][k][vlen:2][v]
///
/// `false` when `events_out` has no room for it: nothing was written or
/// counted, and the caller offers it again later.
fn emit_event(reg: &mut RegistryState, wid: u64, payload: &[u8]) -> bool {
    let sys = reg.syscalls;
    let mut out_buf = [0u8; SCRATCH_BUF_SIZE];
    let body_len = payload.len();
    // No channel to write, or an event past the largest the store emits
    // (`wire::WATCH_EVENT_MAX` behind its watch id): nothing to retry.
    if sys.is_null() || reg.events_out < 0 || 8 + body_len > out_buf.len() {
        return true;
    }
    out_buf[0..8].copy_from_slice(&wid.to_le_bytes());
    out_buf[8..8 + body_len].copy_from_slice(payload);
    // SAFETY: the module's syscall table, set at init.
    let ok = unsafe {
        write_envelope(
            &*sys,
            reg.events_out,
            MSG_WATCH_EVENT,
            &out_buf[..8 + body_len],
        )
    };
    if ok {
        if let Some(rec) = reg.hub.get_mut(wid) {
            rec.out_emitted = rec.out_emitted.wrapping_add(1);
        }
    }
    ok
}

// ── Progress ack from fanout ──────────────────────────────────────────

fn handle_progress_ack(reg: &mut RegistryState, payload: &[u8]) {
    // [watch_id:8][revision:8][kind:1], and for REPLAYED [through:8]
    if payload.len() < 17 {
        return;
    }
    let watch_id = u64::from_le_bytes(slice8(payload, 0));
    let rev = i64::from_le_bytes(slice8(payload, 8));
    match payload[16] {
        WATCH_PROGRESS_DELIVERED => {
            if reg.hub.mark_delivered(watch_id, rev).is_ok() {
                emit_retention_floor(reg);
            }
        }
        WATCH_PROGRESS_REPLAYED => {
            // `rev` carries the frame count of the finished plan.
            let through = i64::from_le_bytes(slice8(payload, 17));
            if let Ok(Some(covered)) = reg.hub.replay_done(watch_id, rev as u64, through) {
                continue_catch_up(reg, watch_id, covered);
            }
        }
        WATCH_PROGRESS_COMPACTED => {
            // The fanout refused the watch's replay (the window
            // compacted, or not readable whole) explicitly on the wire
            // with its own frame; here it ends. The anchor ends the
            // session from that frame: its DETACH finds the session
            // forgotten here and is answered DETACHED.
            let sid = reg
                .hub
                .get(watch_id)
                .filter(|r| r.serving())
                .map(|r| r.binding.session_id);
            if let Some(sid) = sid {
                if let Some(idx) = reg.sw.find(&sid) {
                    reg.sw.forget(idx);
                }
                drop_record(reg, &sid);
            }
        }
        _ => {}
    }
}

/// Substrate-driven placement epoch. Held on the hub; no session is
/// fenced by it — sessions whose placement moved are rebound by the
/// anchor / directory, one handoff each.
fn handle_epoch_event(reg: &mut RegistryState, msg_type: u8, payload: &[u8]) {
    if let Some(new_epoch) = placement_event_epoch(msg_type, payload) {
        let _ = reg.hub.advance_placement_epoch(new_epoch);
    }
}

// ── Module ABI ────────────────────────────────────────────────────────

fluxor_rt::module_facts! { state: RegistryState }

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
    if state_size < core::mem::size_of::<RegistryState>() {
        return -1;
    }
    let sys_ptr = syscalls.cast::<SyscallTable>();
    let reg = unsafe { &mut *state.cast::<RegistryState>() };
    reg.init(sys_ptr);
    if !params.is_null() && params_len >= 4 {
        unsafe { parse_tlv(reg, params, params_len) };
    }
    reg.sw
        .init(worker_id(CLASS_WATCH, u16::from(reg.worker_ordinal)));

    reg.ctrl_in = in_chan;
    reg.ctrl_out = out_chan;
    unsafe {
        let sys = &*sys_ptr;
        reg.mutations_in = dev_channel_port(sys, 0, 1);
        reg.progress_in = dev_channel_port(sys, 0, 2);
        reg.epoch_events_in = dev_channel_port(sys, 0, 3);
        reg.replay_plan_out = dev_channel_port(sys, 1, 1);
        reg.retention_out = dev_channel_port(sys, 1, 2);
        reg.events_out = dev_channel_port(sys, 1, 3);
    }
    0
}

#[no_mangle]
#[link_section = ".text.module_step"]
pub extern "C" fn module_step(state: *mut u8) -> StepReturn {
    if state.is_null() {
        return StepReturn::error(-1);
    }
    let reg = unsafe { &mut *state.cast::<RegistryState>() };
    unsafe {
        let sys_ptr = reg.syscalls;
        if sys_ptr.is_null() {
            return StepReturn::Continue;
        }
        let sys = &*sys_ptr;

        // Rounds of at most one envelope per input, so the inputs keep
        // the order they interleave in; a round that takes nothing ends
        // the step. A mutation whose fan-out `events_out` has no room for
        // stays at the head of `mutations` and goes on once the channel
        // drains (`poll_mutation`).
        let mut w = Wake::new(dev_millis(sys));
        let mut rounds = 0u32;
        loop {
            if rounds == ROUNDS_PER_STEP {
                w.again();
                break;
            }
            rounds += 1;
            let mut took = false;
            let ctrl = if send_refusal(reg) {
                read_envelope(&mut reg.ctrl_inbox, sys, reg.ctrl_in, &mut reg.scratch)
            } else {
                None
            };
            if let Some((mt, len)) = ctrl {
                took = true;
                let mut tmp = [0u8; SCRATCH_BUF_SIZE];
                tmp[..len].copy_from_slice(&reg.scratch[..len]);
                if (0x70..=0x9F).contains(&mt) {
                    handle_session_frame(reg, mt, &tmp[..len]);
                } else if mt == MSG_WATCH_CTRL {
                    handle_ctrl(reg, &tmp[..len]);
                }
            }
            took |= poll_mutation(reg);
            if let Some((mt, len)) = read_envelope(
                &mut reg.progress_inbox,
                sys,
                reg.progress_in,
                &mut reg.scratch,
            ) {
                took = true;
                if mt == MSG_WATCH_PROGRESS {
                    let mut tmp = [0u8; SCRATCH_BUF_SIZE];
                    tmp[..len].copy_from_slice(&reg.scratch[..len]);
                    handle_progress_ack(reg, &tmp[..len]);
                }
            }
            if let Some((mt, len)) = read_envelope(
                &mut reg.epoch_events_inbox,
                sys,
                reg.epoch_events_in,
                &mut reg.scratch,
            ) {
                took = true;
                if mt == MSG_PLACEMENT_EPOCH_EVENT {
                    let mut tmp = [0u8; SCRATCH_BUF_SIZE];
                    tmp[..len].copy_from_slice(&reg.scratch[..len]);
                    handle_epoch_event(reg, mt, &tmp[..len]);
                }
            }
            if !took {
                break;
            }
        }

        // Sessions draining toward a handoff export as soon as their
        // last emitted event is acked.
        let mut i = 0;
        while i < MAX_WATCHES {
            if reg.sw.slots[i].in_use && reg.sw.slots[i].phase == WPHASE_DRAINING {
                try_export(reg, i);
            }
            i += 1;
        }

        if telemetry::counters_due(sys, w.now(), &mut reg.counters_ms) {
            telemetry::emit_counters(sys, &[reg.m_registered, reg.m_cancelled, reg.m_resyncs]);
        }
        if let Some(at) = telemetry::counters_next_ms(sys, reg.counters_ms) {
            w.at(at);
        }
        w.arm(sys);
    }
    StepReturn::Continue
}
