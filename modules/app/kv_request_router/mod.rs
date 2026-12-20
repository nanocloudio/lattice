//! kv_request_router — adapter-neutral KV ingress router.
//!
//! ## Responsibilities
//!
//! - Drain MSG_KV_REQUEST envelopes from every adapter ingress port
//!   (etcd_in, redis_in, memcached_in, memcached_udp_in).
//! - Hold each tenant to its request rate, if one is set
//!   (`quota_bucket.rs`): a request past it is answered
//!   `KV_RESULT_QUOTA` before it has any effect.
//! - Translate to MSG_KV_COMMAND and emit on `kv_out`. Remember
//!   `corr_id → protocol` in a small inflight table so the response
//!   path knows which adapter output to send the eventual reply on.
//! - Drain MSG_KV_APPLIED from `kv_in`, translate to MSG_KV_RESPONSE,
//!   send to the right protocol output port.
//!
//! ## Baseline scope
//!
//! Single KPG (kpg_id = 0). No route-plan resolution, no CP freshness
//! check. The router is the only baseline
//! module that needs to track per-corr_id state (the protocol →
//! output mapping); other modules either preserve corr_id verbatim
//! (worker) or extract conn_id directly from the envelope (anchor).

#![no_std]
#![allow(
    clippy::not_unsafe_ptr_arg_deref,
    reason = "kv_request_router's module_new and module_step dereference the state, params and \
              syscall-table pointers the runtime hands them; their validity is the module \
              ABI's contract, which also fixes their signatures"
)]
#![allow(
    clippy::duplicate_mod,
    reason = "kv_request_router reaches db_context.rs through more than one mount: its own and \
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

#[path = "../../common/collections.rs"]
pub mod collections;

#[path = "../../common/telemetry.rs"]
pub mod telemetry;

#[path = "../../../target/fluxor/clustor-common/wake.rs"]
pub mod wake;
use wake::Wake;

#[path = "../../common/quota_bucket.rs"]
pub mod quota_bucket;

#[path = "../../common/partition_map.rs"]
pub mod partition_map;

// For cross-partition transaction helping only: the home record's
// decoder and status. Contracts, no I/O — the same reason the
// executor mounts sql_exec.
#[allow(
    clippy::duplicate_mod,
    reason = "txn.rs mounts db_context/internal_key/mvcc beneath it; other mounts in this module's tree carry their own copies, and nothing passes values between the trees"
)]
#[path = "../../common/txn.rs"]
pub mod txn;
use txn::internal_key::KS_TXN_RECORD;

#[path = "../../common/envelope.rs"]
pub mod envelope;
use envelope::{read_envelope, Chan, Inbox, ENVELOPE_HDR};

#[path = "../../../target/fluxor/clustor-common/types.rs"]
pub mod clustor_types;
/// Clustor's own wire contract, for its group state on `leader_state`.
#[allow(
    clippy::duplicate_mod,
    reason = "mounted whole from the staged contract; nothing passes values between it and another mount"
)]
#[allow(
    unfulfilled_lint_expectations,
    reason = "the group-state codec is clustor's file, and expects `type_complexity`, whose threshold this repository's clippy.toml sets higher"
)]
#[path = "../../../target/fluxor/clustor-common/wire.rs"]
pub mod clustor_wire;

use collections::SlotTable;
use partition_map::{
    HashSlotMap, KeyspaceRouting, OrderedRangeMap, RoutingKind, SlotBinding, MSG_MAP_UPDATE,
    MSG_RANGE_MAP_UPDATE,
};
use types::{
    RoutingEpoch, KV_OP_COMPACT, KV_OP_DELETE_META, KV_OP_ETCD_TXN, KV_OP_HASH_KV,
    KV_OP_LEASE_KEYS, KV_OP_LEASE_REVOKE, KV_OP_RANGE_META, KV_OP_RANGE_SCAN, KV_OP_SCAN_VERSIONS,
    KV_RESULT_CROSS_RANGE, KV_RESULT_DIRTY_EPOCH, KV_RESULT_INTERNAL, KV_RESULT_LIN_BOUND,
    KV_RESULT_RANGE, PROTO_ETCD, PROTO_INTERNAL_SQL, PROTO_INTERNAL_WATCH, PROTO_MEMCACHED,
    PROTO_MEMCACHED_UDP, PROTO_REDIS, REQ_LINEARIZABLE,
};
use wire::{
    CLIENT_REJECT_NOT_LEADER, LATTICE_ENTRY_TAG, MSG_APP_APPLIED_POS, MSG_CLIENT_PROPOSAL,
    MSG_CLIENT_READ_REQUEST, MSG_CLIENT_READ_RESPONSE, MSG_CLIENT_REJECT,
    MSG_CLIENT_REJECT_INTERNAL, MSG_KV_APPLIED, MSG_KV_COMMAND, MSG_KV_PENDING, MSG_KV_REQUEST,
    MSG_KV_RESPONSE, MSG_KV_WORKING,
};

const SCRATCH_BUF_SIZE: usize = wire::KV_REQUEST_PAYLOAD_MAX;

/// The answer path's buffer: a worker answer as large as the worker
/// builds one (its 8192-byte scratch), re-headed as `MSG_KV_RESPONSE`.
/// Commands stay bounded by [`SCRATCH_BUF_SIZE`].
const REPLY_BUF_SIZE: usize = 8320;

/// The request ingresses' slots in `ingress_inboxes`, one per port
/// `drain_ingress` reads.
const INGRESS_ETCD: usize = 0;
const INGRESS_REDIS: usize = 1;
const INGRESS_MEMCACHED: usize = 2;
const INGRESS_MEMCACHED_UDP: usize = 3;
const INGRESS_INTERNAL_WATCH: usize = 4;
const INGRESS_INTERNAL_SQL: usize = 5;
const INGRESS_INTERNAL_LIFECYCLE: usize = 6;
const INGRESS_INTERNAL_JOB: usize = 7;
const INGRESS_INTERNAL_DATA: usize = 8;
const INGRESS_PORTS: usize = 9;

/// The largest envelope on `gateway_reject_in`: `gateway/surface.rs::
/// send_response` builds each one in a 256-byte frame.
const GATEWAY_RESPONSE_FRAME: usize = 256;

/// The largest payload taken on `read_release_in`: a read grant (16 bytes),
/// a `CLIENT_REJECT_INTERNAL` or a write ack (18 bytes) all fit.
const READ_RELEASE_PAYLOAD_MAX: usize = 64;

/// Inflight table capacity. Tunable later via params.
const MAX_INFLIGHT: usize = 256;
/// Commands a worker's channel had no room for, waiting in order. While
/// any waits the router takes no new request, so backpressure reaches the
/// anchors (which answer or retry) instead of a command vanishing.
const KV_STASH_SLOTS: usize = 4;
/// One waiting command: the largest the router builds, and a partition
/// tag.
const KV_STASH_FRAME: usize = SCRATCH_BUF_SIZE + 2;
/// A reply whose protocol port has had no room for this long is dropped:
/// its consumer is stuck, and every other protocol's replies wait behind
/// it. Shorter waits are a burst, and the reply is delivered.
const RESP_STASH_WAIT_MS: u64 = 1_000;

/// A single KPG is hardcoded. Multi-KPG routing lands when
/// control_plane exposes route plans.
const KPG_ID_DEFAULT: u16 = 0;

// ── ROUTING slice: partition-map fencing ─────────────────────────────
//
// `routing_mode = 1` layers the map METADATA + FENCING contract over
// the existing single-range runtime: every request resolves through the
// router's `HashSlotMap` (the declared `RoutingKind::HashSlot` form —
// never inferred from key bytes) and is fenced on binding generation +
// routing epoch. A mismatch is a stale route (`RetryClass::StaleRoute`)
// and takes the router's existing reject-synth path as
// KV_RESULT_DIRTY_EPOCH (redis: `MOVED routing epoch advanced`).
// Mode 0 (default) is plain hash routing, with no map lookup.

/// Router mode 0: plain hash routing (no map lookup, KPG_ID_DEFAULT).
const ROUTING_MODE_LEGACY: u8 = 0;
/// Router mode 1: every request fenced through the partition map.
const ROUTING_MODE_FENCED: u8 = 1;
/// Router mode 2: ORDERED multi-range routing.
/// Every request resolves through the `OrderedRangeMap` by its KEY
/// BYTES (never a hash — the map form is declared), the owning
/// range's partition selects the worker/proposal PORT PAIR, and a
/// `RANGE_SCAN` spanning several ranges is stitched gap-free across
/// them by tagging the owning range index and a routing-epoch stamp
/// into the continuation cursor (see `partition_map.rs`, scan-cursor
/// tagging). Requires the `range_map` param (the static map — this is
/// supervisor-free provisioning; the range supervisor later
/// publishes `MSG_RANGE_MAP_UPDATE` frames onto `map_update`).
const ROUTING_MODE_ORDERED: u8 = 2;

/// How many partitions the ordered mode can address: partition `p`
/// uses the `p`th worker/proposal port pair. A map binding a partition
/// at or above this refuses to load — a range nobody can reach must
/// fail at init, not at first use.
///
/// Two, not more: fluxor caps a module at 16 output ports and the
/// router spends 15 (per-protocol replies, consensus, fences, the
/// lifecycle pair). Wider fan-out is dense-hosting territory —
/// partition-multiplexed ports, not one static pair per range.
const MAX_PARTITION_PORTS: usize = 2;
/// Ranges whose write counts are tracked individually. Beyond this the
/// counts are simply not attributed — dropping the attribution is
/// honest, whereas folding the tail into range 0 would report a hot
/// range that does not exist.
const MAX_TRACKED_RANGES: usize = 8;
/// Heavy-hitter slots per tracked range (the hot-KEY load signal).
///
/// ## KNOWN BLIND SPOT — read before trusting this signal
///
/// Only ops with a SINGLE extractable key are sampled: `op_key_bytes`
/// yields nothing for a multi-op `KV_OP_TXN`, and in lattice a txn
/// carries most real writes (a SQL row plus its index entries, a graph
/// edge pair, a document insert, a wide-column row). On a txn-heavy
/// workload the busiest-key share is therefore an UNDER-estimate.
///
/// That is the dangerous direction, and it was demonstrated live
/// rather than reasoned about: 400 writes driven at one key produced
/// no hot-key report at all, and the advisor recommended a SPLIT for a
/// range whose load a split cannot relieve — the precise mistake
/// the placement policy guards against. Space-Saving's own error is
/// an over-estimate and safe; this sampling gap sits in front of it
/// and reverses the sign.
///
/// Attributing a multi-key txn to one of its keys is NOT the fix: that
/// invents concentration that does not exist and makes the recommender
/// refuse splits on a fiction. The fix is to sample every key a txn
/// touches, which needs the txn body walked at dispatch.
///
/// Space-Saving with a tiny K. The algorithm's guarantee is the reason
/// it is safe here: an evicted key's count is INHERITED by its
/// replacement, so every slot's count is an OVER-estimate of the true
/// count, never an under-estimate. Over-estimating concentration can
/// only make the advisor report `HotKeyNotSplittable` — a REFUSAL to
/// recommend a split — so the error direction makes the recommender
/// quieter, which is the discipline every load-signal knob follows. An
/// under-estimate would have been the dangerous direction: it would
/// let a genuinely unsplittable hot key be recommended for a split.
const HOT_KEY_SLOTS: usize = 4;

/// Upper bound on the `range_map` param blob (an encoded
/// `RANGE_MAP_UPDATE_V1` frame). Sized for a handful of statically
/// provisioned ranges with realistic key bounds, not for MAX_RANGES ×
/// max-bound descriptors — a static YAML map of that size would be a
/// design smell, not a use case.
const RANGE_MAP_PARAM_MAX: usize = 2048;

/// Initial map generation of the static single-partition default map
/// (every slot → partition 0, this generation).
const MAP_GENERATION_DEFAULT: u32 = 1;
/// Initial routing epoch (`types::RoutingEpoch`): the epoch the router
/// presents on every fenced lookup against the map's own epoch.
const ROUTING_EPOCH_DEFAULT: RoutingEpoch = 1;

/// Slot presented for wildcard ops (multi-key / range / whole-store):
/// in the single-partition reality every slot carries an identical
/// binding, so slot 0 stands for "the map as a whole". Multi-range
/// wildcard split is future work (scan descriptor resolution).
const WILDCARD_SLOT: u16 = 0;

/// Static single-partition default binding: every slot → partition 0.
const SLOT_BINDING_DEFAULT: SlotBinding = SlotBinding {
    partition_id: KPG_ID_DEFAULT,
    partition_incarnation: 0,
    generation: MAP_GENERATION_DEFAULT,
};

/// Linearizable reads stashed while their ReadIndex fence is in
/// flight. Sized for the fence RTT (probe → apply-horizon, a few
/// ticks) at bench rates. With every slot taken the next one waits on its
/// ingress until a fence settles: it is never served unfenced.
const LIN_READ_SLOTS: usize = 32;
/// Stashed command frame cap: every command the router accepts, so no
/// read is too long to be fenced.
const LIN_READ_BUF: usize = SCRATCH_BUF_SIZE + 2;

/// Fenced-read stash lifecycle. `UNSENT` until `lin_read_out` takes its
/// probe, `AWAITING` until consensus answers, then `FENCED` or `REJECTED`.
/// A `FENCED` slot retries its forward to the worker across steps under
/// backpressure (session order depends on the fenced read reaching the
/// worker BEFORE any held op replays). The op's in-flight deadline bounds
/// every state: expired, the read is refused and its slot freed.
const LIN_FREE: u8 = 0;
const LIN_UNSENT: u8 = 1;
const LIN_AWAITING: u8 = 2;
const LIN_REJECTED: u8 = 3;
/// Consensus granted the read, but the worker has not yet applied
/// through the fence index. This state is the applied-index half of
/// the read fence: a grant proves CONSENSUS applied through
/// `required_commit`, and the store the read queries is a separate
/// module fed over a channel. Releasing on the grant alone lets a
/// linearizable read observe a false absence — the write is committed
/// and durable, and simply has not reached this store yet. A slot sits
/// here until the worker's reported applied index catches up, or until
/// its deadline expires and it fails closed like any other unsatisfied
/// fence.
const LIN_FENCED: u8 = 4;

#[repr(C)]
struct PendingLinRead {
    /// The op's corr in flight: what the probe carries and the grant
    /// echoes.
    key: u64,
    /// Submission stamp — resolved slots complete in THIS order, never
    /// slot-scan order (slot reuse would otherwise let a later fenced
    /// read's release overtake an earlier one's).
    seq: u32,
    /// The command frame's bytes in `buf`.
    len: u16,
    state: u8,
    /// The partition this read is fenced against — its applied index is
    /// the one `LIN_FENCED` waits on. Set when the read routes.
    fence_partition: u16,
    /// Raft index this read linearizes at, as named by consensus in its
    /// grant. Meaningful only in `LIN_FENCED`. The worker must report an
    /// applied index at least this high before the read may be served.
    fence_index: u64,
    buf: [u8; LIN_READ_BUF],
}

/// How long a linearizable read may wait for its fence: apply's
/// READ_TIMEOUT_MS is 5 s, so its own reject wins when it arrives, and a
/// read whose reject was lost still fails closed here.
const FENCE_TIMEOUT_MS: u64 = 6_500;

/// Session-order hold pool: while a conn has a fence in flight, every
/// subsequent request from that conn is parked here RAW and replayed
/// through the normal dispatch once the fence resolves. This preserves
/// worker arrival order — hence per-conn response order — without any
/// response buffering, and it is the SEMANTICALLY required behaviour:
/// ops after a linearizable read on a session must observe state ≥ the
/// read's fence, so they cannot be allowed to overtake it. Cross-conn
/// traffic is unaffected; a conn pays the hold only while ITS fence is
/// pending. Pool overflow fails closed (LIN_BOUND error), never
/// reorders.
const HOLD_SLOTS: usize = 48;
/// Held-request byte cap. Full-size requests (4 KiB SETs) are rare
/// inside a barrier window; an oversize hold fails closed (LIN_BOUND)
/// rather than growing the pool 4×.
const HOLD_BUF: usize = 1088;

#[repr(C)]
#[derive(Clone, Copy)]
struct HeldRequest {
    /// Global arrival stamp — replay order within a conn. 0 = free.
    seq: u32,
    len: u16,
    proto: u8,
    conn: u8,
    buf: [u8; HOLD_BUF],
}

impl HeldRequest {
    const fn empty() -> Self {
        HeldRequest {
            seq: 0,
            len: 0,
            proto: 0,
            conn: 0,
            buf: [0; HOLD_BUF],
        }
    }
}

/// Dense (protocol, conn) key space for the per-conn ordering state:
/// 256 conn ids for each protocol [`fence_key`] maps — the four client
/// protocols, keys `0..4 * 256` — in a table of six protocols' room. The
/// internal callers (SQL, data) keep no ordering state: `fence_key`
/// answers `None` for them, and their ops pass no barrier.
const FENCE_KEYS: usize = 6 * 256;

/// Dispatch paths. Each path is internally FIFO (worker arrival order,
/// consensus commit order, one-fence-at-a-time), so per-conn response
/// order is broken ONLY at path transitions — which is exactly what the
/// barrier serializes. Same-path ops pipeline freely.
/// The durability class a reply may claim, given the path its request
/// took. Only an authority that observed the proof may claim the
/// class, so this returns the strongest SOUND answer and not
/// the most flattering one.
///
/// A consensus-path write reached the worker from the committed log,
/// which means its entry was committed — replicated to a quorum. Whether
/// that quorum had it on disk is the group's durability mode, which
/// consensus states on `leader_state`: `quorum_durable` says the group
/// committed on fsynced entries both when the write was sent and when it
/// was answered. Without that word the claim is `ReplicatedVolatile`.
///
/// Everything else is `Volatile`. A read makes nothing durable, and a
/// direct-path write is a single-node acknowledgement.
const fn durability_for_path(path: u8, quorum_durable: bool) -> u8 {
    match path {
        PATH_CONSENSUS if quorum_durable => 0x03, // Durability::ReplicatedDurable
        PATH_CONSENSUS => 0x02,                   // Durability::ReplicatedVolatile
        _ => 0x01,                                // Durability::Volatile
    }
}

/// Longest blocking key the router will stash for helping: longer than any
/// key a store holds, since a read that meets an intent changes nothing and
/// the router's help is what resolves one whose coordinator is gone.
const HELP_KEY_MAX: usize = 256;

/// Concurrent cross-partition helps. Small on purpose: helping is a
/// LIVENESS assist for coordinator death, not a throughput path, and
/// each help is two extra KV round trips.
const HELP_SLOTS: usize = 8;

/// Waiting, until `deadline_ms`, to read the record.
const HELP_PHASE_PARKED: u8 = 0;
const HELP_PHASE_GET_HOME: u8 = 1;
/// Asking for the abort of a transaction whose time may be up.
const HELP_PHASE_ABORTING: u8 = 2;
const HELP_PHASE_RESOLVING: u8 = 3;
/// How long an undecided transaction is left alone before its abort is
/// asked for. Nearly every one decides within it, so a reader that meets a
/// live one costs the log nothing. It paces the asking only: whether the
/// time is up is ruled by the record's home, on the committed clock.
const HELP_PATIENCE_MS: u64 = 2_000;

const PATH_DIRECT: u8 = 1;
const PATH_CONSENSUS: u8 = 2;
const PATH_FENCE: u8 = 3;

/// `dispatch_parsed` outcomes.
const DISPATCH_OK: i32 = 1;
const DISPATCH_DROPPED: i32 = 0;
/// The op would change dispatch path while same-conn ops are still
/// outstanding on another path (or older ops are already held) —
/// caller must park it for ordered replay.
const DISPATCH_BLOCKED: i32 = -1;

/// One op in flight: who asked, under what corr, and which op it is, for
/// the answer; plus the per-conn ordering accounting (conn, path) and the
/// per-key dependency key so the barrier can tell whether a later
/// same-conn op on a different path actually conflicts.
#[derive(Clone, Copy)]
struct InflightMeta {
    /// The corr the op travels under — to the worker, the log and the
    /// fence: this router's own ([`op_corr`]), never the caller's.
    /// Callers count their corrs alike, on this node and on others, so two
    /// of them may hold the same one at once; each is answered under its
    /// own from here.
    key: u64,
    /// The caller's corr, restored in its answer.
    corr: u64,
    proto: u8,
    conn: u8,
    path: u8,
    /// FNV-1a hash of the op's key. Only meaningful when `wildcard` is
    /// false. Two ops on the same conn+path never conflict (each path is
    /// FIFO); across paths they conflict iff they touch a common key or
    /// either is a wildcard.
    key_hash: u64,
    /// The op touches an unknown / multi / whole-store key set
    /// (MSET, SCAN/RANGE, TXN, FLUSH, multi-key DELETE/MGET) — treat as
    /// conflicting with every other op on the conn, conservatively.
    wildcard: bool,
    /// Ordered-mode RANGE_SCAN continuation bookkeeping. `scan` marks a
    /// response whose cursor must be rewritten; `scan_range` is the
    /// range index the sub-scan ran in; `scan_next` is the pre-computed
    /// continuation to substitute when the worker reports its sub-span
    /// exhausted (0 = the sub-span was the last covering range, so
    /// exhausted IS complete).
    scan: bool,
    scan_range: u8,
    /// Low byte of the routing epoch the scan was ROUTED under — the
    /// stamp minted into a mid-range continuation. Stamping at route
    /// time (not response time) is what makes a map change mid-flight
    /// retire the continuation instead of re-tagging it as fresh.
    scan_epoch: u8,
    scan_next: u64,
    /// Canonical identity the op was issued under, kept so a
    /// cross-partition help resolves the intent under the SAME
    /// `(tenant, database, keyspace)` — otherwise the courier's writes
    /// would land under a different tenant and the read that triggered
    /// the help would never see the resolution.
    id_tenant: u32,
    id_database: u32,
    id_keyspace: u32,
    /// Wall-clock ms after which this op is answered fail-closed.
    ///
    /// Without it a request whose completion signal never arrives —
    /// most importantly a write proposed on a node that is NOT the
    /// leader — sits here forever and the caller waits forever. A
    /// follower accepting a connection and then saying nothing is the
    /// transparent FIFO this design rejects: the caller cannot tell "not
    /// the leader" from "still working". See `sweep_inflight_deadlines`.
    ///
    /// Renewed while the store is working on it: a direct op's worker says
    /// so (`MSG_KV_WORKING`, see `renew_working`), so the deadline bounds
    /// only an op no one is working on, never one that is merely slow.
    deadline_ms: u64,
    /// The partition the op was routed to: whose worker's notices renew
    /// it.
    kpg: u16,
    /// A replicated write's ticket: the conn id its proposal carried to
    /// the gateway — its slot's id, unique among the ops in flight — so
    /// the gateway's reject (which names only that conn id) answers exactly
    /// this op.
    ticket: u16,
    /// The op may change the store: unanswered, its outcome is unknown.
    write: bool,
    /// Its command is the worker's to answer (sent, or waiting in order
    /// for room): the worker's notices renew it.
    at_worker: bool,
    /// The group committed on fsynced entries when the op was sent.
    quorum_durable: bool,
}

/// True for protocols whose anchor keeps a per-conn response reorder
/// buffer (redis). For these the router may let independent
/// same-conn ops pipeline across paths — the anchor restores FIFO. Other
/// protocols keep the conservative all-transition barrier, since their
/// anchors assume responses arrive in issue order.
#[inline]
fn proto_reorders(proto: u8) -> bool {
    proto == PROTO_REDIS
}

/// FNV-1a 64-bit (matches `kv_store::fnv1a64`). The router only compares
/// hashes it computed itself, so any deterministic hash is sound; using
/// the same one keeps the scheme consistent across the codebase.
fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in bytes {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

/// Whether the op may change the store. An etcd Txn that only reads (no Put
/// or DeleteRange in either branch, nested Txns included) is the one op
/// whose class its body decides: it changes nothing and takes no revision,
/// so it is a read with the consistency it asks — fenced by ReadIndex when
/// linearizable, served on a follower — and never proposed.
fn op_writes(op: u8, body: &[u8]) -> bool {
    types::kv_op_is_write(op) && !(op == KV_OP_ETCD_TXN && types::etcd_txn_read_only(body))
}

/// The dependency key of an op, for the per-conn barrier: `(key_hash,
/// wildcard)`. An op with no single provable key (a scan, a multi-key or
/// whole-store op, anything unrecognised) is a wildcard, which conflicts
/// with every same-conn op on another path.
fn op_key(op: u8, body: &[u8]) -> (u64, bool) {
    match op_key_bytes(op, body) {
        Some(key) => (fnv1a64(key), false),
        None => (0, true),
    }
}

/// Ordered-mode rewrite buffer: a `RANGE_SCAN` body whose bounds were
/// clamped to the owning range. Original client bounds plus one
/// `MAX_KEY_BOUND_LEN` range bound each way, with header slack.
const SCAN_REWRITE_BUF: usize = 2048;

/// `map_update` drain buffer: holds either a MAP_UPDATE_V1 batch
/// (≤ 3 076 bytes) or a RANGE_MAP_UPDATE_V1 full map. A full map
/// beyond this refuses whole (fail closed, counted) — the same bound
/// as the `range_map` init param, since both carry the same frame.
const MAP_UPDATE_DRAIN_BUF: usize = 4096;

/// Resolve every key a TXN touches to one partition, or refuse.
///
/// Body: `[cmp_count]` cmps of `[op:u8][klen:u16][key][witness:u64]`,
/// then `[then_count]` and `[else_count]` op lists of
/// `[op:u8][blen:u16][body]`. A nested op with no extractable single
/// key (a scan, a multi-key op) refuses — its key set cannot be proved
/// single-range.
fn route_txn_ordered(router: &RouterState, body: &[u8]) -> RouteOrdered {
    let map = &router.range_map;
    let reject = RouteOrdered::Reject {
        result: KV_RESULT_CROSS_RANGE,
        stale: false,
    };
    let mut owner = OneOwner { map, range: None };
    let mut at = 0usize;
    let take_u16 = |b: &[u8], at: &mut usize| -> Option<u16> {
        let v = u16::from_le_bytes([*b.get(*at)?, *b.get(*at + 1)?]);
        *at += 2;
        Some(v)
    };
    let Some(cmp_count) = take_u16(body, &mut at) else {
        return reject;
    };
    for _ in 0..cmp_count {
        // [cmp_op][klen][key][witness]
        at += 1;
        let Some(klen) = take_u16(body, &mut at) else {
            return reject;
        };
        let Some(key) = body.get(at..at + klen as usize) else {
            return reject;
        };
        at += klen as usize;
        if !owner.add(key) {
            return reject;
        }
        at += 8;
    }
    for _branch in 0..2 {
        let Some(op_count) = take_u16(body, &mut at) else {
            return reject;
        };
        for _ in 0..op_count {
            let Some(&inner_op) = body.get(at) else {
                return reject;
            };
            at += 1;
            let Some(blen) = take_u16(body, &mut at) else {
                return reject;
            };
            let Some(inner_body) = body.get(at..at + blen as usize) else {
                return reject;
            };
            at += blen as usize;
            match op_key_bytes(inner_op, inner_body) {
                Some(key) => {
                    if !owner.add(key) {
                        return reject;
                    }
                }
                None => return reject,
            }
        }
    }
    match owner.range {
        Some(i) => route_single(router, i),
        // A key-free TXN (comparisons only over nothing) has no
        // range to belong to; the first range serves it.
        None => route_single(router, 0),
    }
}

/// One lowercase/uppercase hex digit → nibble.
fn hex_nibble(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

/// Every LOCAL-domain range's partition binding has a live worker port
/// (and, on a replicated graph, a live proposal port). A range in
/// another cluster domain is reached by redirect, not by a
/// port on this router, so its `partition_id` — cluster-local to its own
/// domain — is not required to be wired here.
fn ordered_partitions_reachable(router: &RouterState) -> bool {
    router
        .range_map
        .ranges()
        .iter()
        .filter(|d| d.binding.cluster_id == router.local_cluster_domain)
        .all(|d| {
            // Fanout mode: partition 0 keeps its direct port; every other
            // partition rides the element-1 demux feed. A range is reachable
            // iff its port (and, on a replicated graph, its proposal port) is
            // wired — the per-partition port cap does not apply above 0.
            if router.partition_fanout != 0 {
                let idx = if d.binding.partition_id == 0 { 0 } else { 1 };
                return router.kv_outs[idx] >= 0
                    && (router.replicated == 0 || router.proposal_outs[idx] >= 0);
            }
            let p = d.binding.partition_id as usize;
            p < MAX_PARTITION_PORTS
                && router.kv_outs[p] >= 0
                && (router.replicated == 0 || router.proposal_outs[p] >= 0)
        })
}

/// Outcome of ordered-mode route resolution.
enum RouteOrdered {
    /// Whole op belongs to one partition; body forwarded untouched.
    Single { partition: u16, range: usize },
    /// A `RANGE_SCAN` sub-scan: body rewritten (clamped bounds,
    /// provider-local cursor) into the caller's buffer; the response
    /// path re-tags the continuation.
    Scan {
        partition: u16,
        range_idx: u8,
        next: u64,
        rewritten_len: usize,
    },
    /// The resolved range's home partition is in another Clustor cluster
    /// domain: the caller is redirected to `domain` rather
    /// than served a wrong local answer.
    CrossDomain { domain: u32 },
    /// Fail-closed refusal, before any side effect. `stale` selects
    /// the metric: a stale route (refresh and retry) vs a cross-range
    /// key set (no cross-range coordinator exists).
    Reject { result: u8, stale: bool },
}

/// Route to a resolved descriptor's partition — unless its binding names
/// a different cluster domain than this router serves, in which case the
/// caller is redirected. The single place the domain check
/// lives, so every ordered single-key resolution honours it identically.
fn route_single(router: &RouterState, range: usize) -> RouteOrdered {
    let Some(d) = router.range_map.ranges().get(range) else {
        return RouteOrdered::Reject {
            result: KV_RESULT_INTERNAL,
            stale: false,
        };
    };
    if d.binding.cluster_id != router.local_cluster_domain {
        RouteOrdered::CrossDomain {
            domain: d.binding.cluster_id,
        }
    } else {
        RouteOrdered::Single {
            partition: d.binding.partition_id,
            range,
        }
    }
}

/// The keys a multi-key op touches, gathered to the one partition that can
/// execute it whole.
struct OneOwner<'a> {
    map: &'a OrderedRangeMap,
    /// The range of the first key.
    range: Option<usize>,
}

impl OneOwner<'_> {
    /// Add `key`: false when it has no range, or its range's partition is
    /// not the one the keys before it are in.
    fn add(&mut self, key: &[u8]) -> bool {
        let Some(i) = self.map.lookup_index(key) else {
            return false;
        };
        let first = *self.range.get_or_insert(i);
        let partition = |i: usize| self.map.ranges().get(i).map(|d| d.binding.partition_id);
        partition(first) == partition(i)
    }
}

/// The single key of an op's body, if it has exactly one: what the route,
/// the per-conn barrier and the hot-key sampler all go by. Body layouts are
/// documented in `modules/common/types.rs`.
fn op_key_bytes(op: u8, body: &[u8]) -> Option<&[u8]> {
    let read_at = |off: usize| -> Option<&[u8]> {
        let klen = u16::from_le_bytes([*body.get(off)?, *body.get(off + 1)?]) as usize;
        body.get(off + 2..off + 2 + klen)
    };
    match op {
        types::KV_OP_GET
        | types::KV_OP_PUT
        | types::KV_OP_CAS
        | types::KV_OP_INCR
        | types::KV_OP_DECR
        | types::KV_OP_APPEND
        | types::KV_OP_EXISTS
        | types::KV_OP_STRLEN
        | types::KV_OP_PREPEND
        // A large value's write: a PUT whose value is its manifest.
        | types::KV_OP_PUT_MANIFEST => read_at(0),
        types::KV_OP_DELETE | types::KV_OP_MGET => {
            if body.len() >= 2 && u16::from_le_bytes([body[0], body[1]]) == 1 {
                read_at(2)
            } else {
                None
            }
        }
        _ => None,
    }
}

/// Parse the span head of a RANGE_SCAN / SCAN_VERSIONS body:
/// `[start_len:u16][start…][end_len:u16][end…]` → (start, end, rest).
fn parse_span(body: &[u8]) -> Option<(&[u8], &[u8], &[u8])> {
    let slen = u16::from_le_bytes([*body.first()?, *body.get(1)?]) as usize;
    let start = body.get(2..2 + slen)?;
    let eoff = 2 + slen;
    let elen = u16::from_le_bytes([*body.get(eoff)?, *body.get(eoff + 1)?]) as usize;
    let end = body.get(eoff + 2..eoff + 2 + elen)?;
    let rest = body.get(eoff + 2 + elen..)?;
    Some((start, end, rest))
}

/// Resolve an op against the ordered range map (routing_mode 2).
///
/// Single-key ops route by their key bytes. A `RANGE_SCAN` becomes a
/// sub-scan of the range the continuation names (or the first covering
/// range on a fresh cursor), with bounds clamped to that range and the
/// cross-range continuation minted for the response path — resolve
/// all descriptors covering the span, merge ordered subscans —
/// with the merge state carried in the CURSOR rather than in router
/// memory. A `SCAN_VERSIONS` must fit one range: two partitions have
/// independent revision spaces, so a cross-range version window is
/// unanswerable, not just unimplemented. Multi-key writes and
/// whole-store ops on a multi-range map refuse with
/// `KV_RESULT_CROSS_RANGE` until a cross-range coordinator exists.
fn route_ordered(
    router: &RouterState,
    op: u8,
    body: &[u8],
    scan_buf: &mut [u8; SCAN_REWRITE_BUF],
) -> RouteOrdered {
    let map = &router.range_map;
    let epoch_low = router.routing_epoch as u8;
    let reject_internal = RouteOrdered::Reject {
        result: KV_RESULT_INTERNAL,
        stale: false,
    };
    if map.is_empty() {
        // module_new refuses ordered mode without a map; belt over
        // braces.
        return reject_internal;
    }

    if op == KV_OP_RANGE_SCAN || op == types::KV_OP_TXN_RECORDS {
        let Some((start, end, rest)) = parse_span(body) else {
            return reject_internal;
        };
        if rest.len() != 10 {
            return reject_internal;
        }
        let cursor = u64::from_le_bytes(rest[..8].try_into().unwrap_or([0; 8]));
        let limit = &rest[8..10];
        let Some((first, last)) = map.covering(start, end) else {
            // Empty span: no range owns any of it. Forward to the
            // first range untouched — the provider answers an empty
            // page with cursor 0, which is the correct result.
            return route_single(router, 0);
        };
        let (range_idx, provider_cursor) = if cursor == 0 {
            (first, 0u64)
        } else {
            let (idx, stamp, pcur) = partition_map::split_scan_cursor(cursor);
            if stamp != epoch_low || idx < first || idx > last {
                // The map changed under the scan (or the continuation
                // is garbage): a resume would skip or repeat part of
                // the span. Stale route — the caller restarts.
                return RouteOrdered::Reject {
                    result: KV_RESULT_DIRTY_EPOCH,
                    stale: true,
                };
            }
            (idx, pcur)
        };
        let d = &map.ranges()[range_idx];
        // Clamp the sub-span to the owning range: max(start, d.start)
        // and min(end, d.end) with the empty-is-unbounded convention.
        let sub_start = if d.start_key() > start {
            d.start_key()
        } else {
            start
        };
        let sub_end = if d.end_key().is_empty() {
            end
        } else if end.is_empty() || d.end_key() < end {
            d.end_key()
        } else {
            end
        };
        let next = if range_idx < last {
            match partition_map::tag_scan_cursor(range_idx + 1, epoch_low, 0) {
                Some(t) => t,
                None => return reject_internal,
            }
        } else {
            0
        };
        // Rewrite: [sub_start][sub_end][provider_cursor][limit].
        let need = 2 + sub_start.len() + 2 + sub_end.len() + 10;
        if need > scan_buf.len() {
            return reject_internal;
        }
        let mut n = 0;
        scan_buf[n..n + 2].copy_from_slice(&(sub_start.len() as u16).to_le_bytes());
        n += 2;
        scan_buf[n..n + sub_start.len()].copy_from_slice(sub_start);
        n += sub_start.len();
        scan_buf[n..n + 2].copy_from_slice(&(sub_end.len() as u16).to_le_bytes());
        n += 2;
        scan_buf[n..n + sub_end.len()].copy_from_slice(sub_end);
        n += sub_end.len();
        scan_buf[n..n + 8].copy_from_slice(&provider_cursor.to_le_bytes());
        n += 8;
        scan_buf[n..n + 2].copy_from_slice(limit);
        n += 2;
        let range_u8 = match u8::try_from(range_idx) {
            Ok(r) => r,
            Err(_) => return reject_internal,
        };
        // A sub-scan of a range in another domain redirects, same as a
        // point op — the partition it names is not reachable here.
        if d.binding.cluster_id != router.local_cluster_domain {
            return RouteOrdered::CrossDomain {
                domain: d.binding.cluster_id,
            };
        }
        return RouteOrdered::Scan {
            partition: d.binding.partition_id,
            range_idx: range_u8,
            next,
            rewritten_len: n,
        };
    }

    // etcd's Range: one range answers it whole, or it is refused — a
    // span crossing ranges would otherwise be answered by the range that
    // owns its start, missing the rest. etcd's ends: none = the one key,
    // `\0` = unbounded.
    // etcd's Txn routes by its key set: every key either branch can
    // reach — compares, Range / Put / DeleteRange spans, nested Txns —
    // in one partition executes there at one revision; a key set across
    // partitions is refused rather than applied by one range to keys
    // another owns (no cross-range coordinator speaks etcd's Txn).
    if op == KV_OP_ETCD_TXN && map.ranges().len() > 1 {
        return match map.etcd_txn_owner(body, types::ETCD_TXN_DEPTH_MAX) {
            partition_map::TxnOwner::One(i) => route_single(router, i),
            partition_map::TxnOwner::KeyFree => route_single(router, 0),
            partition_map::TxnOwner::Spans => RouteOrdered::Reject {
                result: KV_RESULT_CROSS_RANGE,
                stale: false,
            },
            partition_map::TxnOwner::Unrouted => RouteOrdered::Reject {
                result: KV_RESULT_DIRTY_EPOCH,
                stale: true,
            },
            partition_map::TxnOwner::Malformed => reject_internal,
        };
    }
    // A lease's keys can be anywhere, and Compact / HashKV are whole-store:
    // on a map of one range they are that range's; across ranges they are
    // refused.
    if op == KV_OP_ETCD_TXN
        || op == KV_OP_LEASE_REVOKE
        || op == KV_OP_LEASE_KEYS
        || op == KV_OP_COMPACT
        || op == KV_OP_HASH_KV
        || op == types::KV_OP_RETAIN
    {
        return if map.ranges().len() == 1 {
            route_single(router, 0)
        } else {
            RouteOrdered::Reject {
                result: KV_RESULT_CROSS_RANGE,
                stale: false,
            }
        };
    }
    if op == KV_OP_RANGE_META || op == KV_OP_DELETE_META {
        let Some((start, end, _rest)) = parse_span(body) else {
            return reject_internal;
        };
        let mut succ = [0u8; SCAN_REWRITE_BUF];
        let end: &[u8] = if end.is_empty() {
            if start.len() >= succ.len() {
                return reject_internal;
            }
            succ[..start.len()].copy_from_slice(start);
            succ[start.len()] = 0;
            &succ[..start.len() + 1]
        } else if end == [0] {
            &[]
        } else {
            end
        };
        return match map.covering(start, end) {
            Some((first, last)) if first == last => route_single(router, first),
            Some(_) => RouteOrdered::Reject {
                result: KV_RESULT_CROSS_RANGE,
                stale: false,
            },
            None => route_single(router, 0),
        };
    }
    if op == KV_OP_SCAN_VERSIONS {
        let Some((start, end, _rest)) = parse_span(body) else {
            return reject_internal;
        };
        return match map.covering(start, end) {
            Some((first, last)) if first == last => route_single(router, first),
            Some(_) => RouteOrdered::Reject {
                result: KV_RESULT_CROSS_RANGE,
                stale: false,
            },
            None => route_single(router, 0),
        };
    }

    if let Some(key) = op_key_bytes(op, body) {
        return match map.lookup_index(key) {
            Some(i) => route_single(router, i),
            // A validated map covers MIN..MAX; None cannot happen on
            // one. Fail closed as a stale route regardless.
            None => RouteOrdered::Reject {
                result: KV_RESULT_DIRTY_EPOCH,
                stale: true,
            },
        };
    }

    // A TXN whose every key — comparisons and both branches — lives in
    // ONE range executes there atomically (single-range
    // transactions need no coordinator). Any key that cannot be
    // resolved, or a second partition, refuses CROSS_RANGE: half a
    // transaction is worse than none.
    if op == 0x05 {
        return route_txn_ordered(router, body);
    }

    // The two-phase family. These arrive from the transaction
    // coordinator via KV_OP_TARGETED — but ALSO from remote compute
    // over `lattice.data`, whose surface defines Prepare/Commit
    // and whose anchor refuses TARGETED by design (explicit
    // partition addressing is a lifecycle tool, not a client
    // capability). Without these arms a remote participant prepare
    // fell through to CROSS_RANGE below, which made 2PC over the data
    // surface impossible in ordered mode — every op it needs, refused.
    //
    // Each routes by the keys the op actually touches, refusing if
    // they span partitions: a PARTICIPANT prepare is single-range by
    // construction (that is what a participant is), and a resolve
    // carries an explicit key list.
    if op == types::KV_OP_TXN_PREPARE {
        return route_txn_prepare_ordered(router, body);
    }
    if op == types::KV_OP_TXN_RESOLVE {
        return route_txn_resolve_ordered(router, body);
    }
    if op == types::KV_OP_TXN_RECORD {
        // A record routes by ITS OWN key, [KS_TXN_RECORD || txn_id] —
        // the same derivation the store uses and the placement the
        // helper's map lookup depends on. The txn id follows the record's
        // tag and length.
        let Some(id) = body.get(4..20) else {
            return RouteOrdered::Reject {
                result: KV_RESULT_INTERNAL,
                stale: false,
            };
        };
        let mut rk = [0u8; 20];
        rk[0..4].copy_from_slice(&KS_TXN_RECORD.to_be_bytes());
        rk[4..20].copy_from_slice(id);
        return match map.lookup_index(&rk) {
            Some(i) => route_single(router, i),
            None => RouteOrdered::Reject {
                result: KV_RESULT_DIRTY_EPOCH,
                stale: true,
            },
        };
    }

    // Multi-key / whole-store ops (MSET, TXN, FLUSH, multi-key
    // DELETE/MGET, keys-only SCAN forms, historical span reads). On a
    // single-range map they are exactly the ops the single-partition
    // graph always served; on a multi-range map they have no
    // cross-range execution and refuse BY NAME.
    if map.len() == 1 {
        return route_single(router, 0);
    }
    RouteOrdered::Reject {
        result: KV_RESULT_CROSS_RANGE,
        stale: false,
    }
}

/// Route a participant PREPARE by every key it stages or compares.
/// Body: `[txn:16][home:16][prov_ts:8][epoch:4]` then
/// `[cmp_count][{op,klen,key,witness}…][then_count][{op,blen,body}…]`.
fn route_txn_prepare_ordered(router: &RouterState, body: &[u8]) -> RouteOrdered {
    let reject = RouteOrdered::Reject {
        result: KV_RESULT_CROSS_RANGE,
        stale: false,
    };
    let map = &router.range_map;
    let mut owner = OneOwner { map, range: None };
    let take_u16 = |b: &[u8], at: &mut usize| -> Option<u16> {
        let v = u16::from_le_bytes([*b.get(*at)?, *b.get(*at + 1)?]);
        *at += 2;
        Some(v)
    };
    let mut at = 16 + 16 + 8 + 4;
    let Some(cmp_count) = take_u16(body, &mut at) else {
        return reject;
    };
    for _ in 0..cmp_count {
        at += 1; // cmp op
        let Some(klen) = take_u16(body, &mut at) else {
            return reject;
        };
        let Some(key) = body.get(at..at + klen as usize) else {
            return reject;
        };
        if !owner.add(key) {
            return reject;
        }
        at += klen as usize + 8; // key + witness
    }
    let Some(then_count) = take_u16(body, &mut at) else {
        return reject;
    };
    for _ in 0..then_count {
        let Some(&op_byte) = body.get(at) else {
            return reject;
        };
        at += 1;
        let Some(blen) = take_u16(body, &mut at) else {
            return reject;
        };
        let Some(sub) = body.get(at..at + blen as usize) else {
            return reject;
        };
        at += blen as usize;
        match op_key_bytes(op_byte, sub) {
            Some(key) if owner.add(key) => {}
            _ => return reject,
        }
    }
    match owner.range {
        Some(i) => route_single(router, i),
        None => reject,
    }
}

/// Route a RESOLVE by its explicit key list. Body:
/// `[txn:16][home:16][epoch:4][committed:1][commit_ts:8][count][{klen,key}…]`.
fn route_txn_resolve_ordered(router: &RouterState, body: &[u8]) -> RouteOrdered {
    let reject = RouteOrdered::Reject {
        result: KV_RESULT_CROSS_RANGE,
        stale: false,
    };
    let map = &router.range_map;
    let mut owner = OneOwner { map, range: None };
    let mut at = 45usize;
    let Some(count) = body.get(at..at + 2) else {
        return reject;
    };
    let count = u16::from_le_bytes([count[0], count[1]]);
    at += 2;
    for _ in 0..count {
        let Some(l) = body.get(at..at + 2) else {
            return reject;
        };
        let klen = u16::from_le_bytes([l[0], l[1]]) as usize;
        at += 2;
        let Some(key) = body.get(at..at + klen) else {
            return reject;
        };
        at += klen;
        if !owner.add(key) {
            return reject;
        }
    }
    match owner.range {
        Some(i) => route_single(router, i),
        None => reject,
    }
}

#[inline]
fn fence_key(proto: u8, conn: u8) -> Option<usize> {
    let p = match proto {
        PROTO_ETCD => 0usize,
        PROTO_REDIS => 1,
        PROTO_MEMCACHED => 2,
        PROTO_MEMCACHED_UDP => 3,
        _ => return None,
    };
    Some(p * 256 + conn as usize)
}

fluxor_rt::define_params! {
    RouterState;

    // 1 = classify ALL reads as linearizable (take the ReadIndex fence
    // when `lin_read_out`/`read_release` are wired). Bench A/B lever —
    // production classification honors the per-request consistency byte
    // (REQ_LINEARIZABLE), which the etcd adapter stamps for
    // `serializable=false` Ranges.
    1, lin_reads, u8, 0
        => |s, d, len| { s.lin_reads = p_u8(d, len, 0, 0); };

    // 1 = this graph replicates writes through Raft. Declares INTENT, and
    // is checked against the wiring at init: with `replicated = 1` and
    // `proposal_out` unwired, `module_new` fails and the graph refuses to
    // start.
    //
    // Without it the mode is inferred purely from whether the edge exists
    // (`use_consensus = is_write && proposal_out >= 0`), which is
    // fail-OPEN: omit one line of YAML in a replicated deployment and
    // every write silently takes the direct local path, bypassing Raft
    // with no error, no warning and no metric. Fluxor cannot catch this
    // for us — `validate_required_inputs_wired` skips anything that is
    // not an input, so a required OUTPUT is not expressible in the
    // manifest.
    //
    // Default 0 preserves single-node / direct-apply graphs unchanged.
    2, replicated, u8, 0
        => |s, d, len| { s.replicated = p_u8(d, len, 0, 0); };

    // 0 = plain hash routing (default: no map lookup, the direct path).
    // 1 = partition-map-fenced: every request resolves through the
    // hash-slot map with a generation/epoch check; a mismatch rejects
    // with KV_RESULT_DIRTY_EPOCH (StaleRoute semantics) instead of
    // dispatching. See the ROUTING block above.
    3, routing_mode, u8, 0
        => |s, d, len| { s.routing_mode = p_u8(d, len, 0, 0); };

    // The STATIC ordered range map (routing_mode 2): one encoded
    // RANGE_MAP_UPDATE_V1 frame as a HEX string, decoded and applied
    // at init. Present-but-invalid fails `module_new` — a graph with a
    // bad map must refuse to start, not serve NoRoute on every key.
    // A `str_chunked` param arrives as TLV entries of at most 255 bytes
    // under the same tag, so the apply APPENDS each chunk; overflow
    // latches the poisoned length. A large encoded map needs this: a
    // plain `str` is refused past one entry at build time.
    // 1 = the static `range_map` is a BOOT map that may be stale (a
    // lifecycle supervisor owns the live map and republishes it at
    // boot): refuse ordered-mode client requests retryably until the
    // first runtime map publication arrives. Without this, the window
    // between restart and republication serves routes from a map the
    // last split already superseded — reads land on a tombstoned span
    // and report absence that is not true (the no-false-absence rule,
    // applied to restart). Lifecycle traffic is exempt: the supervisor
    // must read its own record to publish at all.
    5, await_map, u8, 0
        => |s, d, len| { s.await_map = p_u8(d, len, 0, 0); };

    // Which Clustor cluster domain THIS router serves. A
    // `partition_id` is cluster-local, so a range descriptor whose
    // binding names a DIFFERENT `cluster_id` lives in another domain
    // this router cannot reach — its keys refuse with a
    // KV_RESULT_CROSS_DOMAIN redirect rather than a wrong local answer.
    // Default 0 is the single-domain deployment: every existing map
    // binds cluster_id 0, so nothing routes cross-domain.
    // Dense hosting. 0 = classic per-partition ports (partition p
    // uses the p-th kv_out/proposal_out pair, capped at MAX_PARTITION_PORTS).
    // 1 = fanout: partition 0 keeps its direct ports; every frame bound
    // for a higher partition is prefixed with `[partition_id:u16 LE]` and
    // written to the p1 port pair (kv1_out / proposal1_out), which a
    // `partition_demux` fans to N per-partition instances — lifting the
    // 2-partition ceiling the 16-output-port cap imposes on the keyed
    // data path (TARGETED lifecycle ops still address direct ports only).
    // Default 0 keeps the classic port layout, untagged.
    7, partition_fanout, u8, 0
        => |s, d, len| { s.partition_fanout = p_u8(d, len, 0, 0); };

    6, local_cluster_domain, u32, 0
        => |s, d, len| { s.local_cluster_domain = p_u32(d, len, 0, 0); };

    // Requests a second each tenant may make of this router, and at once
    // (`quota_bucket.rs`). 0 requests: no limit; 0 at once: a second's.
    // Every node's router counts for itself.
    8, tenant_rate, u32, 0
        => |s, d, len| { s.quota.rate = p_u32(d, len, 0, 0); };
    9, tenant_burst, u32, 0
        => |s, d, len| { s.quota.burst = p_u32(d, len, 0, 0); };

    4, range_map, str_chunked, 0
        => |s, d, len| {
            let at = s.range_map_param_len as usize;
            if s.range_map_param_len == u16::MAX || at + len > RANGE_MAP_PARAM_MAX * 2 {
                s.range_map_param_len = u16::MAX;
            } else {
                unsafe {
                    for i in 0..len { s.range_map_param[at + i] = *d.add(i); }
                }
                s.range_map_param_len = (at + len) as u16;
            }
        };
}

#[repr(C)]
struct RouterState {
    syscalls: *const SyscallTable,

    // Inputs (manifest order: etcd_in, redis_in, memcached_in,
    // memcached_udp_in, route_plan, leader_state, kv_in)
    etcd_in: i32,
    redis_in: i32,
    memcached_in: i32,
    memcached_udp_in: i32,
    route_plan_in: i32,
    /// `consensus.leader_state`: each hosted group's durability mode. -1
    /// when unwired, and then no reply claims `ReplicatedDurable`.
    leader_state_in: i32,
    kv_in: i32,
    /// Internal callers (watch_fanout backfill, relational executor).
    /// -1 when the graph has no such module wired.
    internal_watch_in: i32,
    internal_sql_in: i32,

    // Outputs (manifest order: kv_out, etcd_out,
    // redis_out, memcached_out, memcached_udp_out, metrics,
    // proposal_out)
    kv_out: i32,
    etcd_out: i32,
    redis_out: i32,
    memcached_out: i32,
    memcached_udp_out: i32,
    internal_watch_out: i32,
    compute_out: i32,
    /// Consensus bridge. -1 when unwired (direct fallback —
    /// write commands go straight to the worker via `kv_out`).
    proposal_out: i32,
    /// Linearizable-read fence submission → consensus.read.
    /// -1 when unwired (all reads stay on the snapshot path).
    lin_read_out: i32,
    /// Fence releases ← consensus.applied.
    read_release_in: i32,

    /// Runtime slot-binding update batches (MAP_UPDATE_V1 frames).
    /// -1 when unwired (the static single-partition default map stands).
    map_update_in: i32,

    /// Params `tenant_rate` and `tenant_burst`, and what each tenant has
    /// spent.
    quota: quota_bucket::Quota,
    /// Param `lin_reads`: 1 = classify ALL reads linearizable (bench
    /// A/B lever); 0 = honor only the envelope's REQ_LINEARIZABLE.
    lin_reads: u8,
    /// Param `replicated`: 1 = this graph replicates writes through
    /// Raft. Cross-checked against `proposal_out` wiring at init.
    replicated: u8,
    /// Param `routing_mode`: 0 = plain hash routing, 1 = partition-map-fenced.
    routing_mode: u8,
    /// Param `local_cluster_domain`: the Clustor cluster
    /// domain this router serves. A descriptor whose `binding.cluster_id`
    /// differs lives in another domain and refuses CROSS_DOMAIN. Default
    /// 0 = the single-domain deployment (every existing map binds 0).
    local_cluster_domain: u32,

    /// Declared routing form + the map generation the router currently
    /// expects (the routing form comes from keyspace metadata,
    /// never key sniffing). Advanced by MAP_UPDATE_V1 batches: after an
    /// applied batch the expected generation is the max generation seen,
    /// so slots the batch did NOT cover fence as stale until a follow-up
    /// covers them — stale metadata fails closed, it never routes.
    keyspace_routing: KeyspaceRouting,
    /// The router's current routing-epoch view (`types::RoutingEpoch`),
    /// presented on every fenced lookup against the map's own epoch.
    routing_epoch: RoutingEpoch,
    /// The hash-slot map. Static single-partition default: every
    /// slot → partition 0, generation MAP_GENERATION_DEFAULT.
    slot_map: HashSlotMap,
    /// One-shot-log latch for dropped map_update frames.
    logged_map_update_drop: u8,

    /// The ORDERED range map (routing_mode 2). Loaded from the
    /// `range_map` param at init; replaced whole by
    /// `MSG_RANGE_MAP_UPDATE` frames on `map_update` at runtime (each
    /// replacement bumps `routing_epoch`, which retires every
    /// outstanding scan continuation — their epoch stamp no longer
    /// matches, so a resume is a stale route, never a wrong range).
    range_map: OrderedRangeMap,
    /// `range_map` param HEX characters, accumulated across TLV chunks
    /// by `parse_tlv` and decoded by `module_new` (params parse before
    /// ports exist, and a bad map must fail init). `u16::MAX` =
    /// oversized (refuse).
    range_map_param: [u8; RANGE_MAP_PARAM_MAX * 2],
    range_map_param_len: u16,
    /// Range-supervisor caller pair (PROTO_INTERNAL_LIFECYCLE).
    /// -1 when the graph has no supervisor wired.
    internal_lifecycle_in: i32,
    internal_lifecycle_out: i32,
    /// Param `await_map` + the latch it waits on.
    await_map: u8,
    map_published: u8,
    /// Job-worker caller pair (PROTO_INTERNAL_JOB). -1 when no
    /// worker is wired.
    internal_job_in: i32,
    /// `lattice_data_anchor` ingress (PROTO_INTERNAL_DATA).
    /// Replies leave on `compute_out`, shared with the in-graph SQL
    /// executor — see the init refusal for why that is sound.
    internal_data_in: i32,
    /// `gateway.responses` — the gateway's reject feedback. See
    /// `drain_gateway_rejects`. Unwired (-1) in single-node graphs,
    /// where the local gateway is always the leader and never rejects.
    gateway_reject_in: i32,

    /// Each input's envelope reading (`common/envelope.rs`). The
    /// request ingresses are indexed by `INGRESS_*`.
    ingress_inboxes: [Inbox; INGRESS_PORTS],
    kv_inbox: Inbox,
    read_release_inbox: Inbox,
    map_update_inbox: Inbox,
    gateway_reject_inbox: Inbox,
    leader_state_inbox: Inbox,
    /// Per partition: its group commits on entries a quorum has fsynced,
    /// as consensus last stated it. A partition past the table, or one
    /// consensus has not spoken for, claims no more than it can show.
    group_durable: [bool; MAX_TRACKED_RANGES],

    /// Cross-partition transaction helping. See
    /// `maybe_start_help`. Each slot is one in-flight help: read the
    /// home record from its partition, and if it holds a DECISION,
    /// carry that decision to the stuck partition. The router never
    /// decides — it is a courier for a record that already did.
    helps: [Help; HELP_SLOTS],
    /// Helps started / helps that carried a decision. The gap between
    /// them is homes still pending — normal while a coordinator lives.
    m_helps_started: u64,
    m_helps_resolved: u64,
    internal_job_out: i32,
    /// Worker command ports by partition: partition p → element p.
    /// Element 0 is `kv_out`; 1..4 are `kv1..kv3_out` (-1 unwired).
    kv_outs: [i32; MAX_PARTITION_PORTS],
    /// Proposal ports by partition, same scheme (element 0 =
    /// `proposal_out`).
    proposal_outs: [i32; MAX_PARTITION_PORTS],
    /// Dense hosting: when 1, every partition-bound frame is tagged
    /// `[partition_id:u16]` and written to the element-1 port pair (the
    /// `partition_demux` feed) instead of a per-partition port.
    partition_fanout: u8,
    /// Ordered-mode refusals of cross-range key sets (metric 6).
    m_cross_range_rejects: u64,
    /// Requests whose op code this build does not define, answered
    /// `KV_RESULT_UNSUPPORTED` (metric `unsupported_ops`): a peer newer than
    /// this router.
    m_unsupported: u64,
    /// Requests refused because their key's home range lives in another
    /// Clustor cluster domain — answered with a
    /// KV_RESULT_CROSS_DOMAIN redirect, counted so a misconfigured
    /// map-vs-`local_cluster_domain` shows up as a signal, not silence.
    m_cross_domain_rejects: u64,
    /// Requests refused on the consensus branch (oversize command, or
    /// backpressure on the proposal port). Counted because these used
    /// to be silent, and a silent drop is invisible in every metric.
    m_proposal_drops: u64,

    /// Reads awaiting their ReadIndex fence.
    pending_lin: [PendingLinRead; LIN_READ_SLOTS],
    /// LIN-BOUND rejects surfaced to clients (fail-closed error — the
    /// anchor maps KV_RESULT_LIN_BOUND to its protocol's
    /// unavailability error).
    lin_rejects: u32,
    /// A held read found every fence slot taken: its conn is replayed when
    /// one frees.
    fence_starved: bool,
    /// A fresh fenced read waits on its ingress for a fence slot: the pass
    /// that frees one takes it.
    fence_waiting: bool,
    /// Per-conn ordering: count of ops outstanding (dispatched, no
    /// response yet) and the path they're on. An op wanting a DIFFERENT
    /// path while count > 0 is held; same-path ops pipeline. Every count is
    /// an op in `inflight`, whose own deadline settles it.
    conn_outstanding: [u16; FENCE_KEYS],
    conn_path: [u8; FENCE_KEYS],
    /// Held requests per conn — once anything is held, ALL later
    /// same-conn ops hold too (nothing may overtake the queue).
    held_count: [u8; FENCE_KEYS],
    /// Session-order hold pool (see `HeldRequest`).
    held: [HeldRequest; HOLD_SLOTS],
    /// Monotonic arrival stamp for held-request replay order.
    hold_seq: u32,
    /// Held requests dropped because the pool was full → the client got
    /// a fail-closed LIN_BOUND error instead of a reordered response.
    hold_overflows: u32,
    /// The earliest deadline set since the last sweep (`dev_millis`):
    /// an op's, or a help's. `u64::MAX` with none owed.
    sweep_due_ms: u64,
    /// When the last sweep ran: sweeps keep `SWEEP_SPACING_MS` apart, a
    /// backstop the hot path need not pay for every step.
    swept_ms: u64,

    // Telemetry. Monotonic counters emitted on the telemetry ring at
    // a coarse step cadence; ids follow the manifest `[observability]
    // metrics` order (0=routed, 1=rejects, 2=lin_reads,
    // 3=stale_route_rejects, 4=map_generation, 5=map_update_drops).
    m_routed: u64,
    /// Per-range write counts (the load signal). Monotonic; a
    /// consumer differences them over time to get a rate, exactly as
    /// every other counter on this port is used.
    m_range_writes: [u64; MAX_TRACKED_RANGES],
    /// Per-range Space-Saving table: key hashes and their (over-
    /// estimated) counts.
    hot_key_hash: [[u64; HOT_KEY_SLOTS]; MAX_TRACKED_RANGES],
    hot_key_count: [[u64; HOT_KEY_SLOTS]; MAX_TRACKED_RANGES],
    m_rejects: u64,
    m_lin_reads: u64,
    /// Highest applied index the state worker has reported. The
    /// applied-index half of the linearizable-read fence compares
    /// against this; until the worker reports, it is 0 and every grant
    /// waits, which is the correct direction to be wrong in.
    ///
    /// One value, not one per partition: the fence path releases to
    /// Per-partition applied index, indexed by `partition_id % MAX_TRACKED_RANGES`.
    /// Each worker stamps its partition into `MSG_APP_APPLIED_POS`, so a
    /// fenced read is satisfied by the SAME partition it must observe — not
    /// the max across a dense host's partitions, which could release a read
    /// against a store that has not applied the write it must see.
    worker_applied_index: [u64; MAX_TRACKED_RANGES],
    /// The term each position was reached in. Paired with the index
    /// because a fence's epoch must travel with
    /// it: an applied index from a stale term is a stale fence.
    worker_applied_term: [u64; MAX_TRACKED_RANGES],
    /// Linearizable reads that reached their deadline still waiting for
    /// the worker to apply through the fence index, and failed closed.
    /// A persistently non-zero value means apply is lagging the commit
    /// horizon by more than the stash timeout.
    m_fence_timeouts: u64,
    /// Ops answered fail-closed because no completion signal arrived.
    /// A rising count on a healthy cluster means requests are reaching
    /// a node that cannot commit them — most often a follower.
    m_inflight_timeouts: u64,
    /// Writes failed fast because the gateway said NOT_LEADER. On a
    /// leader this stays zero; on a follower it counts every write a
    /// client sent to the wrong node. Its ratio to `inflight_timeouts`
    /// says whether refusals are arriving typed (here) or by timeout
    /// (there) — the second means the reject wire is down.
    m_not_leader_rejects: u64,
    /// Replicated writes the gateway answered OUTCOME_UNKNOWN (a
    /// forward whose leader failed before saying), plus those past
    /// their own deadline unanswered.
    m_outcome_unknown: u64,
    /// Requests refused because their tenant was past its rate.
    m_quota_rejects: u64,
    /// The sequence under every corr this router makes ([`take_seq`]),
    /// started at random so a restarted router, or another node's, does not
    /// repeat one whose reply is still on its way.
    op_seq: u64,
    /// Requests rejected by the mode-1 generation/epoch fence.
    m_stale_rejects: u64,
    /// MAP_UPDATE_V1 frames dropped fail-closed (unknown version,
    /// malformed frame, wrong envelope type, oversize).
    m_map_update_drops: u64,
    /// When the module-scope counters last went out (`dev_millis`).
    counters_ms: u64,

    /// The ops in flight. A reply's corr names its slot (`inflight_slot`),
    /// which says whom to answer and under what corr.
    inflight: SlotTable<InflightMeta, MAX_INFLIGHT>,
    /// Commands waiting for room on their worker port (`KV_STASH_SLOTS`),
    /// a ring from `kv_stash_head`.
    kv_stash: [[u8; KV_STASH_FRAME]; KV_STASH_SLOTS],
    kv_stash_len: [usize; KV_STASH_SLOTS],
    kv_stash_port: [i32; KV_STASH_SLOTS],
    kv_stash_head: usize,
    kv_stash_count: usize,
    /// A reply its protocol port had no room for (`resp_stash_len`
    /// bytes, since `resp_stash_ms`): written before the next worker
    /// reply is read, so replies keep their order and none is lost to a
    /// burst.
    resp_stash: [u8; REPLY_BUF_SIZE],
    resp_stash_len: usize,
    resp_stash_dest: i32,
    resp_stash_ms: u64,
    /// Replies dropped because their consumer stayed stuck.
    m_resp_drops: u64,

    scratch: [u8; REPLY_BUF_SIZE],
}

impl RouterState {
    fn init(&mut self, syscalls: *const SyscallTable) {
        self.kv_stash_head = 0;
        self.kv_stash_count = 0;
        self.resp_stash_len = 0;
        self.m_resp_drops = 0;
        self.syscalls = syscalls;
        self.etcd_in = -1;
        self.redis_in = -1;
        self.memcached_in = -1;
        self.memcached_udp_in = -1;
        self.route_plan_in = -1;
        self.leader_state_in = -1;
        self.quota.rate = 0;
        self.quota.burst = 0;
        self.kv_in = -1;
        self.kv_out = -1;
        self.etcd_out = -1;
        self.redis_out = -1;
        self.memcached_out = -1;
        self.memcached_udp_out = -1;
        self.proposal_out = -1;
        self.lin_read_out = -1;
        self.read_release_in = -1;
        self.map_update_in = -1;
        self.internal_watch_in = -1;
        self.internal_sql_in = -1;
        self.internal_watch_out = -1;
        self.compute_out = -1;
        self.lin_reads = 0;
        self.replicated = 0;
        self.routing_mode = ROUTING_MODE_LEGACY;
        self.local_cluster_domain = 0;
        self.keyspace_routing = KeyspaceRouting {
            keyspace_id: 0,
            routing_kind: RoutingKind::HashSlot,
            map_generation: MAP_GENERATION_DEFAULT,
        };
        self.routing_epoch = ROUTING_EPOCH_DEFAULT;
        self.slot_map = HashSlotMap::new(ROUTING_EPOCH_DEFAULT);
        {
            // Static single-partition default: every slot → partition 0,
            // generation MAP_GENERATION_DEFAULT (a valid, matching map —
            // mode 1 over it behaves exactly like mode 0).
            let mut s: u16 = 0;
            while (s as usize) < partition_map::SLOT_COUNT {
                let _ = self.slot_map.bind_slot(s, SLOT_BINDING_DEFAULT);
                s += 1;
            }
        }
        self.logged_map_update_drop = 0;
        self.internal_lifecycle_in = -1;
        self.internal_lifecycle_out = -1;
        self.await_map = 0;
        self.map_published = 0;
        self.internal_job_in = -1;
        self.internal_data_in = -1;
        self.gateway_reject_in = -1;
        self.ingress_inboxes = [Inbox::new(); INGRESS_PORTS];
        self.kv_inbox = Inbox::new();
        self.read_release_inbox = Inbox::new();
        self.map_update_inbox = Inbox::new();
        self.gateway_reject_inbox = Inbox::new();
        self.leader_state_inbox = Inbox::new();
        self.group_durable = [false; MAX_TRACKED_RANGES];
        for h in &mut self.helps {
            h.in_use = false;
        }
        self.m_helps_started = 0;
        self.m_helps_resolved = 0;
        self.internal_job_out = -1;
        self.range_map = OrderedRangeMap::new(ROUTING_EPOCH_DEFAULT);
        self.range_map_param = [0; RANGE_MAP_PARAM_MAX * 2];
        self.range_map_param_len = 0;
        self.kv_outs = [-1; MAX_PARTITION_PORTS];
        self.proposal_outs = [-1; MAX_PARTITION_PORTS];
        self.partition_fanout = 0;
        self.m_cross_range_rejects = 0;
        self.m_unsupported = 0;
        self.m_cross_domain_rejects = 0;
        self.m_proposal_drops = 0;
        for p in &mut self.pending_lin {
            p.state = LIN_FREE;
        }
        self.fence_starved = false;
        self.fence_waiting = false;
        self.lin_rejects = 0;
        self.conn_outstanding = [0; FENCE_KEYS];
        self.conn_path = [0; FENCE_KEYS];
        self.held_count = [0; FENCE_KEYS];
        self.held = [HeldRequest::empty(); HOLD_SLOTS];
        self.hold_seq = 0;
        self.hold_overflows = 0;
        self.sweep_due_ms = u64::MAX;
        self.swept_ms = 0;
        self.m_routed = 0;
        self.m_range_writes = [0; MAX_TRACKED_RANGES];
        self.hot_key_hash = [[0; HOT_KEY_SLOTS]; MAX_TRACKED_RANGES];
        self.hot_key_count = [[0; HOT_KEY_SLOTS]; MAX_TRACKED_RANGES];
        self.m_rejects = 0;
        self.m_lin_reads = 0;
        self.worker_applied_index = [0; MAX_TRACKED_RANGES];
        self.worker_applied_term = [0; MAX_TRACKED_RANGES];
        self.m_fence_timeouts = 0;
        self.m_inflight_timeouts = 0;
        self.m_not_leader_rejects = 0;
        self.m_outcome_unknown = 0;
        self.m_quota_rejects = 0;
        self.op_seq = 0;
        self.m_stale_rejects = 0;
        self.m_map_update_drops = 0;
        self.counters_ms = 0;
        self.inflight.reset();
    }
}

// ── Ingress drain ──────────────────────────────────────────────────────

/// Write `frame` whole to `chan`: true when it was taken.
unsafe fn write_frame(sys: &SyscallTable, chan: i32, frame: &mut [u8]) -> bool {
    chan >= 0 && (sys.channel_write)(chan, frame.as_mut_ptr(), frame.len()) == frame.len() as i32
}

/// Where a command's payload is built in `scratch`: room in front of it
/// for the longest header any of its envelopes carries (a proposal's, with
/// a partition tag), so one build serves the worker and the log and no
/// byte of a body is copied twice.
const CMD_AT: usize = ENVELOPE_HDR + 2 + 2 + 1;

/// Put `head` and an envelope header of `msg_type` directly in front of the
/// command payload of `payload_len` bytes at `buf[CMD_AT..]`, with the
/// `partition_demux`'s `[partition:u16]` between them when `tag` names one
/// (the demux strips it and hands on the rest). Answers the finished frame.
fn frame_command<'a>(
    buf: &'a mut [u8],
    msg_type: u8,
    head: &[u8],
    payload_len: usize,
    tag: Option<u16>,
) -> Option<&'a mut [u8]> {
    let tag_len = if tag.is_some() { 2 } else { 0 };
    let start = CMD_AT.checked_sub(ENVELOPE_HDR + tag_len + head.len())?;
    let frame = buf.get_mut(start..CMD_AT + payload_len)?;
    let len = frame.len() - ENVELOPE_HDR;
    if !wire::write_envelope_hdr(frame, msg_type, len) {
        return None;
    }
    if let Some(partition) = tag {
        frame
            .get_mut(ENVELOPE_HDR..ENVELOPE_HDR + 2)?
            .copy_from_slice(&partition.to_le_bytes());
    }
    let at = ENVELOPE_HDR + tag_len;
    frame.get_mut(at..at + head.len())?.copy_from_slice(head);
    Some(frame)
}

/// Dense hosting: the worker (KV command) port and the partition tag for
/// `partition`. In fanout mode every partition rides the element-1
/// demux-feed port, tagged with its id; classic mode returns the
/// per-partition port with no tag.
fn worker_port_tag(router: &RouterState, partition: u16) -> (i32, Option<u16>) {
    if router.partition_fanout != 0 && partition != 0 {
        // Overflow partitions (>0) ride the element-1 demux feed, tagged;
        // partition 0 keeps its own direct port so the primary `kv_out`
        // is never left idle.
        (router.kv_outs[1], Some(partition))
    } else {
        (
            router.kv_outs[partition as usize % MAX_PARTITION_PORTS],
            None,
        )
    }
}

/// Dense hosting: the proposal port and partition tag for `partition`, mirroring
/// [`worker_port_tag`].
fn proposal_port_tag(router: &RouterState, partition: u16) -> (i32, Option<u16>) {
    if router.partition_fanout != 0 && partition != 0 {
        (router.proposal_outs[1], Some(partition))
    } else {
        (
            router.proposal_outs[partition as usize % MAX_PARTITION_PORTS],
            None,
        )
    }
}

/// Whether a channel holds anything to read: an idle port costs a poll, not
/// a cleared buffer.
unsafe fn readable(sys: &SyscallTable, chan: i32) -> bool {
    chan >= 0 && (sys.channel_poll)(chan, POLL_IN) > 0
}

/// `MSG_KV_REQUEST`'s fixed head:
/// `[corr:8][proto:1][tenant:4][conn:1][consistency:1][op:1][body_len:2]`.
const REQ_HEAD: usize = 18;
const REQ_TENANT: usize = 9;
const REQ_CONN: usize = 13;
const REQ_CONSISTENCY: usize = 14;
const REQ_OP: usize = 15;

/// Take one envelope from an ingress port and act on it. Returns true when
/// one was taken.
unsafe fn drain_ingress(
    router: &mut RouterState,
    ingress_chan: i32,
    inbox: usize,
    protocol: u8,
) -> bool {
    let sys_ptr = router.syscalls;
    if sys_ptr.is_null() {
        return false;
    }
    let sys = &*sys_ptr;
    if !readable(sys, ingress_chan) {
        return false;
    }
    let inbox = inbox % INGRESS_PORTS;
    let mut src = Chan {
        sys,
        handle: ingress_chan,
    };
    // A stack buffer, because `scratch` is where the command is built.
    let mut in_buf = [0u8; ENVELOPE_HDR + SCRATCH_BUF_SIZE];
    let Some((msg_type, payload_len)) = router.ingress_inboxes[inbox].peek(&mut src, &mut in_buf)
    else {
        return false;
    };
    let is_request = msg_type == MSG_KV_REQUEST && payload_len >= REQ_HEAD;
    let req = &in_buf[ENVELOPE_HDR..ENVELOPE_HDR + payload_len];
    // Once anything from this conn is held, everything later queues behind
    // it. The path-transition check is `dispatch_parsed`'s: it needs the
    // parsed op.
    let behind_held = is_request
        && fence_key(protocol, req[REQ_CONN]).is_some_and(|key| router.held_count[key] > 0);
    // A read that must be fenced waits on its channel for a fence slot: it
    // is never served without one, and the anchor sees the backpressure.
    if is_request && !behind_held && wants_fence(router, req) && free_fence_slot(router).is_none() {
        router.fence_waiting = true;
        return false;
    }
    if !router.ingress_inboxes[inbox].take(&mut src, payload_len, &mut in_buf) {
        return false;
    }
    if !is_request {
        return true;
    }
    let req = &in_buf[ENVELOPE_HDR..ENVELOPE_HDR + payload_len];
    // Counted once, as it is taken: a held one is not again as it is replayed.
    if is_tenants(protocol) && router.quota.rate != 0 {
        let word = |at: usize| req.get(at..).and_then(|b| b.first_chunk::<4>());
        let tenant = word(REQ_TENANT).map_or(0, |b| u32::from_le_bytes(*b));
        if !router.quota.admit(tenant, dev_millis(sys)) {
            router.m_quota_rejects = router.m_quota_rejects.wrapping_add(1);
            let corr = req.first_chunk::<8>().map_or(0, |b| u64::from_le_bytes(*b));
            emit_reject(
                router,
                protocol,
                corr,
                req[REQ_CONN],
                types::KV_RESULT_QUOTA,
            );
            return true;
        }
    }
    if behind_held || dispatch_parsed(router, protocol, req) == DISPATCH_BLOCKED {
        hold_request(router, protocol, req);
    }
    true
}

/// Whether a request on this ingress is a tenant's, and counts against its
/// rate: not the graph's own work, which a refusal would only put off.
const fn is_tenants(protocol: u8) -> bool {
    !matches!(
        protocol,
        PROTO_INTERNAL_WATCH | types::PROTO_INTERNAL_LIFECYCLE | types::PROTO_INTERNAL_JOB
    )
}

/// Whether a read with this consistency takes the ReadIndex fence. Where the
/// fence is not wired there is one voter, whose committed log is what its
/// worker applies, and no other node to have moved on without it.
fn read_is_fenced(router: &RouterState, consistency: u8) -> bool {
    (router.lin_reads != 0 || consistency == REQ_LINEARIZABLE)
        && router.lin_read_out >= 0
        && router.read_release_in >= 0
}

/// Whether a request will need a fence slot.
fn wants_fence(router: &RouterState, req: &[u8]) -> bool {
    let (Some(&consistency), Some(&op)) = (req.get(REQ_CONSISTENCY), req.get(REQ_OP)) else {
        return false;
    };
    read_is_fenced(router, consistency) && !op_writes(op, req.get(REQ_HEAD..).unwrap_or(&[]))
}

fn free_fence_slot(router: &RouterState) -> Option<usize> {
    router.pending_lin.iter().position(|p| p.state == LIN_FREE)
}

/// The sequence bits of a corr this router makes.
const OP_SEQ_MASK: u64 = (1 << 54) - 1;

/// The next corr sequence.
fn take_seq(router: &mut RouterState) -> u64 {
    router.op_seq = router.op_seq.wrapping_add(1) & OP_SEQ_MASK;
    router.op_seq
}

/// The corr an op travels under: `[band][seq:54][slot:8]`. Every replica
/// applies every committed command and answers its corr, so a corr another
/// node's router made names a slot here but not the op in it.
fn op_corr(seq: u64, id: u16) -> u64 {
    OP_CORR_BASE | (seq << 8) | u64::from(id & 0xFF)
}

/// The slot of the op travelling under `corr`, while it is in flight.
fn inflight_slot(router: &RouterState, corr: u64) -> Option<usize> {
    let slot = (corr & 0xFF) as usize;
    (router.inflight.get(slot)?.key == corr).then_some(slot)
}

/// Everything after envelope ingestion: parse the MSG_KV_REQUEST
/// payload, enforce the per-conn path-transition barrier, register the
/// inflight corr, and route to the consensus / fenced-read / snapshot
/// path. Callable both from a fresh envelope (`drain_ingress`) and from
/// held-request replay — MUST stay free of channel reads.
unsafe fn dispatch_parsed(router: &mut RouterState, protocol: u8, req: &[u8]) -> i32 {
    let sys_ptr = router.syscalls;
    if sys_ptr.is_null() {
        return DISPATCH_DROPPED;
    }
    let sys = &*sys_ptr;
    let payload_len = req.len();
    if payload_len < REQ_HEAD {
        return DISPATCH_DROPPED;
    }
    let corr_id = u64::from_le_bytes([
        req[0], req[1], req[2], req[3], req[4], req[5], req[6], req[7],
    ]);
    let _embedded_proto = req[8]; // already known from ingress port
                                  // Canonical identity. The tenant rides in the fixed head; the
                                  // database and keyspace ride in an OPTIONAL 8-byte tail after the
                                  // body, appended only by anchors that carry a native RequestContext
                                  // (`lattice_data_anchor`). A point-protocol envelope with no
                                  // tail is `(tenant, 0, 0)` — correct for a single flat keyspace.
    let id_tenant = u32::from_le_bytes([req[9], req[10], req[11], req[12]]);
    let conn_id = req[REQ_CONN];
    let consistency = req[REQ_CONSISTENCY];
    let op = req[REQ_OP];
    let body_len = u16::from_le_bytes([req[16], req[17]]) as usize;
    let body_off = REQ_HEAD;
    if body_off + body_len > payload_len {
        return DISPATCH_DROPPED;
    }
    let (id_database, id_keyspace) = if payload_len == body_off + body_len + 8 {
        let t = body_off + body_len;
        (
            u32::from_le_bytes([req[t], req[t + 1], req[t + 2], req[t + 3]]),
            u32::from_le_bytes([req[t + 4], req[t + 5], req[t + 6], req[t + 7]]),
        )
    } else {
        (0, 0)
    };

    // KV_OP_TARGETED unwrap (lifecycle bootstrap): the range
    // supervisor — and ONLY the range supervisor, on its own ingress —
    // may address a partition explicitly, because a split's child
    // bootstrap must write into the target while the map still names
    // the parent. From any other ingress, or outside ordered mode, the
    // wrapper refuses: a client that picks its partition can silently
    // split a keyspace in two.
    let mut op = op;
    let mut body_off = body_off;
    let mut body_len = body_len;
    let mut forced_partition: Option<u16> = None;
    if op == types::KV_OP_TARGETED {
        if router.routing_mode != ROUTING_MODE_ORDERED
            || protocol != types::PROTO_INTERNAL_LIFECYCLE
            || body_len < 3
        {
            router.m_cross_range_rejects = router.m_cross_range_rejects.wrapping_add(1);
            emit_reject(router, protocol, corr_id, conn_id, KV_RESULT_CROSS_RANGE);
            return DISPATCH_DROPPED;
        }
        let partition = u16::from_le_bytes([req[body_off], req[body_off + 1]]);
        if partition as usize >= MAX_PARTITION_PORTS {
            emit_reject(router, protocol, corr_id, conn_id, KV_RESULT_INTERNAL);
            return DISPATCH_DROPPED;
        }
        forced_partition = Some(partition);
        op = req[body_off + 2];
        body_off += 3;
        body_len -= 3;
    }

    // An op code this build does not define came from a newer peer:
    // classified here it would take a path by guesswork (an unknown write
    // routed as a read skips consensus). Answered typed, before any side
    // effect, so the skew reads as skew.
    if !types::kv_op_known(op) {
        router.m_unsupported = router.m_unsupported.wrapping_add(1);
        emit_reject(
            router,
            protocol,
            corr_id,
            conn_id,
            types::KV_RESULT_UNSUPPORTED,
        );
        return DISPATCH_DROPPED;
    }

    // A chunk sweep reclaims at the floor it names, which must be one
    // that committed: only the state worker proposes it. From a client
    // it would name any floor it liked. An origin entry is a store
    // provider's write, applied by its origin's record: from a client it
    // would speak for a replica it is not.
    if matches!(
        op,
        types::KV_OP_CHUNK_SWEEP
            | types::KV_OP_ORIGIN_REGISTER
            | types::KV_OP_ORIGIN_WRITE
            | types::KV_OP_ORIGIN_IMPORT
            | types::KV_OP_ORIGIN_CHUNK
    ) {
        emit_reject(
            router,
            protocol,
            corr_id,
            conn_id,
            types::KV_RESULT_RESERVED,
        );
        return DISPATCH_DROPPED;
    }

    // A moving span's gate, pages and the pieces of a large op are the
    // supervisor's, sent to the partition it names. The backup coordinator
    // sends pieces of a RESTORE as it sends a whole one: through the map.
    let restore_piece = op == types::KV_OP_PART
        && req.get(body_off + 18) == Some(&types::KV_OP_RESTORE)
        && body_len > 18;
    let reserved = match op {
        types::KV_OP_SPAN_GATE
        | types::KV_OP_SPAN_READ
        | types::KV_OP_SPAN_WRITE
        | types::KV_OP_PART => forced_partition.is_none() && !restore_piece,
        // It reads every tenant's.
        types::KV_OP_TXN_RECORDS => protocol != types::PROTO_INTERNAL_LIFECYCLE,
        _ => false,
    };
    if reserved {
        emit_reject(
            router,
            protocol,
            corr_id,
            conn_id,
            types::KV_RESULT_RESERVED,
        );
        return DISPATCH_DROPPED;
    }

    // Route classification up front — the ordering barrier needs the
    // prospective path BEFORE any side effects.
    // A write is ANY mutating op: one classified as a read would bypass
    // consensus and change only the local worker.
    let is_write = op_writes(op, &req[body_off..body_off + body_len]);
    // Hash of the op's key, for hot-KEY tracking. Ops with no
    // single key (scans, txns spanning many) contribute nothing rather
    // than contributing a wrong key — a txn attributed to one of its
    // keys would invent concentration that is not there.
    let dispatch_key_hash: HotKeys<'_> = if !is_write {
        HotKeys::None
    } else if op == types::KV_OP_TXN {
        HotKeys::Txn(&req[body_off..body_off + body_len])
    } else {
        match op_key_bytes(op, &req[body_off..body_off + body_len]) {
            Some(k) => HotKeys::Single(fnv1a64(k)),
            None => HotKeys::None,
        }
    };

    // Dependency key for the per-conn barrier.
    let (key_hash, wildcard) = op_key(op, &req[body_off..body_off + body_len]);

    // The routing fence (fail closed, no false absence): in fenced mode
    // every request resolves through the hash-slot map before ANY side
    // effect (no barrier interaction, no inflight slot, no channel
    // write). The slot is `key_hash % SLOT_COUNT` — identical to
    // `HashSlotMap::slot_for_key`, since `op_key` uses the same FNV-1a.
    // A generation/epoch mismatch is a stale route
    // (`RouteError::retry_class() == RetryClass::StaleRoute`): reject
    // through the existing synth path as KV_RESULT_DIRTY_EPOCH (redis
    // renders `MOVED routing epoch advanced`) so the client refreshes
    // and retries — stale metadata must never mutate current state.
    let mut kpg_id: u16 = KPG_ID_DEFAULT;
    if router.routing_mode == ROUTING_MODE_FENCED {
        let slot = if wildcard {
            WILDCARD_SLOT
        } else {
            (key_hash % partition_map::SLOT_COUNT as u64) as u16
        };
        match router.slot_map.lookup_slot_generation_checked(
            slot,
            router.keyspace_routing.map_generation,
            router.routing_epoch,
        ) {
            Ok(b) => kpg_id = b.partition_id,
            Err(_stale) => {
                router.m_stale_rejects = router.m_stale_rejects.wrapping_add(1);
                emit_reject(router, protocol, corr_id, conn_id, KV_RESULT_DIRTY_EPOCH);
                // The envelope is consumed and answered; held-replay
                // callers treat non-BLOCKED as completed.
                return DISPATCH_DROPPED;
            }
        }
    }

    // ORDERED routing: resolve the owning range by
    // KEY BYTES, pick the partition's port pair, and — for a
    // `RANGE_SCAN` — clamp the sub-span to the owning range and mint
    // the cross-range continuation. Fail-closed refusals (a stale
    // continuation, a cross-range key set with no coordinator) reject
    // here, before any side effect, like the fenced block above.
    let mut scan = false;
    let mut scan_range = 0u8;
    // The range the op's load counts against: the one range of a graph with
    // no ordered map, and none for a copy the supervisor addresses itself.
    let mut range = Some(0usize);
    let mut scan_next = 0u64;
    let mut scan_buf = [0u8; SCAN_REWRITE_BUF];
    let mut body_src_len = body_len;
    let mut body_in_scan_buf = false;
    if let Some(partition) = forced_partition {
        // Explicit addressing: no map lookup, no scan stitching (a
        // TARGETED RANGE_SCAN pages one partition with a raw provider
        // cursor — exactly what a bootstrap copy loop wants).
        kpg_id = partition;
        range = None;
    } else if router.routing_mode == ROUTING_MODE_ORDERED {
        // Boot-map quarantine: a graph whose live map belongs to a
        // supervisor refuses client traffic retryably until that map
        // arrives — the static param map may predate a published
        // lifecycle operation.
        if router.await_map != 0
            && router.map_published == 0
            && protocol != types::PROTO_INTERNAL_LIFECYCLE
        {
            emit_reject(router, protocol, corr_id, conn_id, types::KV_RESULT_QUOTA);
            return DISPATCH_DROPPED;
        }
        match route_ordered(
            router,
            op,
            &req[body_off..body_off + body_len],
            &mut scan_buf,
        ) {
            RouteOrdered::Single {
                partition,
                range: owner,
            } => {
                kpg_id = partition;
                range = Some(owner);
            }
            RouteOrdered::Scan {
                partition,
                range_idx,
                next,
                rewritten_len,
            } => {
                kpg_id = partition;
                scan = true;
                scan_range = range_idx;
                range = Some(range_idx as usize);
                scan_next = next;
                body_src_len = rewritten_len;
                body_in_scan_buf = true;
            }
            RouteOrdered::CrossDomain { domain } => {
                // The key's home partition is in another
                // Clustor cluster domain. Redirect the caller to it,
                // carrying the domain so the redirect is actionable.
                router.m_cross_domain_rejects = router.m_cross_domain_rejects.wrapping_add(1);
                emit_reject_with_body(
                    router,
                    protocol,
                    corr_id,
                    conn_id,
                    types::KV_RESULT_CROSS_DOMAIN,
                    &domain.to_le_bytes(),
                );
                return DISPATCH_DROPPED;
            }
            RouteOrdered::Reject { result, stale } => {
                if stale {
                    router.m_stale_rejects = router.m_stale_rejects.wrapping_add(1);
                } else {
                    router.m_cross_range_rejects = router.m_cross_range_rejects.wrapping_add(1);
                }
                emit_reject(router, protocol, corr_id, conn_id, result);
                return DISPATCH_DROPPED;
            }
        }
    }
    let body_len = body_src_len;

    // Port pair of the owning partition. Element 0 is the single
    // `kv_out`/`proposal_out` pair, so routing mode 0 and fenced mode
    // emit identical bytes. In fanout mode a partition above 0 rides the
    // element-1 demux feed, tagged with `kpg_id`.
    let (kv_port, kv_tag) = worker_port_tag(router, kpg_id);
    let (proposal_port, proposal_tag) = proposal_port_tag(router, kpg_id);
    if kv_port < 0 {
        // A validated map never binds an unwired partition; this is
        // structural corruption, answered rather than dropped.
        emit_reject(router, protocol, corr_id, conn_id, KV_RESULT_INTERNAL);
        return DISPATCH_DROPPED;
    }

    let use_consensus = is_write && proposal_port >= 0;
    let lin_read = !is_write && read_is_fenced(router, consistency);
    let fence_slot = free_fence_slot(router);
    if lin_read && fence_slot.is_none() {
        // Only a replayed request gets here: a fresh one waits on its
        // channel. It stays held until a slot frees.
        router.fence_starved = true;
        return DISPATCH_BLOCKED;
    }
    let path = if use_consensus {
        PATH_CONSENSUS
    } else if lin_read {
        PATH_FENCE
    } else {
        PATH_DIRECT
    };

    // Per-conn ordering barrier.
    //
    // Reordering protocols (redis): only serialize a genuine hazard — a
    // same-conn op on a DIFFERENT path that shares a key (or where either
    // side is a wildcard). Independent ops (different keys) pipeline
    // freely and the anchor's reorder buffer restores per-conn FIFO. This
    // preserves read-your-writes and no-reflecting-later-writes (same-key
    // cross-path ops still serialize) while recovering the throughput the
    // blanket barrier cost.
    //
    // Non-reordering protocols: keep the conservative barrier — any path
    // transition while ops are outstanding blocks, because their anchors
    // assume responses arrive already in issue order.
    let conn_key = fence_key(protocol, conn_id);
    if proto_reorders(protocol) {
        let conflict = conn_key.is_some_and(|key| router.conn_outstanding[key] > 0)
            && router.inflight.iter().any(|(_, e)| {
                e.conn == conn_id
                    && e.proto == protocol
                    && e.path != path
                    && (e.wildcard || wildcard || e.key_hash == key_hash)
            });
        if conflict {
            return DISPATCH_BLOCKED;
        }
    } else if let Some(key) = conn_key {
        if router.conn_outstanding[key] > 0 && router.conn_path[key] != path {
            return DISPATCH_BLOCKED;
        }
    }

    // A command the worker's frame, or one consensus entry (which carries
    // `[LATTICE_ENTRY_TAG][command]`), cannot hold never will fit, however
    // often it is sent.
    let cmd_payload_len = wire::KvCommandHead::LEN + body_len;
    let unproposable = use_consensus && 1 + cmd_payload_len > wire::CONSENSUS_PROPOSAL_BODY_MAX;
    if ENVELOPE_HDR + cmd_payload_len > SCRATCH_BUF_SIZE || unproposable {
        if use_consensus {
            router.m_proposal_drops = router.m_proposal_drops.wrapping_add(1);
        }
        emit_reject(
            router,
            protocol,
            corr_id,
            conn_id,
            types::KV_RESULT_TOO_LARGE,
        );
        return DISPATCH_DROPPED;
    }

    let seq = take_seq(router);
    let timeout = match path {
        PATH_CONSENSUS => CONSENSUS_TIMEOUT_MS,
        PATH_FENCE => FENCE_TIMEOUT_MS,
        _ => INFLIGHT_TIMEOUT_MS,
    };
    let deadline_ms = dev_millis(sys).wrapping_add(timeout);
    note_deadline(router, deadline_ms);
    let quorum_durable = group_is_durable(router, kpg_id);
    let scan_epoch = router.routing_epoch as u8;
    let inserted = router.inflight.insert_with(|id| InflightMeta {
        key: op_corr(seq, id),
        corr: corr_id,
        proto: protocol,
        conn: conn_id,
        path,
        key_hash,
        wildcard,
        scan,
        scan_range,
        scan_epoch,
        scan_next,
        id_tenant,
        id_database,
        id_keyspace,
        deadline_ms,
        kpg: kpg_id,
        ticket: id,
        write: is_write,
        at_worker: path == PATH_DIRECT,
        quorum_durable,
    });
    let Some((slot, meta)) = inserted.and_then(|i| Some((i, *router.inflight.get(i)?))) else {
        // Every slot holds an op in flight: refused retryably, never
        // dropped — a caller with no answer waits on nothing.
        emit_reject(router, protocol, corr_id, conn_id, types::KV_RESULT_QUOTA);
        return DISPATCH_DROPPED;
    };

    let body = if body_in_scan_buf {
        &scan_buf[..body_len]
    } else {
        &req[body_off..body_off + body_len]
    };
    build_command(
        router,
        // Not stamped by the router: per-write commit timestamps are
        // assigned by the worker from in-band replicated CDC leases, in
        // committed-log order. A non-zero `commit_ts` is a proposer-side
        // override the worker honours verbatim.
        wire::KvCommandHead {
            corr_id: meta.key,
            kpg_id,
            conn_id,
            consistency,
            op,
            tenant: id_tenant,
            database: id_database,
            keyspace: id_keyspace,
            commit_ts: 0,
            body_len: body_len as u16,
        },
        body,
    );

    let sent = if use_consensus {
        propose_command(
            router,
            proposal_port,
            cmd_payload_len,
            proposal_tag,
            meta.ticket,
        )
    } else if let (true, Some(i)) = (lin_read, fence_slot) {
        stash_fenced_read(router, i, &meta, cmd_payload_len, kv_tag)
    } else {
        send_command(router, kv_port, cmd_payload_len, kv_tag)
    };
    if !sent {
        // No room on the port: a retryable condition the caller can act
        // on, where silence is not.
        if use_consensus {
            router.m_proposal_drops = router.m_proposal_drops.wrapping_add(1);
        }
        let _ = router.inflight.remove(slot);
        emit_reject(router, protocol, corr_id, conn_id, types::KV_RESULT_QUOTA);
        return DISPATCH_DROPPED;
    }
    note_dispatched(router, conn_key, path, range, is_write, dispatch_key_hash);
    DISPATCH_OK
}

/// Build a command's payload at `scratch[CMD_AT..]`: every length is the
/// caller's to have checked.
fn build_command(router: &mut RouterState, head: wire::KvCommandHead, body: &[u8]) {
    let at = CMD_AT + wire::KvCommandHead::LEN;
    head.encode(&mut router.scratch[CMD_AT..at]);
    router.scratch[at..at + body.len()].copy_from_slice(body);
}

/// Propose the command built in `scratch`: clustor's
/// `MSG_CLIENT_PROPOSAL [conn_id:u16][LATTICE_ENTRY_TAG][command]`. The
/// gateway strips `conn_id` and echoes it in a reject, so it is the op's
/// ticket; the entry body that commits is the tag and the command. Without
/// the tag, a command whose first byte is clustor's `0xFF` is refused
/// (`wire::LATTICE_ENTRY_TAG`).
unsafe fn propose_command(
    router: &mut RouterState,
    port: i32,
    payload_len: usize,
    tag: Option<u16>,
    ticket: u16,
) -> bool {
    if router.syscalls.is_null() {
        return false;
    }
    let [t0, t1] = ticket.to_le_bytes();
    match frame_command(
        &mut router.scratch,
        MSG_CLIENT_PROPOSAL,
        &[t0, t1, LATTICE_ENTRY_TAG],
        payload_len,
        tag,
    ) {
        Some(frame) => write_frame(&*router.syscalls, port, frame),
        None => false,
    }
}

/// Keep the command built in `scratch` in fence slot `i` until consensus
/// grants the read and the worker has applied through the grant. The probe
/// goes out from `drain_read_release`.
fn stash_fenced_read(
    router: &mut RouterState,
    i: usize,
    meta: &InflightMeta,
    payload_len: usize,
    tag: Option<u16>,
) -> bool {
    router.hold_seq = router.hold_seq.wrapping_add(1).max(1);
    let seq = router.hold_seq;
    let RouterState {
        pending_lin,
        scratch,
        ..
    } = &mut *router;
    let Some(frame) = frame_command(scratch, MSG_KV_COMMAND, &[], payload_len, tag) else {
        return false;
    };
    let Some(p) = pending_lin.get_mut(i) else {
        return false;
    };
    let Some(buf) = p.buf.get_mut(..frame.len()) else {
        return false;
    };
    buf.copy_from_slice(frame);
    p.len = frame.len() as u16;
    p.key = meta.key;
    p.seq = seq;
    p.state = LIN_UNSENT;
    p.fence_partition = meta.kpg;
    p.fence_index = 0;
    router.m_lin_reads = router.m_lin_reads.wrapping_add(1);
    true
}

/// Send the command built in `scratch` to a worker: behind any already
/// waiting (order is kept), else straight to its channel; with no room it
/// waits its turn. `false` when every waiting slot is taken too.
unsafe fn send_command(
    router: &mut RouterState,
    port: i32,
    payload_len: usize,
    tag: Option<u16>,
) -> bool {
    if router.syscalls.is_null() || port < 0 {
        return false;
    }
    let sys = &*router.syscalls;
    let waiting = router.kv_stash_count;
    let at = (router.kv_stash_head + waiting) % KV_STASH_SLOTS;
    let RouterState {
        kv_stash, scratch, ..
    } = &mut *router;
    let Some(frame) = frame_command(scratch, MSG_KV_COMMAND, &[], payload_len, tag) else {
        return false;
    };
    if waiting == 0 && write_frame(sys, port, frame) {
        return true;
    }
    if waiting == KV_STASH_SLOTS {
        return false;
    }
    let len = frame.len();
    let Some(slot) = kv_stash.get_mut(at).and_then(|w| w.get_mut(..len)) else {
        return false;
    };
    slot.copy_from_slice(frame);
    router.kv_stash_len[at] = len;
    router.kv_stash_port[at] = port;
    router.kv_stash_count += 1;
    true
}

/// Write waiting commands, in order, while their ports take them.
unsafe fn flush_stash(router: &mut RouterState) {
    let sys = router.syscalls;
    if sys.is_null() {
        return;
    }
    while router.kv_stash_count > 0 {
        let i = router.kv_stash_head;
        let (port, len) = (router.kv_stash_port[i], router.kv_stash_len[i]);
        let n = ((*sys).channel_write)(port, router.kv_stash[i].as_mut_ptr(), len);
        if n != len as i32 {
            return;
        }
        router.kv_stash_head = (i + 1) % KV_STASH_SLOTS;
        router.kv_stash_count -= 1;
    }
}

/// One observation for a range's Space-Saving table (hot-key signal).
///
/// Space-Saving proper: a hit increments; a miss replaces the SMALLEST
/// slot and inherits its count. Inheriting is what bounds the error
/// and what makes every count an over-estimate — see `HOT_KEY_SLOTS`
/// for why that direction is the safe one.
fn note_hot_key(router: &mut RouterState, range_index: usize, hash: u64) {
    let hashes = &mut router.hot_key_hash[range_index];
    let counts = &mut router.hot_key_count[range_index];
    let mut min_at = 0usize;
    for i in 0..HOT_KEY_SLOTS {
        if hashes[i] == hash && counts[i] != 0 {
            counts[i] = counts[i].saturating_add(1);
            return;
        }
        if counts[i] < counts[min_at] {
            min_at = i;
        }
    }
    hashes[min_at] = hash;
    counts[min_at] = counts[min_at].saturating_add(1);
}

/// Busiest slot's share of a range's writes, as a percent. `0` means
/// "no evidence" — no writes seen — and the placement contract already
/// treats 0 as unmeasured rather than as proven-low concentration.
fn busiest_key_percent(router: &RouterState, range_index: usize) -> u64 {
    let total = router.m_range_writes[range_index];
    if total == 0 {
        return 0;
    }
    let mut max = 0u64;
    for i in 0..HOT_KEY_SLOTS {
        if router.hot_key_count[range_index][i] > max {
            max = router.hot_key_count[range_index][i];
        }
    }
    (max.saturating_mul(100) / total).min(100)
}

/// What a dispatched op offers the hot-key sampler.
enum HotKeys<'a> {
    /// A key-first op: exactly one key.
    Single(u64),
    /// A txn: its body, to be walked for every key it writes.
    Txn(&'a [u8]),
    /// Nothing samplable (a read, or a body that did not parse).
    None,
}

/// Sample EVERY key a txn's then-branch writes into the hot-key table.
///
/// Written as a deliberate twin of `route_txn_ordered`'s walk rather
/// than a shared helper: that function must REJECT a malformed body
/// (routing on a half-parsed txn would send bytes to the wrong range),
/// while this one must simply stop sampling. Merging them would give
/// one caller the other's failure mode. They share a body layout, not
/// a purpose, and the layout is the thing to keep in step.
///
/// Only the THEN branch is sampled. An else-branch op did not run, and
/// counting a write that never happened would invent load.
fn sample_txn_keys(router: &mut RouterState, range_index: usize, body: &[u8]) {
    let mut at = 0usize;
    let take_u16 = |b: &[u8], at: &mut usize| -> Option<u16> {
        let v = u16::from_le_bytes([*b.get(*at)?, *b.get(*at + 1)?]);
        *at += 2;
        Some(v)
    };
    let Some(cmp_count) = take_u16(body, &mut at) else {
        return;
    };
    for _ in 0..cmp_count {
        at += 1;
        let Some(klen) = take_u16(body, &mut at) else {
            return;
        };
        at += klen as usize + 8;
    }
    let Some(op_count) = take_u16(body, &mut at) else {
        return;
    };
    for _ in 0..op_count {
        let Some(&inner_op) = body.get(at) else {
            return;
        };
        at += 1;
        let Some(blen) = take_u16(body, &mut at) else {
            return;
        };
        let Some(inner_body) = body.get(at..at + blen as usize) else {
            return;
        };
        at += blen as usize;
        if types::kv_op_is_write(inner_op) {
            if let Some(key) = op_key_bytes(inner_op, inner_body) {
                let h = fnv1a64(key);
                note_hot_key(router, range_index, h);
            }
        }
    }
}

/// Ordering accounting for a successfully dispatched op.
fn note_dispatched(
    router: &mut RouterState,
    conn_key: Option<usize>,
    path: u8,
    range: Option<usize>,
    is_write: bool,
    key_hash: HotKeys<'_>,
) {
    // Single chokepoint for every successfully dispatched op (consensus /
    // fenced-read / direct paths all funnel through here).
    router.m_routed = router.m_routed.wrapping_add(1);
    // The load signal at its only honest source. The router is the
    // one place that sees every write AND the range it was routed to;
    // anything downstream has already lost the range, and anything
    // upstream has not yet chosen it. Counted here, a hot range is a
    // measurement rather than an inference from key growth — which is
    // all the placement advisor can manage on its own, and which
    // cannot see overwrites at all.
    if let Some(range_index) = range.filter(|&r| is_write && r < MAX_TRACKED_RANGES) {
        router.m_range_writes[range_index] = router.m_range_writes[range_index].wrapping_add(1);
        match key_hash {
            HotKeys::Single(h) => note_hot_key(router, range_index, h),
            // A txn's keys are all of them, not one of them: sampling
            // a single key would UNDER-report concentration, and
            // under-reporting is what lets a genuinely unsplittable
            // hot key be recommended for a split it cannot benefit
            // from — the precise mistake this sampling discipline
            // exists to avoid.
            HotKeys::Txn(body) => sample_txn_keys(router, range_index, body),
            HotKeys::None => {}
        }
    }
    if let Some(key) = conn_key {
        router.conn_outstanding[key] = router.conn_outstanding[key].saturating_add(1);
        router.conn_path[key] = path;
    }
}

/// The corrs of the router's own helps: the top bit set, the sequence
/// under it.
const HELP_CORR_BASE: u64 = 0x8000_0000_0000_0000;

#[derive(Clone, Copy)]
struct Help {
    in_use: bool,
    phase: u8,
    txn_id: u128,
    /// The home range id, echoed verbatim into the RESOLVE body. Not
    /// used for routing: the home PARTITION comes from routing the
    /// record key `[KS_TXN_RECORD][txn_id]` through the ordinary key
    /// map, which is also what pins the record's placement.
    home: [u8; 16],
    /// The blocking intent's epoch.
    epoch: u32,
    /// The transaction has had [`HELP_PATIENCE_MS`], or the time its home
    /// gave it: undecided still, its abort is asked for.
    waited: bool,
    /// Partition whose intent blocked the caller.
    stuck_partition: u16,
    key: [u8; HELP_KEY_MAX],
    key_len: u16,
    corr: u64,
    /// When the help gives up on an answer and frees its slot, or, parked,
    /// goes on.
    deadline_ms: u64,
    /// The identity the intent is stored under, and so its record: every
    /// command of the help carries it.
    id_tenant: u32,
    id_database: u32,
    id_keyspace: u32,
}

/// A TXN_PENDING reply came back: try to start a help.
///
/// The worker's read changes nothing — a read is not in the log, so a
/// replica that resolved an intent while serving one would hold a store its
/// peers do not. The router carries the decision instead: the reply names
/// the transaction, the home record says what was decided, and the resolve
/// is a command like any other write.
///
/// A transaction still undecided past its time has no coordinator left, and
/// its keys would stay locked: the help then proposes its abort to the
/// record's home. That is a request. The home grants it only if no decision
/// was logged before it and the committed clock says the time is up, so a
/// late `Committed` and the abort can never both stand
/// (`txn::admit_record`).
///
/// The caller is still answered TXN_PENDING: helps run beside the reply
/// path, not in it, so a full help table or a still-pending home costs
/// nobody anything. The caller's RETRY is what the help pays off.
///
/// The help runs under the identity the intent is stored with, which need not
/// be the caller's: an intent of any tenant holds back a store's change feed
/// and a move's fence. True if it is another's, and not the caller's to see.
unsafe fn maybe_start_help(
    router: &mut RouterState,
    pending_body: &[u8],
    stuck_partition: u16,
    meta: &InflightMeta,
) -> bool {
    const HEAD: usize = types::TXN_PENDING_HEAD;
    let Some(head) = pending_body.first_chunk::<HEAD>() else {
        return false;
    };
    let (mut id, mut home) = ([0u8; 16], [0u8; 16]);
    id.copy_from_slice(&head[..16]);
    home.copy_from_slice(&head[16..32]);
    let epoch = u32::from_le_bytes([head[32], head[33], head[34], head[35]]);
    let word = |at: usize| u32::from_le_bytes([head[at], head[at + 1], head[at + 2], head[at + 3]]);
    let (id_tenant, id_database, id_keyspace) = (word(36), word(40), word(44));
    let foreign = (id_tenant, id_database, id_keyspace)
        != (meta.id_tenant, meta.id_database, meta.id_keyspace);
    let key_len = u16::from_le_bytes([head[48], head[49]]);
    let Some(key) = pending_body
        .get(HEAD..HEAD + key_len as usize)
        .filter(|k| k.len() <= HELP_KEY_MAX)
    else {
        return foreign;
    };
    let txn_id = u128::from_le_bytes(id);

    // One help per transaction: many readers hit the same intent.
    if router.helps.iter().any(|h| h.in_use && h.txn_id == txn_id) {
        return foreign;
    }
    // A full table gives up the one parked longest from now: its next
    // reader starts it again.
    let free = router.helps.iter().position(|h| !h.in_use).or_else(|| {
        (0..HELP_SLOTS)
            .filter(|&i| router.helps[i].phase == HELP_PHASE_PARKED)
            .max_by_key(|&i| router.helps[i].deadline_ms)
    });
    let Some(slot) = free else {
        return foreign;
    };
    let h = &mut router.helps[slot];
    *h = Help {
        in_use: true,
        phase: HELP_PHASE_PARKED,
        txn_id,
        home,
        epoch,
        waited: false,
        stuck_partition,
        key: [0u8; HELP_KEY_MAX],
        key_len,
        corr: 0,
        deadline_ms: 0,
        id_tenant,
        id_database,
        id_keyspace,
    };
    h.key[..key.len()].copy_from_slice(key);
    router.m_helps_started = router.m_helps_started.wrapping_add(1);
    help_read_home(router, slot);
    foreign
}

/// The partition that holds `txn_id`'s record: its key routed like any
/// other. None for one in another cluster domain, whose own router helps.
fn help_home(router: &RouterState, h: &Help) -> Option<u16> {
    if router.routing_mode != ROUTING_MODE_ORDERED {
        return Some(h.stuck_partition);
    }
    router
        .range_map
        .lookup(&txn_record_key(h.txn_id))
        .filter(|d| d.binding.cluster_id == router.local_cluster_domain)
        .map(|d| d.binding.partition_id)
}

fn txn_record_key(txn_id: u128) -> [u8; 4 + 16] {
    let mut rk = [0u8; 4 + 16];
    rk[..4].copy_from_slice(&KS_TXN_RECORD.to_be_bytes());
    rk[4..].copy_from_slice(&txn_id.to_le_bytes());
    rk
}

/// Send the next command of help `slot`, and wait for its answer in
/// `phase`. With no room for it the help is parked, and starts over.
unsafe fn help_send(
    router: &mut RouterState,
    slot: usize,
    partition: Option<u16>,
    phase: u8,
    op: u8,
    body: &[u8],
) {
    let h = router.helps[slot];
    let Some(partition) = partition else {
        router.helps[slot].in_use = false;
        return;
    };
    let corr = HELP_CORR_BASE | take_seq(router);
    if !send_help_command(
        router,
        partition,
        corr,
        op,
        body,
        (h.id_tenant, h.id_database, h.id_keyspace),
    ) {
        help_park(router, slot, HELP_PATIENCE_MS);
        return;
    }
    let wait = if types::kv_op_is_write(op) {
        CONSENSUS_TIMEOUT_MS
    } else {
        INFLIGHT_TIMEOUT_MS
    };
    let now = dev_millis(&*router.syscalls);
    let h = &mut router.helps[slot];
    h.phase = phase;
    h.corr = corr;
    h.deadline_ms = now.wrapping_add(wait);
    note_deadline(router, now.wrapping_add(wait));
}

/// Leave help `slot`'s transaction alone for `ms`.
unsafe fn help_park(router: &mut RouterState, slot: usize, ms: u64) {
    let now = dev_millis(&*router.syscalls);
    let h = &mut router.helps[slot];
    h.phase = HELP_PHASE_PARKED;
    h.corr = 0;
    h.deadline_ms = now.wrapping_add(ms);
    note_deadline(router, now.wrapping_add(ms));
}

/// Read the record: a GET, `[key_len:u16][key]`, from this node's store
/// without a fence. The decision is written once, so a copy that has it is
/// right however old it is, and one that has not yet only puts the help off.
unsafe fn help_read_home(router: &mut RouterState, slot: usize) {
    let h = router.helps[slot];
    let mut body = [0u8; 2 + 4 + 16];
    body[..2].copy_from_slice(&(20u16).to_le_bytes());
    body[2..].copy_from_slice(&txn_record_key(h.txn_id));
    let home = help_home(router, &h);
    help_send(
        router,
        slot,
        home,
        HELP_PHASE_GET_HOME,
        types::KV_OP_GET,
        &body,
    );
}

/// A reply under a help's corr. One with no help in flight answers a help
/// that gave up, or another node's: there is nothing to do with it.
unsafe fn on_help_reply(router: &mut RouterState, corr: u64, result: u8, body: &[u8]) {
    let Some(slot) = router
        .helps
        .iter()
        .position(|h| h.in_use && h.phase != HELP_PHASE_PARKED && h.corr == corr)
    else {
        return;
    };
    let h = router.helps[slot];
    match h.phase {
        HELP_PHASE_GET_HOME => on_help_record(router, slot, result, body),
        HELP_PHASE_ABORTING => {
            // What the record is, granted or not (`types::KV_OP_TXN_RECORD`).
            let answered = matches!(result, types::KV_RESULT_OK | types::KV_RESULT_CAS_FAILED);
            let status = body.first().and_then(|b| txn::TxnStatus::from_u8(*b));
            let left = body
                .get(1..)
                .and_then(|b| b.first_chunk::<8>())
                .map(|b| u64::from_le_bytes(*b));
            match (status.filter(|_| answered), left) {
                // Aborted: there may be no record to read that in.
                (Some(txn::TxnStatus::Aborted), _) => help_resolve(router, slot, None),
                // The record says when.
                (Some(txn::TxnStatus::Committed), _) => {
                    router.helps[slot].waited = false;
                    help_read_home(router, slot);
                }
                (Some(_), Some(left)) => {
                    help_park(router, slot, left.min(txn::TXN_LIFETIME_MS));
                }
                _ => router.helps[slot].in_use = false,
            }
        }
        _ => {
            // RESOLVE answered. Whatever it said, this help is spent.
            router.helps[slot].in_use = false;
            if result == types::KV_RESULT_INTEGER {
                router.m_helps_resolved = router.m_helps_resolved.wrapping_add(1);
            }
        }
    }
}

/// The transaction record help `slot` asked for, or that there is none.
unsafe fn on_help_record(router: &mut RouterState, slot: usize, result: u8, body: &[u8]) {
    let h = router.helps[slot];
    let record = match result {
        types::KV_RESULT_NOT_FOUND => None,
        types::KV_RESULT_OK => match txn::TransactionRecord::decode(body) {
            Some(r) if r.transaction_id == h.txn_id && r.home_range_id == h.home => Some(r),
            _ => {
                router.helps[slot].in_use = false;
                return;
            }
        },
        _ => {
            router.helps[slot].in_use = false;
            return;
        }
    };
    // An intent newer than the record was staged under one this copy has
    // yet to see.
    let decided = record.filter(|r| r.status.is_terminal() && h.epoch <= r.epoch);
    let Some(record) = decided else {
        if !h.waited {
            router.helps[slot].waited = true;
            help_park(router, slot, HELP_PATIENCE_MS);
            return;
        }
        let ask = txn::TransactionRecord::expired_abort(h.txn_id, h.home, h.epoch);
        let mut buf = [0u8; txn::TXN_RECORD_MAX_WIRE_LEN];
        let Some(n) = ask.encode(&mut buf) else {
            return;
        };
        let home = help_home(router, &h);
        help_send(
            router,
            slot,
            home,
            HELP_PHASE_ABORTING,
            types::KV_OP_TXN_RECORD,
            &buf[..n],
        );
        return;
    };
    // An intent of an earlier epoch than the decided one was abandoned, and
    // is dropped whatever the decision.
    let committed = record.status == txn::TxnStatus::Committed && h.epoch == record.epoch;
    help_resolve(
        router,
        slot,
        committed.then_some(record.provisional_commit_timestamp),
    );
}

/// Resolve the intent help `slot` is for: committed at the timestamp given,
/// or aborted.
unsafe fn help_resolve(router: &mut RouterState, slot: usize, committed_at: Option<u64>) {
    let h = router.helps[slot];
    // RESOLVE body:
    // [txn:16][home:16][epoch:4][committed:1][commit_ts:8]
    // [count:u16][klen:u16][key] — the one key we know blocked a caller.
    // Other intents of the same transaction resolve through their own
    // readers or the coordinator; carrying one decision for one key is the
    // whole job here.
    let klen = (h.key_len as usize).min(HELP_KEY_MAX);
    let mut resolve = [0u8; 16 + 16 + 4 + 1 + 8 + 2 + 2 + HELP_KEY_MAX];
    resolve[0..16].copy_from_slice(&h.txn_id.to_le_bytes());
    resolve[16..32].copy_from_slice(&h.home);
    resolve[32..36].copy_from_slice(&h.epoch.to_le_bytes());
    resolve[36] = u8::from(committed_at.is_some());
    resolve[37..45].copy_from_slice(&committed_at.unwrap_or(0).to_le_bytes());
    resolve[45..47].copy_from_slice(&1u16.to_le_bytes());
    resolve[47..49].copy_from_slice(&(klen as u16).to_le_bytes());
    resolve[49..49 + klen].copy_from_slice(&h.key[..klen]);
    help_send(
        router,
        slot,
        Some(h.stuck_partition),
        HELP_PHASE_RESOLVING,
        types::KV_OP_TXN_RESOLVE,
        &resolve[..49 + klen],
    );
}

/// Send a help's command to `partition`: a write through its log where it
/// has one, like any other write, and a read to its worker. Conn 0 and
/// ticket 0 — a refusal has no one to answer, and the help's deadline frees
/// its slot.
unsafe fn send_help_command(
    router: &mut RouterState,
    partition: u16,
    corr: u64,
    op: u8,
    body: &[u8],
    (tenant, database, keyspace): (u32, u32, u32),
) -> bool {
    let payload_len = wire::KvCommandHead::LEN + body.len();
    if ENVELOPE_HDR + payload_len > SCRATCH_BUF_SIZE {
        return false;
    }
    build_command(
        router,
        wire::KvCommandHead {
            corr_id: corr,
            kpg_id: partition,
            conn_id: 0,
            consistency: 0,
            op,
            tenant,
            database,
            keyspace,
            commit_ts: 0,
            body_len: body.len() as u16,
        },
        body,
    );
    let (proposal_port, proposal_tag) = proposal_port_tag(router, partition);
    if types::kv_op_is_write(op) && proposal_port >= 0 {
        return propose_command(router, proposal_port, payload_len, proposal_tag, 0);
    }
    let (port, tag) = worker_port_tag(router, partition);
    send_command(router, port, payload_len, tag)
}

/// How long an op may sit in the inflight table, unrenewed, before it is
/// answered fail-closed. An order of magnitude above the slowest healthy op
/// (a quorum write plus fence is tens of ms), so this only ever fires
/// for a completion signal that is never coming. A direct op whose worker
/// is still working on it is renewed (`renew_working`): a store that takes
/// 20 s to decide a 1 MiB write under load answers it, it is not refused.
const INFLIGHT_TIMEOUT_MS: u64 = 5_000;

/// How long a replicated write may wait for the gateway's answer before
/// the router answers it [`types::KV_RESULT_OUTCOME_UNKNOWN`] itself. The
/// gateway answers every write — applied, or refused — and its slowest
/// refusal is a follower's no-leader hold (clustor `NO_LEADER_HOLD_MS`,
/// 8 s, or two election timeouts when longer: Lattice's 4 s election
/// gives the same 8 s); a forward's own deadline is 4 s. Past both, so
/// the caller hears clustor's answer — "not appended" when it is — and
/// this fires only for an answer that is never coming.
const CONSENSUS_TIMEOUT_MS: u64 = 12_000;

/// The band of the corrs ops travel under, apart from the anchors'
/// (protocol in the top byte, counting up from 1) and from the router's
/// helps ([`HELP_CORR_BASE`]).
const OP_CORR_BASE: u64 = 0x4000_0000_0000_0000;

/// A worker says the command at its channel head is still being worked on
/// (`MSG_KV_WORKING`). It takes its commands in channel order and answers
/// each one it takes, so every direct op routed to that partition — held
/// as a paused walk, at the head, behind it on the channel, or stashed
/// here for room on it — is being worked on: each is renewed for another
/// `INFLIGHT_TIMEOUT_MS`, and an in-graph caller
/// waiting on one is told (`MSG_KV_PENDING`), so its own wedge timer does
/// not answer it either. A fenced read is renewed once it is at its worker.
/// What an op waits on before that (a leader, a read index) is not the
/// worker, and its deadline is what answers a node that cannot serve it.
unsafe fn renew_working(router: &mut RouterState, kpg: u16) {
    if router.syscalls.is_null() {
        return;
    }
    let now = dev_millis(&*router.syscalls);
    let deadline = now.wrapping_add(INFLIGHT_TIMEOUT_MS);
    // In-graph callers told per notice: more than ever wait on one store
    // at once in any composition. Any past it are renewed all the same,
    // just not told this time.
    const TOLD_PER_NOTICE: usize = 32;
    let mut told: [(u64, u8); TOLD_PER_NOTICE] = [(0, 0); TOLD_PER_NOTICE];
    let mut n = 0usize;
    for slot in 0..MAX_INFLIGHT {
        let Some(meta) = router.inflight.get_mut(slot) else {
            continue;
        };
        if !meta.at_worker || meta.kpg != kpg {
            continue;
        }
        meta.deadline_ms = deadline;
        // The in-graph callers on `compute_out`: every reader of it ignores
        // a message type it does not take, so the notice is safe for all.
        if matches!(meta.proto, PROTO_INTERNAL_SQL | types::PROTO_INTERNAL_DATA) && n < told.len() {
            told[n] = (meta.corr, meta.conn);
            n += 1;
        }
    }
    if router.compute_out < 0 {
        return;
    }
    let sys = &*router.syscalls;
    for &(corr_id, conn) in &told[..n] {
        let mut env = [0u8; 3 + wire::KV_PENDING_LEN];
        env[0] = MSG_KV_PENDING;
        env[1] = wire::KV_PENDING_LEN as u8;
        env[3..11].copy_from_slice(&corr_id.to_le_bytes());
        env[11] = conn;
        // Best-effort: a notice the channel has no room for is the next
        // one's to give (one a second while the store works).
        let _ = (sys.channel_write)(router.compute_out, env.as_mut_ptr(), env.len());
    }
}

/// Answer every in-flight op whose deadline passed.
///
/// Every op dispatched is in the table, whatever its caller, so this is
/// where a lost completion is made good: the caller hears, and its conn's
/// ordering slot is settled with it, which is what lets a later op on
/// another path go. A late reply finds no op and is dropped.
///
/// ## Measured
///
/// With this sweep, a write sent to a FOLLOWER is refused at ~5.0s with
/// `-CLUSTERDOWN`. Without it, the connection is CLOSED at ~8.6s with
/// no reply at all — the caller gets a hangup. Network loss must
/// never be reduced to a FIFO hangup, because a hangup is not an
/// outcome.
///
/// Two measurement traps hide the difference: a probe whose own read
/// timeout is 5s sees the 5.0s refusal land just past its deadline, so
/// the working path looks silent; and a control that counts the 8.6s
/// EOF as "an answer" (`read()` returning zero bytes is a close, not a
/// reply) makes disabling the sweep look like a no-op.
/// `tests/cluster.rs::a_follower_answers_a_write_it_cannot_commit`
/// rejects EOF explicitly and fails when this sweep is disabled.
unsafe fn sweep_inflight_deadlines(router: &mut RouterState) {
    if router.syscalls.is_null() {
        return;
    }
    let now = dev_millis(&*router.syscalls);
    router.swept_ms = now;
    // What stays owed notes itself again below, as does any deadline set on
    // the way.
    router.sweep_due_ms = u64::MAX;
    for slot in 0..HELP_SLOTS {
        let h = &mut router.helps[slot];
        if !h.in_use {
            continue;
        }
        if now < h.deadline_ms {
            let at = h.deadline_ms;
            note_deadline(router, at);
            continue;
        }
        if h.phase == HELP_PHASE_PARKED {
            help_read_home(router, slot);
        } else {
            h.in_use = false;
        }
    }
    // Bounded: each answer may replay what its conn holds.
    const MAX_PER_SWEEP: usize = 32;
    let mut answered = 0;
    for slot in 0..MAX_INFLIGHT {
        // An answer still waiting for its port leaves no room for another.
        if answered == MAX_PER_SWEEP || router.resp_stash_len != 0 {
            // The rest go with the next sweep.
            note_deadline(router, now);
            break;
        }
        let Some(&meta) = router.inflight.get(slot) else {
            continue;
        };
        if now < meta.deadline_ms {
            note_deadline(router, meta.deadline_ms);
            continue;
        }
        if meta.path == PATH_FENCE {
            for p in &mut router.pending_lin {
                if p.state != LIN_FREE && p.key == meta.key {
                    // Granted by consensus, but apply never reached the
                    // fence index: counted apart, because a lost grant is a
                    // consensus problem and this is apply lag.
                    if p.state == LIN_FENCED {
                        router.m_fence_timeouts = router.m_fence_timeouts.wrapping_add(1);
                    }
                    p.state = LIN_FREE;
                }
            }
        }
        // A write with no answer was sent and may yet apply: its outcome is
        // unknown, and said so. A read changed nothing.
        let result = if meta.write {
            router.m_outcome_unknown = router.m_outcome_unknown.wrapping_add(1);
            types::KV_RESULT_OUTCOME_UNKNOWN
        } else {
            KV_RESULT_LIN_BOUND
        };
        router.m_inflight_timeouts = router.m_inflight_timeouts.wrapping_add(1);
        answer_op(router, slot, result);
        answered += 1;
    }
}

/// A deadline the next sweep must not pass.
fn note_deadline(router: &mut RouterState, at_ms: u64) {
    if at_ms < router.sweep_due_ms {
        router.sweep_due_ms = at_ms;
    }
}

/// When the next sweep is due, if any deadline is owed.
fn sweep_at_ms(router: &RouterState) -> Option<u64> {
    (router.sweep_due_ms != u64::MAX).then(|| {
        router
            .sweep_due_ms
            .max(router.swept_ms.saturating_add(SWEEP_SPACING_MS))
    })
}

/// Drain the gateway's reject feedback and answer the ops it refused.
///
/// A reject names only the conn id its proposal carried — never a
/// corr_id — so every replicated write goes with a conn id of its own,
/// its TICKET (`InflightMeta::ticket`), unique among the writes in
/// flight: a reject answers exactly the op it refuses, whatever else is
/// in flight on the same client connection. (Correlating by client conn
/// instead was exact only while a refusal meant "this node does not
/// lead": with writes forwarded from a follower, one write is refused
/// while the next commits, and a superseded position is refused at apply
/// time, long after later writes were sent.)
///
/// Statuses (clustor gateway, `wire::CLIENT_REJECT_*`) and what the
/// caller hears:
/// - NOT_LEADER, FALLBACK — not appended anywhere: no leader past the
///   hold, the asked node no longer led the term, the position applied
///   another term's entry, or strict fallback. `KV_RESULT_NO_LEADER`;
///   safe to retry as it is.
/// - THROTTLED, NO_SPACE — not appended (leader backpressure, or no room
///   on its log's disk): `KV_RESULT_QUOTA`.
/// - TOO_LARGE — not appended, never can be: `KV_RESULT_TOO_LARGE`.
/// - STALE_EPOCH — not appended: `KV_RESULT_DIRTY_EPOCH` (re-resolve).
/// - OUTCOME_UNKNOWN — the forward reached a leader that may have
///   appended it before failing: `KV_RESULT_OUTCOME_UNKNOWN`. Read back
///   before retrying a write that is not idempotent.
/// - anything else — not appended as far as this build can tell:
///   `KV_RESULT_QUOTA`, retryable.
///
/// Without this the rejection is dropped and the caller waits out the
/// consensus deadline. tests/cluster.rs pins the difference.
unsafe fn drain_gateway_rejects(router: &mut RouterState) -> bool {
    if router.gateway_reject_in < 0 || router.syscalls.is_null() {
        return false;
    }
    let sys = &*router.syscalls;
    let mut progressed = false;
    // Bounded: a burst of rejects (a pipelined client on a follower)
    // must not starve the ingress drains this shares a step with.
    for _ in 0..16 {
        if router.resp_stash_len != 0 || !readable(sys, router.gateway_reject_in) {
            break;
        }
        // `gateway/surface.rs::send_response` framing: one envelope per
        // response, `[msg_type:u8][len:u16 LE]`, around the conn-tagged
        // wire frame
        //   [conn_id:u16 LE][msg_type:u8][len:u16 LE][payload…]
        // The buffer holds the gateway's largest response frame whole.
        let mut body = [0u8; GATEWAY_RESPONSE_FRAME];
        let Some((_, take)) = read_envelope(
            &mut router.gateway_reject_inbox,
            sys,
            router.gateway_reject_in,
            &mut body,
        ) else {
            break;
        };
        progressed = true;
        if take < 5 {
            continue;
        }
        let ticket = u16::from_le_bytes([body[0], body[1]]);
        let msg_type = body[2];
        let plen = (u16::from_le_bytes([body[3], body[4]]) as usize).min(take - 5);
        // This port also carries the gateway's other client responses
        // (applied answers, admin, read grants for graphs that route them
        // here). Only rejects are ours to act on; the rest is drained so
        // the ring never fills — a full ring would make the gateway drop
        // the NEXT reject, and this port exists so rejects are not dropped.
        if msg_type != MSG_CLIENT_REJECT || plen < 2 || ticket == 0 {
            continue;
        }
        let status = body[5];
        // body[6] is the believed leader id when status is NOT_LEADER.
        // Not surfaced downstream: MSG_KV_RESPONSE has no field that
        // could carry it honestly, and with writes forwarded from a
        // follower no caller needs to re-dial for one.
        //
        // None: the op was answered already (its deadline passed, or a
        // late duplicate).
        let Some(slot) = router.inflight.find(ticket).filter(|&i| {
            router
                .inflight
                .get(i)
                .is_some_and(|m| m.path == PATH_CONSENSUS)
        }) else {
            continue;
        };
        let result = match status {
            CLIENT_REJECT_NOT_LEADER | wire::CLIENT_REJECT_FALLBACK => {
                router.m_not_leader_rejects = router.m_not_leader_rejects.wrapping_add(1);
                types::KV_RESULT_NO_LEADER
            }
            wire::CLIENT_REJECT_OUTCOME_UNKNOWN => {
                router.m_outcome_unknown = router.m_outcome_unknown.wrapping_add(1);
                types::KV_RESULT_OUTCOME_UNKNOWN
            }
            wire::CLIENT_REJECT_TOO_LARGE => types::KV_RESULT_TOO_LARGE,
            wire::CLIENT_REJECT_STALE_EPOCH => KV_RESULT_DIRTY_EPOCH,
            wire::CLIENT_REJECT_THROTTLED | wire::CLIENT_REJECT_NO_SPACE => types::KV_RESULT_QUOTA,
            _ => types::KV_RESULT_QUOTA,
        };
        answer_op(router, slot, result);
    }
    progressed
}

/// Replay a conn's held requests in arrival order, until one blocks again
/// (the next settle resumes it) or none is left. Bounded: at most
/// `HOLD_SLOTS` dispatches.
unsafe fn replay_held(router: &mut RouterState, proto: u8, conn: u8) {
    let Some(key) = fence_key(proto, conn) else {
        return;
    };
    if router.held_count[key] == 0 {
        return;
    }
    loop {
        let mut best: Option<usize> = None;
        let mut best_seq = u32::MAX;
        for (i, h) in router.held.iter().enumerate() {
            if h.seq != 0 && h.proto == proto && h.conn == conn && h.seq < best_seq {
                best_seq = h.seq;
                best = Some(i);
            }
        }
        let Some(i) = best else { return };
        let len = router.held[i].len as usize;
        let mut req = [0u8; HOLD_BUF];
        req[..len].copy_from_slice(&router.held[i].buf[..len]);
        if dispatch_parsed(router, proto, &req[..len]) == DISPATCH_BLOCKED {
            return;
        }
        router.held[i].seq = 0;
        router.held_count[key] = router.held_count[key].saturating_sub(1);
    }
}

// ── Linearizable-read fence releases + session-order replay ──────────

/// Park a request whose conn has a fence in flight. On pool overflow
/// the request is answered with a fail-closed KV_RESULT_LIN_BOUND
/// error — bounded state may cost availability, never ordering.
unsafe fn hold_request(router: &mut RouterState, protocol: u8, req: &[u8]) {
    let conn = req[REQ_CONN];
    if req.len() > HOLD_BUF {
        // Oversize op during a barrier window: fail closed rather than
        // reorder (see HOLD_BUF).
        router.hold_overflows = router.hold_overflows.saturating_add(1);
        let corr = u64::from_le_bytes([
            req[0], req[1], req[2], req[3], req[4], req[5], req[6], req[7],
        ]);
        emit_lin_bound_error(router, protocol, corr, conn);
        return;
    }
    for h in router.held.iter_mut() {
        if h.seq == 0 {
            router.hold_seq = router.hold_seq.wrapping_add(1).max(1);
            h.seq = router.hold_seq;
            h.len = req.len() as u16;
            h.proto = protocol;
            h.conn = conn;
            h.buf[..req.len()].copy_from_slice(req);
            if let Some(key) = fence_key(protocol, conn) {
                router.held_count[key] = router.held_count[key].saturating_add(1);
            }
            return;
        }
    }
    router.hold_overflows = router.hold_overflows.saturating_add(1);
    let corr = u64::from_le_bytes([
        req[0], req[1], req[2], req[3], req[4], req[5], req[6], req[7],
    ]);
    emit_lin_bound_error(router, protocol, corr, conn);
}

/// Answer a request the hold pool had no room for: the anchor maps
/// KV_RESULT_LIN_BOUND to its protocol's unavailability error (redis:
/// CLUSTERDOWN).
unsafe fn emit_lin_bound_error(router: &mut RouterState, protocol: u8, corr_id: u64, conn_id: u8) {
    router.lin_rejects = router.lin_rejects.saturating_add(1);
    emit_reject(router, protocol, corr_id, conn_id, KV_RESULT_LIN_BOUND);
}

/// Answer the op in `slot` with `result` and let its conn go on.
unsafe fn answer_op(router: &mut RouterState, slot: usize, result: u8) {
    if let Some(meta) = router.inflight.remove(slot) {
        emit_reject(router, meta.proto, meta.corr, meta.conn, result);
        op_settled(router, meta.proto, meta.conn);
    }
}

/// Answer a request with `result` and no body, under its caller's corr.
unsafe fn emit_reject(
    router: &mut RouterState,
    protocol: u8,
    corr_id: u64,
    conn_id: u8,
    result: u8,
) {
    emit_reject_with_body(router, protocol, corr_id, conn_id, result, &[]);
}

/// The output port a protocol's replies leave on, or -1.
fn reply_port(router: &RouterState, protocol: u8) -> i32 {
    match protocol {
        PROTO_ETCD => router.etcd_out,
        PROTO_REDIS => router.redis_out,
        PROTO_MEMCACHED => router.memcached_out,
        PROTO_MEMCACHED_UDP => router.memcached_udp_out,
        PROTO_INTERNAL_WATCH => router.internal_watch_out,
        PROTO_INTERNAL_SQL | types::PROTO_INTERNAL_DATA => router.compute_out,
        types::PROTO_INTERNAL_LIFECYCLE => router.internal_lifecycle_out,
        types::PROTO_INTERNAL_JOB => router.internal_job_out,
        _ => -1,
    }
}

/// Longest body a router-originated refusal carries: the cross-domain
/// redirect's `[cluster_domain_id:u32]`. Every other refusal is empty.
const REJECT_BODY_MAX: usize = 4;

/// The refusal path, with an optional typed body — a redirect payload
/// like `KV_RESULT_CROSS_DOMAIN`'s target domain.
unsafe fn emit_reject_with_body(
    router: &mut RouterState,
    protocol: u8,
    corr_id: u64,
    conn_id: u8,
    result: u8,
    body: &[u8],
) {
    let dest = reply_port(router, protocol);
    if router.syscalls.is_null() || dest < 0 || body.len() > REJECT_BODY_MAX {
        return;
    }
    let sys = &*router.syscalls;
    const RESP_HEAD: usize = wire::KvResponseHead::LEN;
    // The fence tail is part of the envelope, so a rejection carries it
    // too. Uniform shape is the point: a consumer that had to work out
    // whether the tail is there before reading it would need a rule for
    // deciding, and the only rule available — payload length — is the
    // same thing it would be trying to check. The body (if any) sits
    // between the head and the tail, exactly where a full response's
    // body does.
    let resp_len = RESP_HEAD + body.len() + wire::FenceTail::LEN;
    let mut env = [0u8; 3 + RESP_HEAD + REJECT_BODY_MAX + wire::KV_RESPONSE_FENCE_TAIL_LEN];
    env[0] = MSG_KV_RESPONSE;
    env[1] = resp_len as u8;
    env[2] = (resp_len >> 8) as u8;
    // revision 0; body_len is the redirect payload length (if any).
    wire::KvResponseHead {
        corr_id,
        conn_id,
        result,
        revision: 0,
        body_len: body.len() as u16,
    }
    .encode(&mut env[3..]);
    if !body.is_empty() {
        env[3 + RESP_HEAD..3 + RESP_HEAD + body.len()].copy_from_slice(body);
    }
    // The rejected request never reached a range, so there is no group
    // that answered and no durability achieved: source_id and the
    // durability byte stay at their zero/weakest values. The applied
    // position IS reported — it is a property of this router's worker,
    // not of the request that was turned away, and a caller refreshing
    // its view after a rejection is exactly who needs it. A turned-away
    // request never resolved a partition, so partition 0's position (the
    // single-partition value) is the honest representative here.
    wire::FenceTail {
        applied_index: router.worker_applied_index[0],
        applied_term: router.worker_applied_term[0],
        source_id: 0,
        durability: 0x01, // Durability::Volatile
        catalog_generation: 0,
        commit_frontier: 0,
    }
    .encode(&mut env[3 + RESP_HEAD + body.len()..]);
    router.m_rejects = router.m_rejects.wrapping_add(1);
    let env = &mut env[..3 + resp_len];
    // A reply waiting for this port goes first.
    let waiting = router.resp_stash_len != 0;
    if !(waiting && router.resp_stash_dest == dest) && write_frame(sys, dest, env) {
        return;
    }
    // No room: it waits as a worker's reply would, or is lost if one does.
    if waiting {
        router.m_resp_drops = router.m_resp_drops.wrapping_add(1);
    } else {
        stash_reply(router, dest, env);
    }
}

/// An outstanding op for `(proto, conn)` finished (response forwarded, or
/// an error emitted): settle the ordering accounting and replay what it
/// held back.
///
/// Where the anchor reorders, only conflicting ops are ever held, so a
/// settle may have cleared the conflict at the head of the conn's queue
/// though independent ops are still in flight. Elsewhere nothing can go
/// until the conn has none outstanding.
unsafe fn op_settled(router: &mut RouterState, proto: u8, conn: u8) {
    let Some(key) = fence_key(proto, conn) else {
        return;
    };
    router.conn_outstanding[key] = router.conn_outstanding[key].saturating_sub(1);
    if proto_reorders(proto) || router.conn_outstanding[key] == 0 {
        replay_held(router, proto, conn);
    }
}

/// Submit a fenced read's ReadIndex probe. In fanout mode it rides a
/// `partition_demux` to the owning partition's consensus instance, so it
/// carries the partition tag the demux strips; the grant needs no tag — it
/// echoes the corr.
unsafe fn send_probe(router: &RouterState, p: &PendingLinRead) -> bool {
    let mut probe = [0u8; ENVELOPE_HDR + 10];
    let mut len = ENVELOPE_HDR;
    if router.partition_fanout != 0 {
        probe[len..len + 2].copy_from_slice(&p.fence_partition.to_le_bytes());
        len += 2;
    }
    probe[len..len + 8].copy_from_slice(&p.key.to_le_bytes());
    len += 8;
    wire::write_envelope_hdr(&mut probe, MSG_CLIENT_READ_REQUEST, len - ENVELOPE_HDR)
        && write_frame(&*router.syscalls, router.lin_read_out, &mut probe[..len])
}

/// The oldest fence slot `ready` accepts.
fn oldest_fence(
    router: &RouterState,
    ready: impl Fn(&RouterState, &PendingLinRead) -> bool,
) -> Option<usize> {
    let mut best: Option<(u32, usize)> = None;
    for (i, p) in router.pending_lin.iter().enumerate() {
        if p.state != LIN_FREE && ready(router, p) && best.is_none_or(|(seq, _)| p.seq < seq) {
            best = Some((p.seq, i));
        }
    }
    best.map(|(_, i)| i)
}

/// Send the fences not sent yet, drain `read_release` (consensus.applied),
/// and complete the reads whose fence settled. The stream interleaves read
/// releases, LIN-BOUND rejects, and per-entry write acks (ignored — lattice
/// write responses ride the worker path).
unsafe fn drain_read_release(router: &mut RouterState) {
    let sys_ptr = router.syscalls;
    if sys_ptr.is_null() || router.read_release_in < 0 {
        return;
    }
    let sys = &*sys_ptr;
    while let Some(i) = oldest_fence(router, |_, p| p.state == LIN_UNSENT) {
        if !send_probe(router, &router.pending_lin[i]) {
            break;
        }
        router.pending_lin[i].state = LIN_AWAITING;
    }
    for _ in 0..8 {
        if !readable(sys, router.read_release_in) {
            break;
        }
        let mut body = [0u8; ENVELOPE_HDR + READ_RELEASE_PAYLOAD_MAX];
        let Some((msg_type, take)) = read_envelope(
            &mut router.read_release_inbox,
            sys,
            router.read_release_in,
            &mut body,
        ) else {
            break;
        };
        match msg_type {
            MSG_CLIENT_READ_RESPONSE | MSG_CLIENT_REJECT_INTERNAL if take >= 8 => {
                let corr = u64::from_le_bytes([
                    body[0], body[1], body[2], body[3], body[4], body[5], body[6], body[7],
                ]);
                // A grant carries `[corr_id:u64][fence_index:u64]`.
                // Consensus applied through `fence_index`; this worker
                // may not have. Move to LIN_FENCED and let the applied
                // -index check below decide when the read may be served.
                let explicit_index = if take >= 16 {
                    Some(u64::from_le_bytes([
                        body[8], body[9], body[10], body[11], body[12], body[13], body[14],
                        body[15],
                    ]))
                } else {
                    None
                };
                // A grant without an index cannot be fenced against
                // anything explicit. Rather than silently degrade to the
                // old release-on-grant behaviour — the false-absence bug
                // this closes — demand the worker be caught up to
                // everything it has told us about FOR THIS READ'S
                // PARTITION. `Copy` snapshot so the fence read below does
                // not alias the `pending_lin` mutable borrow.
                let applied = router.worker_applied_index;
                for p in router.pending_lin.iter_mut() {
                    if p.state == LIN_AWAITING && p.key == corr {
                        if msg_type == MSG_CLIENT_READ_RESPONSE {
                            p.state = LIN_FENCED;
                            p.fence_index = explicit_index.unwrap_or_else(|| {
                                applied[p.fence_partition as usize % MAX_TRACKED_RANGES]
                            });
                        } else {
                            p.state = LIN_REJECTED;
                        }
                        break;
                    }
                }
            }
            _ => {} // write acks / unknown — consume and ignore
        }
    }

    // Complete settled slots, oldest first. A granted read goes only once
    // its partition's worker has applied through the fence index; one with
    // no room to go to waits for the next step, and younger ones with it.
    while let Some(i) = oldest_fence(router, |router, p| match p.state {
        LIN_REJECTED => true,
        LIN_FENCED => {
            router.worker_applied_index[p.fence_partition as usize % MAX_TRACKED_RANGES]
                >= p.fence_index
        }
        _ => false,
    }) {
        let (port, _) = worker_port_tag(router, router.pending_lin[i].fence_partition);
        let p = &mut router.pending_lin[i];
        let key = p.key;
        if p.state == LIN_FENCED {
            // Still outstanding on the fence path until the worker answers:
            // ops held behind it must not overtake it.
            if !write_frame(sys, port, &mut p.buf[..p.len as usize]) {
                return;
            }
            p.state = LIN_FREE;
            let deadline = dev_millis(sys).wrapping_add(INFLIGHT_TIMEOUT_MS);
            if let Some(meta) =
                inflight_slot(router, key).and_then(|slot| router.inflight.get_mut(slot))
            {
                meta.at_worker = true;
                meta.deadline_ms = deadline;
            }
            note_deadline(router, deadline);
        } else {
            // Fail closed: the client hears the read could not be made
            // linearizable, never a possibly-stale answer.
            if router.resp_stash_len != 0 {
                return;
            }
            p.state = LIN_FREE;
            router.lin_rejects = router.lin_rejects.saturating_add(1);
            if let Some(slot) = inflight_slot(router, key) {
                answer_op(router, slot, KV_RESULT_LIN_BOUND);
            }
        }
    }

    if router.fence_starved && free_fence_slot(router).is_some() {
        router.fence_starved = false;
        for i in 0..HOLD_SLOTS {
            let (seq, proto, conn) = {
                let h = &router.held[i];
                (h.seq, h.proto, h.conn)
            };
            if seq != 0 {
                replay_held(router, proto, conn);
            }
        }
    }
}

/// Whether `partition`'s group commits on entries a quorum has fsynced.
fn group_is_durable(router: &RouterState, partition: u16) -> bool {
    router
        .group_durable
        .get(partition as usize)
        .copied()
        .unwrap_or(false)
}

/// Read what consensus states about its groups: here, whether each commits
/// on fsynced entries. A message type this build does not know is skipped.
unsafe fn drain_leader_state(router: &mut RouterState) {
    if router.syscalls.is_null() {
        return;
    }
    let sys = &*router.syscalls;
    for _ in 0..8 {
        if !readable(sys, router.leader_state_in) {
            return;
        }
        let mut body = [0u8; ENVELOPE_HDR + clustor_wire::MEMBERSHIP_STATE_LEN];
        let Some((msg_type, len)) = read_envelope(
            &mut router.leader_state_inbox,
            sys,
            router.leader_state_in,
            &mut body,
        ) else {
            return;
        };
        if msg_type != clustor_wire::MSG_MEMBERSHIP_STATE {
            continue;
        }
        let Some(m) = clustor_wire::decode_membership_state(&body[..len]) else {
            continue;
        };
        if let Some(durable) = router.group_durable.get_mut(m.partition_id as usize) {
            *durable = m.durability_mode != clustor_types::DUR_RELAXED;
        }
    }
}

// ── Partition-map update drain ────────────────────────────────────────

/// Drain the `map_update` input: bounded MAP_UPDATE_V1 slot-binding
/// batches (see `partition_map.rs`). An applied batch rebinds its slots
/// atomically and advances the router's expected map generation to the
/// batch max (monotonic) — slots the batch left behind then fence as
/// stale routes until covered. ANY invalid frame (wrong envelope type,
/// unknown version, malformed/oversize body) is dropped whole, counted
/// (`map_update_drops`), and logged once — fail closed, never partially
/// applied.
unsafe fn drain_map_update(router: &mut RouterState) {
    let sys_ptr = router.syscalls;
    if sys_ptr.is_null() || router.map_update_in < 0 {
        return;
    }
    let sys = &*sys_ptr;
    for _ in 0..4 {
        if !readable(sys, router.map_update_in) {
            return;
        }
        let mut buf = [0u8; ENVELOPE_HDR + MAP_UPDATE_DRAIN_BUF];
        let oversize_before = router.map_update_inbox.oversize;
        let read = read_envelope(
            &mut router.map_update_inbox,
            sys,
            router.map_update_in,
            &mut buf,
        );
        // An envelope too long for `buf` is discarded whole by the inbox;
        // it is a dropped frame like any other invalid one.
        let oversize = router
            .map_update_inbox
            .oversize
            .wrapping_sub(oversize_before);
        if oversize > 0 {
            note_map_update_drops(router, sys, oversize as u64);
        }
        let Some((msg_type, plen)) = read else {
            return;
        };
        // Wrong envelope type, a frame kind that doesn't match the
        // declared routing mode, or an invalid frame all land here.
        // The frame KIND is the envelope type byte, never sniffed from
        // the payload (the declared-not-inferred rule).
        let applied = if msg_type == MSG_MAP_UPDATE && router.routing_mode == ROUTING_MODE_FENCED {
            router.slot_map.apply_update(&buf[..plen])
        } else if msg_type == MSG_RANGE_MAP_UPDATE && router.routing_mode == ROUTING_MODE_ORDERED {
            match router.range_map.apply_full_update(&buf[..plen]) {
                Some(max_generation) => {
                    // A replaced map retires every outstanding scan
                    // continuation: bump the routing epoch, so resumes
                    // minted under the old map fence as stale routes
                    // instead of resuming into renumbered ranges. The
                    // map's own epoch moves with the router's — the
                    // two are one fence.
                    router.routing_epoch = router.routing_epoch.wrapping_add(1);
                    router.range_map.routing_epoch = router.routing_epoch;
                    // Ranges bound to unreachable partitions fail
                    // closed per-op (INTERNAL reject) and loudly here.
                    if !ordered_partitions_reachable(router) {
                        let msg = b"[router] range_map binds an unwired partition";
                        dev_log(sys, 3, msg.as_ptr(), msg.len());
                    }
                    router.map_published = 1;
                    Some(max_generation)
                }
                None => None,
            }
        } else {
            None
        };
        match applied {
            Some(max_generation) => {
                if max_generation > router.keyspace_routing.map_generation {
                    router.keyspace_routing.map_generation = max_generation;
                }
            }
            None => note_map_update_drops(router, sys, 1),
        }
    }
}

/// Count `n` dropped `map_update` frames; the first drop is logged.
unsafe fn note_map_update_drops(router: &mut RouterState, sys: &SyscallTable, n: u64) {
    router.m_map_update_drops = router.m_map_update_drops.wrapping_add(n);
    if router.logged_map_update_drop == 0 {
        router.logged_map_update_drop = 1;
        let msg = b"[router] map_update frame dropped (bad version/frame)";
        dev_log(sys, 3, msg.as_ptr(), msg.len());
    }
}

// ── Reply drain (worker → anchor) ─────────────────────────────────────

/// Take one envelope from the workers and act on it. Returns true when one
/// was taken, whatever it was: on a follower most are answers to commands
/// other nodes proposed, and each must not cost a step.
unsafe fn drain_kv_in(router: &mut RouterState) -> bool {
    let sys_ptr = router.syscalls;
    if sys_ptr.is_null() {
        return false;
    }
    let sys = &*sys_ptr;
    if !readable(sys, router.kv_in) {
        return false;
    }
    let mut in_buf = [0u8; ENVELOPE_HDR + REPLY_BUF_SIZE];
    let Some((msg_type, len)) = read_envelope(&mut router.kv_inbox, sys, router.kv_in, &mut in_buf)
    else {
        return false;
    };
    match msg_type {
        MSG_KV_APPLIED => on_applied(router, &mut in_buf[..len]),
        MSG_APP_APPLIED_POS => note_applied_position(router, &in_buf[..len]),
        // `[kpg_id:u16][corr_id:u64]`: that partition's worker is still
        // working through its commands.
        MSG_KV_WORKING if len == wire::KV_WORKING_LEN => {
            renew_working(router, u16::from_le_bytes([in_buf[0], in_buf[1]]));
        }
        _ => {}
    }
    true
}

/// The worker's applied position: `[partition_id:u16][term:u64]
/// [index:u64]`. This is the applied-index half of the linearizable-read
/// fence — see `LIN_FENCED`.
fn note_applied_position(router: &mut RouterState, pos: &[u8]) {
    if pos.len() != 18 {
        return;
    }
    let partition = u16::from_le_bytes([pos[0], pos[1]]) as usize % MAX_TRACKED_RANGES;
    let term = u64::from_le_bytes([
        pos[2], pos[3], pos[4], pos[5], pos[6], pos[7], pos[8], pos[9],
    ]);
    let index = u64::from_le_bytes([
        pos[10], pos[11], pos[12], pos[13], pos[14], pos[15], pos[16], pos[17],
    ]);
    // Monotonic PER PARTITION: a report that went backwards (a
    // restored snapshot republishing an older position) must never
    // retire a fence it does not actually satisfy.
    if index > router.worker_applied_index[partition] {
        router.worker_applied_index[partition] = index;
        // The term moves with the index and only with it. Taking a
        // newer term while rejecting its index would pair a fresh
        // epoch with a stale position, which is exactly the
        // misattributed fence the design forbids.
        router.worker_applied_term[partition] = term;
    }
}

/// Answer the op a worker's `MSG_KV_APPLIED` is for, under its caller's
/// corr.
unsafe fn on_applied(router: &mut RouterState, app: &mut [u8]) {
    let Some(ah) = wire::KvAppliedHead::decode(app) else {
        return;
    };
    let kpg_id = ah.kpg_id;
    let body_off = wire::KvAppliedHead::LEN;
    let mut body_len = ah.body_len as usize;
    let Some(body) = app.get(body_off..body_off + body_len) else {
        return;
    };
    // The worker appends `[catalog_generation:u64 LE]` after the body
    // (see kv_state_worker). Absent on a reply from a worker that does
    // not send one; zero then, and a zero generation is one no cache
    // will ever match, so a compute-side cache degrades to always
    // revalidating rather than to trusting something unverified.
    let catalog_generation = app
        .get(body_off + body_len..)
        .and_then(|b| b.first_chunk::<8>())
        .map_or(0, |g| u64::from_le_bytes(*g));

    if ah.corr_id & HELP_CORR_BASE != 0 {
        on_help_reply(router, ah.corr_id, ah.result, body);
        return;
    }

    // Most answers on a follower are to commands other nodes proposed; a
    // late one's op was answered at its deadline.
    let Some(slot) = inflight_slot(router, ah.corr_id) else {
        return;
    };
    let Some(meta) = router.inflight.remove(slot) else {
        return;
    };
    if ah.result == types::KV_RESULT_TXN_PENDING && maybe_start_help(router, body, kpg_id, &meta) {
        body_len = 0;
    }
    let mut result = ah.result;

    // Ordered-mode scan stitching, response half: the worker's cursor
    // is provider-local to ITS sub-span; re-tag it into the
    // cross-range continuation. A non-zero provider cursor stays in
    // this range (tag it with the range index and the epoch stamp the
    // scan was routed under); zero means the sub-span is exhausted, so
    // substitute the pre-computed next-range continuation — 0 exactly
    // when this range was the last covering one, which is the wire's
    // own "scan complete".
    if meta.scan && result == KV_RESULT_RANGE && body_len >= 10 {
        let provider_cursor = app
            .get(body_off..)
            .and_then(|b| b.first_chunk::<8>())
            .map_or(0, |c| u64::from_le_bytes(*c));
        let stitched = if provider_cursor == 0 {
            Some(meta.scan_next)
        } else {
            partition_map::tag_scan_cursor(
                meta.scan_range as usize,
                meta.scan_epoch,
                provider_cursor,
            )
        };
        match stitched {
            Some(c) => app[body_off..body_off + 8].copy_from_slice(&c.to_le_bytes()),
            // A provider cursor beyond 48 bits cannot be tagged;
            // forwarding it raw would resume in the wrong range.
            // Structural, and practically unreachable (both providers'
            // cursors are tiny) — answer INTERNAL rather than wrong.
            None => {
                result = KV_RESULT_INTERNAL;
                body_len = 0;
            }
        }
    }

    // MSG_KV_RESPONSE — head and fence tail owned by
    // wire::KvResponseHead / wire::FenceTail. An answer too long for the
    // reply buffer would never fit: said so, rather than left unsaid.
    let frame_len = |body_len: usize| {
        ENVELOPE_HDR + wire::KvResponseHead::LEN + body_len + wire::FenceTail::LEN
    };
    if frame_len(body_len) > REPLY_BUF_SIZE {
        result = KV_RESULT_INTERNAL;
        body_len = 0;
    }
    let total = frame_len(body_len);
    let partition = kpg_id as usize % MAX_TRACKED_RANGES;
    let tail = wire::FenceTail {
        // The identity is the group that actually answered — taken from
        // this reply, not from what the caller asked for — and the applied
        // position is that same partition's, so a separated compute reading
        // its own write fences against the partition that served it.
        applied_index: router.worker_applied_index[partition],
        applied_term: router.worker_applied_term[partition],
        source_id: kpg_id as u32,
        durability: durability_for_path(
            meta.path,
            meta.quorum_durable && group_is_durable(router, kpg_id),
        ),
        catalog_generation,
        commit_frontier: ah.commit_frontier,
    };
    let dest = reply_port(router, meta.proto);
    if !router.syscalls.is_null() && dest >= 0 {
        let sys = &*router.syscalls;
        let RouterState {
            scratch,
            resp_stash,
            resp_stash_len,
            resp_stash_dest,
            resp_stash_ms,
            ..
        } = &mut *router;
        let out = &mut scratch[..total];
        wire::write_envelope_hdr(out, MSG_KV_RESPONSE, total - ENVELOPE_HDR);
        let body_at = ENVELOPE_HDR + wire::KvResponseHead::LEN;
        wire::KvResponseHead {
            corr_id: meta.corr,
            conn_id: ah.conn_id,
            result,
            revision: ah.revision,
            body_len: body_len as u16,
        }
        .encode(&mut out[ENVELOPE_HDR..]);
        out[body_at..body_at + body_len].copy_from_slice(&app[body_off..body_off + body_len]);
        tail.encode(&mut out[body_at + body_len..]);
        if !write_frame(sys, dest, out) {
            // Nothing waits already: `module_step` reads no reply while one
            // does.
            resp_stash[..total].copy_from_slice(out);
            *resp_stash_len = total;
            *resp_stash_dest = dest;
            *resp_stash_ms = dev_millis(sys);
        }
    }
    op_settled(router, meta.proto, meta.conn);
}

/// Keep `frame` until `dest` has room. The caller has checked none waits.
unsafe fn stash_reply(router: &mut RouterState, dest: i32, frame: &[u8]) {
    let Some(d) = router.resp_stash.get_mut(..frame.len()) else {
        return;
    };
    d.copy_from_slice(frame);
    router.resp_stash_len = frame.len();
    router.resp_stash_dest = dest;
    router.resp_stash_ms = dev_millis(&*router.syscalls);
}

/// Write a waiting reply: whether none waits now. One whose consumer has
/// stayed stuck past `RESP_STASH_WAIT_MS` is dropped.
unsafe fn flush_reply(router: &mut RouterState) -> bool {
    let len = router.resp_stash_len;
    if len == 0 {
        return true;
    }
    let sys = router.syscalls;
    if sys.is_null() {
        return false;
    }
    let dest = router.resp_stash_dest;
    if ((*sys).channel_write)(dest, router.resp_stash.as_mut_ptr(), len) == len as i32 {
        router.resp_stash_len = 0;
        return true;
    }
    if dev_millis(&*sys).wrapping_sub(router.resp_stash_ms) > RESP_STASH_WAIT_MS {
        router.resp_stash_len = 0;
        router.m_resp_drops = router.m_resp_drops.wrapping_add(1);
        return true;
    }
    false
}

// ── Module ABI ────────────────────────────────────────────────────────

fluxor_rt::module_facts! { state: RouterState }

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
    if state_size < core::mem::size_of::<RouterState>() {
        return -1;
    }
    let sys_ptr = syscalls.cast::<SyscallTable>();
    let router = unsafe { &mut *state.cast::<RouterState>() };
    router.init(sys_ptr);
    unsafe {
        let mut seed = [0u8; 8];
        router.op_seq = if dev_csprng_fill(&*sys_ptr, seed.as_mut_ptr(), seed.len()) < 0 {
            dev_micros(&*sys_ptr)
        } else {
            u64::from_le_bytes(seed)
        };
    }
    if !params.is_null() && params_len >= 4 {
        unsafe { parse_tlv(router, params, params_len) };
    }

    // The kernel's `in_chan`/`out_chan` are port 0 of each direction
    // (etcd_in / kv_out). Discover the rest by index.
    router.etcd_in = in_chan;
    router.kv_out = out_chan;

    unsafe {
        let sys = &*sys_ptr;
        // inputs:  etcd_in[0], redis_in[1], memcached_in[2],
        //          memcached_udp_in[3], route_plan[4], leader_state[5],
        //          kv_in[7]
        router.redis_in = dev_channel_port(sys, 0, 1);
        router.memcached_in = dev_channel_port(sys, 0, 2);
        router.memcached_udp_in = dev_channel_port(sys, 0, 3);
        router.route_plan_in = dev_channel_port(sys, 0, 4);
        router.leader_state_in = dev_channel_port(sys, 0, 5);
        router.kv_in = dev_channel_port(sys, 0, 7);

        // outputs: kv_out[0], etcd_out[3],
        //          redis_out[4], memcached_out[5],
        //          memcached_udp_out[6], metrics[7]
        router.etcd_out = dev_channel_port(sys, 1, 3);
        router.redis_out = dev_channel_port(sys, 1, 4);
        router.memcached_out = dev_channel_port(sys, 1, 5);
        router.memcached_udp_out = dev_channel_port(sys, 1, 6);
        router.proposal_out = dev_channel_port(sys, 1, 8);
        router.lin_read_out = dev_channel_port(sys, 1, 9);
        router.read_release_in = dev_channel_port(sys, 0, 8);
        // map_update is input index 9 (declared after read_release in
        // the manifest). Unwired (-1) = the static default map stands.
        router.map_update_in = dev_channel_port(sys, 0, 9);
        router.internal_watch_in = dev_channel_port(sys, 0, 10);
        router.internal_sql_in = dev_channel_port(sys, 0, 11);
        router.internal_lifecycle_in = dev_channel_port(sys, 0, 12);
        router.internal_job_in = dev_channel_port(sys, 0, 13);
        router.internal_data_in = dev_channel_port(sys, 0, 14);
        router.gateway_reject_in = dev_channel_port(sys, 0, 15);
        router.internal_watch_out = dev_channel_port(sys, 1, 10);
        router.compute_out = dev_channel_port(sys, 1, 11);
        // Ordered-mode partition port pairs. Element 0 aliases the
        // classic single-partition ports; 1..4 are the additional
        // statically provisioned partitions (manifest indices 12..17).
        router.kv_outs[0] = router.kv_out;
        router.kv_outs[1] = dev_channel_port(sys, 1, 12);
        router.proposal_outs[0] = router.proposal_out;
        router.proposal_outs[1] = dev_channel_port(sys, 1, 13);
        router.internal_lifecycle_out = dev_channel_port(sys, 1, 14);
        router.internal_job_out = dev_channel_port(sys, 1, 15);
    }

    // Ordered mode boots from its static map or not at all: a missing,
    // oversized, or invalid `range_map` param — or a map that binds a
    // partition with no wired port pair — refuses construction. A graph
    // whose router cannot reach every declared range must fail here,
    // not NoRoute at first use.
    if router.routing_mode == ROUTING_MODE_ORDERED {
        let hex_len = router.range_map_param_len;
        if hex_len == 0 || hex_len == u16::MAX || hex_len % 2 != 0 {
            return -1;
        }
        let hex_len = hex_len as usize;
        let mut frame = [0u8; RANGE_MAP_PARAM_MAX];
        let byte_len = hex_len / 2;
        let hex = &router.range_map_param[..byte_len * 2];
        for (byte, pair) in frame[..byte_len].iter_mut().zip(hex.chunks_exact(2)) {
            let (Some(hi), Some(lo)) = (hex_nibble(pair[0]), hex_nibble(pair[1])) else {
                return -1;
            };
            *byte = (hi << 4) | lo;
        }
        let Some(max_generation) = router.range_map.apply_full_update(&frame[..byte_len]) else {
            return -1;
        };
        if !ordered_partitions_reachable(router) {
            return -1;
        }
        router.keyspace_routing = KeyspaceRouting {
            keyspace_id: 0,
            routing_kind: RoutingKind::OrderedRange,
            map_generation: max_generation,
        };
    }

    // Fail closed on a declared-but-unwired replication path. Returning
    // non-zero here aborts module construction, so the graph does not
    // start at all — far better than serving unreplicated writes that
    // look successful. See the `replicated` param for why this cannot be
    // expressed as a manifest `required` port.
    if router.replicated != 0 && router.proposal_out < 0 {
        return -1;
    }
    // Same shape for the linearizable-read fence: asking for lin reads
    // without the fence wiring would silently downgrade every read to an
    // unfenced local snapshot.
    if router.lin_reads != 0 && (router.lin_read_out < 0 || router.read_release_in < 0) {
        return -1;
    }
    // The fence has two halves, and both must be partition-aware before
    // lin reads may span local partitions. The applied-index half is:
    // every worker stamps its `partition_id` into `MSG_APP_APPLIED_POS`,
    // `worker_applied_index` is an array, and a `LIN_FENCED` read waits
    // on its own partition's slot (`fence_partition`). The ReadIndex-
    // GRANT half is partition-aware only in FANOUT mode, where the probe
    // carries a partition tag and a `partition_demux` routes it to the
    // owning partition's `consensus.read` (grants fan back in and match
    // by corr id). With direct multi-partition ports the probe still
    // reaches a single consensus instance — a partition-1 read would
    // fence against partition-0's grant index (meaningless across
    // independent index spaces) — so that combination stays refused.
    if router.lin_read_out >= 0 && router.kv_outs[1] >= 0 && router.partition_fanout == 0 {
        return -1;
    }
    // One graph, one compute placement.
    //
    // `internal_sql_in` is compute placed IN this graph; `internal_data_in`
    // is the same compute placed remotely and reaching us through the
    // data anchor. Both reply on `compute_out`, because the
    // router's outputs sit at fluxor's 16-port cap and there is no
    // seventeenth to give the second one.
    //
    // Sharing is only sound while the port has one owner. Wired
    // together, MSG_KV_RESPONSE carries no protocol byte, so both
    // consumers would receive every reply and each would have to guess
    // which were its own from corr_id alone — two modules answering the
    // same client, or neither. Refuse the combination rather than serve
    // a reply path that is only sometimes addressed.
    //
    // This costs the placement comparison nothing: it compares a
    // combined placement against a separated one by running each and
    // comparing histories,
    // which is two graphs either way.
    if router.internal_sql_in >= 0 && router.internal_data_in >= 0 {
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
    let router = unsafe { &mut *state.cast::<RouterState>() };

    // Drain ingress + kv_in in a bounded per-tick loop. The previous
    // 1-per-port-per-tick contract capped end-to-end throughput at
    // `tick_hz` (~1000 op/s at tick_us=1000), regardless of how many
    // clients were active. Each `drain_*` function returns whether it
    // consumed an envelope; we keep iterating round-robin across all
    // ports until every channel is empty or we hit the budget. The
    // budget bounds wall time per tick (router is dispatch-only so
    // each iteration is cheap — well under a tick at 32×4 envelopes).
    const PER_TICK_ROUTER_BUDGET: u32 = 64;
    let mut budget = PER_TICK_ROUTER_BUDGET;
    while budget > 0 {
        let progressed = unsafe {
            // Waiting commands first; while any still wait, no new
            // request is taken (the anchors see the backpressure).
            flush_stash(router);
            // Nor while an answer waits for its port: a refusal would
            // have nowhere to wait.
            if !flush_reply(router) {
                break;
            }
            if router.kv_stash_count > 0 {
                let k = drain_gateway_rejects(router);
                let e = router.resp_stash_len == 0 && drain_kv_in(router);
                if !(k || e) {
                    break;
                }
                budget -= 1;
                continue;
            }
            router.fence_waiting = false;
            let a = drain_ingress(router, router.etcd_in, INGRESS_ETCD, PROTO_ETCD);
            let b = drain_ingress(router, router.redis_in, INGRESS_REDIS, PROTO_REDIS);
            let c = drain_ingress(
                router,
                router.memcached_in,
                INGRESS_MEMCACHED,
                PROTO_MEMCACHED,
            );
            let d = drain_ingress(
                router,
                router.memcached_udp_in,
                INGRESS_MEMCACHED_UDP,
                PROTO_MEMCACHED_UDP,
            );
            let f = drain_ingress(
                router,
                router.internal_watch_in,
                INGRESS_INTERNAL_WATCH,
                PROTO_INTERNAL_WATCH,
            );
            let g = drain_ingress(
                router,
                router.internal_sql_in,
                INGRESS_INTERNAL_SQL,
                PROTO_INTERNAL_SQL,
            );
            let h = drain_ingress(
                router,
                router.internal_lifecycle_in,
                INGRESS_INTERNAL_LIFECYCLE,
                types::PROTO_INTERNAL_LIFECYCLE,
            );
            let i = drain_ingress(
                router,
                router.internal_job_in,
                INGRESS_INTERNAL_JOB,
                types::PROTO_INTERNAL_JOB,
            );
            let j = drain_ingress(
                router,
                router.internal_data_in,
                INGRESS_INTERNAL_DATA,
                types::PROTO_INTERNAL_DATA,
            );
            let k = drain_gateway_rejects(router);
            let e = router.resp_stash_len == 0 && drain_kv_in(router);
            a || b || c || d || e || f || g || h || i || j || k
        };
        if !progressed {
            break;
        }
        budget -= 1;
    }

    // Fence releases run every step (bounded, hot path). The deadline sweep
    // runs once a deadline is owed, at least `SWEEP_SPACING_MS` apart since
    // deadlines are seconds long.
    if router.syscalls.is_null() {
        return StepReturn::Continue;
    }
    // SAFETY: syscalls non-null.
    let now = unsafe { dev_millis(&*router.syscalls) };
    unsafe {
        drain_map_update(router);
        drain_leader_state(router);
        drain_read_release(router);
        if sweep_at_ms(router).is_some_and(|at| now >= at) {
            sweep_inflight_deadlines(router);
        }
        if telemetry::counters_due(&*router.syscalls, now, &mut router.counters_ms) {
            telemetry::emit_counters(
                &*router.syscalls,
                &[
                    router.m_routed,
                    router.m_rejects,
                    router.m_lin_reads,
                    // Load signal: writes attributed to range 0
                    // and range 1. Monotonic; a consumer differences
                    // them for a rate.
                    router.m_range_writes[0],
                    router.m_range_writes[1],
                    // id 5: range 0's busiest-key share, percent.
                    busiest_key_percent(router, 0),
                    router.m_stale_rejects,
                    // Gauge-shaped but monotonic (generation never
                    // decreases), so the counter emit contract holds.
                    u64::from(router.keyspace_routing.map_generation),
                    router.m_map_update_drops,
                    router.m_cross_range_rejects,
                    // id 11: linearizable reads failed closed because
                    // apply never reached the fence index in time.
                    router.m_fence_timeouts,
                    router.m_inflight_timeouts,
                    router.m_not_leader_rejects,
                    router.m_helps_started,
                    router.m_helps_resolved,
                    router.m_resp_drops,
                    // Ops this build does not define (skew).
                    router.m_unsupported,
                    // Replicated writes whose outcome is not known.
                    router.m_outcome_unknown,
                    router.m_quota_rejects,
                ],
            );
        }
        arm_wake(router, &*router.syscalls, now, budget == 0);
    }
    StepReturn::Continue
}

/// Arm the next step. Another pass when the drain stopped at its budget, a
/// bounded drain left an envelope, or a fence slot is free for a read that
/// waits for one; else the next deadline owed. Requests, answers and
/// grants wake the router as they arrive; a command or answer waiting for
/// its port goes when that port drains.
///
/// # Safety
/// `sys` is the router's syscall table.
unsafe fn arm_wake(router: &RouterState, sys: &SyscallTable, now: u64, budget_spent: bool) {
    let mut w = Wake::new(now);
    w.again_if(budget_spent);
    let stashed = router.kv_stash_count > 0 || router.resp_stash_len != 0;
    w.again_if(
        !stashed
            && (router.fence_waiting || (router.fence_starved && router.read_release_in >= 0))
            && free_fence_slot(router).is_some(),
    );
    w.again_if(
        readable(sys, router.map_update_in)
            || readable(sys, router.leader_state_in)
            || readable(sys, router.read_release_in),
    );
    if router.resp_stash_len != 0 {
        w.after(router.resp_stash_ms, RESP_STASH_WAIT_MS + 1);
    }
    if let Some(at) = sweep_at_ms(router) {
        // A sweep cannot answer while an answer waits for its port: one
        // already past waits for that drain.
        if router.resp_stash_len != 0 {
            w.ahead(at);
        } else {
            w.at(at);
        }
    }
    if let Some(at) = telemetry::counters_next_ms(sys, router.counters_ms) {
        w.at(at);
    }
    w.arm(sys);
}

/// The least time between two deadline sweeps.
const SWEEP_SPACING_MS: u64 = 64;
