//! kv_state_worker — the deterministic KV state machine host (memory
//! or ordered-disk state-store provider).
//!
//! Thin wrapper around `modules/common/kv_store.rs`: this mod.rs
//! owns only the channel-I/O surface (drain MSG_KV_COMMAND, dispatch
//! to the single semantic engine `kv_store::apply_mat`, emit
//! MSG_KV_APPLIED). All real KV logic (storage layout, revisions, CAS
//! witnesses, op apply functions) lives in `kv_store.rs` so it
//! compiles into both this no_std PIC module and the host-side
//! integration tests at `tests/integration_kv.rs` /
//! `tests/integration_kv_disk.rs`.
//!
//! ## State-store provider selection
//!
//! The `state_store` param selects the physical materialization
//! provider at graph construction — never a different engine:
//!
//! - `0` (memory, default): the bounded in-memory `KvStore` table; no
//!   FS use at all.
//! - `1` (disk): the ordered disk provider (`kv_store::disk_store`)
//!   over the Fluxor FS contract (`modules/common/fs_run_storage.rs`).
//!   The module recovers the on-disk materialization before serving
//!   (answer::RETRY-patient while the FS provider initialises, quarantined —
//!   never serving — on a hard storage fault), applies committed
//!   mutations through the provider's batch contract, and drives
//!   flush/compaction at step boundaries.
//!
//! ### Disk-mode step-cost bounds
//!
//! No step blocks unboundedly. Every action whose natural size is the
//! store's — not the command's — is a state machine driven one bounded
//! slice per step, and the command drain itself is time-budgeted:
//!
//! - **Flush** (`disk_maintenance`, or in-line when a command hits
//!   memtable `Backpressure`): `FLUSH_STEP_RECORDS` (32) records per
//!   step into the run file; the run and manifest durability barriers
//!   are submit/poll fences that span steps rather than block one.
//! - **Compaction**: `COMPACT_STEP_RECORDS` (32) input records per
//!   step; only when a command would otherwise fail (memtable AND run
//!   set full) is it driven to completion in-line, bounded by the
//!   provider's fixed logical capacity.
//! - **Version scan** (`KV_OP_SCAN_VERSIONS` — the page read behind
//!   the CDC pump, watch replay, and the model feed): a key-ordered
//!   walk of the whole span, filtered by revision, so its length is
//!   the span's and not the window's. The provider stops at
//!   `SCAN_STEP_BLOCKS` loaded blocks (or `SCAN_STEP_RECORDS` visited
//!   records) and keeps its position; the engine reports the pause as
//!   `KV_RESULT_PAUSED`; this module holds the command frame
//!   and re-applies it one slice per step until the page is complete,
//!   with other commands flowing between slices (`hold_command` /
//!   `drive_held_command`). One slot: a re-issue of the held request
//!   is adopted into it; a different pausable request waits on the
//!   channel, and the commands behind it wait with it.
//! - **Command drain**: `PER_TICK_DRAIN_BUDGET` commands or
//!   `DRAIN_BUDGET_US` per step, whichever first; the channel is the
//!   spill buffer.
//!
//! ## Scope
//!
//! The same op coverage documented in `kv_store.rs`.
//!
//! ## Two command sources
//!
//! - `committed`: consensus's committed entries, in log order, judged by
//!   clustor's `committed_core`. Every replicated write arrives here, and so
//!   do the control records the state machine must consume at their log
//!   position: the cluster clock, the commit-timestamp lease, the GC floor.
//!   Every record is also forwarded on `records_out`. An entry leaves the
//!   channel only once it is applied, and the applied position moves with it.
//! - `commands`: what nothing has to order. Local reads in a replicated
//!   graph; every command, and the clock and lease records, in a graph
//!   without consensus.

#![no_std]
#![allow(
    clippy::not_unsafe_ptr_arg_deref,
    reason = "kv_state_worker's module_new, module_step, module_provider_dispatch and \
              module_provider_selector dereference the state, params and syscall-table \
              pointers the runtime hands them; their validity is the module ABI's contract, \
              which also fixes their signatures"
)]
#![allow(
    clippy::duplicate_mod,
    reason = "kv_state_worker reaches db_context.rs, internal_key.rs, kv_chunks.rs and \
              types.rs through more than one mount: its own and a mounted core's, which must \
              agree on one set of types"
)]
#![allow(
    unexpected_cfgs,
    reason = "`store_provider` is kv_state_worker_store's feature; this file is also kv_state_worker, whose build declares none"
)]
use core::ffi::c_void;

use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;

#[path = "../../common/types.rs"]
pub mod types;

/// Lattice's own frames. `wire` is clustor's, under the name its shared
/// files reach it by.
#[path = "../../common/wire.rs"]
pub mod lwire;

// Clustor's shared sources, staged by `fluxor sync`: the committed stream
// and the snapshot channel are read as clustor's own consumers read them.
#[path = "../../../target/fluxor/clustor-common/chan_seam.rs"]
pub mod chan_seam;
#[path = "../../../target/fluxor/clustor-common/committed_core.rs"]
pub mod committed_core;
#[path = "../../../target/fluxor/clustor-common/replica_facade.rs"]
pub mod replica_facade;
#[path = "../../../target/fluxor/clustor-common/wake.rs"]
pub mod wake;
#[allow(
    unfulfilled_lint_expectations,
    reason = "the committed stream's codec is clustor's file: its `type_complexity` expectation is for clustor's own clippy.toml"
)]
#[path = "../../../target/fluxor/clustor-common/wire.rs"]
pub mod wire;
#[path = "../../../target/fluxor/clustor-common/wire_channels.rs"]
pub mod wire_channels;
use committed_core::{Capture, CommittedCore, Install, Next};
use wake::Wake;

#[path = "../../common/kv_store.rs"]
pub mod kv_store;

#[path = "../../common/fd_cache.rs"]
pub mod fd_cache;

#[path = "../../common/fs_run_storage.rs"]
pub mod fs_run_storage;

#[path = "../../common/telemetry.rs"]
pub mod telemetry;

#[path = "../../common/command_log.rs"]
pub mod command_log;

#[path = "../../common/envelope.rs"]
pub mod envelope;
use envelope::{read_envelope, Chan, Inbox, ENVELOPE_HDR};

#[cfg(feature = "store_provider")]
#[path = "../../common/kv_large.rs"]
pub mod kv_large;

#[cfg(feature = "store_provider")]
#[path = "../../common/doc_tree.rs"]
pub mod doc_tree;

#[cfg(feature = "store_provider")]
#[path = "../../common/store_provider.rs"]
pub mod store_provider;

#[cfg(feature = "store_provider")]
#[path = "../../common/change_ring.rs"]
pub mod change_ring;

#[cfg(feature = "store_provider")]
#[path = "../../common/store_registry.rs"]
pub mod store_registry;

#[cfg(feature = "store_provider")]
#[path = "../../common/watch_cursor.rs"]
pub mod watch_cursor;

// Every replica applies a store provider's writes by their origin's
// record, whether or not it provides the store itself.
#[path = "../../common/origin.rs"]
pub mod origin;

use fs_run_storage::FsRunStorage;
use kv_store::disk_store::state_store::{
    KvStateStore, Progress, SnapshotChunk, SnapshotRequest, StoreError,
};
use kv_store::disk_store::{AppliedMeta, DiskState, DiskStore};
use kv_store::{
    DiskMaterializer, EventJournal, ImageEncoder, ImageInstaller, KvStore, Materializer, MAX_KEYS,
};
use lwire::{
    MSG_APP_APPLIED_POS, MSG_GC_FLOOR_COMMITTED, MSG_KV_APPLIED, MSG_KV_COMMAND, MSG_KV_WORKING,
    MSG_LEASE_TICK, MSG_PLACEMENT_EPOCH_EVENT, MSG_RETENTION_CLAIM, MSG_TS_LEASE_GRANT,
    MSG_TS_LEASE_REQUEST, MSG_TTL_CLOCK_RESUME, MSG_TTL_REGISTER, MSG_WATCH_EVENT,
    TS_LEASE_GRANT_WIRE_LEN,
};
use types::{
    KV_OP_APPEND, KV_OP_CAS, KV_OP_DECR, KV_OP_DELETE, KV_OP_DELETE_META, KV_OP_EXISTS,
    KV_OP_FLUSH, KV_OP_GET, KV_OP_GET_AT, KV_OP_IDEMPOTENT, KV_OP_INCR, KV_OP_MGET, KV_OP_MSET,
    KV_OP_PREPEND, KV_OP_PUT, KV_OP_RANGE, KV_OP_SCAN, KV_OP_SCAN_AT, KV_OP_SCAN_VERSIONS,
    KV_OP_STRLEN, KV_OP_TXN, KV_OP_TXN_PREPARE, KV_OP_TXN_RECORD, KV_OP_TXN_RESOLVE,
    KV_RESULT_INTEGER, KV_RESULT_KVS, KV_RESULT_OK, KV_RESULT_PAUSED,
};
use types::{KV_OP_COMPACT, KV_OP_ETCD_TXN, KV_OP_LEASE_REVOKE, KV_RESULT_ETCD_TXN};
use wire::{
    APP_SNAPSHOT_CHUNK_BODY, APP_SNAPSHOT_FRAME_MAX, MSG_APP_SNAPSHOT_CHUNK,
    MSG_APP_SNAPSHOT_INSTALLED, MSG_APP_SNAPSHOT_RESET, PARTITIONED_HDR, XFER_CHUNK_BODY,
};

#[path = "../../common/mvcc.rs"]
pub mod mvcc;
use mvcc::{TimestampLease, LEASE_WIRE_LEN, MSG_TS_LEASE};

#[path = "../../common/compaction_floor.rs"]
pub mod compaction_floor;
use compaction_floor::{
    GcFloorRecord, RetentionClaim, CLAIM_SOURCE_ACTIVE_READ, CLAIM_SOURCE_BACKUP,
    GC_CLAIM_WIRE_LEN, GC_FLOOR_WIRE_LEN,
};

const SCRATCH_BUF_SIZE: usize = 8192;

/// Largest command frame the hold slot keeps across steps. The only
/// pausable op, `KV_OP_SCAN_VERSIONS`, carries two user keys
/// (`MAX_KEY_LEN` each) and four integers behind the command head;
/// 1024 covers that with room, and is what keeps the slot cheap enough
/// to live in the arena unconditionally.
const HELD_FRAME_MAX: usize = 1024;

// ── MVCC commit-timestamp assignment ────────────────────

/// Does this op consume one commit timestamp from the worker lease?
/// Every op that writes user-visible versions, and a cross-range
/// transaction's two: a prepare's is the lowest its transaction may commit
/// at, and a resolve's bounds an intent no prepare here bounded (its
/// versions otherwise carry the transaction's own timestamp); and a step of
/// a range move, whose last at the source is above all it ever stamped. A
/// record write makes no version. One timestamp per COMMAND — a multi-key MSET or a TXN's
/// sub-writes share it. FLUSH is included: it deletes every key as
/// versioned tombstones, so it produces user-visible versions and
/// consumes a timestamp like any multi-key mutation.
const fn op_consumes_timestamp(op: u8) -> bool {
    matches!(
        op,
        KV_OP_PUT
            // A manifest record is the user-visible version of a large
            // value, stamped as a PUT is (its chunks are content, not
            // versions).
            | types::KV_OP_PUT_MANIFEST
            | KV_OP_DELETE
            | KV_OP_INCR
            | KV_OP_DECR
            | KV_OP_APPEND
            | KV_OP_PREPEND
            | KV_OP_MSET
            | KV_OP_CAS
            | KV_OP_TXN
            | KV_OP_FLUSH
            | KV_OP_IDEMPOTENT
            | KV_OP_ETCD_TXN
            | KV_OP_DELETE_META
            | KV_OP_LEASE_REVOKE
            | KV_OP_TXN_PREPARE
            | KV_OP_TXN_RESOLVE
            | types::KV_OP_SPAN_GATE
    )
}

// ── state_store provider selection (see module docs) ──────────────────

const STATE_STORE_MEMORY: u8 = 0;
const STATE_STORE_DISK: u8 = 1;

/// Disk-provider lifecycle. The worker never serves commands from a
/// disk store it has not successfully recovered — fail closed.
const DISK_PHASE_RECOVERING: u8 = 0;
const DISK_PHASE_SERVING: u8 = 1;
const DISK_PHASE_QUARANTINED: u8 = 2;

/// Consecutive HARD (non-`answer::RETRY`) flush/compact faults tolerated
/// before the store quarantines.
///
/// A failed flush or compaction changes NOTHING durable — the manifest
/// publish is the last step of both, so on any earlier fault the
/// previously published state is still exactly what recovery would
/// find, and the memtable still holds the unflushed records. Retrying
/// is therefore free of correctness risk, while quarantining on the
/// first fault is permanent: nothing ever leaves `QUARANTINED`. A
/// device-level hiccup (an NVMe status code surfaced as IO_FAILED, a poll
/// budget expiring under WAL contention) must not cost the node its
/// whole store. Recovery validation is NOT covered by this budget:
/// `recover()` failing hard still quarantines immediately, because
/// there the fault means the on-disk state did not validate.
const DISK_HARD_FAULT_BUDGET: u32 = 64;

/// Milliseconds an exclusion fence may hold off the write path **without
/// any storage progress** before the worker force-releases it.
///
/// "Without progress" is load-bearing, not decoration. A legitimate
/// compaction holds `compact.active` continuously across every one of
/// its steps, and it is bounded per step (`COMPACT_STEP_RECORDS = 128`),
/// so merging a full run set of compaction-sized runs can legitimately
/// run to four figures of steps. A purely elapsed budget would abort
/// those healthy compactions, the worker would restart them from
/// scratch, and the run set would never drain — a livelock strictly
/// worse than the wedge the deadline exists to end. So every successful
/// storage action (recover, compact step, flush) restarts the clock, and
/// only a fence that is held while NOTHING advances can trip it.
///
/// **The invariant: no snapshot, install or compaction activity may
/// block the write path for more than a bounded time.**
///
/// The disk provider excludes concurrent apply from a capture/install/
/// compaction by refusing `apply`/`flush` with `Backpressure`. That is
/// a safe simplification only while every fence is guaranteed to be
/// released, and one is not: an install opened by `MSG_APP_SNAPSHOT_
/// RESET` whose chunk stream is then abandoned — a sequence gap, a
/// leader that stops sending, a peer that dies — leaves nothing that
/// would ever clear it. `apply` and `flush` then refuse every write
/// forever, the memtable pins at the flush watermark, and the node is
/// wedged with no fault and no phase change.
///
/// So the fence gets a deadline. A snapshot, an install and a
/// compaction are all retryable; serving writes is not optional. When
/// those conflict the fence yields — see `DiskStore::abort_fences`.
///
/// 2 s: far longer than any healthy capture (which completes within a
/// single step) or bounded compaction step, and far shorter than a human
/// notices.
const DISK_FENCE_STALL_MS: u64 = 2000;
/// `disk_fence_since_ms` while no fence is held without progress.
const NO_FENCE: u64 = u64::MAX;

/// Disk-store observability cadence, in MILLISECONDS of wall clock.
///
/// This is deliberately not a step count. A step cadence measures the
/// wrong thing: it goes silent exactly when a step stops completing,
/// which is the failure mode you most need to see. A 5000-step cadence
/// looks like ~5 s at `tick_us: 1000` only while steps are cheap — if a
/// single step blocks for seconds inside the FS provider, 5000 steps is
/// hours away and the module appears to have nothing to say. Wall clock
/// keeps reporting at a fixed rate no matter how slow the steps get.
const DISK_OBSERVE_INTERVAL_MS: u64 = 1000;

/// Heartbeat log cadence (ms). Slower than the metric emit — this line
/// is unconditional in disk mode, so an ABSENT heartbeat proves the log
/// channel or the module step itself is dead, and a FROZEN one proves
/// the module is blocked mid-step. Both are otherwise indistinguishable
/// from a healthy idle worker.
const DISK_HEARTBEAT_LOG_MS: u64 = 2000;

/// Log level for disk-store diagnostics. Level 2 matches the existing
/// `[kvw] disk recover ok` line — the bare-metal debug config is known
/// to carry level 2 to the UDP drain.
const DISK_LOG_LEVEL: u8 = 2;

fluxor_rt::define_params! {
    WorkerState;

    // Physical state-store provider, selected at graph construction.
    // 0 = bounded in-memory table (default, no FS use at all); 1 = the
    // ordered disk provider over the Fluxor FS contract (requires the
    // `fs` resource claim in the manifest and an FS provider in the
    // graph).
    1, state_store, u8, 0, enum { memory=0, disk=1 }
        => |s, d, len| { s.state_store = p_u8(d, len, 0, 0); };

    // Disk-provider file layout (mirrors durability's `root_path`):
    // 0 = files under `kv/` in the process working directory (linux);
    // 1 = 8.3 names at the FS root (bare-metal FAT32).
    2, root_path, u8, 0
        => |s, d, len| { s.root_path = p_u8(d, len, 0, 0); };

    // What this worker publishes as its ACTIVE-READ retention
    // claim — the oldest revision it still needs retained.
    //
    // 0 = `pin` (DEFAULT): claim revision 0, i.e. "retain everything".
    //     GC then never advances for this range.
    // 1 = `snapshot`: claim the revision the published manifest stands at
    //     (the memory store: its current one). A restart applies the log
    //     from there, so nothing this worker does reads below it.
    3, gc_claim_mode, u8, 0, enum { pin=0, snapshot=1 }
        => |s, d, len| { s.gc_claim_mode = p_u8(d, len, 0, 0); };

    // Which disk store this worker instance owns. Multi-range graphs
    // run one worker per range in one process; each
    // needs its own file namespace: 0 = the unsuffixed `kv/`,
    // 1..=9 = `kv<id>/`. Refused at init on the FAT32 root layout
    // (root_path = 1) with a non-zero id — two stores at the FS root
    // would silently share file names.
    5, store_id, u8, 0
        => |s, d, len| { s.store_id = p_u8(d, len, 0, 0); };

    // KPG id stamped on the retention claim this worker publishes.
    4, gc_claim_kpg, u16, 0
        => |s, d, len| { s.gc_claim_kpg = p_u16(d, len, 0, 0); };

    // The Raft partition this worker serves. Stamped into every applied-
    // position report so the router's linearizable-read fence can track a
    // per-partition applied index and satisfy a read against the SAME
    // partition it must observe — not the max across a dense host's
    // partitions. Default 0 for single-partition graphs.
    6, partition_id, u16, 0
        => |s, d, len| { s.partition_id = p_u16(d, len, 0, 0); };

    // How a chunk sweep this worker proposes on `sweep_out` reaches the
    // ordering its commands come through: 0 = a bare `MSG_KV_COMMAND`
    // (a single-node graph wires `sweep_out` to `commands`); 1 = a
    // `MSG_CLIENT_PROPOSAL` record for consensus, which commits it back
    // on `committed`.
    7, sweep_wrap, u8, 0, enum { command=0, proposal=1 }
        => |s, d, len| { s.sweep_wrap = p_u8(d, len, 0, 0); };

    // How long, on the committed clock, an unreferenced chunk is kept
    // before a sweep may take it: the longest a producer may take between
    // uploading a value's chunks and committing the record that names
    // them, and a reader between reading a manifest and fetching its
    // chunks. A transfer that outlasts it fails (the commit finds a chunk
    // missing; the fetch finds none) rather than reading a wrong value.
    // The worker's own write-ahead log (`common/command_log.rs`), for a
    // disk worker nothing orders — no consensus WAL in front of it: 0 =
    // off (the WAL is clustor's, or the store is volatile); 1 = every
    // op that is not a pure read is logged and made durable before it
    // is answered, and replayed on top of the recovered runs after a
    // restart. Refused with `sweep_wrap: 1` (consensus orders the
    // worker; its WAL is the authority). `kv_state_worker_store` turns
    // it on whenever it provides the store contracts.
    9, command_log, u8, 0, enum { off=0, on=1 }
        => |s, d, len| { s.command_log = p_u8(d, len, 0, 0); };

    // A fluxor host store's `store.log` to import, once, into this
    // store (kv_state_worker_store: a store moving onto lattice keeps its
    // contents). Replayed before the store serves; recorded as done in
    // the provider's own keyspace, so a restart does not import again
    // (an import a crash interrupted runs again — puts and deletes in
    // order come to the same state). Empty: none.
    // The disk store's directory (linux layout): a path the FS provider
    // resolves — absolute, or relative to the working directory — in
    // place of `kv/` (a service whose working directory is not writable
    // keeps its store where its state lives). Created by the operator,
    // as `kv/` is. Empty: `kv/` (or `kv<store_id>/`).
    11, store_dir, str, 0
        => |s, d, len| {
            if len <= s.store_dir.len() {
                // SAFETY: the params TLV names `len` bytes at `d`.
                let src = unsafe { core::slice::from_raw_parts(d, len) };
                for (x, y) in s.store_dir.iter_mut().zip(src) {
                    *x = *y;
                }
                s.store_dir_len = len as u8;
            }
        };

    10, import_log, str, 0
        => |s, d, len| {
            if len <= s.import_path.len() {
                // SAFETY: the params TLV names `len` bytes at `d`.
                let src = unsafe { core::slice::from_raw_parts(d, len) };
                for (x, y) in s.import_path.iter_mut().zip(src) {
                    *x = *y;
                }
                s.import_path_len = len as u16;
            }
        };

    // History kept, in revisions, by a disk worker: once the store passes
    // the last compaction by this much and an eighth more, it compacts to
    // its revision less this — etcd's revision auto-compaction, and
    // fluxor's host store's change window (65536). A worker with its own
    // command log applies the Compact through it; one consensus orders
    // (`sweep_wrap: 1`) proposes it on `sweep_out`, and every replica
    // applies it at the committed revision. A watch, SCAN_VERSIONS window
    // or change read from before it answers compacted (Kubernetes' 410).
    // 0: keep everything (until a client's Compact).
    12, history_revisions, u32, 0
        => |s, d, len| { s.history_revisions = p_u32(d, len, 0, 0); };

    8, sweep_grace_ms, u32, 300000
        => |s, d, len| { s.sweep_grace_ms = p_u32(d, len, 0, 300_000); };

    // This replica's id in its group (consensus's `self_id`): the origin
    // the writes its store provider proposes carry (`common/origin.rs`).
    // Two replicas of one group must not share it.
    13, replica_id, u16, 0
        => |s, d, len| { s.replica_id = p_u16(d, len, 0, 0); };

    // The group as a replicated store provider's write fences name it:
    // the configuration's generation, the voters a commit needs, and
    // whether a commit is on a quorum's media (0 = ordered only, the
    // fence `RevisionMonotone`; 1 = a disk WAL a quorum fsyncs, the fence
    // `ReplicatedDurable`).
    14, group_epoch, u32, 0
        => |s, d, len| { s.group_epoch = p_u32(d, len, 0, 0); };
    15, group_quorum, u8, 1
        => |s, d, len| { s.group_quorum = p_u8(d, len, 0, 1); };
    16, group_durable, u8, 0, enum { ordered=0, quorum_fsync=1 }
        => |s, d, len| { s.group_durable = p_u8(d, len, 0, 0); };

    // A store provider's scope: the node whose private records the keys
    // under `scoped` (comma-separated prefixes) are. The graph names them
    // plainly; the store keeps them under `/~node/<scope>`, so each node
    // of a group keeps its own apart from every other's
    // (`store_provider::Scope`). Empty: no scope.
    17, scope, str, 0
        => |s, d, len| {
            if len <= s.scope_name.len() {
                // SAFETY: the params TLV names `len` bytes at `d`.
                let src = unsafe { core::slice::from_raw_parts(d, len) };
                for (x, y) in s.scope_name.iter_mut().zip(src) {
                    *x = *y;
                }
                s.scope_name_len = len as u8;
            }
        };
    18, scoped, str, 0
        => |s, d, len| {
            if len <= s.scoped.len() {
                // SAFETY: the params TLV names `len` bytes at `d`.
                let src = unsafe { core::slice::from_raw_parts(d, len) };
                for (x, y) in s.scoped.iter_mut().zip(src) {
                    *x = *y;
                }
                s.scoped_len = len as u16;
            }
        };

    // A store provider's volume: with one it is a keyed provider of
    // storage.object and storage.namespace, reached by that name's selector,
    // leaving the graph's default providers to others (Loam's, beside it).
    // Empty: the default provider.
    19, volume, str, 0
        => |s, d, len| {
            if len > 0 && len <= 32 {
                // SAFETY: the params TLV names `len` bytes at `d`.
                let src = unsafe { core::slice::from_raw_parts(d, len) };
                s.selector = abi::kernel_abi::provider_selector::hash(src);
            }
        };

    // TEST ONLY — never in a shipped graph. kv_state_worker_store's store
    // provider makes one store step in N busy: from that worker step to its
    // next, every read it is asked (GET, HEAD, RANGE_GET, LIST, CHANGES)
    // answers RETRY with nothing moved — the board's store while its
    // device is taken by a write, reproduced on Linux so an E2E proves its
    // consumers hold a read that waits rather than read it as absent
    // (`store_provider::Fault`). 0 (default): off.
    // 1: refused (every step busy), and off. Ignored by kv_state_worker (no
    // provider). Logged at construction as `[kvw] FAULT INJECTION ON …` and
    // counted on `[kvw] store hb … fault=`.
    20, fault_read_eagain_every, u32, 0
        => |s, d, len| { s.fault_read_eagain_every = p_u32(d, len, 0, 0); };
    // TEST ONLY, with `fault_read_eagain_every`: a busy step reaches the
    // store itself — every store op a read applies answers as the worker's
    // store does while its device makes the op wait (`KV_RESULT_INTERNAL`,
    // busy) — instead of ending at dispatch, so the provider's own read
    // paths must answer RETRY. 0 (default): at dispatch.
    21, fault_busy_reaches_store, u8, 0
        => |s, d, len| { s.fault_busy_reaches_store = p_u8(d, len, 0, 0); };
    // TEST ONLY: every single-store write the provider applies keeps the
    // log pending this many further ms, so another caller's write lands
    // between a write and its re-ask (the board's device holding the
    // record). 0 (default): off.
    22, fault_log_hold_ms, u32, 0
        => |s, d, len| { s.fault_log_hold_ms = p_u32(d, len, 0, 0); };
    // TEST ONLY: a slow device. One write command in
    // `fault_slow_write_every` (default 1: every one) waits this many ms at
    // the head of the command channel before it is applied, as a loaded
    // board's store keeps a write waiting — the router must keep it in
    // flight, never answer it fail-closed for taking long. Applies to every
    // worker type. 0 (default): off.
    23, fault_slow_write_ms, u32, 0
        => |s, d, len| { s.fault_slow_write_ms = p_u32(d, len, 0, 0); };
    24, fault_slow_write_every, u32, 0
        => |s, d, len| { s.fault_slow_write_every = p_u32(d, len, 0, 0); };

    // kv_state_worker_store's change log: the bytes of the key-only ring
    // its subscriptions are rung from and CHANGES is served from. A read
    // from before what it holds walks the store's history. 0 (default):
    // `store_provider::CHANGE_LOG_DEFAULT`. A larger figure needs the
    // instance's heap raised to match (`heap.arena_bytes`).
    25, store_change_log, u32, 0
        => |s, d, len| { s.store_change_log = p_u32(d, len, 0, 0); };
    // kv_state_worker_store: the subscriptions one workload owner may hold
    // (the system owner, which holds the node's own controllers, is not
    // held to it). 0 (default): `store_provider::DEFAULT_SUB_QUOTA`.
    26, store_sub_quota, u32, 0
        => |s, d, len| { s.store_sub_quota = p_u32(d, len, 0, 0); };
}

/// Milliseconds between chunk sweeps while writes may have queued chunk
/// work. A sweep with nothing due takes no revision; it costs one ordered
/// entry.
const SWEEP_INTERVAL_MS: u64 = 1000;
/// Milliseconds between chunk sweeps while the queues hold only entries
/// that wait for the floor or their grace.
const SWEEP_WAIT_MS: u64 = 10_000;
/// Milliseconds after which a proposed sweep that never came back is
/// proposed again (consensus may drop a proposal: a lost leadership, a
/// full queue).
const SWEEP_RETRY_MS: u64 = 5000;

/// Milliseconds between retention-claim republications. The claim carries
/// a freshness bound, so it must be refreshed faster than that bound
/// expires or the coordinator will (correctly) treat this worker as a
/// stale source and refuse to advance the floor.
const GC_CLAIM_INTERVAL_MS: u64 = 1000;

/// Freshness bound stamped on published claims, in ms. Generous
/// relative to the republication cadence: a claim going stale must mean
/// the worker actually stopped, not that a step ran late.
const GC_CLAIM_TTL_MS: u64 = 30_000;

const GC_CLAIM_MODE_PIN: u8 = 0;
const GC_CLAIM_MODE_SNAPSHOT: u8 = 1;

/// Snapshot-control frames one step takes at most.
const SNAPSHOT_FRAMES_PER_STEP: usize = 8;
/// Image frames one step sends at most (the channel's room bounds it
/// sooner).
const CAPTURE_FRAMES_PER_STEP: usize = 8;
/// Merged records one step of a disk copy visits.
const CAPTURE_STEP_RECORDS: u32 = 64;
/// How long a copy may go without the channel taking a byte before it is
/// abandoned: what it holds (compaction on disk, every write in memory)
/// must not outlive the peer it was for.
const CAPTURE_IDLE_MS: u64 = 30_000;
const CAPTURE_IDLE_MEMORY_MS: u64 = 5_000;
/// Milliseconds between two asks for how far the committed GC floor may
/// be enforced here, while something holds it back.
const FLOOR_ASK_MS: u64 = 1000;

/// A copy of the state on its way out on `snapshot_export`.
#[derive(Clone, Copy)]
struct CaptureJob {
    what: Capture,
    /// The copy is being read: it is as of `(term, index)`.
    begun: bool,
    /// The store has produced its last byte.
    ended: bool,
    term: u64,
    index: u64,
    /// `capture_buf[pos..len]` waits for the channel, at stream offset
    /// `offset`.
    offset: u64,
    len: usize,
    pos: usize,
    since_ms: u64,
}

#[repr(C)]
struct WorkerState {
    syscalls: *const SyscallTable,

    commands_in: i32,
    /// Consensus's committed entries (index 1); -1 without consensus.
    committed_in: i32,
    expire_in: i32,
    epoch_events_in: i32,
    snapshot_import_in: i32,
    responses_out: i32,
    mutations_out: i32,
    compaction_floor_out: i32,
    snapshot_export_out: i32,
    expiry_out: i32,
    /// Install-complete ack (index 7); -1 unless wired.
    install_ack_out: i32,
    /// Chunk sweeps this worker proposes (index 8); -1 unless wired.
    sweep_out: i32,
    /// Param `sweep_wrap`: 0 = bare command, 1 = consensus proposal.
    sweep_wrap: u8,
    /// Param `sweep_grace_ms`.
    sweep_grace_ms: u32,
    /// Writes a replicated store provider proposes (index 9); -1 unless
    /// wired.
    prov_out: i32,
    /// Committed control records, forwarded in log order (index 10); -1
    /// unless wired.
    records_out: i32,
    /// Params `replica_id`, `group_epoch`, `group_quorum`, `group_durable`.
    replica_id: u16,
    group_epoch: u32,
    group_quorum: u8,
    group_durable: u8,
    /// A write has applied since the last sweep: chunk work may be queued.
    sweep_armed: bool,
    /// The last applied sweep's `kv_store::SWEEP_*` flags.
    sweep_flags: u8,
    /// A proposed sweep has not come back yet.
    sweep_inflight: bool,
    /// When (`dev_millis`) the last sweep was proposed.
    sweep_at_ms: u64,
    /// The floor the last sweep named.
    sweep_floor: u64,
    /// Sweeps proposed / applied.
    sweeps_proposed: u64,
    sweeps_applied: u64,

    /// The one clock this state machine has: the millisecond reading
    /// carried by the most recent committed `MSG_LEASE_TICK`, which
    /// arrives in-band on `commands` and is therefore ordered against
    /// the mutations around it. Every TTL decision — deadline
    /// assignment on a PUT, expiry filtering on a read, the
    /// reclamation sweep — is taken against this value, so two
    /// replicas applying the same log reach the same answer, and a
    /// replay reaches it again.
    ///
    /// Monotone: a tick that would move it backwards is ignored. Zero
    /// until the first tick commits, which is the correct reading for
    /// a log that has not yet established a time: no deadline has
    /// passed.
    committed_now_ms: u64,
    /// Slot the next reclamation sweep resumes from.
    reap_cursor: u32,
    /// A snapshot install has left the scheduler owed a clock frontier
    /// (`MSG_TTL_CLOCK_RESUME`). Cleared once the write is accepted;
    /// retried every step until then, because until the scheduler has
    /// it, every tick it proposes is below the restored frontier and is
    /// discarded, and cluster time stops moving.
    clock_resume_pending: bool,
    /// Slot the incremental expiry-queue rebuild resumes from.
    /// `>= MAX_KEYS` means the rebuild is complete.
    ttl_resume_cursor: u32,
    /// Slots the latched sweep still owes a visit. An expiry event sets
    /// it to the table size; each step spends at most `REAP_BUDGET` of
    /// it. Until it reaches zero the sweep continues on its own, so a
    /// single expiry event reclaims every record the committed clock
    /// has put past its deadline rather than one arbitrary window of
    /// the table.
    reap_remaining: u32,

    /// Cluster-wide placement epoch as last reported by substrate
    /// `control_plane.epoch_events`. Used to stamp newly-minted
    /// sessions / mutations; observed in `mutations_out` envelopes so
    /// the watch_registry can fence stale frames. Defaults to 1
    /// pre-substrate so single-node graphs keep working.
    cluster_epoch: u32,

    // ── state_store provider selection (params; see fluxor_rt::define_params!) ──
    state_store: u8,
    root_path: u8,
    store_id: u8,
    /// Raft partition served (param 6); stamped into applied-position
    /// reports for the router's per-partition lin-read fence.
    partition_id: u16,
    /// Disk-provider lifecycle (`DISK_PHASE_*`). Meaningless in
    /// memory mode.
    disk_phase: u8,
    /// Disk provider: engine revision mirror (seeded from
    /// `DiskState::highest_revision` after recover/install).
    disk_revision: u64,
    /// Disk provider: advisory flush request from the last apply;
    /// serviced by `disk_maintenance` at a step boundary.
    disk_flush_wanted: bool,
    /// Disk provider: a CHUNKED flush is in flight — `disk_maintenance`
    /// is driving `flush_step` one bounded slice per step. Distinct
    /// from `disk_flush_wanted`, which only says a flush is desired:
    /// once this is set the flush must be driven to completion (or
    /// failure) regardless of the watermark, because a run file is
    /// already open.
    disk_flush_active: bool,
    /// A capture request the disk store answers with a marker, once its
    /// manifest stands at `marker_at` or past it.
    marker_wanted: Option<u32>,
    marker_at: u64,
    /// The FS answer at the last refusal `log_disk_answer` reported
    /// (telemetry `qe=`).
    disk_quarantine_answer: i32,
    /// The run storage's own fault at that refusal, as `LocalFault as u8`
    /// (telemetry `qf=`; 0 = none).
    disk_quarantine_fault: u8,
    /// The capture path as counts (`cap=` on the disk heartbeat):
    /// requests seen, flushes asked for, markers emitted.
    m_cap_req: u32,
    m_cap_ask: u32,
    m_cap_emit: u32,
    /// Bounded steps taken by the flush currently in flight.
    disk_flush_chunks: u32,
    /// Bounded compaction steps run since init. Compaction has its own
    /// fences and its own publish, so "is compaction the new cost" must
    /// be answerable separately from the flush.
    disk_compact_steps: u64,
    /// Wall clock at the first chunk, for the total `ms=` on the end
    /// line.
    disk_flush_t0: u64,
    /// A command the engine paused (`KV_RESULT_PAUSED`) is held here
    /// and re-applied one bounded slice per step until it answers.
    held_active: bool,
    /// When the router was last told a waiting command is still being
    /// worked on (`MSG_KV_WORKING`, see [`say_working`]).
    working_said_ms: u64,
    held_len: u16,
    /// Version-scan slices that paused (cumulative), and frames the
    /// hold slot could not take because they were oversized.
    m_scan_pauses: u64,
    m_scan_hold_refusals: u64,
    /// Re-issued requests adopted into the hold slot (`adopt_retry`).
    m_scan_retries_adopted: u64,
    /// Ops that wrote more versions than `kv_store::write_bound` allows.
    m_write_bound_exceeded: u64,
    /// Ops answered `KV_RESULT_UNSUPPORTED` (an op this store does not
    /// implement: a newer peer's).
    m_unsupported: u64,
    /// Disk provider: a bounded compaction is in flight (one
    /// `COMPACT_STEP_RECORDS` step per module step).
    disk_compact_active: bool,
    disk_compact_cursor: u64,
    /// Floor the in-flight compaction was STARTED at. Pinned for the
    /// life of that compaction — the provider refuses a mid-flight
    /// floor change (`StoreError::Malformed`), and rightly so: a
    /// compaction that changed its retention target halfway would have
    /// reclaimed part of its input under one rule and part under
    /// another.
    disk_compact_floor: u64,

    // ── MVCC GC floor ──────────────────────────────────────────────
    /// The highest GC floor this worker has observed as COMMITTED.
    ///
    /// **This is the whole gate.** `DiskStore::compact(floor)` is
    /// called with exactly two values and no others: this one, and the
    /// provider's own current `compaction_floor` (a same-floor merge,
    /// which reclaims nothing new). There is no path from a claim, a
    /// proposal, a local computation, or an operator param to a
    /// physical reclamation — only a committed record moves this field,
    /// and only this field authorizes advancing the floor.
    gc_committed_floor: u64,
    /// Committed floor records observed (manifest id 15).
    gc_floor_commits: u64,
    /// Retention claims published (manifest id 16).
    gc_claims_published: u64,
    gc_claim_seq: u32,
    gc_claim_mode: u8,
    gc_claim_kpg: u16,
    _gc_pad: u8,

    // ── MVCC commit-timestamp assignment ────────────
    /// Next unassigned commit timestamp from the current in-band
    /// worker lease, and the lease's exclusive end. Assignment order
    /// IS committed-log order (grants and commands share the commands
    /// channel), so every replica and every replay assigns the same
    /// timestamp to the same command — this is derived-from-log state,
    /// deliberately not persisted anywhere.
    ts_lease_next: u64,
    ts_lease_end: u64,
    /// Output port for demand-driven lease requests to the allocator
    /// (unreplicated hint; the grant comes back replicated, in-band).
    lease_request_out: i32,
    /// When (`dev_millis`) the last request was sent, for bounded retry,
    /// and whether one has been.
    ts_request_ms: u64,
    ts_requested: bool,
    /// Requests sent: each one's correlation.
    ts_request_seq: u64,
    /// The highest commit timestamp bound to any applied write. Every
    /// later write is stamped above it ([`next_timestamp`]), except a
    /// staged one, whose transaction's floor says how far below it may be
    /// ([`closed_timestamp`]). Derived from the log, and part of what a
    /// manifest or an image says of it.
    ts_frontier: u64,
    /// The lowest of those floors (`kv_store::txn_floor`), as last read:
    /// 0 is not read since it may have changed.
    txn_floor: u64,
    /// The revision a paused version scan answers as of, and the timestamp
    /// closed at it.
    scan_closed: (u64, u64),
    /// Write commands stamped with a real timestamp (manifest id 20).
    m_ts_stamped: u64,
    /// Write commands applied with no timestamp available — lease
    /// exhausted or never granted (manifest id 21). Non-zero under
    /// steady load means the allocator cadence is undersized.
    m_ts_unstamped: u64,
    /// Consecutive steps the disk provider has spent unable to make
    /// storage progress (flush/compact failing, or `recover()` still
    /// waiting on the FS provider). Reset by any success. Drives both
    /// the bounded pre-quarantine retry budget and the periodic
    /// degraded-state re-log.
    disk_degraded_steps: u32,
    /// Consecutive HARD (non-`answer::RETRY`) flush/compact faults. Bounded
    /// by `DISK_HARD_FAULT_BUDGET` before the store quarantines.
    disk_hard_faults: u32,

    // ── Disk observability (manifest ids 9-13) ────────────────────
    /// Incremented BEFORE `store.flush()` is called.
    disk_flush_attempts: u64,
    /// Incremented after `store.flush()` returns `Ok`.
    disk_flush_completions: u64,
    /// Incremented after `store.flush()` returns a hard `Err`.
    disk_flush_failures: u64,
    /// Incremented when the flush was refused without any I/O being
    /// attempted (`Backpressure`: capture/install/compact in flight, or
    /// the run set is full).
    disk_flush_backpressure: u64,
    /// In-command `DiskMaterializer::make_room` flush faults. A wholly
    /// separate flush path from `disk_maintenance` — see its docs.
    disk_cmd_flush_faults: u64,
    /// Since when (`dev_millis`) an exclusion fence has held off the write
    /// path WITHOUT any storage progress ([`NO_FENCE`]: none). Cleared when
    /// no fence is active, and by every successful
    /// recover/compact-step/flush.
    disk_fence_since_ms: u64,
    /// Fences force-released by the watchdog (manifest id 14).
    disk_fence_aborts: u64,
    /// `dev_millis` of the last metric emit / heartbeat log.
    disk_observe_ms: u64,
    disk_heartbeat_ms: u64,
    /// FS-backed storage beneath the disk provider.
    fs_storage: FsRunStorage,

    /// Per-KPG keyed store. Kept in-line in the kernel-allocated
    /// state arena; size dominates the module's state budget
    /// (~4.5 MB at MAX_KEYS=1024, MAX_VALUE_LEN=4096).
    store: KvStore,

    /// Ordered disk provider state (~2.5 MB), used only when
    /// `state_store = 1`. Lives in the same kernel-zeroed arena; the
    /// zeroed form is a valid empty state.
    disk_state: DiskState,

    /// The committed stream's cursor and any snapshot install under way.
    core: CommittedCore<1>,
    /// Which command source the next drain tries first: they alternate, so
    /// neither a stream of local reads nor a replay starves the other.
    prefer_committed: bool,
    /// The raft position whose effects are fully folded into `store`
    /// ([`stand_at`] moves it). Snapshot images are labelled with it. Zero:
    /// nothing replicated has applied yet.
    applied_term: u64,
    applied_index: u64,
    /// Committed entries applied; control records among them; entries of
    /// another application; entries the stream broke its order on.
    m_committed: u64,
    m_records: u64,
    m_foreign: u64,
    m_commit_faults: u64,
    /// Origin entries the log committed that this store skipped as stale
    /// or out of order (telemetry; `Duplicate` re-offers are not counted).
    m_origin_skipped: u64,
    /// Times the command at the head of the channel waited for room
    /// (telemetry: a stalled apply shows here first).
    m_head_blocked: u64,
    /// The last command message type and KV op drained (telemetry: the
    /// `[kvw] drain` line names what a slow drain was doing).
    last_msg: u8,
    last_op: u8,

    /// Highest `applied_index` already reported upstream on `responses`.
    /// The router needs this position to enforce the applied-index half
    /// of the linearizable-read fence: consensus releasing a read proves
    /// only that CONSENSUS applied through the fence index, and this
    /// worker is a separate module fed over a channel. Without the
    /// report the router cannot tell whether the write a linearizable
    /// read must observe has reached this store yet, and would serve a
    /// false absence. Reported on change only — it moves in batches.
    published_applied_index: u64,
    /// Monotonic count of catalog mutations applied by this worker
    /// (the schema generation). Reported on every
    /// `MSG_KV_APPLIED` so a compute-side cache of table name -> id can
    /// tell whether the mapping it used was still valid when the read
    /// executed. Never reset except on construction: a generation that
    /// went backwards would validate a stale mapping.
    catalog_generation: u64,

    /// An image is being installed, from `import_index` on: nothing is
    /// served. `import_off` bytes of it are in the store, and
    /// `import_buf[..import_len]` is the chunk the store has not taken yet
    /// (`import_pending`), the image's last when `import_last`.
    importing: bool,
    import_pending: bool,
    import_last: bool,
    import_index: u64,
    import_off: u64,
    import_len: usize,
    /// An image failed and took the state with it: nothing is served, and
    /// no image below this index will do (0: none is needed).
    need_image: u64,
    /// The index an install acknowledgement is owed for (0: none).
    ack_owed: u64,
    /// Each input's envelope reading (`common/envelope.rs`).
    commands_inbox: Inbox,
    committed_inbox: Inbox,
    expire_inbox: Inbox,
    epoch_events_inbox: Inbox,
    /// The copy under way, and one of each kind asked for meanwhile.
    capture: Option<CaptureJob>,
    local_wanted: Option<u32>,
    portable_wanted: Option<u32>,
    /// The memory store's cursors over an image going out and coming in.
    image_encoder: ImageEncoder,
    image_installer: ImageInstaller,
    /// The timestamp allocator's last committed reservation, and whether it
    /// and the GC floor are owed to `records_out`: their own records are
    /// not replayed to a worker that resumed past them.
    ts_alloc: [u8; LEASE_WIRE_LEN],
    ts_alloc_owed: bool,
    gc_floor_owed: bool,
    /// When (`dev_millis`) the enforceable floor was last asked for, and
    /// what for.
    floor_asked_ms: u64,
    floor_asked: u64,
    m_xfer_exports: u64,
    m_xfer_installs: u64,

    // Telemetry. Monotonic counters emitted on the telemetry ring at
    // a coarse step cadence; ids follow the manifest `[observability]
    // metrics` order (0=applied, 1=reads, 2=snapshot_chunks).
    m_applied: u64,
    m_reads: u64,
    m_snapshot_chunks: u64,
    /// App-snapshot captures REFUSED (no chunks emitted): a memory-store
    /// body over the export budget, or a disk store with nothing durably
    /// covered yet. The WAL stays authoritative either way; this counter
    /// is the accounted capacity denial that makes the refusal visible
    /// (durability's side sees only a capture timeout).
    m_snapshot_refusals: u64,
    /// `dev_millis` of the last memory-mode counters, `[kvw] holding no
    /// state` line, retention claim (and whether one has gone) and store
    /// heartbeat.
    counters_ms: u64,
    waiting_log_ms: u64,
    gc_claim_ms: u64,
    gc_claimed: bool,
    provider_hb_ms: u64,
    /// This step: a proposal the log's channel refused (its drain steps the
    /// worker again), and work left for the next pass.
    propose_refused: bool,
    offer_refused: bool,
    again: bool,
    /// A command waits at a channel's head or in the hold slot, so the
    /// router is told it is worked on every `KV_WORKING_INTERVAL_MS`.
    working_owed: bool,

    import_buf: [u8; APP_SNAPSHOT_CHUNK_BODY],
    capture_buf: [u8; kv_store::IMAGE_STEP_MIN],

    held_frame: [u8; HELD_FRAME_MAX],

    scratch: [u8; SCRATCH_BUF_SIZE],
    /// Answers `responses` had no room for, or that wait for the command
    /// log ([`close_batch`]): whole envelopes, in order,
    /// `reply_stash[reply_stash_at..reply_stash_len]`. Written before
    /// anything else: a command applied must not lose its answer, and
    /// answers keep their order.
    reply_stash: [u8; REPLY_STASH_BYTES],
    reply_stash_at: usize,
    reply_stash_len: usize,
    /// The disk provider's watch-event journal for the command in flight
    /// (the memory provider keeps its own, `store.events`).
    events: EventJournal,

    /// `store_dir` param: the disk store's directory.
    store_dir: [u8; 128],
    store_dir_len: u8,
    /// `import_log` param: the host store log to import (store twin).
    import_path: [u8; 255],
    import_path_len: u16,
    /// `scope` / `scoped` params: this node's private records.
    scope_name: [u8; 63],
    scope_name_len: u8,
    scoped: [u8; 512],
    scoped_len: u16,
    /// `provider_selector::hash(volume)`, or 0: the default provider.
    selector: u32,
    /// TEST ONLY: the store provider's injected read waits (param 20),
    /// where they meet a read (21), and its held log records (22).
    fault_read_eagain_every: u32,
    fault_busy_reaches_store: u8,
    fault_log_hold_ms: u32,
    /// TEST ONLY: the slow device (params 23, 24), and the write at the
    /// channel head it is holding: its correlation, the writes counted, and
    /// until when it waits.
    fault_slow_write_ms: u32,
    fault_slow_write_every: u32,
    /// `store_change_log` param (bytes; 0: the default).
    store_change_log: u32,
    /// `store_sub_quota` param (0: the default).
    store_sub_quota: u32,
    /// The keys the disk store's commands in flight changed, for the store
    /// provider's change log (the memory store keeps its own,
    /// `store.keylog`); and where the open command scope began in it, so an
    /// undone command takes its keys back with it.
    keylog: kv_store::KeyLog,
    scope_keylog_len: usize,
    scope_keylog_overflow: bool,
    slow_seen: bool,
    slow_corr: u64,
    slow_count: u32,
    slow_until_ms: u64,

    /// `command_log` param, and the log's life: off, replaying its tail
    /// after recovery, or live (every applied op logged).
    command_log: u8,
    clog_phase: u8,
    clog: command_log::CommandLog,
    clog_replay: command_log::Replay,
    /// The index the runs held at boot: what replay passes over.
    clog_durable: u64,
    /// The durable index the log holds no file below, and whether a
    /// refused reclaim has been said.
    clog_reclaimed: u64,
    clog_reclaim_said: bool,
    clog_appends: u64,
    /// `history_revisions` param, and the revision last compacted to.
    history_revisions: u32,
    compacted_to: u64,
    /// When (`dev_millis`) a history Compact was last proposed (a store
    /// consensus orders, `sweep_wrap` 1), and whether one was.
    compact_at_ms: u64,
    compact_proposed: bool,
    /// A bulk load is running (the store.log import): its ops are logged
    /// without a sync each, and synced once, before its end is recorded.
    clog_defer: bool,
    clog_replayed: u64,
    /// A replayed record as read, and its answer's room: the module's
    /// heap, taken at construction when the log is on (apart from this
    /// state, so a replay holds them while it applies).
    clog_buf: *mut u8,
    clog_out: *mut u8,
    /// The command scope ([`apply_to_store`]): the outermost apply of a
    /// command (or an origin entry's several) marks where the memtable
    /// and these worker fields stood, so a command its device made wait is
    /// undone whole and applied again on a later step.
    scope_depth: u8,
    scope_waited: bool,
    scope_mark: kv_store::disk_store::ApplyMark,
    scope_revision: u64,
    scope_catalog: u64,
    scope_lease_next: u64,
    scope_ts_frontier: u64,
    scope_stamped: u64,
    scope_unstamped: u64,
    /// Commands of the `commands` channel have been applied whose log
    /// records are not yet durable: their answers and events (and those of
    /// every command after them) wait in `reply_stash` and `ev_out` for one
    /// sync of the log ([`close_batch`]).
    batch_open: bool,
    /// The op being applied is a channel command: its record may wait for
    /// the batch's sync.
    batching: bool,
    /// Who the router is told is still being worked on while it waits.
    batch_kpg: u16,
    batch_corr: u64,
    /// The command under way is to be refused with this result, not asked
    /// again, once it has been undone ([`scope_end`]); 0 for none.
    scope_refused: u8,
    /// Commands undone and asked again because the device made them wait,
    /// and maintenance actions that waited on the device (each asked again
    /// where it stood).
    m_cmd_waits: u64,
    disk_io_waits: u64,
    /// The import's end is applied and waits for the command log to hold
    /// its record durably before the import is recorded done.
    import_end_pending: bool,
    /// An origin entry's watch events, held until the entry can no longer
    /// be undone ([`apply_origin_entry`]): the journal its TXN left, the
    /// TXN, its result and answer. Published at the entry's end, or
    /// dropped with the entry if a device wait undoes it — a watcher never
    /// hears of a write that was taken back.
    ev_held: bool,
    ev_journal: kv_store::EventJournal,
    ev_txn: [u8; SCRATCH_BUF_SIZE],
    ev_txn_len: usize,
    ev_answer: [u8; ORIGIN_ANSWER_ROOM],
    ev_answer_len: usize,
    ev_result: u8,
    ev_kpg: u16,
    ev_revision: u64,
    /// A second write's events in one entry (origin.rs writes once per
    /// entry, so never): counted, and published with the entry's end.
    m_ev_second: u64,

    /// One `MSG_WATCH_EVENT` envelope as the journal frames it.
    event_buf: [u8; 3 + lwire::WATCH_EVENT_MAX],
    /// Watch events `mutations_out` had no room for: whole envelopes,
    /// `ev_out[ev_out_at..ev_out_len]`.
    ev_out: [u8; EVENTS_OUT_BYTES],
    ev_out_at: usize,
    ev_out_len: usize,

    /// The store contracts this worker serves (`kv_state_worker_store`).
    #[cfg(feature = "store_provider")]
    prov: ProviderHeap,
}

impl WorkerState {
    fn init(&mut self, syscalls: *const SyscallTable) {
        self.syscalls = syscalls;
        self.commands_in = -1;
        self.committed_in = -1;
        self.records_out = -1;
        self.core = CommittedCore::new();
        self.prefer_committed = false;
        self.m_committed = 0;
        self.m_records = 0;
        self.m_foreign = 0;
        self.m_commit_faults = 0;
        self.expire_in = -1;
        self.epoch_events_in = -1;
        self.snapshot_import_in = -1;
        self.responses_out = -1;
        self.mutations_out = -1;
        self.ev_out_at = 0;
        self.ev_out_len = 0;
        self.compaction_floor_out = -1;
        self.snapshot_export_out = -1;
        self.expiry_out = -1;
        self.install_ack_out = -1;
        self.import_pending = false;
        self.import_last = false;
        self.import_index = 0;
        self.import_off = 0;
        self.need_image = 0;
        self.ack_owed = 0;
        self.capture = None;
        self.local_wanted = None;
        self.portable_wanted = None;
        self.marker_wanted = None;
        self.marker_at = 0;
        self.image_encoder = ImageEncoder::new();
        self.image_installer = ImageInstaller::new();
        self.ts_alloc = [0; LEASE_WIRE_LEN];
        self.ts_alloc_owed = false;
        self.gc_floor_owed = false;
        self.floor_asked_ms = 0;
        self.floor_asked = 0;
        self.commands_inbox = Inbox::new();
        self.expire_inbox = Inbox::new();
        self.committed_inbox = Inbox::new();
        self.epoch_events_inbox = Inbox::new();
        self.m_xfer_exports = 0;
        self.m_xfer_installs = 0;
        self.sweep_out = -1;
        self.reply_stash_at = 0;
        self.reply_stash_len = 0;
        self.batch_open = false;
        self.batching = false;
        self.scope_refused = 0;
        self.sweep_wrap = 0;
        self.sweep_grace_ms = 300_000;
        self.prov_out = -1;
        self.replica_id = 0;
        self.group_epoch = 0;
        self.group_quorum = 1;
        self.group_durable = 0;
        self.sweep_armed = false;
        self.sweep_flags = 0;
        self.sweep_inflight = false;
        self.sweep_at_ms = 0;
        self.compact_at_ms = 0;
        self.compact_proposed = false;
        self.sweep_floor = 0;
        self.sweeps_proposed = 0;
        self.sweeps_applied = 0;
        self.committed_now_ms = 0;
        self.reap_cursor = 0;
        self.reap_remaining = 0;
        self.clock_resume_pending = false;
        self.ttl_resume_cursor = MAX_KEYS as u32;
        self.cluster_epoch = 1;
        self.applied_term = 0;
        self.applied_index = 0;
        self.m_head_blocked = 0;
        self.m_origin_skipped = 0;
        self.last_msg = 0;
        self.last_op = 0;
        self.published_applied_index = 0;
        self.catalog_generation = 0;
        self.importing = false;
        self.import_len = 0;
        self.m_applied = 0;
        self.events.clear();
        self.keylog.clear();
        self.keylog.on = false;
        self.m_reads = 0;
        self.m_snapshot_chunks = 0;
        self.m_snapshot_refusals = 0;
        self.counters_ms = 0;
        self.waiting_log_ms = 0;
        self.gc_claim_ms = 0;
        self.gc_claimed = false;
        self.provider_hb_ms = 0;
        self.propose_refused = false;
        self.offer_refused = false;
        self.again = false;
        self.working_owed = false;
        self.state_store = STATE_STORE_MEMORY;
        self.root_path = 0;
        self.store_id = 0;
        self.partition_id = 0;
        self.disk_phase = DISK_PHASE_RECOVERING;
        self.disk_revision = 0;
        self.disk_flush_wanted = false;
        self.disk_flush_active = false;
        self.disk_quarantine_answer = 0;
        self.disk_quarantine_fault = 0;
        self.m_cap_req = 0;
        self.m_cap_ask = 0;
        self.m_cap_emit = 0;
        self.disk_flush_chunks = 0;
        self.disk_compact_steps = 0;
        self.disk_flush_t0 = 0;
        self.held_active = false;
        self.working_said_ms = 0;
        self.held_len = 0;
        self.m_scan_pauses = 0;
        self.m_scan_hold_refusals = 0;
        self.m_scan_retries_adopted = 0;
        self.m_write_bound_exceeded = 0;
        self.m_unsupported = 0;
        self.disk_compact_active = false;
        self.disk_compact_cursor = 0;
        self.disk_compact_floor = 0;
        self.gc_committed_floor = 0;
        self.gc_floor_commits = 0;
        self.gc_claims_published = 0;
        self.gc_claim_seq = 0;
        self.gc_claim_mode = GC_CLAIM_MODE_PIN;
        self.gc_claim_kpg = 0;
        self._gc_pad = 0;
        self.disk_degraded_steps = 0;
        self.disk_hard_faults = 0;
        self.disk_flush_attempts = 0;
        self.disk_flush_completions = 0;
        self.disk_flush_failures = 0;
        self.disk_flush_backpressure = 0;
        self.disk_cmd_flush_faults = 0;
        self.disk_fence_since_ms = NO_FENCE;
        self.disk_fence_aborts = 0;
        self.disk_observe_ms = 0;
        self.disk_heartbeat_ms = 0;
        self.ts_lease_next = 0;
        self.ts_lease_end = 0;
        self.lease_request_out = -1;
        self.ts_request_ms = 0;
        self.ts_requested = false;
        self.ts_request_seq = 0;
        self.ts_frontier = 0;
        self.txn_floor = 0;
        self.scan_closed = (0, 0);
        self.m_ts_stamped = 0;
        self.m_ts_unstamped = 0;
        self.store.init();
        self.disk_state.init();
    }
}

/// May a command be applied to the store right now? Shared by the
/// channel drain and the held-command re-drive, so a paused command
/// is never advanced through a state a fresh one would wait out.
fn store_serving(worker: &WorkerState) -> bool {
    if worker.command_log != 0 && worker.clog_phase != CLOG_LIVE {
        // The log's tail has not replayed: the store is behind what it
        // answered before the restart.
        return false;
    }
    if worker.state_store == STATE_STORE_DISK && worker.disk_phase != DISK_PHASE_SERVING {
        // Fail closed: a disk store that has not recovered (or has
        // quarantined on a storage fault) never serves. Commands stay
        // queued so backpressure propagates upstream.
        return false;
    }
    if worker.importing || worker.need_image != 0 || worker.core.holding(worker.partition_id) {
        // An image is replacing the state, or one failed and took it: what
        // the store holds is no position of the log.
        return false;
    }
    if copying_memory(worker) {
        // The memory store's image is read from the store as it stands, so
        // it stands still until the last byte is out.
        return false;
    }
    true
}

/// Whether the memory store is being copied out (the disk store's copy is
/// read as of a revision, and writes go on).
fn copying_memory(worker: &WorkerState) -> bool {
    worker.state_store != STATE_STORE_DISK && worker.capture.is_some_and(|c| c.begun)
}

// ── The command log (`common/command_log.rs`) ─────────────────────────

const CLOG_OFF: u8 = 0;
const CLOG_REPLAYING: u8 = 1;
const CLOG_LIVE: u8 = 2;
/// The largest answer room an op is applied with (a provider call's).
const CLOG_OUT_MAX: usize = 65536;
/// The command log's heap: a replayed record and its answer's room.
const CLOG_ARENA: usize = command_log::PAYLOAD_MAX + CLOG_OUT_MAX;
/// Logged ops one step replays.
const CLOG_REPLAY_PER_STEP: u32 = 64;

/// Ops that only read: the log holds every other op.
const fn op_only_reads(op: u8) -> bool {
    matches!(
        op,
        KV_OP_GET
            | KV_OP_RANGE
            | KV_OP_EXISTS
            | KV_OP_SCAN
            | KV_OP_MGET
            | KV_OP_STRLEN
            | KV_OP_GET_AT
            | KV_OP_SCAN_AT
            | types::KV_OP_RANGE_SCAN
            | KV_OP_SCAN_VERSIONS
            | types::KV_OP_SNAPSHOT_VERSIONS
            | types::KV_OP_IDEMPOTENT_LOOKUP
            | types::KV_OP_RANGE_META
            | types::KV_OP_LEASE_KEYS
            | types::KV_OP_HASH_KV
            | types::KV_OP_GET_CHUNK
            | types::KV_OP_SPAN_READ
            | types::KV_OP_TXN_RECORDS
    )
}

/// [`op_only_reads`] for one request: an etcd Txn whose branches only
/// read (`types::etcd_txn_read_only`) changes nothing either — it is not
/// logged and needs no room, as the router routes it as a read — nor does
/// a retention hold query (`types::retain_is_query`).
fn request_only_reads(op: u8, body: &[u8]) -> bool {
    op_only_reads(op)
        || (op == KV_OP_ETCD_TXN && types::etcd_txn_read_only(body))
        || (op == types::KV_OP_RETAIN && types::retain_is_query(body))
}

/// Once a step, with the disk store serving: after recovery, find the
/// log and replay its tail (the clock seeded where it starts), a bounded
/// slice per step; then keep it reclaimed behind every published flush.
unsafe fn drive_command_log(worker: &mut WorkerState) {
    if worker.command_log == 0 || worker.disk_phase != DISK_PHASE_SERVING {
        return;
    }
    match worker.clog_phase {
        CLOG_OFF => {
            let durable = worker.disk_state.durable.index;
            match worker.clog.recover(&mut worker.fs_storage, durable) {
                Ok(at) => {
                    worker.clog_durable = durable;
                    worker.clog_replay = at;
                    worker.clog_phase = CLOG_REPLAYING;
                }
                // The device deferred the listing or a header read: asked
                // again next step (the listing continues where it stood).
                Err(command_log::LogError::Storage(
                    kv_store::disk_store::run_storage::StorageError::Again,
                )) => {
                    worker.disk_io_waits = worker.disk_io_waits.wrapping_add(1);
                }
                Err(_) => {
                    log_disk_answer(
                        worker,
                        b"[kvw] command log recover failed, QUARANTINE answer=",
                    );
                    worker.disk_phase = DISK_PHASE_QUARANTINED;
                }
            }
        }
        CLOG_REPLAYING => {
            for _ in 0..CLOG_REPLAY_PER_STEP {
                // SAFETY: `PAYLOAD_MAX` bytes of this module's heap, taken
                // at construction (the log is on only if they were).
                let buf =
                    core::slice::from_raw_parts_mut(worker.clog_buf, command_log::PAYLOAD_MAX);
                // Where the replay stands before this record: a record the
                // device makes wait — its read, or its op's — is read and
                // applied again from here next step.
                let at = worker.clog_replay;
                let next = worker
                    .clog_replay
                    .next(&worker.clog, &worker.fs_storage, buf);
                if matches!(
                    next,
                    Err(command_log::LogError::Storage(
                        kv_store::disk_store::run_storage::StorageError::Again
                    ))
                ) {
                    worker.clog_replay = at;
                    worker.disk_io_waits = worker.disk_io_waits.wrapping_add(1);
                    return;
                }
                let (index, rec) = match next {
                    // The runs hold it.
                    Ok(Some((index, _))) if index <= worker.clog_durable => continue,
                    Ok(Some(r)) => r,
                    Ok(None) => {
                        worker.clog.replayed(&worker.clog_replay);
                        worker.clog_phase = CLOG_LIVE;
                        logged_through(worker, worker.clog.last_index());
                        let mut buf = [0u8; 80];
                        let mut n = write_prefix(&mut buf, 0, b"[kvw] command log replayed n=");
                        n = write_dec(&mut buf, n, worker.clog_replayed);
                        n = write_prefix(&mut buf, n, b" rev=");
                        n = write_dec(&mut buf, n, worker.disk_revision);
                        log_line(worker, &buf, n);
                        return;
                    }
                    Err(_) => {
                        log_disk_answer(worker, b"[kvw] command log CORRUPT, QUARANTINE answer=");
                        worker.disk_phase = DISK_PHASE_QUARANTINED;
                        return;
                    }
                };
                let (op, identity, consistency, commit_ts) =
                    (rec.op, rec.identity, rec.consistency, rec.commit_ts);
                let room = (rec.room as usize).min(CLOG_OUT_MAX);
                let body = rec.body;
                // Each op runs under the clock it first ran under.
                worker.committed_now_ms = rec.now_ms;
                // The answer's room as it first ran; the answer itself
                // was given before the restart.
                // SAFETY: `CLOG_OUT_MAX` bytes of this module's heap.
                let out = core::slice::from_raw_parts_mut(worker.clog_out, room);
                // A logged op waits for room as a live one does, and is
                // applied on a later step (maintenance makes the room).
                if !admit(worker, op, body) {
                    return;
                }
                let a = apply_to_store(worker, op, identity, consistency, commit_ts, body, out);
                if a.waited {
                    // Undone whole: the same record next step.
                    worker.clog_replay = at;
                    return;
                }
                if a.paused || worker.disk_phase != DISK_PHASE_SERVING {
                    // A logged op never pauses (only reads do); a fault
                    // has quarantined the store.
                    return;
                }
                worker.clog_replayed = worker.clog_replayed.wrapping_add(1);
                logged_through(worker, index);
            }
        }
        _ => {
            // A record the log took and the device has not finished with
            // is asked on every step, so an answer waiting on it (a held
            // reply, a store write answered IN_PROGRESS) is released as
            // soon as the device allows, whether or not anyone asks.
            if !settle_log(worker) {
                return;
            }
            retain_history(worker);
            if worker.clog.wants_flush() && worker.disk_state.flush_due() {
                worker.disk_flush_wanted = true;
            }
            // One file a step, behind every published flush. A refusal
            // costs room, never a record: it is asked again.
            let durable = worker.disk_state.durable.index;
            if durable > worker.clog_reclaimed {
                match worker.clog.reclaim(&mut worker.fs_storage, durable) {
                    Ok(true) => worker.clog_reclaimed = durable,
                    Ok(false) => {}
                    Err(_) if worker.clog_reclaim_said => {}
                    Err(_) => {
                        worker.clog_reclaim_said = true;
                        log_disk_answer(worker, b"[kvw] command log reclaim refused answer=");
                    }
                }
            }
        }
    }
}

/// The store holds every record of the command log through `index`: the
/// position the next flush's manifest states, and replay resumes after.
fn logged_through(worker: &mut WorkerState, index: u64) {
    worker.applied_index = index;
    stamp_applied(worker);
}

/// Keep `history_revisions` of history: a Compact through the worker's own
/// logged ops, once the revision is that far (and an eighth more, so a
/// compaction is not issued per write) past the last one.
unsafe fn retain_history(worker: &mut WorkerState) {
    let keep = u64::from(worker.history_revisions);
    let rev = worker.disk_revision;
    if keep == 0 || rev <= worker.compacted_to.saturating_add(keep + keep / 8) {
        return;
    }
    let target = rev - keep;
    if !admit(worker, KV_OP_COMPACT, &target.to_le_bytes()) {
        return;
    }
    let mut ans = [0u8; 16];
    let consistency = kv_store::ReadPolicy::LATEST.consistency;
    let a = apply_to_store(
        worker,
        KV_OP_COMPACT,
        (0, 0, 0),
        consistency,
        0,
        &target.to_le_bytes(),
        &mut ans,
    );
    if a.result == KV_RESULT_OK || a.result == types::KV_RESULT_COMPACTED {
        worker.compacted_to = target;
    }
}

/// The memtable entries `op` adds at most ([`kv_store::write_bound`]): an
/// origin entry's are its op's and its origin record's.
fn write_bound(op: u8, body: &[u8]) -> Option<usize> {
    match op {
        types::KV_OP_ORIGIN_WRITE => kv_store::write_bound(KV_OP_TXN, body).map(|b| b + 1),
        // The write, its origin's record, and the import's marker.
        types::KV_OP_ORIGIN_IMPORT => body
            .get(origin::IMPORT_MARK_LEN..)
            .and_then(|txn| kv_store::write_bound(KV_OP_TXN, txn))
            .map(|b| b + 2),
        types::KV_OP_ORIGIN_CHUNK => kv_store::write_bound(types::KV_OP_PUT_CHUNK, body),
        types::KV_OP_ORIGIN_REGISTER => Some(1),
        _ => kv_store::write_bound(op, body),
    }
}

/// Whether this worker applies `op`: an op of the engine
/// ([`kv_store::implements`]) or a store provider's origin entry (applied
/// by its origin's record). Any other is answered `KV_RESULT_UNSUPPORTED`.
const fn store_applies(op: u8) -> bool {
    kv_store::implements(op)
        || matches!(
            op,
            types::KV_OP_ORIGIN_REGISTER
                | types::KV_OP_ORIGIN_WRITE
                | types::KV_OP_ORIGIN_IMPORT
                | types::KV_OP_ORIGIN_CHUNK
        )
}

/// May a write be applied now? A disk store admits a write only with
/// room for every memtable entry it can add ([`write_bound`]):
/// the engine applies an op one version at a time, so a write that met a
/// full memtable part-way would leave its earlier versions applied and
/// the rest refused. An op the body does not bound (or one larger than
/// the memtable) is admitted only while no flush holds the memtable —
/// then making room is a synchronous flush inside the op. Reads, and the
/// memory store, always pass. A write not admitted asks for a flush; the
/// caller waits (a command stays on its channel, a provider call drives
/// maintenance) and asks again.
unsafe fn admit(worker: &mut WorkerState, op: u8, body: &[u8]) -> bool {
    // An op the store does not implement adds nothing: it is answered
    // unsupported ([`apply_to_store`]).
    if worker.state_store != STATE_STORE_DISK || request_only_reads(op, body) || !store_applies(op)
    {
        return true;
    }
    let s = &worker.disk_state;
    if s.apply_excluded() {
        return false;
    }
    if refuses_when_full(worker) {
        // What has room is applied; what has none is refused, rather than
        // hold every command behind it until the device has room.
        return true;
    }
    let s = &worker.disk_state;
    let full = kv_store::disk_store::MEMTABLE_MAX_ENTRIES;
    let room = full.saturating_sub(s.mem_count as usize);
    match write_bound(op, body).filter(|b| *b <= full) {
        Some(b) if b <= room => true,
        Some(_) => {
            worker.disk_flush_wanted = true;
            false
        }
        None => !s.flush_active(),
    }
}

/// Take the next command or committed entry, the two sources in turn while
/// both have one.
unsafe fn drain_next(worker: &mut WorkerState) -> bool {
    // An open batch holds its events until its sync; any other must be out
    // before the store changes again.
    if !(worker.batch_open || flush_events(worker)) {
        return false;
    }
    let first = worker.prefer_committed;
    worker.prefer_committed = !first;
    if first {
        drain_committed(worker) || drain_commands(worker)
    } else {
        drain_commands(worker) || drain_committed(worker)
    }
}

unsafe fn drain_commands(worker: &mut WorkerState) -> bool {
    let sys_ptr = worker.syscalls;
    if sys_ptr.is_null() || worker.commands_in < 0 {
        return false;
    }
    if !store_serving(worker) {
        return false;
    }
    let sys = &*sys_ptr;
    // Nothing is read until the whole envelope is on the channel
    // (`common/envelope.rs`); a write then waits there, unread, until the
    // store has room for it: the channel stays FIFO, so nothing behind it
    // (a later write, a clock tick, a position marker) passes it.
    let mut frame = [0u8; ENVELOPE_HDR + SCRATCH_BUF_SIZE];
    let handle = worker.commands_in;
    let Some((_, len)) = worker
        .commands_inbox
        .peek(&mut Chan { sys, handle }, &mut frame)
    else {
        return false;
    };
    let total = ENVELOPE_HDR + len;
    if worker.held_active && frame_is_pausable(&frame[..total]) {
        // Another pausable command at the head while the slot is
        // taken. The common case is a RETRY of the held request — the
        // caller's phase timeout passed while the walk was still
        // paging, so it re-issued the same request under a new
        // correlation. Adopt it: same bytes, new identity, and the
        // reply goes where it is still wanted. A genuinely different
        // request waits its turn on the channel; ordinary commands
        // behind it wait with it (the channel is FIFO), the price of a
        // single slot, paid only while two different version scans
        // overlap.
        return adopt_retry(worker, &frame[ENVELOPE_HDR..total]);
    }
    if frame[0] == MSG_KV_COMMAND && len >= lwire::KvCommandHead::LEN {
        let cmd = &frame[ENVELOPE_HDR..total];
        if slow_write_waits(worker, cmd) || !command_admitted(worker, cmd) {
            worker.m_head_blocked = worker.m_head_blocked.wrapping_add(1);
            return false;
        }
        // A command is applied from the peeked copy and taken off the
        // channel only once it has been: one the device made wait (undone
        // whole) stays at the head and is applied again next step, and
        // nothing behind it passes it.
        let outcome = apply_command_frame(worker, &frame[ENVELOPE_HDR..total]);
        match outcome {
            CmdOutcome::Waited => return false,
            CmdOutcome::Paused => hold_command(worker, &frame[ENVELOPE_HDR..total]),
            CmdOutcome::Answered(_) | CmdOutcome::Refused => {}
        }
        if !worker
            .commands_inbox
            .take(&mut Chan { sys, handle }, len, &mut frame)
        {
            return false;
        }
        return match outcome {
            CmdOutcome::Answered(ok) => ok,
            CmdOutcome::Paused => true,
            _ => false,
        };
    }
    if !worker
        .commands_inbox
        .take(&mut Chan { sys, handle }, len, &mut frame)
    {
        return false;
    }
    let kind = frame[0];
    let payload = &frame[ENVELOPE_HDR..total];
    worker.last_msg = kind;
    // The clock and the commit-timestamp lease of a graph without
    // consensus, ordered by this channel as a log would order them.
    // Anything else — a command frame too short for its head among it — is
    // taken and passed over. (A whole command is applied above, before it
    // is taken.)
    if adopt_record(worker, kind, payload) {
        stamp_applied(worker);
    }
    true
}

/// Adopt a control record the state machine consumes at its place in the
/// order: the cluster clock, the commit-timestamp lease, the
/// allocator's reservation or the GC floor. `false` for a record that is none of these (a consumer of `records_out`
/// wants it) or is malformed.
unsafe fn adopt_record(worker: &mut WorkerState, kind: u8, payload: &[u8]) -> bool {
    match kind {
        MSG_LEASE_TICK => {
            // `[tick_ms:u64]`, proposed by `ttl_scheduler`. Reading time
            // anywhere else — a local timer, a side channel — would give
            // each replica its own notion of now, which is the one thing a
            // replicated TTL cannot have.
            let Ok(b) = <[u8; 8]>::try_from(payload) else {
                return false;
            };
            worker.committed_now_ms = worker.committed_now_ms.max(u64::from_le_bytes(b));
            true
        }
        MSG_TS_LEASE_GRANT => {
            // `[corr_id:u64 = 0][TimestampLease:40]`. The lease takes effect
            // exactly between the commands it was ordered between, so
            // per-write timestamp assignment is a pure function of the log
            // on every replica and every replay.
            if payload.len() != TS_LEASE_GRANT_WIRE_LEN {
                return false;
            }
            let Some(lease) = TimestampLease::decode(&payload[8..]) else {
                return false;
            };
            // Adopt only forward: a well-formed successor lease always
            // starts at or above the previous one's end (allocator
            // succession), so anything else is a duplicate or corruption
            // and is dropped rather than rewound — a timestamp domain must
            // never move backwards.
            if lease.is_well_formed() && lease.interval_start >= worker.ts_lease_end {
                // Timestamp 0 is the "no timestamp" sentinel; a lease that
                // covers it starts issuing at 1.
                worker.ts_lease_next = lease.interval_start.max(1);
                worker.ts_lease_end = lease.interval_end;
            }
            true
        }
        MSG_TS_LEASE => {
            // The allocator's reservation: kept so that a restart, which
            // does not replay it, can hand it back ([`tell_records`]).
            let (Ok(rec), held) = (
                <[u8; LEASE_WIRE_LEN]>::try_from(payload),
                TimestampLease::decode(&worker.ts_alloc),
            ) else {
                return false;
            };
            let Some(lease) = TimestampLease::decode(&rec).filter(TimestampLease::is_well_formed)
            else {
                return false;
            };
            if held.is_none_or(|h| lease.high_water() > h.high_water()) {
                worker.ts_alloc = rec;
            }
            true
        }
        // Only a COMMITTED floor authorizes physical reclamation: the one on
        // `commands`, which nothing ordered, is not one.
        MSG_GC_FLOOR_COMMITTED if worker.committed_in >= 0 => adopt_gc_floor(worker, payload),
        _ => false,
    }
}

/// Adopt a committed GC floor as the authorized reclamation floor.
///
/// **This (and an etcd Compact, itself a committed command) is the only
/// writer of `gc_committed_floor`, and `gc_committed_floor` is the only
/// thing that lets compaction advance.** Everything else in the retention
/// path — claims, candidates, operator config, the coordinator's proposal —
/// produces inputs to a decision. This is the decision.
///
/// Monotone: a floor at or below the one held is ignored, because a floor
/// that retreated would suggest history came back, and it never does.
fn adopt_gc_floor(worker: &mut WorkerState, payload: &[u8]) -> bool {
    if payload.len() != GC_FLOOR_WIRE_LEN {
        return false;
    }
    let Some(rec) = GcFloorRecord::decode(payload) else {
        return false;
    };
    if rec.floor_revision > worker.gc_committed_floor {
        worker.gc_committed_floor = rec.floor_revision;
        worker.gc_floor_commits = worker.gc_floor_commits.wrapping_add(1);
    }
    true
}

/// Apply the next committed entry. `true` when one was taken (applied,
/// foreign, or a duplicate), `false` when there is none or the one at the
/// head must wait — where it is, so nothing behind it passes it.
///
/// Entries are taken even while an install runs or the store waits for an
/// image: the core says which of them the image covers, and those are
/// discarded, or the producer (one log for several partitions) would stall
/// behind this one's install.
unsafe fn drain_committed(worker: &mut WorkerState) -> bool {
    let sys_ptr = worker.syscalls;
    if sys_ptr.is_null() || worker.committed_in < 0 {
        return false;
    }
    if worker.state_store == STATE_STORE_DISK && worker.disk_phase != DISK_PHASE_SERVING {
        // The cursor is the recovered store's: until it is known, no entry
        // can be judged. A quarantined store judges none again.
        return false;
    }
    let sys = &*sys_ptr;
    let handle = worker.committed_in;
    let mut frame = [0u8; ENVELOPE_HDR + SCRATCH_BUF_SIZE];
    let Some((kind, len)) = worker
        .committed_inbox
        .peek(&mut Chan { sys, handle }, &mut frame)
    else {
        return false;
    };
    worker.last_msg = kind;
    if kind == wire::MSG_COMMITTED_ENTRY {
        match worker.core.next(&frame[ENVELOPE_HDR..ENVELOPE_HDR + len]) {
            Ok(Next::Apply(entry)) => {
                if entry.partition_id != worker.partition_id {
                    // This worker's partition is the only one it can hold.
                    commit_fault(worker, b"partition", entry.partition_id.into(), entry.index);
                    return false;
                }
                if !store_serving(worker) || !apply_entry(worker, entry.command) {
                    worker.m_head_blocked = worker.m_head_blocked.wrapping_add(1);
                    return false;
                }
                if worker.core.applied(&entry).is_err() {
                    commit_fault(worker, b"cursor", worker.applied_index, entry.index);
                    return false;
                }
                worker.m_committed = worker.m_committed.wrapping_add(1);
                stand_at(worker, entry.term, entry.index);
            }
            Ok(Next::Duplicate { .. }) => {}
            // The image that covers the gap may still be on its way. One
            // that never comes is a follower its log was trimmed past, or a
            // store whose image failed: said, and left for that image.
            Ok(Next::Gap { expected, got, .. }) => {
                commit_fault(worker, b"gap", expected, got);
                return false;
            }
            Ok(Next::Hold { .. }) => return false,
            Err(committed_core::CoreError::Malformed { .. }) => {
                commit_fault(worker, b"malformed", len as u64, 0);
            }
            Err(committed_core::CoreError::TooManyPartitions { partition_id, .. }) => {
                commit_fault(worker, b"partition", partition_id.into(), 0);
                return false;
            }
            Err(committed_core::CoreError::TermRegressed { index, term, .. }) => {
                commit_fault(worker, b"term", term, index);
                return false;
            }
            Err(committed_core::CoreError::NotNext { index, .. }) => {
                commit_fault(worker, b"cursor", worker.applied_index, index);
                return false;
            }
        }
    }
    worker
        .committed_inbox
        .take(&mut Chan { sys, handle }, len, &mut frame)
}

/// The committed stream did something its contract rules out: counted, and
/// said ever more rarely (a fault that leaves the entry where it is repeats
/// every step).
unsafe fn commit_fault(worker: &mut WorkerState, what: &[u8], a: u64, b: u64) {
    worker.m_commit_faults = worker.m_commit_faults.wrapping_add(1);
    if !worker.m_commit_faults.is_power_of_two() {
        return;
    }
    let mut buf = [0u8; 112];
    let mut n = write_prefix(&mut buf, 0, b"[kvw] committed stream ");
    n = write_prefix(&mut buf, n, what);
    n = write_prefix(&mut buf, n, b" a=");
    n = write_dec(&mut buf, n, a);
    n = write_prefix(&mut buf, n, b" b=");
    n = write_dec(&mut buf, n, b);
    n = write_prefix(&mut buf, n, b" count=");
    n = write_dec(&mut buf, n, worker.m_commit_faults);
    log_line(worker, &buf, n);
}

/// Apply one committed entry's body. `false` when it must be applied again
/// later, with nothing of it done.
unsafe fn apply_entry(worker: &mut WorkerState, body: &[u8]) -> bool {
    match lwire::strip_entry(body) {
        // Another application's entry, or clustor's own: the position still
        // moves past it. "Applied through N" is a claim about the log, and
        // the linearizable-read fence compares it with a commit index that
        // counts these.
        lwire::Entry::Foreign => {
            worker.m_foreign = worker.m_foreign.wrapping_add(1);
            true
        }
        lwire::Entry::Record(kind, record) => {
            // Forwarded first: a record its other consumer could not take
            // is adopted here on no step either, so the scheduler and this
            // worker never end up on different clocks.
            if !forward_record(worker, kind, record) {
                return false;
            }
            adopt_record(worker, kind, record);
            worker.m_records = worker.m_records.wrapping_add(1);
            true
        }
        lwire::Entry::Command(cmd) => {
            if slow_write_waits(worker, cmd) || !command_admitted(worker, cmd) {
                return false;
            }
            !matches!(
                apply_command_frame(worker, cmd),
                CmdOutcome::Waited | CmdOutcome::Paused
            )
        }
    }
}

/// Write a committed record to `records_out` as its own envelope. `false`
/// when the channel has no room for it now.
unsafe fn forward_record(worker: &mut WorkerState, kind: u8, record: &[u8]) -> bool {
    tell_records(worker) && write_record(worker, kind, record)
}

/// One envelope on `records_out`; nothing where nobody listens.
unsafe fn write_record(worker: &mut WorkerState, kind: u8, record: &[u8]) -> bool {
    if worker.records_out < 0 {
        return true;
    }
    let total = ENVELOPE_HDR + record.len();
    let Some(out) = worker.scratch.get_mut(..total) else {
        return true;
    };
    out[0] = kind;
    out[1..3].copy_from_slice(&(record.len() as u16).to_le_bytes());
    out[ENVELOPE_HDR..].copy_from_slice(record);
    let sys = &*worker.syscalls;
    (sys.channel_write)(worker.records_out, worker.scratch.as_ptr(), total) == total as i32
}

/// The store holds every entry through `index`: move the applied position
/// there and stamp it into what the next flush will publish.
unsafe fn stand_at(worker: &mut WorkerState, term: u64, index: u64) {
    worker.applied_term = term;
    worker.applied_index = index;
    stamp_applied(worker);
    // Every write the store provider proposed that has applied by here is
    // decided at this position.
    #[cfg(feature = "store_provider")]
    if worker.prov.provides {
        store_provider::origin_position(&mut *worker.prov.state, term, index);
    }
}

/// What the memtable now holds, as the disk store's manifest records it
/// with the flush that freezes it: the log position, and everything this
/// state machine derives from the log that the records themselves do not
/// say. A restart resumes from it exactly.
fn stamp_applied(worker: &mut WorkerState) {
    if worker.state_store != STATE_STORE_DISK {
        return;
    }
    worker.disk_state.pending = applied_meta(worker);
}

/// The state machine's position and log-derived state.
fn applied_meta(worker: &WorkerState) -> AppliedMeta {
    AppliedMeta {
        index: worker.applied_index,
        term: worker.applied_term,
        revision: store_revision(worker),
        clock_ms: worker.committed_now_ms,
        ts_lease_next: worker.ts_lease_next,
        ts_lease_end: worker.ts_lease_end,
        ts_frontier: worker.ts_frontier,
        catalog_generation: worker.catalog_generation,
        gc_floor: worker.gc_committed_floor,
        ts_alloc: worker.ts_alloc,
    }
}

/// Resume from `meta`: a recovered store's, or an installed image's.
fn resume_from(worker: &mut WorkerState, meta: &AppliedMeta) {
    worker.applied_index = meta.index;
    worker.applied_term = meta.term;
    worker.committed_now_ms = worker.committed_now_ms.max(meta.clock_ms);
    worker.ts_lease_next = meta.ts_lease_next;
    worker.ts_lease_end = meta.ts_lease_end;
    worker.ts_frontier = meta.ts_frontier;
    worker.txn_floor = 0;
    worker.scan_closed = (0, 0);
    worker.catalog_generation = meta.catalog_generation;
    worker.gc_committed_floor = worker.gc_committed_floor.max(meta.gc_floor);
    worker.ts_alloc = meta.ts_alloc;
    worker.ts_alloc_owed = TimestampLease::decode(&meta.ts_alloc).is_some();
    worker.gc_floor_owed = meta.gc_floor != 0;
}

/// Tell the consumers of `records_out` what the records they will not see
/// said: a worker that resumed past them, or took an image that covers
/// them, replays none. Before any later record ([`forward_record`]).
/// `true` once nothing is owed.
unsafe fn tell_records(worker: &mut WorkerState) -> bool {
    if worker.ts_alloc_owed {
        let rec = worker.ts_alloc;
        if !write_record(worker, MSG_TS_LEASE, &rec) {
            return false;
        }
        worker.ts_alloc_owed = false;
    }
    if worker.gc_floor_owed {
        let rec = GcFloorRecord {
            kpg_id: worker.gc_claim_kpg,
            floor_revision: worker.gc_committed_floor,
            proposer_id: 0,
            claim_generation: 0,
        };
        let mut b = [0u8; GC_FLOOR_WIRE_LEN];
        if rec.encode(&mut b).is_some() && !write_record(worker, MSG_GC_FLOOR_COMMITTED, &b) {
            return false;
        }
        worker.gc_floor_owed = false;
    }
    true
}

/// Keep the reply in `scratch[..total]` behind those already waiting.
fn stash_reply(worker: &mut WorkerState, total: usize) -> bool {
    let WorkerState {
        reply_stash,
        reply_stash_len: len,
        scratch,
        ..
    } = &mut *worker;
    match (
        reply_stash.get_mut(*len..*len + total),
        scratch.get(..total),
    ) {
        (Some(d), Some(src)) => {
            d.copy_from_slice(src);
            *len += total;
            true
        }
        _ => false,
    }
}

/// Write the waiting answers: whether none waits now.
unsafe fn flush_reply(worker: &mut WorkerState) -> bool {
    if !close_batch(worker) {
        return false;
    }
    while worker.reply_stash_at < worker.reply_stash_len {
        if worker.syscalls.is_null() || worker.responses_out < 0 {
            return false;
        }
        let sys = &*worker.syscalls;
        let left = &worker.reply_stash[worker.reply_stash_at..worker.reply_stash_len];
        let envelope = first_envelope(left);
        if (sys.channel_write)(worker.responses_out, envelope.as_ptr(), envelope.len())
            != envelope.len() as i32
        {
            return false;
        }
        worker.reply_stash_at += envelope.len();
    }
    worker.reply_stash_at = 0;
    worker.reply_stash_len = 0;
    true
}

/// The first whole envelope of a run of them.
fn first_envelope(run: &[u8]) -> &[u8] {
    let total = match run {
        [_, a, b, ..] => ENVELOPE_HDR + usize::from(u16::from_le_bytes([*a, *b])),
        _ => run.len(),
    };
    run.get(..total).unwrap_or(run)
}

/// Make the open batch durable: one sync of the command log covers every
/// record its commands appended, and only then may their answers and events
/// go. `false` while the device has not finished it (asked again each
/// step; no command is taken meanwhile). A log that cannot take it stops
/// the store, and what waited is never sent.
unsafe fn close_batch(worker: &mut WorkerState) -> bool {
    if !worker.batch_open {
        return true;
    }
    if worker.disk_phase != DISK_PHASE_QUARANTINED {
        match worker.clog.sync(&mut worker.fs_storage) {
            Ok(()) => {
                worker.batch_open = false;
                return true;
            }
            Err(e) if log_waits(e) => return false,
            Err(_) => {
                log_disk_answer(worker, b"[kvw] command log sync failed, QUARANTINE answer=");
                worker.disk_phase = DISK_PHASE_QUARANTINED;
            }
        }
    }
    worker.batch_open = false;
    worker.reply_stash_at = 0;
    worker.reply_stash_len = 0;
    worker.ev_out_at = 0;
    worker.ev_out_len = 0;
    false
}

/// Whether the open batch takes another command: one whose answer and
/// events, however large, still have room to wait.
fn batch_has_room(worker: &WorkerState) -> bool {
    worker.reply_stash_len <= REPLY_STASH_BYTES - SCRATCH_BUF_SIZE
        && worker.ev_out_len <= EVENTS_OUT_BYTES - EVENTS_OF_ONE_COMMAND
}

/// The log holds the record and has not finished with it: the device is
/// slow, or has no room yet.
fn log_waits(e: command_log::LogError) -> bool {
    matches!(
        e,
        command_log::LogError::Pending
            | command_log::LogError::Storage(
                kv_store::disk_store::run_storage::StorageError::NoSpace
            )
    )
}

/// The revision the store has reached.
fn store_revision(worker: &WorkerState) -> u64 {
    if worker.state_store == STATE_STORE_DISK {
        worker.disk_revision
    } else {
        worker.store.revision
    }
}

/// Propose a chunk sweep when one may have work (large values): the
/// store keeps a chunk while any record or
/// retained history can name it, and a sweep — one ordered command,
/// applied alike by every replica — reclaims what nothing can.
///
/// The floor is the one this worker saw commit: the committed GC floor on
/// the disk store, whose history readers and replay read as-of; the
/// memory store keeps no history, so every release is due at once (its
/// grace, on the committed clock, is what covers a reader or producer
/// mid-transfer). The proposal decides nothing: the floor travels in the
/// command, and a floor that committed is safe on any replica.
unsafe fn propose_chunk_sweep(worker: &mut WorkerState) {
    if worker.sweep_out < 0 || worker.syscalls.is_null() {
        return;
    }
    let now = now_ms(worker);
    if sweep_due_ms(worker, now).is_none_or(|at| at > now) {
        return;
    }
    let floor = sweep_floor(worker);
    // Unreferenced chunks queued before the grace began. A clock that has
    // not started names 0, which takes none.
    let queued_before_ms = worker
        .committed_now_ms
        .saturating_sub(u64::from(worker.sweep_grace_ms));
    let mut body = [0u8; kv_store::SWEEP_BODY_LEN];
    body[..8].copy_from_slice(&floor.to_le_bytes());
    body[8..16].copy_from_slice(&queued_before_ms.to_le_bytes());
    // As many queue entries as the store lets one sweep take.
    let budget = u16::try_from(kv_store::SWEEP_BUDGET_MAX).unwrap_or(u16::MAX);
    body[16..].copy_from_slice(&budget.to_le_bytes());
    if propose(worker, types::KV_OP_CHUNK_SWEEP, &body) {
        worker.sweep_inflight = true;
        worker.sweep_at_ms = now;
        worker.sweep_floor = floor;
        worker.sweep_armed = false;
        worker.sweep_flags = 0;
        worker.sweeps_proposed = worker.sweeps_proposed.wrapping_add(1);
    }
}

/// The floor a chunk sweep names: the committed GC floor on the disk store,
/// everything on the memory store.
fn sweep_floor(worker: &WorkerState) -> u64 {
    if worker.state_store == STATE_STORE_DISK {
        worker.gc_committed_floor
    } else {
        u64::MAX
    }
}

/// When (`dev_millis`, `now` if already) the next chunk sweep is due:
/// at once while the last left more, an interval after the last while
/// writes may have queued work, and a longer one while the queues only
/// wait (at once if the floor has risen since) — never before a sweep
/// still in flight is given up on. `None` while none is wanted.
fn sweep_due_ms(worker: &WorkerState, now: u64) -> Option<u64> {
    let at = worker.sweep_at_ms;
    let mut due = u64::MAX;
    if worker.sweep_flags & kv_store::SWEEP_MORE != 0 {
        due = now;
    }
    if worker.sweep_armed {
        due = due.min(at.saturating_add(SWEEP_INTERVAL_MS));
    }
    if worker.sweep_flags & kv_store::SWEEP_WAITING != 0 {
        due = due.min(if sweep_floor(worker) > worker.sweep_floor {
            now
        } else {
            at.saturating_add(SWEEP_WAIT_MS)
        });
    }
    if due == u64::MAX {
        return None;
    }
    if worker.sweep_inflight {
        due = due.max(at.saturating_add(SWEEP_RETRY_MS));
    }
    Some(due)
}

/// When (`dev_millis`) a history Compact is next due on a store consensus
/// orders, or `None` while none is wanted (see [`propose_history_compact`]).
fn compact_due_ms(worker: &WorkerState, now: u64) -> Option<u64> {
    let keep = u64::from(worker.history_revisions);
    if keep == 0
        || worker.sweep_wrap == 0
        || worker.state_store != STATE_STORE_DISK
        || worker.sweep_out < 0
        || worker.disk_revision
            <= worker
                .disk_state
                .compact_revision
                .saturating_add(keep + keep / 8)
    {
        return None;
    }
    Some(if worker.compact_proposed {
        worker.compact_at_ms.saturating_add(SWEEP_RETRY_MS)
    } else {
        now
    })
}

/// Keep `history_revisions` of history on a store consensus orders
/// (`sweep_wrap` 1): the Compact is proposed on `sweep_out`, as a chunk
/// sweep is, and applies on every replica at the revision the command
/// names (a follower's is forwarded to the leader too; a second Compact
/// at or below the first answers COMPACTED and changes nothing). Proposed once the store passes the last
/// Compact by the window and an eighth more, and again after
/// `SWEEP_RETRY_MS` if none has applied. A store with its own command
/// log compacts through it instead ([`retain_history`]).
unsafe fn propose_history_compact(worker: &mut WorkerState) {
    let keep = u64::from(worker.history_revisions);
    if keep == 0
        || worker.sweep_wrap == 0
        || worker.state_store != STATE_STORE_DISK
        || worker.sweep_out < 0
        || worker.syscalls.is_null()
    {
        return;
    }
    let rev = worker.disk_revision;
    if rev
        <= worker
            .disk_state
            .compact_revision
            .saturating_add(keep + keep / 8)
    {
        worker.compact_proposed = false;
        return;
    }
    let now = now_ms(worker);
    if worker.compact_proposed && now < worker.compact_at_ms.saturating_add(SWEEP_RETRY_MS) {
        return;
    }
    let target = rev - keep;
    if propose(worker, types::KV_OP_COMPACT, &target.to_le_bytes()) {
        worker.compact_proposed = true;
        worker.compact_at_ms = now;
    }
}

/// Write one of this worker's own ordered commands (`op`, `body`) on
/// `sweep_out`: a bare `MSG_KV_COMMAND` (`sweep_wrap` 0) or a
/// `MSG_CLIENT_PROPOSAL` for consensus (`sweep_wrap` 1). `false` when the
/// channel did not take it whole.
unsafe fn propose(worker: &mut WorkerState, op: u8, body: &[u8]) -> bool {
    // The longest body this worker proposes is a sweep's.
    if body.len() > kv_store::SWEEP_BODY_LEN || worker.sweep_out < 0 || worker.syscalls.is_null() {
        return false;
    }
    let head = lwire::KvCommandHead {
        corr_id: 0,
        kpg_id: worker.gc_claim_kpg,
        conn_id: 0,
        consistency: 0,
        op,
        tenant: 0,
        database: 0,
        keyspace: 0,
        commit_ts: 0,
        body_len: body.len() as u16,
    };
    // [type][len:u16] + (proposal: [conn:u16=0][LATTICE_ENTRY_TAG]) +
    // head + body.
    let cmd_len = lwire::KvCommandHead::LEN + body.len();
    let mut frame = [0u8; 3 + 3 + lwire::KvCommandHead::LEN + kv_store::SWEEP_BODY_LEN];
    let pre = if worker.sweep_wrap == 0 {
        frame[0] = MSG_KV_COMMAND;
        3
    } else {
        frame[0] = lwire::MSG_CLIENT_PROPOSAL;
        frame[5] = lwire::LATTICE_ENTRY_TAG;
        6
    };
    let payload_len = pre - 3 + cmd_len;
    frame[1..3].copy_from_slice(&(payload_len as u16).to_le_bytes());
    if !head.encode(&mut frame[pre..]) {
        return false;
    }
    frame[pre + lwire::KvCommandHead::LEN..pre + cmd_len].copy_from_slice(body);
    let total = pre + cmd_len;
    let sys = &*worker.syscalls;
    let taken = (sys.channel_write)(worker.sweep_out, frame.as_mut_ptr(), total) == total as i32;
    // A refusal waits for the channel to drain, which steps the worker.
    worker.propose_refused |= !taken;
    taken
}

/// What applying one `MSG_KV_COMMAND` frame came to.
enum CmdOutcome {
    /// Applied and answered (`true` = the reply was written).
    Answered(bool),
    /// Malformed or undeliverable; dropped without a reply.
    Refused,
    /// The engine returned `KV_RESULT_PAUSED`: the command consumed its
    /// step budget mid-reply and the provider holds its position. The
    /// frame must be re-applied, byte for byte, on a later step.
    Paused,
    /// The device made the command wait and it was undone whole: nothing
    /// was answered. The frame stays where it is (at the channel's head)
    /// and is applied again on a later step; nothing behind it passes it.
    Waited,
}

/// Apply one `MSG_KV_COMMAND` frame (`lwire::KvCommandHead` + op body)
/// to the store and write its `MSG_KV_APPLIED` reply. Called from the
/// channel drain for a fresh frame and from [`drive_held_command`] for
/// a paused one — the same bytes either way, which is what lets the
/// provider resume: it recognises the request it paused on.
unsafe fn apply_command_frame(worker: &mut WorkerState, cmd: &[u8]) -> CmdOutcome {
    let sys = &*worker.syscalls;
    let payload_len = cmd.len();
    let Some(head) = lwire::KvCommandHead::decode(cmd) else {
        return CmdOutcome::Refused;
    };
    let corr_id = head.corr_id;
    let kpg_id = head.kpg_id;
    let conn_id = head.conn_id;
    let consistency = head.consistency;
    let op = head.op;
    worker.last_op = op;
    let id_tenant = head.tenant;
    let id_database = head.database;
    let id_keyspace = head.keyspace;
    let body_len = head.body_len as usize;
    let body_off = lwire::KvCommandHead::LEN;
    if body_off + body_len > payload_len {
        return CmdOutcome::Refused;
    }
    let body = &cmd[body_off..body_off + body_len];

    // A store provider's write: applied by its origin's record, and
    // answered (to its origin) by the provider, never here.
    if matches!(
        op,
        types::KV_OP_ORIGIN_REGISTER
            | types::KV_OP_ORIGIN_WRITE
            | types::KV_OP_ORIGIN_IMPORT
            | types::KV_OP_ORIGIN_CHUNK
    ) {
        if !apply_origin_entry(worker, &head, body) {
            return CmdOutcome::Waited;
        }
        return CmdOutcome::Answered(true);
    }

    // The store answers into the room both hops of the answer have for a
    // body: `MSG_KV_APPLIED` out of this scratch, and the router's
    // `MSG_KV_RESPONSE` re-heading of it, whose head and fence tail are
    // longer. An answer past either could not be sent on, and the command
    // would go unanswered.
    const APPLIED_BODY_MAX: usize = SCRATCH_BUF_SIZE - 3 - lwire::KvAppliedHead::LEN - 8;
    const RESULT_BODY_MAX: usize = if APPLIED_BODY_MAX < lwire::KV_RESPONSE_BODY_MAX {
        APPLIED_BODY_MAX
    } else {
        lwire::KV_RESPONSE_BODY_MAX
    };
    let mut result_body = [0u8; RESULT_BODY_MAX];
    let now_ms = worker.committed_now_ms;
    let applied = if origin::is_provider_keyspace(id_keyspace) {
        // The store provider's own records (its origins, its import):
        // only the worker writes or reads them.
        Applied {
            result: types::KV_RESULT_RESERVED,
            len: 0,
            revision: store_revision(worker),
            paused: false,
            changed: false,
            waited: false,
            logging: false,
        }
    } else {
        worker.batching = worker.clog_phase == CLOG_LIVE;
        let applied = apply_to_store(
            worker,
            op,
            (id_tenant, id_database, id_keyspace),
            consistency,
            head.commit_ts,
            body,
            &mut result_body,
        );
        worker.batching = false;
        applied
    };
    if applied.paused {
        return CmdOutcome::Paused;
    }
    if applied.waited {
        return CmdOutcome::Waited;
    }
    let (result, result_body_len, result_revision) =
        (applied.result, applied.len, applied.revision);
    // A sweep is store maintenance this worker (or a replica's) proposed:
    // nobody awaits its answer, which says only what is left to do. One
    // refused says nothing of the queues, so they are taken to hold work
    // and swept again on the waiting cadence: a store full of what only
    // the sweep reclaims may see no write land to arm it.
    if op == types::KV_OP_CHUNK_SWEEP {
        worker.sweeps_applied = worker.sweeps_applied.wrapping_add(1);
        worker.sweep_inflight = false;
        worker.sweep_flags = if result == KV_RESULT_OK {
            result_body[0]
        } else {
            kv_store::SWEEP_WAITING
        };
        return CmdOutcome::Answered(true);
    }
    // A write may have queued chunk work: a release, an upload.
    if applied.changed {
        worker.sweep_armed = true;
    }
    if applied.changed && matches!(op, KV_OP_PUT | types::KV_OP_PUT_MANIFEST) {
        publish_expiry_registration(
            worker,
            body,
            now_ms,
            &kv_store::ident_bytes(id_tenant, id_database, id_keyspace),
        );
    }
    // These place records whose deadlines are not in one known field of
    // the body: the memory store's are found by walking it again.
    if applied.changed
        && worker.state_store != STATE_STORE_DISK
        && matches!(
            op,
            KV_OP_TXN | types::KV_OP_RESTORE | types::KV_OP_SPAN_WRITE | types::KV_OP_PART
        )
    {
        worker.ttl_resume_cursor = 0;
    }
    if matches!(
        op,
        KV_OP_GET
            | KV_OP_RANGE
            | KV_OP_EXISTS
            | KV_OP_SCAN
            | KV_OP_MGET
            | KV_OP_STRLEN
            | KV_OP_GET_AT
            | KV_OP_SCAN_AT
    ) {
        worker.m_reads = worker.m_reads.wrapping_add(1);
    }

    // Build MSG_KV_APPLIED. The head layout is owned by
    // lwire::KvAppliedHead; the body follows, then [catalog_generation:u64
    // LE]. The generation goes AFTER the body for the same reason the
    // fence tail does on MSG_KV_RESPONSE: the router reads body_len at a
    // fixed offset and slices, so appending is invisible to it until it
    // is taught to look.
    const APP_TAIL: usize = 8;
    let bounded =
        op == KV_OP_SCAN_VERSIONS && kv_store::versions_window_bounded(body, result_revision);
    let commit_frontier = closed_at(worker, result_revision, bounded);
    if op == KV_OP_SCAN_VERSIONS {
        // That walk is over.
        worker.scan_closed = (0, 0);
    }
    let resp_payload_len = lwire::KvAppliedHead::LEN + result_body_len + APP_TAIL;
    if resp_payload_len > u16::MAX as usize {
        return CmdOutcome::Refused;
    }
    let total = 3 + resp_payload_len;
    if total > worker.scratch.len() {
        return CmdOutcome::Refused;
    }
    let scratch = &mut worker.scratch[..total];
    scratch[0] = MSG_KV_APPLIED;
    scratch[1] = (resp_payload_len & 0xFF) as u8;
    scratch[2] = ((resp_payload_len >> 8) & 0xFF) as u8;
    lwire::KvAppliedHead {
        corr_id,
        kpg_id,
        conn_id,
        result,
        revision: result_revision,
        commit_frontier,
        body_len: result_body_len as u16,
    }
    .encode(&mut scratch[3..]);
    let mut p = 3 + lwire::KvAppliedHead::LEN;
    scratch[p..p + result_body_len].copy_from_slice(&result_body[..result_body_len]);
    p += result_body_len;
    scratch[p..p + 8].copy_from_slice(&worker.catalog_generation.to_le_bytes());

    if worker.responses_out < 0 {
        return CmdOutcome::Refused;
    }
    // With a batch open the answer waits for its sync, a read's too: it may
    // say what a command of the batch wrote.
    let ok = if worker.batch_open {
        worker.batch_kpg = kpg_id;
        worker.batch_corr = corr_id;
        stash_reply(worker, total)
    } else {
        (worker.reply_stash_len == 0
            && (sys.channel_write)(worker.responses_out, worker.scratch.as_ptr(), total)
                == total as i32)
            || stash_reply(worker, total)
    };

    // After the response lands, fan a `MSG_WATCH_EVENT` envelope out to
    // watch_registry for any successful PUT / DELETE. This is the
    // event-emission half of the substrate-fenced watch path: anchor
    // creates the watch, registry stamps the epoch, fanout pushes
    // frames, and the worker publishes the
    // mutations. INCR/DECR/APPEND/PREPEND/MSET/CAS/TXN are mutations
    // too but live on the redis-protocol surface only; they'll fold
    // in once the watch matcher learns to project compound ops.
    // Watch events are the flat protocol keyspace's: a reserved keyspace
    // (a model's, etcd's auth records) is no watcher's business, and a
    // watch matches keys, not identities.
    if ok && id_database == 0 && id_keyspace == 0 {
        publish_mutations(
            worker,
            op,
            kpg_id,
            result,
            result_revision,
            body,
            &result_body[..result_body_len],
        );
    }
    CmdOutcome::Answered(ok)
}

/// The store an origin entry applies to: this worker's, under the flat
/// identity, as a command applies.
struct OriginStore<'w> {
    worker: &'w mut WorkerState,
    kpg_id: u16,
}

impl origin::Store for OriginStore<'_> {
    fn apply(&mut self, keyspace: u32, op: u8, body: &[u8], out: &mut [u8]) -> (u8, usize) {
        let consistency = kv_store::ReadPolicy::LATEST.consistency;
        // SAFETY: the worker's own state, applying a command.
        let a =
            unsafe { apply_to_store(self.worker, op, (0, 0, keyspace), consistency, 0, body, out) };
        if a.changed {
            self.worker.sweep_armed = true;
        }
        (a.result, a.len)
    }

    fn revision(&self) -> u64 {
        store_revision(self.worker)
    }

    fn wrote(&mut self, txn: &[u8], result: u8, answer: &[u8]) {
        let revision = store_revision(self.worker);
        let w = &mut *self.worker;
        if w.scope_depth > 0 && w.state_store == STATE_STORE_DISK {
            // Inside the entry's undo scope: held, published only once
            // the entry stands (`apply_origin_entry`).
            if w.ev_held {
                w.m_ev_second = w.m_ev_second.wrapping_add(1);
                return;
            }
            w.ev_held = true;
            w.ev_journal.buf = w.events.buf;
            w.ev_journal.len = w.events.len;
            w.ev_journal.overflow = w.events.overflow;
            w.ev_txn_len = txn.len().min(SCRATCH_BUF_SIZE);
            for (d, b) in w.ev_txn.iter_mut().zip(txn.iter()) {
                *d = *b;
            }
            w.ev_answer_len = answer.len().min(ORIGIN_ANSWER_ROOM);
            for (d, b) in w.ev_answer.iter_mut().zip(answer.iter()) {
                *d = *b;
            }
            w.ev_result = result;
            w.ev_kpg = self.kpg_id;
            w.ev_revision = revision;
            return;
        }
        // SAFETY: the worker's own state and channels.
        unsafe {
            publish_mutations(w, KV_OP_TXN, self.kpg_id, result, revision, txn, answer);
        }
    }
}

/// Apply an origin entry (`common/origin.rs`) and tell this worker's store
/// provider what it came to. A store failing one is said: the replica can
/// no longer follow the log faithfully.
unsafe fn apply_origin_entry(
    worker: &mut WorkerState,
    head: &lwire::KvCommandHead,
    body: &[u8],
) -> bool {
    let mut answer = [0u8; ORIGIN_ANSWER_ROOM];
    // The entry's several applies are one command: a wait in any of them
    // undoes the entry whole, and the same entry is applied again later.
    let outer = worker.state_store == STATE_STORE_DISK && worker.scope_depth == 0;
    if outer {
        scope_begin(worker);
        worker.ev_held = false;
    }
    worker.scope_depth = worker.scope_depth.saturating_add(1);
    let a = origin::apply_entry(
        &mut OriginStore {
            worker: &mut *worker,
            kpg_id: head.kpg_id,
        },
        head.op,
        head.corr_id,
        body,
        &mut answer,
    );
    worker.scope_depth = worker.scope_depth.saturating_sub(1);
    if outer && worker.scope_waited {
        let undone = scope_end(worker, Applied::waited(worker.disk_revision));
        if undone.waited {
            // Taken back whole: so are the events it would have published.
            worker.ev_held = false;
            return false;
        }
    }
    if outer {
        // The entry stands: nothing can take it back now, so its events
        // go out.
        publish_held_events(worker);
    }
    if matches!(a, origin::Applied::Faulted | origin::Applied::Refused) {
        let (replica, inc, seq) = origin::split(head.corr_id);
        let mut buf = [0u8; 112];
        let mut n = write_prefix(&mut buf, 0, b"[kvw] origin entry ");
        n = if matches!(a, origin::Applied::Faulted) {
            write_prefix(&mut buf, n, b"faulted")
        } else {
            write_prefix(&mut buf, n, b"refused")
        };
        n = write_prefix(&mut buf, n, b" op=");
        n = write_dec(&mut buf, n, u64::from(head.op));
        n = write_prefix(&mut buf, n, b" replica=");
        n = write_dec(&mut buf, n, u64::from(replica));
        n = write_prefix(&mut buf, n, b" inc=");
        n = write_dec(&mut buf, n, u64::from(inc));
        n = write_prefix(&mut buf, n, b" seq=");
        n = write_dec(&mut buf, n, u64::from(seq));
        log_line(worker, &buf, n);
    }
    // A write the log committed that this store did not apply (stale or
    // out of order for its origin) is invisible otherwise: named, up to a
    // bound, so a replica that diverges says where.
    if let origin::Applied::Skipped {
        replica,
        inc,
        seq,
        verdict,
    } = a
    {
        if !matches!(verdict, origin::Verdict::Duplicate) {
            worker.m_origin_skipped = worker.m_origin_skipped.wrapping_add(1);
            if worker.m_origin_skipped <= ORIGIN_SKIP_LOG_MAX as u64 {
                let mut buf = [0u8; 112];
                let mut n = write_prefix(&mut buf, 0, b"[kvw] origin entry skipped ");
                n = write_prefix(
                    &mut buf,
                    n,
                    if matches!(verdict, origin::Verdict::Gap) {
                        b"gap"
                    } else {
                        b"stale"
                    },
                );
                n = write_prefix(&mut buf, n, b" replica=");
                n = write_dec(&mut buf, n, u64::from(replica));
                n = write_prefix(&mut buf, n, b" inc=");
                n = write_dec(&mut buf, n, u64::from(inc));
                n = write_prefix(&mut buf, n, b" seq=");
                n = write_dec(&mut buf, n, u64::from(seq));
                log_line(worker, &buf, n);
            }
        }
    }
    #[cfg(feature = "store_provider")]
    if worker.prov.provides {
        store_provider::origin_applied(&mut *worker.prov.state, &a);
    }
    true
}

/// Publish an origin entry's held watch events (see `WorkerState::ev_held`).
unsafe fn publish_held_events(worker: &mut WorkerState) {
    if !worker.ev_held {
        return;
    }
    worker.ev_held = false;
    worker.events.buf = worker.ev_journal.buf;
    worker.events.len = worker.ev_journal.len;
    worker.events.overflow = worker.ev_journal.overflow;
    let txn = worker.ev_txn;
    let answer = worker.ev_answer;
    let (tl, al) = (worker.ev_txn_len, worker.ev_answer_len);
    publish_mutations(
        worker,
        KV_OP_TXN,
        worker.ev_kpg,
        worker.ev_result,
        worker.ev_revision,
        txn.get(..tl).unwrap_or(&[]),
        answer.get(..al).unwrap_or(&[]),
    );
}

/// The answer room an origin entry's apply has.
const ORIGIN_ANSWER_ROOM: usize = 512;

/// Skipped origin entries logged by name; the rest are counted.
const ORIGIN_SKIP_LOG_MAX: usize = 32;

/// Fan what a command changed out on `mutations_out` as
/// `MSG_WATCH_EVENT`s (the flat protocol keyspace's changes only: the
/// caller checks the identity). The store's journal says what changed,
/// with each key's metadata and the version it replaced; a command it
/// could not journal whole falls back to reading the events off the
/// command.
unsafe fn publish_mutations(
    worker: &mut WorkerState,
    op: u8,
    kpg_id: u16,
    result: u8,
    revision: u64,
    body: &[u8],
    result_body: &[u8],
) {
    if worker.mutations_out < 0 {
        return;
    }
    let disk = worker.state_store == STATE_STORE_DISK;
    let (jlen, joverflow) = if disk {
        (worker.events.len, worker.events.overflow)
    } else {
        (worker.store.events.len, worker.store.events.overflow)
    };
    if jlen > 0 && !joverflow {
        emit_journal(worker, kpg_id, revision, disk);
    } else {
        emit_watch_event(worker, op, kpg_id, result, revision, body, result_body);
    }
}

/// What applying one op to the store came to.
struct Applied {
    result: u8,
    /// The answer's length in `out`.
    len: usize,
    /// The revision the answer is as of.
    revision: u64,
    /// The engine paused a walk on its step budget: apply the same op
    /// again to continue it.
    paused: bool,
    /// The store's revision moved (a write may have queued chunk work).
    changed: bool,
    /// The device made the op wait (a storage read or write answered
    /// `Again`), or the memtable had no room for all of it: it was undone
    /// whole — nothing of it stands — and is to be
    /// applied again, unchanged, on a later step. Nothing is answered.
    waited: bool,
    /// Applied, and its command-log record is the log's but not yet where
    /// it was asked to be (written, and durable): the answer waits for
    /// `CommandLog::settle`. A channel command's answer waits for its
    /// batch instead.
    #[cfg_attr(
        not(feature = "store_provider"),
        expect(
            dead_code,
            reason = "only the provider's calls are answered one by one"
        )
    )]
    logging: bool,
}

impl Applied {
    /// Undone for a device wait (see `waited`).
    fn waited(revision: u64) -> Self {
        Applied {
            result: types::KV_RESULT_INTERNAL,
            len: 0,
            revision,
            paused: false,
            changed: false,
            waited: true,
            logging: false,
        }
    }
}

/// Apply one op to the store under `identity`: the one place a command,
/// and every call the store provider makes, reaches the store. Stamps
/// the commit timestamp, keeps the catalog generation, counts, and
/// accounts for disk faults, exactly as it always has for commands.
///
/// No storage call waits on the device, so an op's read (or the write
/// that makes it room) may be answered "not now". Such an op is undone
/// WHOLE — the records it added, the revision, the timestamp it took,
/// the catalog generation — and answered `waited`: nothing of it stands,
/// nothing is answered, and the caller applies the same op again, from
/// the start, on a later step, by when the device has fetched what the
/// op was waiting for (the block cache keeps every block already read).
/// The outermost apply of a command is the scope the undo covers; an
/// origin entry's several applies share one ([`scope_begin`]).
///
/// A mutating op is not applied while the command log holds a record
/// the device has not finished with: it waits (`waited`) for the log.
unsafe fn apply_to_store(
    worker: &mut WorkerState,
    op: u8,
    identity: (u32, u32, u32),
    consistency: u8,
    head_commit_ts: u64,
    body: &[u8],
    out: &mut [u8],
) -> Applied {
    if !kv_store::implements(op) {
        // An op the store does not implement (a newer peer's, or one no
        // store applies): answered as such before anything else — never
        // admitted, applied, logged or counted as a mutation.
        worker.m_unsupported = worker.m_unsupported.wrapping_add(1);
        if worker.m_unsupported.is_power_of_two() {
            // Said, not every time: the first, then ever more rarely.
            let mut buf = [0u8; 64];
            let mut n = write_prefix(&mut buf, 0, b"[kvw] unsupported op=");
            n = write_dec(&mut buf, n, u64::from(op));
            n = write_prefix(&mut buf, n, b" count=");
            n = write_dec(&mut buf, n, worker.m_unsupported);
            log_line(worker, &buf, n);
        }
        return Applied {
            result: types::KV_RESULT_UNSUPPORTED,
            len: 0,
            revision: store_revision(worker),
            paused: false,
            changed: false,
            waited: false,
            logging: false,
        };
    }
    if worker.state_store != STATE_STORE_DISK {
        return apply_to_store_once(worker, op, identity, consistency, head_commit_ts, body, out);
    }
    if worker.clog_phase == CLOG_LIVE && !request_only_reads(op, body) && !settle_log(worker) {
        return Applied::waited(store_revision(worker));
    }
    let outer = worker.scope_depth == 0;
    if outer {
        scope_begin(worker);
    }
    worker.scope_depth = worker.scope_depth.saturating_add(1);
    let a = if worker.scope_waited {
        // An earlier apply of this command waited: the command is undone
        // at its end, and this part of it is not applied at all.
        Applied::waited(store_revision(worker))
    } else {
        apply_to_store_once(worker, op, identity, consistency, head_commit_ts, body, out)
    };
    worker.scope_depth = worker.scope_depth.saturating_sub(1);
    if outer {
        let a = scope_end(worker, a);
        if worker.committed_in < 0 && !a.waited && !a.paused {
            // Nothing else orders the op: it is an entry of its own.
            stamp_applied(worker);
        }
        #[cfg(feature = "store_provider")]
        provider_take(worker);
        return a;
    }
    a
}

/// A command stood (or was undone): its keys go into the store provider's
/// change log now, so a step applying many commands never stages more than
/// one command's keys. Not inside a provider call — the provider takes its
/// own writes' keys when it pumps, and its state is the call's then.
#[cfg(feature = "store_provider")]
unsafe fn provider_take(worker: &mut WorkerState) {
    if !worker.prov.provides || worker.prov.in_call || !worker.prov.open {
        return;
    }
    let pv = &mut *worker.prov.state;
    store_provider::take(pv, &mut WorkerBackend { worker });
}

/// The device is full and an op that finds no room may say so. Only where
/// this worker decides each op once: an entry of a raft group's log, or a
/// record of its own, must come to what it came to on every other replica,
/// or the first time, so it waits for room.
fn refuses_when_full(worker: &WorkerState) -> bool {
    worker.disk_state.device_full()
        && worker.committed_in < 0
        && worker.clog_phase != CLOG_REPLAYING
}

/// Open a command scope: mark where the store and the worker fields an
/// undo restores stand.
unsafe fn scope_begin(worker: &mut WorkerState) {
    worker.scope_waited = false;
    worker.scope_refused = 0;
    worker.scope_keylog_len = worker.keylog.len;
    worker.scope_keylog_overflow = worker.keylog.overflow;
    worker.scope_mark = worker.disk_state.apply_mark();
    worker.scope_revision = worker.disk_revision;
    worker.scope_catalog = worker.catalog_generation;
    worker.scope_lease_next = worker.ts_lease_next;
    worker.scope_ts_frontier = worker.ts_frontier;
    worker.scope_stamped = worker.m_ts_stamped;
    worker.scope_unstamped = worker.m_ts_unstamped;
}

/// Close a command scope: a command the device made wait is undone to
/// the mark and answered `waited`, or refused where it must not wait
/// ([`refuses_when_full`]). One that cannot be undone (a record
/// overwritten in place, or a flushed prefix released, since the mark) is
/// not half kept and answered: the store fails closed, as an op the log
/// could not take does.
unsafe fn scope_end(worker: &mut WorkerState, a: Applied) -> Applied {
    if !worker.scope_waited {
        return a;
    }
    worker.scope_waited = false;
    worker.m_cmd_waits = worker.m_cmd_waits.wrapping_add(1);
    let mark = worker.scope_mark;
    if worker.disk_state.undo_to(&mark) {
        worker.disk_revision = worker.scope_revision;
        worker.catalog_generation = worker.scope_catalog;
        worker.ts_lease_next = worker.scope_lease_next;
        worker.ts_frontier = worker.scope_ts_frontier;
        worker.txn_floor = 0;
        worker.m_ts_stamped = worker.scope_stamped;
        worker.m_ts_unstamped = worker.scope_unstamped;
        worker.events.clear();
        // Its keys go with it: the command never happened.
        worker.keylog.len = worker.scope_keylog_len;
        worker.keylog.overflow = worker.scope_keylog_overflow;
        let undone = Applied::waited(worker.disk_revision);
        return match core::mem::take(&mut worker.scope_refused) {
            0 => undone,
            result => Applied {
                result,
                waited: false,
                ..undone
            },
        };
    }
    log_disk_answer(
        worker,
        b"[kvw] a command the device made wait could not be undone, QUARANTINE answer=",
    );
    worker.disk_phase = DISK_PHASE_QUARANTINED;
    Applied {
        result: types::KV_RESULT_INTERNAL,
        len: 0,
        revision: worker.disk_revision,
        paused: false,
        changed: false,
        waited: false,
        logging: false,
    }
}

/// Ask the command log's pending record on: `true` once nothing is
/// pending. A log that cannot take the record (a storage fault) stops the
/// store — the op it records is applied and must never be answered.
unsafe fn settle_log(worker: &mut WorkerState) -> bool {
    // A stopped store's log took a record it could not keep: nothing it
    // holds is ever answered as kept (the failed record is gone from the
    // log, so "nothing pending" would be a lie).
    if worker.disk_phase == DISK_PHASE_QUARANTINED {
        return false;
    }
    if !worker.clog.pending() {
        return true;
    }
    match worker.clog.settle(&mut worker.fs_storage) {
        Ok(()) => true,
        Err(e) if log_waits(e) => false,
        Err(_) => {
            log_disk_answer(
                worker,
                b"[kvw] command log append failed, QUARANTINE answer=",
            );
            worker.disk_phase = DISK_PHASE_QUARANTINED;
            false
        }
    }
}

/// The commit timestamp of the next write, 0 while no lease has ever come.
/// Above every one before it, whatever the lease says: a transaction that
/// committed here may have taken this range past its lease, and a feed takes
/// later revisions for later timestamps. Past the lease (it ran out, and the
/// next has not come) the timestamps go on one by one; they may then meet
/// another range's, which orders nothing between the two.
fn next_timestamp(worker: &mut WorkerState) -> u64 {
    let after = worker.ts_frontier + 1;
    let leased = worker.ts_lease_next.max(after);
    if worker.ts_lease_next != 0 && leased < worker.ts_lease_end {
        worker.ts_lease_next = leased + 1;
        return leased;
    }
    // Spent, so that the next one is asked for.
    worker.ts_lease_next = worker.ts_lease_end;
    if worker.ts_frontier == 0 {
        0
    } else {
        after
    }
}

/// The timestamp at or below which this store has every version it will ever
/// have, as it stands now; 0 when that cannot be said. What is not staged is
/// stamped past the frontier, and a staged write at its transaction's floor
/// or above it.
unsafe fn closed_timestamp(worker: &mut WorkerState) -> u64 {
    if worker.ts_frontier == 0 {
        return 0;
    }
    if worker.txn_floor == 0 {
        let floor = if worker.state_store == STATE_STORE_DISK {
            let store = DiskStore::new(&mut worker.disk_state, &mut worker.fs_storage);
            kv_store::txn_floor(&mut DiskMaterializer::new(store, worker.disk_revision))
        } else {
            kv_store::txn_floor(&mut worker.store)
        };
        worker.txn_floor = floor.unwrap_or(0);
    }
    worker.ts_frontier.min(worker.txn_floor.saturating_sub(1))
}

/// [`closed_timestamp`] as of `revision`, the one an answer speaks for: a
/// version the reader has yet to see may be at any later revision. A paged
/// scan answers for the revision it opened at, which the store may have left.
/// A scan whose reader named the upper bound (`bounded`) is told what is
/// closed now: the reader knows its window ends where it asked, and one that
/// only ever asks about the past would otherwise never learn of any.
unsafe fn closed_at(worker: &mut WorkerState, revision: u64, bounded: bool) -> u64 {
    if revision != 0 && revision == worker.scan_closed.0 {
        worker.scan_closed.1
    } else if bounded || revision == store_revision(worker) {
        closed_timestamp(worker)
    } else {
        0
    }
}

/// [`apply_to_store`] for one op, inside its scope.
unsafe fn apply_to_store_once(
    worker: &mut WorkerState,
    op: u8,
    identity: (u32, u32, u32),
    consistency: u8,
    head_commit_ts: u64,
    body: &[u8],
    out: &mut [u8],
) -> Applied {
    // The committed clock. `kv_store::apply` uses this as `now_ms` for
    // absolute-deadline assignment and expiry filtering, so a deadline
    // is a function of the log position that set it and never of the
    // applying node's local timer.
    let now_ms = worker.committed_now_ms;
    // Read policy. `MSG_KV_COMMAND` carries the `Consistency` byte but
    // no `read_timestamp` field, so a request asks this worker for a
    // historical revision only through the native `KV_OP_GET_AT` /
    // `KV_OP_SCAN_AT` ops, which carry it in the op body. The policy is
    // threaded through all the same, so a read timestamp in the envelope
    // would be one line here rather than a re-plumb of the engine.
    // Catalog generation (the schema generation, used by
    // relational_executor to validate a cached table name -> id
    // mapping).
    //
    // Bumped HERE, at the one place every mutation passes through,
    // rather than at the sites that happen to write catalog keys. The
    // catalog is storage-side and more than one compute graph can write
    // it, so a generation maintained by any single writer would miss
    // the others — which is precisely the case a name cache has to
    // survive.
    if catalog_mutation(op, body) {
        worker.catalog_generation = worker.catalog_generation.wrapping_add(1);
    }

    let policy = kv_store::ReadPolicy {
        consistency,
        read_timestamp: 0,
    };
    // MVCC commit-timestamp assignment. Precedence:
    // a non-zero head timestamp (stamped into the committed bytes by
    // the proposer) wins, raised past the frontier; otherwise mutating
    // commands consume the next timestamp from the in-band worker lease,
    // in log order.
    let commit_ts = if worker.clog_phase == CLOG_REPLAYING {
        // A logged op replays with exactly the timestamp it ran under.
        head_commit_ts
    } else if head_commit_ts != 0 {
        head_commit_ts.max(worker.ts_frontier + 1)
    } else if op_consumes_timestamp(op) {
        let ts = next_timestamp(worker);
        if ts != 0 {
            worker.m_ts_stamped = worker.m_ts_stamped.wrapping_add(1);
        } else {
            worker.m_ts_unstamped = worker.m_ts_unstamped.wrapping_add(1);
        }
        ts
    } else {
        0
    };
    worker.ts_frontier = worker.ts_frontier.max(commit_ts);
    if matches!(op, KV_OP_TXN_PREPARE | KV_OP_TXN_RESOLVE | KV_OP_IDEMPOTENT) {
        // It may stage an intent, or be the end of one.
        worker.txn_floor = 0;
    }
    let revision_before = store_revision(worker);
    let mut logging = false;
    // ONE semantic engine (`kv_store::apply_mat_ctx`), provider selected
    // at graph construction: the interpreter is identical on both arms —
    // only the physical materializer differs.
    let (id_tenant, id_database, id_keyspace) = identity;
    let (mut result, mut len, revision) = if kv_store::kv_chunks::is_chunk_keyspace(id_keyspace) {
        // The store's own chunk records: only the chunk ops, which bind
        // these identities themselves, write or read them.
        let rev = if worker.state_store == STATE_STORE_DISK {
            worker.disk_revision
        } else {
            worker.store.revision
        };
        (types::KV_RESULT_RESERVED, 0, rev)
    } else if worker.state_store == STATE_STORE_DISK {
        let agains0 = worker.fs_storage.agains();
        let store = DiskStore::new(&mut worker.disk_state, &mut worker.fs_storage);
        let mut mat = DiskMaterializer::new(store, worker.disk_revision);
        mat.flush_wanted = worker.disk_flush_wanted;
        mat.set_key_identity(id_tenant, id_database, id_keyspace);
        mat.set_commit_ts(commit_ts);
        worker.events.clear();
        if worker.mutations_out >= 0 {
            mat.events = Some(&mut worker.events);
        }
        if worker.keylog.on {
            mat.keylog = Some(&mut worker.keylog);
        }
        let mem_before = mat.store.state.mem_count as usize;
        let (r, n) = kv_store::apply_mat_ctx(&mut mat, op, body, out, now_ms, policy);
        let mem_after = mat.store.state.mem_count as usize;
        worker.disk_revision = mat.revision;
        worker.disk_flush_wanted = mat.flush_wanted;
        // Latch both outcome flags before any `worker` field is touched
        // again: `mat` mutably borrows `worker.disk_state`, so reading
        // them up front is what releases the borrow.
        let mat_backpressure = mat.backpressure;
        let mat_fault = mat.fault;
        let mat_reply_revision = mat.reply_revision;
        // A transaction it wrote for may have committed later than the
        // command's own timestamp.
        worker.ts_frontier = worker.ts_frontier.max(mat.commit_ts());
        if r == KV_RESULT_PAUSED {
            if mat_reply_revision == worker.disk_revision {
                worker.scan_closed = (mat_reply_revision, closed_timestamp(worker));
            }
            return Applied {
                result: r,
                len: 0,
                revision: worker.disk_revision,
                paused: true,
                changed: false,
                waited: false,
                logging: false,
            };
        }
        if mat_backpressure || (mat_fault && worker.fs_storage.agains() != agains0) {
            // The device, or a memtable without room for all the op adds,
            // makes it wait: nothing of it stands. The scope undoes what
            // the command did around it (`scope_end`) and the caller
            // applies it again later.
            if mat_backpressure {
                worker.disk_flush_wanted = true;
                if refuses_when_full(worker) {
                    worker.scope_refused = types::KV_RESULT_QUOTA;
                }
            }
            worker.scope_waited = true;
            return Applied::waited(worker.disk_revision);
        }
        // An op wrote more versions than its bound said it could:
        // admission lets such an op meet a full memtable, be undone and
        // wait. Said, and counted, every time.
        if let Some(bound) = kv_store::write_bound(op, body) {
            let wrote = mem_after.saturating_sub(mem_before);
            if mem_after >= mem_before && wrote > bound {
                worker.m_write_bound_exceeded = worker.m_write_bound_exceeded.wrapping_add(1);
                let mut buf = [0u8; 80];
                let mut n = write_prefix(&mut buf, 0, b"[kvw] write bound exceeded op=");
                n = write_dec(&mut buf, n, u64::from(op));
                n = write_prefix(&mut buf, n, b" wrote=");
                n = write_dec(&mut buf, n, wrote as u64);
                n = write_prefix(&mut buf, n, b" bound=");
                n = write_dec(&mut buf, n, bound as u64);
                log_line(worker, &buf, n);
            }
        }
        if mat_fault {
            // In-command storage fault, from `DiskMaterializer::
            // make_room` — a flush/compact driven synchronously by a
            // write that found the memtable FULL (512), entirely
            // separate from `disk_maintenance`'s watermark flush (384).
            // This command still answers (KV_RESULT_INTERNAL from the
            // engine); the question is what happens to the store.
            //
            // Quarantining unconditionally here would silently bypass
            // the whole `DISK_HARD_FAULT_BUDGET` and never touch a
            // counter — one transient device refusal would kill the
            // store with no trace. Same rules as maintenance apply:
            // transient is patience, hard faults spend the budget,
            // and either way it is counted.
            worker.disk_cmd_flush_faults = worker.disk_cmd_flush_faults.wrapping_add(1);
            degraded(worker);
            if !worker.fs_storage.last_was_transient() {
                worker.disk_hard_faults = worker.disk_hard_faults.saturating_add(1);
                if worker.disk_hard_faults >= DISK_HARD_FAULT_BUDGET {
                    log_disk_answer(worker, b"[kvw] disk QUARANTINE cmd-flush answer=");
                    worker.disk_phase = DISK_PHASE_QUARANTINED;
                }
            }
        }
        // A historical read answers as-of the revision it pinned, not
        // the one the engine has reached since.
        let as_of = if mat_reply_revision != 0 {
            mat_reply_revision
        } else {
            worker.disk_revision
        };
        (r, n, as_of)
    } else {
        worker
            .store
            .set_key_identity(id_tenant, id_database, id_keyspace);
        worker.store.set_commit_ts(commit_ts);
        worker.store.events.clear();
        worker.store.journaling = worker.mutations_out >= 0;
        let (r, n) = kv_store::apply_mat_ctx(&mut worker.store, op, body, out, now_ms, policy);
        worker.ts_frontier = worker.ts_frontier.max(worker.store.commit_ts());
        (r, n, worker.store.revision)
    };
    // The worker's own log, when nothing orders it: the op is durable
    // before anyone is answered. A log that cannot take it stops the
    // store — an answer the log does not hold would be undone by a crash.
    if worker.clog_phase == CLOG_LIVE && !request_only_reads(op, body) {
        let rec = command_log::Record {
            commit_ts,
            now_ms,
            identity,
            consistency,
            op,
            room: out.len() as u32,
            body,
        };
        let durable_now = !worker.clog_defer && !worker.batching;
        let frozen = worker.disk_state.last_freeze();
        let appended = worker
            .clog
            .append(&mut worker.fs_storage, &rec, frozen, durable_now);
        match appended {
            // Taken. `Pending`: the log finishes it on later steps; the op
            // stands, and its answer waits for the log.
            Ok(()) | Err(command_log::LogError::Pending) => {
                logging = appended.is_err();
                worker.clog_appends = worker.clog_appends.wrapping_add(1);
                worker.batch_open |= worker.batching;
                logged_through(worker, worker.clog.last_index());
            }
            // Not taken, for now: undone and asked again. A flush is what
            // frees a full log.
            Err(command_log::LogError::Busy | command_log::LogError::Full) => {
                worker.disk_flush_wanted |= worker.disk_state.flush_due();
                worker.scope_waited = true;
                return Applied::waited(worker.disk_revision);
            }
            Err(command_log::LogError::Storage(
                kv_store::disk_store::run_storage::StorageError::NoSpace,
            )) => {
                worker.scope_waited = true;
                worker.scope_refused = types::KV_RESULT_QUOTA;
                return Applied::waited(worker.disk_revision);
            }
            Err(_) => {
                log_disk_answer(
                    worker,
                    b"[kvw] command log append failed, QUARANTINE answer=",
                );
                worker.disk_phase = DISK_PHASE_QUARANTINED;
                result = types::KV_RESULT_INTERNAL;
                len = 0;
            }
        }
    }
    // Single chokepoint: every command reaching the store is applied here.
    worker.m_applied = worker.m_applied.wrapping_add(1);
    // An etcd Compact is a committed command: it authorizes reclaiming
    // history below its revision, exactly as a committed GC floor does.
    if op == KV_OP_COMPACT && result == KV_RESULT_OK && body.len() >= 8 {
        let mut b = [0u8; 8];
        b.copy_from_slice(&body[..8]);
        let rev = u64::from_le_bytes(b);
        if rev > worker.gc_committed_floor {
            worker.gc_committed_floor = rev;
            worker.gc_floor_commits = worker.gc_floor_commits.wrapping_add(1);
        }
    }
    Applied {
        result,
        len,
        revision,
        paused: false,
        changed: store_revision(worker) != revision_before,
        waited: false,
        logging,
    }
}

/// TEST ONLY (`fault_slow_write_ms`): whether the write command at the
/// channel head (`cmd`) is one the slow device keeps
/// waiting now. Each write that reaches the head is counted once; one in
/// `fault_slow_write_every` waits `fault_slow_write_ms` there, unapplied.
unsafe fn slow_write_waits(worker: &mut WorkerState, cmd: &[u8]) -> bool {
    if worker.fault_slow_write_ms == 0 || worker.syscalls.is_null() {
        return false;
    }
    let Some(head) = lwire::KvCommandHead::decode(cmd) else {
        return false;
    };
    if op_only_reads(head.op) {
        return false;
    }
    let now = dev_millis(&*worker.syscalls);
    if !worker.slow_seen || head.corr_id != worker.slow_corr {
        worker.slow_seen = true;
        worker.slow_corr = head.corr_id;
        worker.slow_count = worker.slow_count.wrapping_add(1);
        let every = worker.fault_slow_write_every.max(1);
        worker.slow_until_ms = if worker.slow_count.is_multiple_of(every) {
            now.saturating_add(u64::from(worker.fault_slow_write_ms))
        } else {
            0
        };
    }
    now < worker.slow_until_ms
}

/// Tell the router, at most once per `KV_WORKING_INTERVAL_MS`, that a
/// command it sent here is still being worked on (`MSG_KV_WORKING`): one
/// still waits at the command channel's head after this step's drain — the
/// device made it wait, its reply waits for the command log, the store is
/// making room for it, or the step's budget ran out before it — or a paused
/// walk is held. Commands are taken in channel order and each one taken is
/// answered (a paused walk from the hold slot), so the router keeps every
/// direct op it routed here in flight rather than answering it fail-closed
/// for being slow. A worker that has stopped says nothing, and the router's
/// deadline answers its commands — and so does a quarantined disk store:
/// it never serves again, and the commands at its head are no one's work.
unsafe fn say_working(worker: &mut WorkerState) {
    let sys_ptr = worker.syscalls;
    if sys_ptr.is_null() || worker.responses_out < 0 {
        return;
    }
    if worker.state_store == STATE_STORE_DISK && worker.disk_phase == DISK_PHASE_QUARANTINED {
        return;
    }
    let sys = &*sys_ptr;
    let now = dev_millis(sys);
    // Until the interval has passed, whether a command still waits is
    // known only from the last time it was looked at.
    if now.wrapping_sub(worker.working_said_ms) < lwire::KV_WORKING_INTERVAL_MS {
        return;
    }
    worker.working_owed = false;
    let mut frame = [0u8; ENVELOPE_HDR + SCRATCH_BUF_SIZE];
    let handle = worker.commands_in;
    let mut head = match worker
        .commands_inbox
        .peek(&mut Chan { sys, handle }, &mut frame)
    {
        Some((MSG_KV_COMMAND, len)) => {
            lwire::KvCommandHead::decode(&frame[ENVELOPE_HDR..ENVELOPE_HDR + len])
        }
        _ => None,
    };
    if head.is_none() {
        // Or the write a committed entry carries.
        let handle = worker.committed_in;
        if let Some((wire::MSG_COMMITTED_ENTRY, len)) = worker
            .committed_inbox
            .peek(&mut Chan { sys, handle }, &mut frame)
        {
            let entry =
                replica_facade::CommittedEntry::decode(&frame[ENVELOPE_HDR..ENVELOPE_HDR + len]);
            if let Some(lwire::Entry::Command(cmd)) = entry.map(|e| lwire::strip_entry(e.command)) {
                head = lwire::KvCommandHead::decode(cmd);
            }
        }
    }
    let held = if worker.held_active {
        lwire::KvCommandHead::decode(&worker.held_frame[..worker.held_len as usize])
    } else {
        None
    };
    let (kpg, corr) = match head.or(held) {
        _ if worker.batch_open => (worker.batch_kpg, worker.batch_corr),
        Some(cmd) => (cmd.kpg_id, cmd.corr_id),
        None => return,
    };
    worker.working_owed = true;
    let mut env = [0u8; ENVELOPE_HDR + lwire::KV_WORKING_LEN];
    env[0] = MSG_KV_WORKING;
    env[1] = lwire::KV_WORKING_LEN as u8;
    env[3..5].copy_from_slice(&kpg.to_le_bytes());
    env[5..13].copy_from_slice(&corr.to_le_bytes());
    if (sys.channel_write)(worker.responses_out, env.as_mut_ptr(), env.len()) == env.len() as i32 {
        worker.working_said_ms = now;
    }
}

/// Keep a paused command's frame for re-application. One slot: the
/// drain refuses to admit a second pausable command while it is
/// occupied (see [`drain_commands`]), so occupancy is never a race.
unsafe fn hold_command(worker: &mut WorkerState, cmd: &[u8]) {
    // A frame that does not fit cannot be held; the caller's page
    // request times out upstream and is re-issued (the provider may
    // have parked a page prefix before the refusal — harmless, since a
    // re-issue with the same window and cursor reclaims it). Bounded
    // by construction: the only pausable op carries two user keys and
    // four integers.
    if cmd.len() > HELD_FRAME_MAX {
        worker.m_scan_hold_refusals = worker.m_scan_hold_refusals.wrapping_add(1);
        return;
    }
    worker.held_frame[..cmd.len()].copy_from_slice(cmd);
    worker.held_len = cmd.len() as u16;
    worker.held_active = true;
    worker.m_scan_pauses = worker.m_scan_pauses.wrapping_add(1);
}

/// The command at the channel head (`cand`, its payload, peeked whole) is
/// pausable and the slot is taken: consume it if it is the held request
/// re-issued (identical but for `corr_id`), replacing the held identity.
/// Otherwise leave it.
unsafe fn adopt_retry(worker: &mut WorkerState, cand: &[u8]) -> bool {
    const CORR: core::ops::Range<usize> = 0..8;
    let held_len = worker.held_len as usize;
    let held = &worker.held_frame[..held_len];
    if cand.len() != held_len || cand[CORR.end..] != held[CORR.end..] {
        return false;
    }
    // Consume it (header + payload) and adopt its correlation.
    let sys = &*worker.syscalls;
    let handle = worker.commands_in;
    let mut sink = [0u8; ENVELOPE_HDR + HELD_FRAME_MAX];
    if !worker
        .commands_inbox
        .take(&mut Chan { sys, handle }, held_len, &mut sink)
    {
        return false;
    }
    worker.held_frame[CORR].copy_from_slice(&cand[CORR]);
    worker.m_scan_retries_adopted = worker.m_scan_retries_adopted.wrapping_add(1);
    true
}

/// Re-apply the held command — one bounded slice of its walk per
/// step. Runs at the head of every drain, before any fresh command, so
/// a paused scan is never starved by the queue behind it, and other
/// commands keep flowing between its slices (replies correlate by
/// `corr_id`; nothing upstream assumes reply order).
unsafe fn drive_held_command(worker: &mut WorkerState) -> bool {
    if !worker.held_active || !store_serving(worker) {
        return false;
    }
    let len = worker.held_len as usize;
    let mut frame = [0u8; HELD_FRAME_MAX];
    frame[..len].copy_from_slice(&worker.held_frame[..len]);
    match apply_command_frame(worker, &frame[..len]) {
        // Still paging, or the device made this slice wait: held, and
        // re-driven next step.
        CmdOutcome::Paused | CmdOutcome::Waited => {}
        CmdOutcome::Answered(_) | CmdOutcome::Refused => {
            worker.held_active = false;
        }
    }
    true
}

/// Is `frame` (the whole envelope at the head of `commands`, peeked) a
/// command that may pause? While a paused command is held, its successor
/// of the same kind stays on the channel — the channel is the spill
/// buffer — until the slot frees. Every other frame is admitted.
fn frame_is_pausable(frame: &[u8]) -> bool {
    frame.first() == Some(&MSG_KV_COMMAND)
        && frame
            .get(ENVELOPE_HDR..)
            .and_then(lwire::KvCommandHead::decode)
            .is_some_and(|h| h.op == KV_OP_SCAN_VERSIONS)
}

/// Is `cmd`, a command at the head of its channel, admitted ([`admit`])?
/// Anything but a well-formed write passes: it is read and handled, or
/// refused, as before.
unsafe fn command_admitted(worker: &mut WorkerState, cmd: &[u8]) -> bool {
    // The memory store admits everything, and a read needs no room.
    if worker.state_store != STATE_STORE_DISK {
        return true;
    }
    let Some(head) = lwire::KvCommandHead::decode(cmd) else {
        return true;
    };
    let body_off = lwire::KvCommandHead::LEN;
    let body = cmd
        .get(body_off..body_off + head.body_len as usize)
        .unwrap_or(&[]);
    admit(worker, head.op, body)
}

/// Emit `MSG_WATCH_EVENT` for the just-applied mutation, if any: one
/// per PUT, one per key a DELETE removed. Wire shape
/// (`modules/common/wire.rs::MSG_WATCH_EVENT`):
///
///   `[kpg_id:u16 LE][revision:u64 LE][op:u8]
///    [key_len:u16 LE][key…][value_len:u16 LE][value…]`
///
/// `op` is the inbound `KV_OP_*` byte verbatim — `watch_registry`
/// translates it into the `WATCH_EVENT_*` filter taxonomy. Keeping
/// the worker's op byte avoids a redundant remap that would have to
/// stay in lockstep with the registry's matcher.
unsafe fn emit_watch_event(
    worker: &mut WorkerState,
    op: u8,
    kpg_id: u16,
    result: u8,
    revision: u64,
    cmd_body: &[u8],
    result_body: &[u8],
) {
    let success = matches!(
        result,
        KV_RESULT_OK | KV_RESULT_INTEGER | KV_RESULT_KVS | KV_RESULT_ETCD_TXN
    );
    if !success {
        return;
    }
    match op {
        // etcd's Txn: each write of the branch that ran, as its own op
        // would have emitted it (nested transactions recurse).
        KV_OP_ETCD_TXN => emit_txn_events(worker, kpg_id, revision, cmd_body, result_body),
        // etcd's DeleteRange: the answer lists the deleted keys
        // (`[deleted:u64][more:u8][n:u16]` + KVS entries); one DELETE
        // event per key, as KV_OP_DELETE emits them.
        // etcd's DeleteRange, and a lease's keys deleted with the lease.
        KV_OP_DELETE_META | KV_OP_LEASE_REVOKE => {
            if result_body.len() < 11 {
                return;
            }
            let deleted = u64::from_le_bytes([
                result_body[0],
                result_body[1],
                result_body[2],
                result_body[3],
                result_body[4],
                result_body[5],
                result_body[6],
                result_body[7],
            ]);
            if deleted == 0 {
                return;
            }
            let n = u16::from_le_bytes([result_body[9], result_body[10]]) as usize;
            let mut p = 11usize;
            for _ in 0..n {
                if p + 2 > result_body.len() {
                    return;
                }
                let kl = u16::from_le_bytes([result_body[p], result_body[p + 1]]) as usize;
                let vat = p + 2 + kl;
                if vat + 4 > result_body.len() {
                    return;
                }
                let vl = u32::from_le_bytes([
                    result_body[vat],
                    result_body[vat + 1],
                    result_body[vat + 2],
                    result_body[vat + 3],
                ]) as usize;
                // Emitted as a plain DELETE, the op the registry's filter
                // taxonomy knows.
                emit_one_event(
                    worker,
                    kpg_id,
                    revision,
                    KV_OP_DELETE,
                    &result_body[p + 2..vat],
                    &[],
                );
                p = vat + 4 + vl + 32;
            }
        }
        // A manifest PUT has a PUT's body; its event keeps its op, so a
        // watcher knows the value is a large value's manifest.
        KV_OP_PUT | types::KV_OP_PUT_MANIFEST => {
            // PUT body: [key_len:u16 LE][key…][value_len:u32 LE][value…]
            //           [put_flags:u8][expiry_ms:u64 LE]
            if cmd_body.len() < 2 {
                return;
            }
            let key_len = u16::from_le_bytes([cmd_body[0], cmd_body[1]]) as usize;
            if 2 + key_len + 4 > cmd_body.len() {
                return;
            }
            let key = &cmd_body[2..2 + key_len];
            let vlen_off = 2 + key_len;
            let value_len = u32::from_le_bytes([
                cmd_body[vlen_off],
                cmd_body[vlen_off + 1],
                cmd_body[vlen_off + 2],
                cmd_body[vlen_off + 3],
            ]) as usize;
            let value_off = vlen_off + 4;
            if value_off + value_len > cmd_body.len() {
                return;
            }
            emit_one_event(
                worker,
                kpg_id,
                revision,
                op,
                key,
                &cmd_body[value_off..value_off + value_len],
            );
        }
        KV_OP_DELETE => {
            // DELETE body: [key_count:u16 LE] then per key
            // [key_len:u16 LE][key…] (types.rs). The reply's INTEGER is
            // how many existed: a delete of nothing is no event (etcd
            // emits DELETE only for a key that was there).
            let deleted = if result == KV_RESULT_INTEGER && result_body.len() >= 8 {
                i64::from_le_bytes([
                    result_body[0],
                    result_body[1],
                    result_body[2],
                    result_body[3],
                    result_body[4],
                    result_body[5],
                    result_body[6],
                    result_body[7],
                ])
            } else {
                1
            };
            if deleted <= 0 || cmd_body.len() < 2 {
                return;
            }
            let count = u16::from_le_bytes([cmd_body[0], cmd_body[1]]) as usize;
            let mut p = 2;
            for _ in 0..count {
                if p + 2 > cmd_body.len() {
                    return;
                }
                let kl = u16::from_le_bytes([cmd_body[p], cmd_body[p + 1]]) as usize;
                p += 2;
                if p + kl > cmd_body.len() {
                    return;
                }
                emit_one_event(worker, kpg_id, revision, op, &cmd_body[p..p + kl], &[]);
                p += kl;
            }
        }
        _ => {}
    }
}

/// The watch events of a `KV_OP_ETCD_TXN`: the compares are skipped, the
/// branch the answer says ran is walked op by op beside its per-op
/// answers (types.rs), and each op emits as it would alone.
unsafe fn emit_txn_events(
    worker: &mut WorkerState,
    kpg_id: u16,
    revision: u64,
    body: &[u8],
    result: &[u8],
) {
    let rd16 = |b: &[u8], at: usize| {
        b.get(at..at + 2)
            .map(|x| u16::from_le_bytes([x[0], x[1]]) as usize)
    };
    let rd32 = |b: &[u8], at: usize| {
        b.get(at..at + 4)
            .map(|x| u32::from_le_bytes([x[0], x[1], x[2], x[3]]) as usize)
    };
    let (Some(&succeeded), Some(&count)) = (result.first(), result.get(1)) else {
        return;
    };
    let Some(&ncmp) = body.first() else {
        return;
    };
    let mut off = 1usize;
    for _ in 0..ncmp {
        // [target][result][key_len][key][end_len][end][operand:8][vlen:4][value]
        off += 2;
        let Some(kl) = rd16(body, off) else { return };
        off += 2 + kl;
        let Some(el) = rd16(body, off) else { return };
        off += 2 + el + 8;
        let Some(vl) = rd32(body, off) else { return };
        off += 4 + vl;
    }
    // The `then` branch, then (when it did not run) the `else` branch.
    let skip_branch = |off: &mut usize| -> Option<()> {
        let n = *body.get(*off)?;
        *off += 1;
        for _ in 0..n {
            let len = rd32(body, *off + 1)?;
            *off += 5 + len;
        }
        Some(())
    };
    if succeeded == 0 && skip_branch(&mut off).is_none() {
        return;
    }
    let Some(&n) = body.get(off) else { return };
    off += 1;
    let mut rat = 2usize;
    for _ in 0..n.min(count) {
        let (Some(&kind), Some(len)) = (body.get(off), rd32(body, off + 1)) else {
            return;
        };
        let (Some(&r), Some(rlen)) = (result.get(rat + 1), rd32(result, rat + 2)) else {
            return;
        };
        let (Some(op_body), Some(op_result)) = (
            body.get(off + 5..off + 5 + len),
            result.get(rat + 6..rat + 6 + rlen),
        ) else {
            return;
        };
        let op = match kind {
            2 => KV_OP_PUT,
            3 => KV_OP_DELETE_META,
            4 => KV_OP_ETCD_TXN,
            _ => 0,
        };
        if op != 0 {
            emit_watch_event(worker, op, kpg_id, r, revision, op_body, op_result);
        }
        off += 5 + len;
        rat += 6 + rlen;
    }
}

/// The `MSG_WATCH_EVENT`s of one command's journal ([`EventJournal`]),
/// each with its metadata tail: `[create:8][version:8][lease:8][prev:1]`
/// and, when `prev` is not 0 (2: its value is a manifest), the replaced
/// version
/// `[pvlen:2][pvalue][pcreate:8][pmod:8][pversion:8][please:8]`. A put
/// that created its key names this revision as its create revision.
unsafe fn emit_journal(worker: &mut WorkerState, kpg_id: u16, revision: u64, disk: bool) {
    let sys = worker.syscalls;
    if sys.is_null() {
        return;
    }
    let chan = worker.mutations_out;
    let journal = if disk {
        &worker.events
    } else {
        &worker.store.events
    };
    let j = &journal.buf[..journal.len.min(journal.buf.len())];
    let scratch = &mut worker.event_buf;
    let rd16 = |at: usize| -> Option<usize> {
        Some(u16::from_le_bytes([*j.get(at)?, *j.get(at + 1)?]) as usize)
    };
    let mut at = 0usize;
    while at < j.len() {
        let Some(klen) = rd16(at + 1) else { return };
        let Some(vlen) = rd16(at + 3 + klen) else {
            return;
        };
        let meta_at = at + 5 + klen + vlen;
        let Some(&has_prev) = j.get(meta_at + 24) else {
            return;
        };
        let mut end = meta_at + 25;
        if has_prev != 0 {
            let Some(pvlen) = rd16(end) else { return };
            end += 2 + pvlen + 32;
        }
        if end > j.len() {
            return;
        }
        // [kpg:2][rev:8] + the entry from its op byte on.
        let entry = &j[at..end];
        let payload_len = 2 + 8 + entry.len();
        let total = 3 + payload_len;
        if payload_len <= u16::MAX as usize && total <= scratch.len() {
            let b = &mut scratch[..total];
            b[0] = MSG_WATCH_EVENT;
            b[1..3].copy_from_slice(&(payload_len as u16).to_le_bytes());
            b[3..5].copy_from_slice(&kpg_id.to_le_bytes());
            b[5..13].copy_from_slice(&revision.to_le_bytes());
            b[13..].copy_from_slice(entry);
            // A put that created its key: its create revision is this one.
            let c = 13 + (meta_at - at);
            if b[c..c + 8] == [0; 8] && entry[0] == KV_OP_PUT {
                b[c..c + 8].copy_from_slice(&revision.to_le_bytes());
            }
            send_event(
                &*sys,
                chan,
                (
                    &mut worker.ev_out,
                    &mut worker.ev_out_len,
                    worker.batch_open,
                ),
                &scratch[..total],
            );
        }
        at = end;
    }
}

/// What waits for room on `mutations_out`: every event one command can
/// journal, framed (an entry is at least 30 bytes and its frame adds 13).
const EVENTS_OF_ONE_COMMAND: usize = 2 * kv_store::JOURNAL_BYTES;
const EVENTS_OUT_BYTES: usize = EVENTS_OF_ONE_COMMAND + kv_store::JOURNAL_BYTES;
/// What waits for room on `responses`, or for a batch's sync.
const REPLY_STASH_BYTES: usize = 3 * SCRATCH_BUF_SIZE;

/// Send one event envelope, or keep it (`held`: its command's log record is
/// not durable yet) behind those already kept ([`flush_events`]).
unsafe fn send_event(
    sys: &SyscallTable,
    chan: i32,
    (out, len, held): (&mut [u8; EVENTS_OUT_BYTES], &mut usize, bool),
    envelope: &[u8],
) {
    if chan < 0
        || (*len == 0
            && !held
            && (sys.channel_write)(chan, envelope.as_ptr(), envelope.len())
                == envelope.len() as i32)
    {
        return;
    }
    if let Some(d) = out.get_mut(*len..*len + envelope.len()) {
        d.copy_from_slice(envelope);
        *len += envelope.len();
    } else {
        debug_assert!(false, "one command's events outgrew EVENTS_OUT_BYTES");
    }
}

/// Send the events that wait. `false` while some still do: nothing that
/// could change the store runs meanwhile, so a watcher misses none of them
/// however slowly they are taken.
unsafe fn flush_events(worker: &mut WorkerState) -> bool {
    while worker.ev_out_at < worker.ev_out_len {
        let sys = &*worker.syscalls;
        let left = &worker.ev_out[worker.ev_out_at..worker.ev_out_len];
        let envelope = first_envelope(left);
        if (sys.channel_write)(worker.mutations_out, envelope.as_ptr(), envelope.len())
            != envelope.len() as i32
        {
            return false;
        }
        worker.ev_out_at += envelope.len();
    }
    worker.ev_out_at = 0;
    worker.ev_out_len = 0;
    true
}

/// One `MSG_WATCH_EVENT` envelope on `mutations_out`.
unsafe fn emit_one_event(
    worker: &mut WorkerState,
    kpg_id: u16,
    revision: u64,
    event_op: u8,
    key: &[u8],
    value: &[u8],
) {
    // Cap key+value at u16::MAX (wire-format ceiling); watch_hub also
    // bounds the stored key length, so anything larger would be silently
    // dropped by the registry. Better to skip-and-account than spam an
    // oversize envelope no consumer can accept.
    if key.len() > u16::MAX as usize || value.len() > u16::MAX as usize {
        return;
    }
    // Envelope: [head:3][kpg:2][rev:8][op:1][klen:2][k][vlen:2][v]
    let payload_len = 2 + 8 + 1 + 2 + key.len() + 2 + value.len();
    let total = 3 + payload_len;
    if total > worker.scratch.len() || payload_len > u16::MAX as usize {
        return;
    }
    let buf = &mut worker.scratch[..total];
    buf[0] = MSG_WATCH_EVENT;
    buf[1] = (payload_len & 0xFF) as u8;
    buf[2] = ((payload_len >> 8) & 0xFF) as u8;
    let mut p = 3;
    buf[p..p + 2].copy_from_slice(&kpg_id.to_le_bytes());
    p += 2;
    buf[p..p + 8].copy_from_slice(&revision.to_le_bytes());
    p += 8;
    buf[p] = event_op;
    p += 1;
    buf[p..p + 2].copy_from_slice(&(key.len() as u16).to_le_bytes());
    p += 2;
    buf[p..p + key.len()].copy_from_slice(key);
    p += key.len();
    buf[p..p + 2].copy_from_slice(&(value.len() as u16).to_le_bytes());
    p += 2;
    buf[p..p + value.len()].copy_from_slice(value);

    let sys = worker.syscalls;
    if sys.is_null() {
        return;
    }
    send_event(
        &*sys,
        worker.mutations_out,
        (
            &mut worker.ev_out,
            &mut worker.ev_out_len,
            worker.batch_open,
        ),
        &worker.scratch[..total],
    );
}

/// The two relational CATALOG keyspaces.
///
/// **Byte-identical to `relational::KS_RELATIONAL_CATALOG` and
/// `KS_RELATIONAL_CATALOG_NAME` by requirement.** Inlined rather than
/// mounted: this worker is the one semantic KV state machine and knows
/// nothing else about the relational layer, and `#[path]`-mounting
/// `relational.rs` for two integers would pull its whole dependency
/// tree into a module that must stay model-agnostic.
/// `tests/contract_relational.rs` asserts they agree, so the
/// duplication cannot drift silently.
const KS_RELATIONAL_CATALOG: u32 = 0x8000_0001;
const KS_RELATIONAL_CATALOG_NAME: u32 = 0x8000_0007;

/// Does this command mutate a relational CATALOG keyspace?
///
/// Body layouts are PER-OPCODE, and two traps sit in them:
///
/// - The command body carries the user key only: `internal_key`'s
///   tenant|database|keyspace prefix is added by the STORE, so the
///   keyspace is read from the key itself, never from bytes 8..12 of a
///   composed key.
/// - DELETE is count-prefixed multi-key (`[count:u16][key_len:u16]
///   [key]…`, redis DEL is variadic): read as `[key_len:u16][key…]` a DROP
///   TABLE's catalog deletes would parse the count as a key length and
///   never match, so CREATE would bump the generation and DROP would not.
///
/// So: single-key ops check their one key; DELETE walks its list; and
/// ops whose bodies this function does not model (the TXN family, MSET,
/// FLUSH) count as catalog mutations UNCONDITIONALLY. That errs in the
/// only safe direction — a spurious bump makes a compute-side cache
/// revalidate, which costs one lookup, while a missed bump serves a
/// stale table id, which is a wrong answer. INSERTs travel as TXN and
/// therefore bump spuriously; the cache still wins on consecutive
/// reads, and correctness never depends on this function being clever.
///
/// The keyspace sits at bytes 0..4 BE of each key (`sql_exec::kv_key`:
/// `[keyspace:u32 BE][body…]`). A non-relational caller's key can
/// start with these bytes by chance; same safe direction.
fn catalog_mutation(op: u8, body: &[u8]) -> bool {
    fn key_hits(key: &[u8]) -> bool {
        if key.len() < 4 {
            return false;
        }
        let ks = u32::from_be_bytes([key[0], key[1], key[2], key[3]]);
        ks == KS_RELATIONAL_CATALOG || ks == KS_RELATIONAL_CATALOG_NAME
    }
    match op {
        KV_OP_PUT | KV_OP_CAS | KV_OP_INCR | KV_OP_DECR | KV_OP_APPEND | KV_OP_PREPEND => {
            if body.len() < 2 {
                return false;
            }
            let n = u16::from_le_bytes([body[0], body[1]]) as usize;
            body.get(2..2 + n).is_some_and(key_hits)
        }
        KV_OP_DELETE => {
            if body.len() < 2 {
                return false;
            }
            let count = u16::from_le_bytes([body[0], body[1]]) as usize;
            let mut at = 2;
            for _ in 0..count.min(64) {
                let Some(l) = body.get(at..at + 2) else {
                    return false;
                };
                let n = u16::from_le_bytes([l[0], l[1]]) as usize;
                let Some(key) = body.get(at + 2..at + 2 + n) else {
                    return false;
                };
                if key_hits(key) {
                    return true;
                }
                at += 2 + n;
            }
            false
        }
        // Opaque multi-op bodies: assume the worst, safely.
        KV_OP_MSET | KV_OP_FLUSH | KV_OP_TXN | KV_OP_TXN_PREPARE | KV_OP_TXN_RESOLVE
        | KV_OP_TXN_RECORD => true,
        _ => false,
    }
}

// ── Fluxor's store: the storage.object / storage.namespace provider ──
//
// The `kv_state_worker_store` build (feature `store_provider`) serves
// fluxor's store contracts over this worker's store, in the calling
// module's provider call (`modules/common/store_provider.rs`): a graph
// whose store is lattice's reaches it by contract, as it reached the host
// store. The role is a disk worker's (a change feed needs the history only
// the disk provider keeps). A single-node worker answers a write in the
// call; a worker whose commands consensus orders (`sweep_wrap` 1) is one
// replica of a replicated store, and proposes a write on `prov_out`
// (wired to consensus's proposals) and answers it once it has applied
// here (`common/origin.rs`). Any other configuration provides nothing,
// and says so.

/// The provider's buffers: a request or event; a store answer; an answer
/// expanded (the largest object, 3 MiB, and its page); one pump's changes.
#[cfg(feature = "store_provider")]
const PROVIDER_REQ: usize = store_provider::REQ_MIN;
#[cfg(feature = "store_provider")]
const PROVIDER_ANS: usize = 65536;
#[cfg(feature = "store_provider")]
const PROVIDER_CACHE: usize = (4 << 20) + 65536;
/// The change log's bytes when the `store_change_log` param names none.
#[cfg(feature = "store_provider")]
const PROVIDER_LOG: usize = store_provider::CHANGE_LOG_DEFAULT;
/// Heap held back for the subscription registry's pages beyond the
/// declared demand (`heap_per_demand` adds that to the instance's heap).
#[cfg(feature = "store_provider")]
const REGISTRY_RESERVE: usize = 64 * 1024;
/// One host store log record: the largest object (3 MiB) and its key
/// (3 MiB + 4 KiB).
#[cfg(feature = "store_provider")]
const IMPORT_RECORD_MAX: usize = 3149824;
#[cfg(feature = "store_provider")]
const IMPORT_NONE: u8 = 0;
#[cfg(feature = "store_provider")]
const IMPORT_CHECK: u8 = 1;
#[cfg(feature = "store_provider")]
const IMPORT_RUN: u8 = 2;
/// Host log records one step imports.
#[cfg(feature = "store_provider")]
const IMPORT_PER_STEP: u32 = 64;
/// The provider's state, rounded so the buffers carved after it start on
/// the allocator's 16-byte grain.
#[cfg(feature = "store_provider")]
const PROVIDER_STATE: usize = core::mem::size_of::<store_provider::Provider>().next_multiple_of(16);
/// The provider and its buffers: one allocation (`provider_new`), the
/// import's record added to it when there is a host log to import.
#[cfg(feature = "store_provider")]
const PROVIDER_HEAP: usize = PROVIDER_STATE + PROVIDER_REQ + PROVIDER_ANS + PROVIDER_CACHE;
/// The heap: the provider's allocation, the command log's, and the
/// allocator's rounding.
#[cfg(feature = "store_provider")]
const ARENA_BYTES: usize =
    PROVIDER_HEAP + PROVIDER_LOG + REGISTRY_RESERVE + IMPORT_RECORD_MAX + CLOG_ARENA + 64 * 1024;
/// Without the provider, the heap is the command log's (when it is on).
#[cfg(not(feature = "store_provider"))]
const ARENA_BYTES: usize = CLOG_ARENA + 16 * 1024;
fluxor_rt::module_facts! { state: WorkerState, arena: ARENA_BYTES }

/// The provider, held on the heap beside the worker's state (so a call
/// holds both at once), and its buffers.
#[cfg(feature = "store_provider")]
struct ProviderHeap {
    /// This worker serves the contracts (decided at construction).
    provides: bool,
    /// Subscribers have been started at the store's revision.
    open: bool,
    /// The last store call was refused for now (flush backpressure).
    busy: bool,
    /// A provider call is being served (its state is the call's).
    in_call: bool,
    /// Construction is not finished: the store is not yet ready (the FS
    /// provider is still coming up), and the loader calls again.
    pending: bool,
    /// The host store log import: not wanted or done, checking whether an
    /// earlier run finished it, or importing (from `import_at`).
    import_phase: u8,
    import_at: u64,
    import_n: u64,
    /// The CRC state of the log's bytes imported so far, and whether the
    /// store holds an import marker.
    import_crc: u32,
    import_marked: bool,
    /// One host log record (its key and value).
    import_buf: *mut u8,
    state: *mut store_provider::Provider,
    req: *mut u8,
    ans: *mut u8,
    cache: *mut u8,
    m_calls: u64,
    m_not_serving: u64,
    /// Calls by op class (telemetry): get, range, put, delete, list,
    /// subscribe, changes, other.
    m_ops: [u32; 8],
    m_refused: u64,
    /// `Ready` has been signalled to the scheduler (once, see `module_step`).
    signalled: bool,
    /// A call was answered `RETRY` or `IN_PROGRESS` since the worker last
    /// told its waiters to ask again (`dev_notify_waiters`, at the end of
    /// its step).
    waiters: bool,
}

/// The worker's store, as the provider applies to it: every op under the
/// flat protocol identity, exactly as a command is applied, and its
/// changes published on `mutations_out` as a command's are.
#[cfg(feature = "store_provider")]
struct WorkerBackend<'w> {
    worker: &'w mut WorkerState,
}

#[cfg(feature = "store_provider")]
impl store_provider::Backend for WorkerBackend<'_> {
    fn apply(&mut self, op: u8, body: &[u8], out: &mut [u8]) -> (u8, usize) {
        let w = &mut *self.worker;
        // SAFETY: the worker's own state and syscalls, inside a provider
        // call (no step of this module is running).
        unsafe {
            let consistency = kv_store::ReadPolicy::LATEST.consistency;
            // A write is accepted in the call: one the store has no room
            // for yet waits here while the store makes room — the flush or
            // merge driven on — and is applied once, whole ([`admit`]).
            let mut rounds = 0u32;
            let t0 = dev_micros(&*w.syscalls);
            if !close_batch(w) || !flush_events(w) {
                // Commands applied but not yet durable, which this call's
                // answer could tell of, or events still on their way.
                w.prov.busy = true;
                return (types::KV_RESULT_INTERNAL, 0);
            }
            while !admit(w, op, body) {
                if rounds >= BUSY_ROUNDS
                    || w.disk_phase != DISK_PHASE_SERVING
                    || dev_micros(&*w.syscalls).saturating_sub(t0) > BUSY_CALL_BUDGET_US
                {
                    w.prov.busy = true;
                    return (types::KV_RESULT_INTERNAL, 0);
                }
                disk_maintenance(w);
                rounds += 1;
                if w.disk_state.io_wait {
                    // The making of room waits on the device, which moves
                    // only between steps: asking again inside this call
                    // cannot help. The caller asks again.
                    w.prov.busy = true;
                    return (types::KV_RESULT_INTERNAL, 0);
                }
            }
            let a = apply_to_store(w, op, (0, 0, 0), consistency, 0, body, out);
            w.prov.busy = a.waited;
            if a.paused {
                return (KV_RESULT_PAUSED, 0);
            }
            if a.waited {
                // Undone whole: the caller asks again (IN_PROGRESS for a
                // write, RETRY for a read).
                return (types::KV_RESULT_INTERNAL, 0);
            }
            if a.changed {
                w.sweep_armed = true;
            }
            // A result no provider op expects (a refusal the contract has
            // no word for) is said here, with the op that met it.
            if !matches!(
                a.result,
                KV_RESULT_OK
                    | KV_RESULT_KVS
                    | types::KV_RESULT_TXN
                    | types::KV_RESULT_VERSIONS
                    | types::KV_RESULT_COMPACTED
                    | types::KV_RESULT_NOT_FOUND
                    | types::KV_RESULT_CAS_FAILED
            ) {
                let mut buf = [0u8; 64];
                let mut n = write_prefix(&mut buf, 0, b"[kvw] store op=");
                n = write_dec(&mut buf, n, u64::from(op));
                n = write_prefix(&mut buf, n, b" answered result=");
                n = write_dec(&mut buf, n, u64::from(a.result));
                n = write_prefix(&mut buf, n, b" body=");
                n = write_dec(&mut buf, n, body.len() as u64);
                log_line(w, &buf, n);
            }
            if op_consumes_timestamp(op) {
                let kpg = w.gc_claim_kpg;
                let answer = out.get(..a.len).unwrap_or(&[]);
                publish_mutations(w, op, kpg, a.result, a.revision, body, answer);
            }
            (a.result, a.len)
        }
    }

    fn revision(&self) -> u64 {
        store_revision(self.worker)
    }

    fn history(&self) -> u64 {
        u64::from(self.worker.history_revisions)
    }

    fn durable(&self) -> bool {
        self.worker.state_store == STATE_STORE_DISK
    }

    fn busy(&self) -> bool {
        self.worker.prov.busy
    }

    fn log_pending(&mut self) -> bool {
        // SAFETY: the worker's own state and syscalls, inside a provider
        // call (no step of this module is running).
        unsafe { !settle_log(self.worker) }
    }

    fn write(&mut self, chan: i32, bytes: &[u8]) -> i32 {
        // SAFETY: the worker's syscall table; the channel copies the bytes.
        unsafe {
            ((*self.worker.syscalls).channel_write)(chan, bytes.as_ptr() as *mut u8, bytes.len())
        }
    }

    fn replicated(&self) -> bool {
        self.worker.sweep_wrap != 0
    }

    fn propose(&mut self, op: u8, corr: u64, parts: &[&[u8]]) -> bool {
        // SAFETY: the worker's own state and syscalls.
        unsafe { propose_entry(self.worker, op, corr, parts) }
    }

    fn caller(&self) -> [u8; 8] {
        let mut owner = [0u8; 8];
        // SAFETY: the worker's syscall table; 8 writable bytes.
        let rc = unsafe {
            ((*self.worker.syscalls).provider_query)(
                -1,
                CALLER_OWNER,
                owner.as_mut_ptr(),
                owner.len(),
            )
        };
        if rc < owner.len() as i32 {
            return [0; 8];
        }
        owner
    }

    fn module(&self) -> Option<[u8; 8]> {
        // `[idx u16][0 u16][generation u32][type hash u32]`: the kernel
        // refuses a buffer shorter than the whole record. The occupancy is
        // its first 8 bytes, the record `MODULE_LIVE` takes.
        let mut rec = [0u8; CALLER_MODULE_LEN];
        // SAFETY: the worker's syscall table; `rec` is writable for its length.
        let rc = unsafe {
            ((*self.worker.syscalls).provider_query)(-1, CALLER_MODULE, rec.as_mut_ptr(), rec.len())
        };
        // All zero is a record too: module 0 at generation 0.
        if rc < CALLER_MODULE_LEN as i32 {
            return None;
        }
        let mut occupancy = [0u8; 8];
        occupancy.copy_from_slice(&rec[..8]);
        Some(occupancy)
    }

    fn module_live(&self, module: [u8; 8]) -> bool {
        let mut rec = module;
        // SAFETY: the worker's syscall table; 8 readable, writable bytes.
        let rc = unsafe {
            ((*self.worker.syscalls).provider_query)(-1, MODULE_LIVE, rec.as_mut_ptr(), rec.len())
        };
        rc == 1
    }

    fn ring(&mut self, doorbell: u32) -> i32 {
        let mut arg = abi::kernel_abi::doorbell::ring_arg(doorbell);
        // SAFETY: the worker's syscall table; `[doorbell u32]`.
        unsafe {
            ((*self.worker.syscalls).provider_call)(
                -1,
                abi::kernel_abi::doorbell::DOORBELL_RING,
                arg.as_mut_ptr(),
                arg.len(),
                core::ptr::null_mut(),
                0,
            )
        }
    }

    fn alloc(&mut self, bytes: usize) -> *mut u8 {
        // SAFETY: the worker's syscall table; the block is the provider's
        // for the module's life (registry pages are never returned).
        unsafe { ((*self.worker.syscalls).heap_alloc)(bytes as u32) }
    }

    fn take_keys<F: FnMut(u64, u8, &[u8])>(&mut self, mut f: F) -> Option<(bool, u64)> {
        let w = &mut *self.worker;
        // Mid-command (an origin entry's applies, a scope not yet closed),
        // or a command whose record the log has not yet made durable: its
        // keys are not the store's for good yet.
        if w.scope_depth > 0 || w.batch_open || (w.clog_phase == CLOG_LIVE && w.clog.pending()) {
            return None;
        }
        let rev = store_revision(w);
        let kl = if w.state_store == STATE_STORE_DISK {
            &mut w.keylog
        } else {
            &mut w.store.keylog
        };
        for (r, h, k) in kl.entries() {
            f(r, h, k);
        }
        let complete = !kl.overflow;
        kl.clear();
        Some((complete, rev))
    }

    fn ledger_deny(&mut self) {
        let mut pool = POOL_STORE_SUBS.to_le_bytes();
        // SAFETY: the worker's syscall table; `[pool u16]`.
        unsafe {
            ((*self.worker.syscalls).provider_call)(
                -1,
                LEDGER_DENY,
                pool.as_mut_ptr(),
                pool.len(),
                core::ptr::null_mut(),
                0,
            );
        }
    }

    fn group(&self) -> store_provider::Group {
        store_provider::Group {
            epoch: self.worker.group_epoch,
            quorum: self.worker.group_quorum,
            durable: self.worker.group_durable != 0,
        }
    }
}

/// `query_key::CALLER_OWNER`: the module a provider call serves.
#[cfg(feature = "store_provider")]
const CALLER_OWNER: u32 = abi::kernel_abi::query_key::CALLER_OWNER;
/// `query_key::CALLER_MODULE`, `MODULE_LIVE`: the calling module's
/// occupancy, and whether one still stands.
#[cfg(feature = "store_provider")]
const CALLER_MODULE: u32 = abi::kernel_abi::query_key::CALLER_MODULE;
/// The length of the record `CALLER_MODULE` writes.
#[cfg(feature = "store_provider")]
const CALLER_MODULE_LEN: usize = 12;
#[cfg(feature = "store_provider")]
const MODULE_LIVE: u32 = abi::kernel_abi::query_key::MODULE_LIVE;
/// `internal::reconfigure::OWNER_RELEASED`, and its `[slot][0][generation]`
/// argument.
#[cfg(feature = "store_provider")]
const OWNER_RELEASED: u32 = abi::registry::reconfigure::OWNER_RELEASED;
/// `resource::POOL_SAMPLE` (the ledger asks how much of a pool is in use),
/// `resource::LEDGER_DENY` (a refusal counted against it), and the pool
/// this provider serves, `resource::POOL_STORE_SUBS`.
#[cfg(feature = "store_provider")]
const POOL_SAMPLE: u32 = abi::registry::resource::POOL_SAMPLE;
#[cfg(feature = "store_provider")]
const LEDGER_DENY: u32 = abi::registry::resource::LEDGER_DENY;
#[cfg(feature = "store_provider")]
const POOL_STORE_SUBS: u16 = abi::contracts::resource::POOL_STORE_SUBS;

/// `kernel_abi::RANDOM_FILL`.
#[cfg(feature = "store_provider")]
const RANDOM_FILL: u32 = abi::registry::kernel::RANDOM_FILL;

// An origin entry is the largest proposal the replicated path carries.
#[cfg(feature = "store_provider")]
const _: () = assert!(
    store_provider::ENTRY_BODY_MAX
        == lwire::CONSENSUS_PROPOSAL_BODY_MAX - 1 - lwire::KvCommandHead::LEN
);

/// Offer one origin entry to consensus on `prov_out`, whole or not at
/// all: `[MSG_CLIENT_PROPOSAL][len][LATTICE_ENTRY_TAG][head][body]`, the
/// body `parts` one after another.
#[cfg(feature = "store_provider")]
unsafe fn propose_entry(worker: &mut WorkerState, op: u8, corr: u64, parts: &[&[u8]]) -> bool {
    if worker.prov_out < 0 || worker.syscalls.is_null() {
        return false;
    }
    let body_len: usize = parts.iter().map(|p| p.len()).sum();
    if body_len > store_provider::ENTRY_BODY_MAX {
        return false;
    }
    let mut frame = [0u8; 3 + lwire::CONSENSUS_PROPOSAL_BODY_MAX];
    let payload = 1 + lwire::KvCommandHead::LEN + body_len;
    frame[0] = lwire::MSG_CLIENT_PROPOSAL;
    frame[1..3].copy_from_slice(&(payload as u16).to_le_bytes());
    frame[3] = lwire::LATTICE_ENTRY_TAG;
    let head = lwire::KvCommandHead {
        corr_id: corr,
        kpg_id: worker.gc_claim_kpg,
        conn_id: 0,
        consistency: 0,
        op,
        tenant: 0,
        database: 0,
        keyspace: 0,
        commit_ts: 0,
        body_len: body_len as u16,
    };
    if !head.encode(&mut frame[4..]) {
        return false;
    }
    let mut at = 4 + lwire::KvCommandHead::LEN;
    for p in parts {
        let Some(d) = frame.get_mut(at..at + p.len()) else {
            return false;
        };
        d.copy_from_slice(p);
        at += p.len();
    }
    let sys = &*worker.syscalls;
    let taken = (sys.channel_write)(worker.prov_out, frame.as_mut_ptr(), at) == at as i32;
    // A refusal waits for the channel to drain, which steps the worker.
    worker.offer_refused |= !taken;
    taken
}

/// Take the provider's heap and decide the role, at construction.
#[cfg(feature = "store_provider")]
unsafe fn provider_new(worker: &mut WorkerState) {
    let sys = &*worker.syscalls;
    let replicated = worker.sweep_wrap != 0;
    // A replica proposes its writes, registered under a nonce of its own
    // (a restarted replica's must differ); a host store it imports goes
    // through the log too, a record at a time.
    let mut nonce = [0u8; 8];
    let random = !replicated
        || (sys.provider_call)(
            -1,
            RANDOM_FILL,
            core::ptr::null_mut(),
            0,
            nonce.as_mut_ptr(),
            8,
        ) == 0;
    let wanted =
        worker.state_store == STATE_STORE_DISK && (!replicated || (worker.prov_out >= 0 && random));
    let p = &mut worker.prov;
    if wanted {
        // The provider and its buffers, the import's record among them when
        // there is a host log to import, as ONE allocation carved in order.
        // The heap may be elastic, growing in segments that are not
        // contiguous, and an allocation cannot span two: taken one by one,
        // the buffers would strand each segment's tail and a heap declared
        // at their sum would refuse the last.
        let importing = worker.import_path_len > 0;
        let log = if worker.store_change_log == 0 {
            PROVIDER_LOG
        } else {
            worker.store_change_log as usize
        };
        let total = PROVIDER_HEAP + log + if importing { IMPORT_RECORD_MAX } else { 0 };
        let base = (sys.heap_alloc)(total as u32);
        p.provides = !base.is_null();
        if p.provides {
            p.state = base.cast::<store_provider::Provider>();
            let mut at = base.add(PROVIDER_STATE);
            p.req = at;
            at = at.add(PROVIDER_REQ);
            p.ans = at;
            at = at.add(PROVIDER_ANS);
            p.cache = at;
            at = at.add(PROVIDER_CACHE);
            let log_at = at;
            if importing {
                p.import_buf = at.add(log);
            }
            store_provider::Provider::clear(p.state);
            (*p.state).attach_log(log_at, log);
            (*p.state).set_quota(worker.store_sub_quota);
            // Every key a command changes is noted for the change log.
            worker.keylog.clear();
            worker.keylog.on = true;
            worker.keylog.want = (0, 0, 0);
        }
        if p.provides {
            if replicated {
                (*p.state).replicate(worker.replica_id, u64::from_le_bytes(nonce));
            }
            // A scope that cannot be kept is refused rather than ignored:
            // the node's records would land in every node's names.
            if worker.scope_name_len > 0 {
                let name = worker
                    .scope_name
                    .get(..worker.scope_name_len as usize)
                    .unwrap_or(&[]);
                let scoped = worker
                    .scoped
                    .get(..worker.scoped_len as usize)
                    .unwrap_or(&[]);
                p.provides = (*p.state).scope(name, scoped);
                if !p.provides {
                    let m = b"[kvw] scope refused: a name with no '/', prefixes from '/'";
                    dev_log(sys, DISK_LOG_LEVEL, m.as_ptr(), m.len());
                }
            }
        }
        if p.provides && worker.fault_read_eagain_every != 0 {
            let every = worker.fault_read_eagain_every;
            let on = (*p.state).fault_read_eagain_every(every);
            let mut m = [0u8; 128];
            let what: &[u8] = if on {
                b"[kvw] FAULT INJECTION ON (test only): one store step in N busy, every read RETRY, N="
            } else {
                b"[kvw] fault injection REFUSED (N=1: every step busy) N="
            };
            let mut k = write_prefix(&mut m, 0, what);
            k = write_dec(&mut m, k, u64::from(every));
            if on && worker.fault_busy_reaches_store != 0 {
                k = write_prefix(&mut m, k, b" (in the store)");
            }
            dev_log(sys, 1, m.as_ptr(), k);
        }
        if p.provides {
            (*p.state).fault_busy_reaches_store(worker.fault_busy_reaches_store != 0);
        }
        if p.provides && worker.fault_log_hold_ms != 0 {
            let hold = worker.fault_log_hold_ms;
            (*p.state).fault_log_hold_ms(hold);
            let mut m = [0u8; 96];
            let mut k = write_prefix(
                &mut m,
                0,
                b"[kvw] FAULT INJECTION ON (test only): each write's log record held, ms=",
            );
            k = write_dec(&mut m, k, u64::from(hold));
            dev_log(sys, 1, m.as_ptr(), k);
        }
        if p.provides && worker.import_path_len > 0 {
            p.import_phase = IMPORT_CHECK;
        }
    }
    let mut buf = [0u8; 96];
    let mut n = write_prefix(&mut buf, 0, b"[kvw] store provider=");
    n = write_dec(&mut buf, n, u64::from(worker.prov.provides));
    if !worker.prov.provides {
        n = if wanted {
            write_prefix(&mut buf, n, b" (heap refused)")
        } else if worker.state_store != STATE_STORE_DISK {
            write_prefix(&mut buf, n, b" (needs state_store=disk: its history)")
        } else if worker.prov_out < 0 {
            write_prefix(&mut buf, n, b" (replicated: prov_out unwired)")
        } else {
            write_prefix(&mut buf, n, b" (replicated: no random nonce)")
        };
    } else if replicated {
        n = write_prefix(&mut buf, n, b" replica=");
        n = write_dec(&mut buf, n, u64::from(worker.replica_id));
    }
    dev_log(sys, DISK_LOG_LEVEL, buf.as_ptr(), n);
}

/// The provider's buffers, as slices of its heap.
///
/// # Safety
/// `p.provides`: every buffer was allocated at its size.
#[cfg(feature = "store_provider")]
unsafe fn provider_bufs(p: &ProviderHeap) -> store_provider::Bufs<'static> {
    store_provider::Bufs {
        req: core::slice::from_raw_parts_mut(p.req, PROVIDER_REQ),
        ans: core::slice::from_raw_parts_mut(p.ans, PROVIDER_ANS),
        cache: core::slice::from_raw_parts_mut(p.cache, PROVIDER_CACHE),
    }
}

/// Whether the store is serving; the first time it is, subscribers start
/// at its revision.
#[cfg(feature = "store_provider")]
unsafe fn provider_ready(worker: &mut WorkerState) -> bool {
    if !worker.prov.provides || !store_serving(worker) || worker.prov.import_phase != IMPORT_NONE {
        return false;
    }
    if !worker.prov.open {
        let pv = &mut *worker.prov.state;
        pv.open(&WorkerBackend { worker });
        worker.prov.open = true;
    }
    true
}

/// Once a step: every command this step applied reaches subscribers, and
/// those owed LOST are told as their channels allow.
#[cfg(feature = "store_provider")]
unsafe fn provider_step(worker: &mut WorkerState) {
    if worker.prov.provides && store_serving(worker) && worker.prov.import_phase != IMPORT_NONE {
        // A replica imports through the log: its registration, and the
        // offering of what it proposed, go on meanwhile.
        if worker.sweep_wrap != 0 {
            let pv = &mut *worker.prov.state;
            store_provider::origin_step(
                pv,
                &mut WorkerBackend {
                    worker: &mut *worker,
                },
            );
        }
        provider_import(worker);
        return;
    }
    if !provider_ready(worker) {
        return;
    }
    let pv = &mut *worker.prov.state;
    let mut bufs = provider_bufs(&worker.prov);
    let mut b = WorkerBackend {
        worker: &mut *worker,
    };
    store_provider::pump(pv, &mut b, &mut bufs);
    store_provider::origin_step(pv, &mut b);
    let sys = &*worker.syscalls;
    let now = dev_millis(sys);
    if dev_telemetry_enabled(sys) && now.wrapping_sub(worker.provider_hb_ms) >= PROVIDER_HB_MS {
        worker.provider_hb_ms = now;
        provider_heartbeat(worker);
    }
}

/// Milliseconds between store provider heartbeats, while telemetry is
/// collected.
#[cfg(feature = "store_provider")]
const PROVIDER_HB_MS: u64 = 5000;

/// `[kvw] store hb`: the calls served, and where a replica's writes stand.
#[cfg(feature = "store_provider")]
unsafe fn provider_heartbeat(worker: &WorkerState) {
    let p = &worker.prov;
    let mut buf = [0u8; 640];
    let mut n = write_prefix(&mut buf, 0, b"[kvw] store hb calls=");
    n = write_dec(&mut buf, n, p.m_calls);
    n = write_prefix(&mut buf, n, b" not_serving=");
    n = write_dec(&mut buf, n, p.m_not_serving);
    n = write_prefix(&mut buf, n, b" refused=");
    n = write_dec(&mut buf, n, p.m_refused);
    {
        let pv = &*p.state;
        n = write_prefix(&mut buf, n, b" subs=");
        n = write_dec(&mut buf, n, pv.subscriptions() as u64);
        let m = pv.m;
        n = write_prefix(&mut buf, n, b" rung=");
        n = write_dec(&mut buf, n, u64::from(m.rung));
        n = write_prefix(&mut buf, n, b" pending=");
        n = write_dec(&mut buf, n, pv.rung() as u64);
        n = write_prefix(&mut buf, n, b" taken=");
        n = write_dec(&mut buf, n, u64::from(m.taken));
        n = write_prefix(&mut buf, n, b" gaps=");
        n = write_dec(&mut buf, n, u64::from(m.gaps));
        n = write_prefix(&mut buf, n, b" reaped=");
        n = write_dec(&mut buf, n, u64::from(m.reaped));
        n = write_prefix(&mut buf, n, b" sub_refused=");
        n = write_dec(&mut buf, n, u64::from(m.refused));
        n = write_prefix(&mut buf, n, b" walk_refused=");
        n = write_dec(&mut buf, n, u64::from(m.walk_refused));
        let (base, frontier, used) = pv.log_span();
        n = write_prefix(&mut buf, n, b" frontier_lag=");
        n = write_dec(&mut buf, n, store_revision(worker).saturating_sub(frontier));
        n = write_prefix(&mut buf, n, b" log_base=");
        n = write_dec(&mut buf, n, base);
        n = write_prefix(&mut buf, n, b" log_bytes=");
        n = write_dec(&mut buf, n, used);
        n = write_prefix(&mut buf, n, b" pages=");
        n = write_dec(&mut buf, n, pv.registry_pages() as u64);
        n = write_prefix(&mut buf, n, b" hashed=");
        n = write_dec(&mut buf, n, u64::from(pv.m_ident_hashed));
        let (fault_on, injected) = pv.fault_injected();
        if fault_on {
            n = write_prefix(&mut buf, n, b" fault=");
            n = write_dec(&mut buf, n, u64::from(injected));
        }
    }
    n = write_prefix(&mut buf, n, b" ops=");
    for (i, c) in p.m_ops.iter().enumerate() {
        if i > 0 {
            n = write_prefix(&mut buf, n, b"/");
        }
        n = write_dec(&mut buf, n, u64::from(*c));
    }
    if worker.sweep_wrap != 0 {
        let r = (*p.state).report();
        n = write_prefix(&mut buf, n, b" reg=");
        n = write_dec(&mut buf, n, u64::from(r.registered));
        n = write_prefix(&mut buf, n, b" inc=");
        n = write_dec(&mut buf, n, u64::from(r.inc));
        n = write_prefix(&mut buf, n, b" hwm=");
        n = write_dec(&mut buf, n, u64::from(r.hwm));
        n = write_prefix(&mut buf, n, b" next=");
        n = write_dec(&mut buf, n, u64::from(r.next_seq));
        n = write_prefix(&mut buf, n, b" held=");
        n = write_dec(&mut buf, n, u64::from(r.held));
        n = write_prefix(&mut buf, n, b" in_log=");
        n = write_dec(&mut buf, n, u64::from(r.in_log));
        n = write_prefix(&mut buf, n, b" uploaded=");
        n = write_dec(&mut buf, n, r.uploaded);
        n = write_prefix(&mut buf, n, b" upage=");
        n = write_dec(&mut buf, n, u64::from(r.upload_age));
        n = write_prefix(&mut buf, n, b" handover=");
        n = write_dec(&mut buf, n, u64::from(r.handovers));
        n = write_prefix(&mut buf, n, b" oclock=");
        n = write_dec(&mut buf, n, u64::from(r.now_ms));
        n = write_prefix(&mut buf, n, b" rtry=");
        n = write_dec(&mut buf, n, u64::from(r.reg_tries));
        n = write_prefix(&mut buf, n, b" rsent=");
        n = write_dec(&mut buf, n, u64::from(r.reg_sent));
        n = write_prefix(&mut buf, n, b" rseen=");
        n = write_dec(&mut buf, n, u64::from(r.reg_seen));
        n = write_prefix(&mut buf, n, b" rmiss=");
        n = write_dec(&mut buf, n, u64::from(r.reg_miss));
        n = write_prefix(&mut buf, n, b" ch=");
        n = write_dec(&mut buf, n, u64::from(r.chunks_held));
        n = write_prefix(&mut buf, n, b"/");
        n = write_dec(&mut buf, n, u64::from(r.chunks_offered));
        n = write_prefix(&mut buf, n, b" chref=");
        n = write_dec(&mut buf, n, u64::from(r.chunk_refused));
        n = write_prefix(&mut buf, n, b" chidle=");
        n = write_dec(&mut buf, n, u64::from(r.chunk_idle));
    }
    n = write_prefix(&mut buf, n, b" ai=");
    n = write_dec(&mut buf, n, worker.applied_index);
    n = write_prefix(&mut buf, n, b" hblk=");
    n = write_dec(&mut buf, n, worker.m_head_blocked);
    n = write_prefix(&mut buf, n, b" big=");
    n = write_dec(&mut buf, n, u64::from(worker.commands_inbox.oversize));
    n = write_prefix(&mut buf, n, b" oskip=");
    n = write_dec(&mut buf, n, worker.m_origin_skipped);
    log_line(worker, &buf, n);
}

/// A snapshot replaced the store: the change log no longer answers for
/// what came before (a gap — every subscriber reads again), and what
/// became of the writes the store provider proposed is read from its
/// origin record.
#[cfg(feature = "store_provider")]
unsafe fn provider_resync(worker: &mut WorkerState) {
    if !worker.prov.provides {
        return;
    }
    // Keys staged before the install name a store that is gone.
    worker.keylog.clear();
    worker.store.keylog.clear();
    let rev = store_revision(worker);
    (*worker.prov.state).log_gap(rev);
    if worker.sweep_wrap == 0 {
        return;
    }
    let (term, index) = (worker.applied_term, worker.applied_index);
    let (kpg_id, replica) = (worker.gc_claim_kpg, worker.replica_id);
    let rec = origin::read_record(
        &mut OriginStore {
            worker: &mut *worker,
            kpg_id,
        },
        replica,
    );
    let pv = &mut *worker.prov.state;
    match rec {
        Ok(r) => store_provider::origin_resync(pv, r.as_ref(), term, index),
        Err(origin::Unreadable) => {
            let m = b"[kvw] origin record unreadable after a snapshot install";
            log_line(worker, m, m.len());
        }
    }
}

/// Storage actions a provider write may drive while the store makes room
/// for it (each a bounded slice of a flush or merge).
#[cfg(feature = "store_provider")]
const BUSY_ROUNDS: u32 = 1 << 16;

/// And the time it may spend doing so, in microseconds: this runs inside
/// the CALLER's step, under the caller's step deadline (2 ms by default).
/// Past it the write answers not-yet (`IN_PROGRESS`: asked again with the
/// same request) and the worker's own steps finish the flush. On a host each round is a page-cache write
/// and the budget is rarely met; on bare metal the disk only moves when
/// fat32 and nvme step, which they cannot while this spins, so without the
/// bound the call ran until the step guard cut the caller off mid-way
/// through the store's own maintenance.
#[cfg(feature = "store_provider")]
const BUSY_CALL_BUDGET_US: u64 = 1_000;

/// Storage actions construction may take before it leaves the rest to the
/// loader's next call (each is a bounded slice of recovery, replay or
/// import, and every one moves the store on).
#[cfg(feature = "store_provider")]
const READY_ROUNDS: u32 = 1 << 20;

/// Make the store ready at construction where it can be: a host store
/// recovers as it opens, so the runs are recovered, the command log's tail
/// replayed and any import done here, and a consumer's first call finds it
/// serving.
///
/// Where it cannot — its FS provider is not up yet, as on bare metal, where
/// the disk mounts only once the graph steps (nvme, then fat32) — the store
/// is constructed anyway and recovers through its own steps. It is
/// deferred-ready (the manifest's `deferred_ready`): it signals Ready the first step
/// it serves, and the kernel holds every module requiring its contracts
/// until then (fluxor's contract-readiness gate), so no consumer meets it
/// unready. Waiting here instead could never end on metal: the loader
/// re-asks a pending construction without stepping the disk below it.
///
/// `0`: constructed (ready, or recovering through its steps; or not a
/// provider); `-1`: the store cannot serve.
#[cfg(feature = "store_provider")]
unsafe fn provider_make_ready(worker: &mut WorkerState) -> i32 {
    worker.prov.pending = false;
    if !worker.prov.provides {
        return 0;
    }
    for _ in 0..READY_ROUNDS {
        if worker.disk_phase == DISK_PHASE_QUARANTINED {
            return -1;
        }
        // The device moves only between steps: once it has made a round
        // wait, more rounds inside this call cannot help, and the steps
        // carry on from where this one stood.
        let agains0 = worker.fs_storage.agains();
        if store_serving(worker) {
            if worker.prov.import_phase == IMPORT_NONE {
                let m = b"[kvw] store ready at construction";
                dev_log(&*worker.syscalls, DISK_LOG_LEVEL, m.as_ptr(), m.len());
                return 0;
            }
            // A replica imports through the log, which runs only once the
            // graph steps: it imports then, answering ask-again meanwhile,
            // as it does before its own writes can be decided. Its change
            // feed opens now, so a consumer that subscribed while it
            // imported hears what the import brought once it serves.
            if worker.sweep_wrap != 0 {
                let pv = &mut *worker.prov.state;
                pv.open(&WorkerBackend {
                    worker: &mut *worker,
                });
                worker.prov.open = true;
                let m = b"[kvw] store ready at construction, importing through the log";
                dev_log(&*worker.syscalls, DISK_LOG_LEVEL, m.as_ptr(), m.len());
                return 0;
            }
            provider_import(worker);
            // An import writes as commands do: the memtable flushed and the
            // command log reclaimed behind it, or a long host log fills the
            // command log and the store quarantines itself mid-import.
            disk_maintenance(worker);
            drive_command_log(worker);
            // And the merged-away runs deleted as they retire: nothing
            // else steps while construction imports.
            if !worker.disk_flush_active && !worker.disk_compact_active {
                drain_retirements_now(worker);
            }
            if worker.fs_storage.agains() != agains0 {
                let m = b"[kvw] store importing after construction (disk waits): Ready once done";
                dev_log(&*worker.syscalls, DISK_LOG_LEVEL, m.as_ptr(), m.len());
                return 0;
            }
            continue;
        }
        disk_maintenance(worker);
        drive_command_log(worker);
        if worker.fs_storage.agains() != agains0 {
            // The FS provider is not up yet, or its device makes recovery
            // wait: recover through the steps.
            let m = b"[kvw] store recovering after construction (disk waits): Ready once it serves";
            dev_log(&*worker.syscalls, DISK_LOG_LEVEL, m.as_ptr(), m.len());
            return 0;
        }
    }
    // Construction's share of the recovery is spent; the steps finish it.
    let m = b"[kvw] store recovering after construction: Ready once it serves";
    dev_log(&*worker.syscalls, DISK_LOG_LEVEL, m.as_ptr(), m.len());
    0
}

/// The host store log import, a bounded slice per step, before the store
/// serves (see the `import_log` param). A single store applies each record
/// directly and marks the import done at its end; a replica proposes each
/// record through the group's log with its progress marker, so every
/// replica records how far each replica's import of its own node's log
/// has come, and a restart resumes from the marker the log committed.
#[cfg(feature = "store_provider")]
unsafe fn provider_import(worker: &mut WorkerState) {
    let meta = (0, 0, origin::KS_PROVIDER_META);
    let consistency = kv_store::ReadPolicy::LATEST.consistency;
    let mut ans = [0u8; 64];
    // A replica reads how far the import has come once its registration
    // has applied here: everything the log committed before it has too,
    // so the marker is the group's, not a stale view of it.
    if worker.sweep_wrap != 0 && !(*worker.prov.state).report().registered {
        return;
    }
    if worker.prov.import_phase == IMPORT_CHECK {
        let mut body = [0u8; 2 + 32];
        // A replica's own import: it imports its node's log.
        let own = origin::imported_key(worker.replica_id);
        let k: &[u8] = if worker.sweep_wrap != 0 {
            &own
        } else {
            origin::IMPORTED_KEY
        };
        let mut at = 0usize;
        for b in (k.len() as u16).to_le_bytes().iter().chain(k.iter()) {
            if let Some(d) = body.get_mut(at) {
                *d = *b;
            }
            at += 1;
        }
        let a = apply_to_store(
            worker,
            KV_OP_GET,
            meta,
            consistency,
            0,
            body.get(..at).unwrap_or(&[]),
            &mut ans,
        );
        // The marker is how far the log was imported, `[offset:u64]`, and
        // the CRC state of those bytes, `[crc:u32]`: the import resumes
        // there — a harness appends records between runs, as it did to
        // the host store's own log — once the log is shown to be the one
        // it imported (its first `offset` bytes hash as they did).
        let (offset, crc) = if a.result == KV_RESULT_OK && a.len >= 12 {
            worker.prov.import_marked = true;
            (
                le_u64(&ans[..8]),
                u32::from_le_bytes([ans[8], ans[9], ans[10], ans[11]]),
            )
        } else {
            (0, kv_store::disk_store::CRC32_INIT)
        };
        if offset > 0 {
            let path_len = worker.import_path_len as usize;
            let path = core::slice::from_raw_parts(worker.import_path.as_ptr(), path_len);
            // SAFETY: `IMPORT_RECORD_MAX` bytes of this module's heap.
            let buf = core::slice::from_raw_parts_mut(worker.prov.import_buf, IMPORT_RECORD_MAX);
            let mut state = kv_store::disk_store::CRC32_INIT;
            let mut at = 0u64;
            while at < offset {
                let want = ((offset - at) as usize).min(buf.len());
                let Some(dst) = buf.get_mut(..want) else {
                    break;
                };
                match worker.fs_storage.read_path(path, at, dst) {
                    Ok(n) if n > 0 => {
                        state =
                            kv_store::disk_store::crc32_update(state, dst.get(..n).unwrap_or(&[]));
                        at += n as u64;
                    }
                    _ => break,
                }
            }
            if at != offset || state != crc {
                log_disk_answer(
                    worker,
                    b"[kvw] import: store.log is not the log imported (shorter, or rewritten), QUARANTINE answer=",
                );
                worker.disk_phase = DISK_PHASE_QUARANTINED;
                return;
            }
        }
        worker.prov.import_at = offset;
        worker.prov.import_crc = crc;
        worker.prov.import_phase = IMPORT_RUN;
        return;
    }
    let path_len = worker.import_path_len as usize;
    let path = core::slice::from_raw_parts(worker.import_path.as_ptr(), path_len);
    // SAFETY: `IMPORT_RECORD_MAX` bytes of this module's heap, apart from
    // the state.
    let buf = core::slice::from_raw_parts_mut(worker.prov.import_buf, IMPORT_RECORD_MAX);
    // Nobody is answered during an import, and a single store's runs
    // again whole until its end is recorded: its ops need be durable only
    // by then. A replica's records are the log's, each with its marker.
    worker.clog_defer = worker.sweep_wrap == 0;
    import_slice(worker, meta, consistency, path, buf);
    worker.clog_defer = false;
}

/// One slice of the import (see [`provider_import`]).
#[cfg(feature = "store_provider")]
unsafe fn import_slice(
    worker: &mut WorkerState,
    meta: (u32, u32, u32),
    consistency: u8,
    path: &[u8],
    buf: &mut [u8],
) {
    for _ in 0..IMPORT_PER_STEP {
        let at = worker.prov.import_at;
        let mut head = [0u8; store_provider::STORE_LOG_HEAD];
        let got = match worker.fs_storage.read_path(path, at, &mut head) {
            Ok(n) => n,
            // No log at all: nothing to import.
            Err(kv_store::disk_store::run_storage::StorageError::NotFound) => 0,
            // Not read yet: the same record next step.
            Err(kv_store::disk_store::run_storage::StorageError::Again) => return,
            Err(_) => {
                log_disk_answer(worker, b"[kvw] import read failed, QUARANTINE answer=");
                worker.disk_phase = DISK_PHASE_QUARANTINED;
                return;
            }
        };
        // A short read is what the provider had cached, not the log's end:
        // read on (each read moves bytes, finds the end, or waits).
        let mut got = got;
        while got > 0 && got < head.len() {
            let more = head.get_mut(got..).unwrap_or(&mut []);
            match worker.fs_storage.read_path(path, at + got as u64, more) {
                Ok(0) => break,
                Ok(n) => got += n,
                // Not read yet: the same record next step.
                Err(kv_store::disk_store::run_storage::StorageError::Again) => return,
                Err(_) => {
                    log_disk_answer(worker, b"[kvw] import read failed, QUARANTINE answer=");
                    worker.disk_phase = DISK_PHASE_QUARANTINED;
                    return;
                }
            }
        }
        let rec = if got == head.len() {
            store_provider::store_log_head(&head)
        } else {
            None
        };
        // The log's end (or its torn tail, as the host reads it).
        let Some((op, kl, vl)) = rec.filter(|r| r.1 + r.2 <= IMPORT_RECORD_MAX) else {
            if got == head.len() {
                log_disk_answer(
                    worker,
                    b"[kvw] import: a record past what one holds, QUARANTINE answer=",
                );
                worker.disk_phase = DISK_PHASE_QUARANTINED;
                return;
            }
            import_done(worker, meta, consistency);
            return;
        };
        let Some(body) = buf.get_mut(..kl + vl) else {
            return;
        };
        let mut filled = 0usize;
        while filled < body.len() {
            let from = at + (store_provider::STORE_LOG_HEAD + filled) as u64;
            let rest = body.get_mut(filled..).unwrap_or(&mut []);
            match worker.fs_storage.read_path(path, from, rest) {
                Ok(0) => break,
                Ok(n) => filled += n,
                // Not read yet: the same record next step, from its head.
                Err(kv_store::disk_store::run_storage::StorageError::Again) => return,
                // A record that cannot be read is not the log's end: ending
                // there would serve a store missing everything after it.
                Err(_) => {
                    log_disk_answer(worker, b"[kvw] import read failed, QUARANTINE answer=");
                    worker.disk_phase = DISK_PHASE_QUARANTINED;
                    return;
                }
            }
        }
        if filled < body.len() {
            import_done(worker, meta, consistency);
            return;
        }
        let next_at = at + (store_provider::STORE_LOG_HEAD + kl + vl) as u64;
        let crc = kv_store::disk_store::crc32_update(worker.prov.import_crc, &head);
        let next_crc = kv_store::disk_store::crc32_update(crc, body);
        let (key, value) = body.split_at(kl);
        let value = (op != store_provider::STORE_LOG_DELETE).then_some(value);
        let pv = &mut *worker.prov.state;
        let mut b = WorkerBackend {
            worker: &mut *worker,
        };
        let done = if b.worker.sweep_wrap != 0 {
            // Through the log, the import's marker with it.
            match store_provider::import_record(pv, &mut b, key, value, next_at, next_crc) {
                0 => Ok(()),
                e => Err(e),
            }
        } else {
            let mut bufs = provider_bufs(&b.worker.prov);
            match value {
                None => store_provider::delete_key(
                    pv,
                    &mut b,
                    &mut bufs,
                    key,
                    store_provider::PRE_ANY,
                    0,
                ),
                Some(v) => store_provider::put_value(
                    pv,
                    &mut b,
                    &mut bufs,
                    key,
                    v,
                    store_provider::PRE_ANY,
                    0,
                ),
            }
        };
        match done {
            Ok(()) => {}
            // The store is making room, or the log has not decided it yet:
            // the same record next step.
            Err(answer::RETRY | answer::IN_PROGRESS) => return,
            Err(_) => {
                log_disk_answer(worker, b"[kvw] import refused a record, QUARANTINE answer=");
                worker.disk_phase = DISK_PHASE_QUARANTINED;
                return;
            }
        }
        worker.prov.import_crc = next_crc;
        worker.prov.import_at = next_at;
        worker.prov.import_n = worker.prov.import_n.wrapping_add(1);
    }
}

/// The log is imported to its end: record how far (and the CRC state of
/// those bytes), so the next start resumes there rather than repeating
/// it, and serve.
#[cfg(feature = "store_provider")]
unsafe fn import_done(worker: &mut WorkerState, meta: (u32, u32, u32), consistency: u8) {
    worker.clog_defer = false;
    if worker.import_end_pending {
        // The end's record is applied; it is recorded once the log holds
        // it durably.
        if !settle_log(worker) {
            return;
        }
        worker.import_end_pending = false;
        worker.prov.import_phase = IMPORT_NONE;
        worker.prov.import_marked = true;
        import_logged(worker);
        return;
    }
    // What was imported is durable before its end is recorded. A fence
    // the device has not finished is asked again next step, the import
    // standing at its end meanwhile.
    if worker.sweep_wrap == 0 && worker.clog_phase == CLOG_LIVE {
        match worker.clog.sync(&mut worker.fs_storage) {
            Ok(()) => {}
            Err(command_log::LogError::Pending) => return,
            Err(_) => {
                log_disk_answer(
                    worker,
                    b"[kvw] import could not make itself durable, QUARANTINE answer=",
                );
                worker.disk_phase = DISK_PHASE_QUARANTINED;
                return;
            }
        }
    }
    worker.prov.import_phase = IMPORT_NONE;
    // A replica's marker applied with each record it imported.
    if worker.sweep_wrap != 0 {
        if worker.prov.import_n > 0 {
            import_logged(worker);
        }
        return;
    }
    if worker.prov.import_n == 0 && worker.prov.import_marked {
        return;
    }
    let k = origin::IMPORTED_KEY;
    let mut body = [0u8; 2 + 32 + 4 + 12 + 1 + 8];
    let mut at = 0usize;
    let offset = worker.prov.import_at.to_le_bytes();
    let crc = worker.prov.import_crc.to_le_bytes();
    let parts: [&[u8]; 5] = [
        &(k.len() as u16).to_le_bytes(),
        k,
        &12u32.to_le_bytes(),
        &offset,
        &crc,
    ];
    for part in parts {
        for b in part {
            if let Some(d) = body.get_mut(at) {
                *d = *b;
            }
            at += 1;
        }
    }
    at += 9; // flags 0, expiry 0 (zeroed)
    let mut ans = [0u8; 64];
    let a = apply_to_store(
        worker,
        KV_OP_PUT,
        meta,
        consistency,
        0,
        body.get(..at).unwrap_or(&[]),
        &mut ans,
    );
    if a.waited {
        // Undone: the end is recorded on a later step.
        worker.prov.import_phase = IMPORT_RUN;
        return;
    }
    if a.result != KV_RESULT_OK {
        log_disk_answer(
            worker,
            b"[kvw] import could not record its end, QUARANTINE answer=",
        );
        worker.disk_phase = DISK_PHASE_QUARANTINED;
        return;
    }
    if a.logging {
        // Recorded once the log holds the end's record durably.
        worker.import_end_pending = true;
        worker.prov.import_phase = IMPORT_RUN;
        return;
    }
    worker.prov.import_marked = true;
    import_logged(worker);
}

/// `[kvw] store.log imported n= at=`: the records this start imported,
/// and the offset the log ended at.
#[cfg(feature = "store_provider")]
unsafe fn import_logged(worker: &WorkerState) {
    let mut buf = [0u8; 80];
    let mut n = write_prefix(&mut buf, 0, b"[kvw] store.log imported n=");
    n = write_dec(&mut buf, n, worker.prov.import_n);
    n = write_prefix(&mut buf, n, b" at=");
    n = write_dec(&mut buf, n, worker.prov.import_at);
    log_line(worker, &buf, n);
}

/// The selector this store provider answers to (its `volume`), or 0.
#[cfg(feature = "store_provider")]
#[no_mangle]
#[link_section = ".text.module_provider_selector"]
pub extern "C" fn module_provider_selector(state: *mut u8) -> u32 {
    if state.is_null() {
        return 0;
    }
    // SAFETY: the loader passes this module's own initialised state.
    unsafe { (*state.cast::<WorkerState>()).selector }
}

/// A store contract call, answered in the call. Until the disk store has
/// recovered every call is `RETRY` (ask again); a quarantined store
/// answers `FAILED`.
#[cfg(feature = "store_provider")]
#[no_mangle]
#[link_section = ".text.module_provider_dispatch"]
pub extern "C" fn module_provider_dispatch(
    state: *mut u8,
    handle: i32,
    op: u32,
    arg: *mut u8,
    arg_len: usize,
    data: *mut u8,
    data_len: usize,
) -> i32 {
    if state.is_null() {
        return answer::INVALID;
    }
    // SAFETY: the kernel passes this module's own state, initialised by
    // `module_new`; the provider and its buffers are this module's heap,
    // apart from the state.
    unsafe {
        let worker = &mut *state.cast::<WorkerState>();
        if worker.syscalls.is_null() || !worker.prov.provides {
            return answer::UNKNOWN_OP;
        }
        if op == POOL_SAMPLE {
            // The ledger's question: the subscriptions held, which is what
            // this provider serves of `store_subs`.
            if arg.is_null() || arg_len < 2 {
                return answer::INVALID;
            }
            let pool = u16::from_le_bytes([*arg, *arg.add(1)]);
            if pool != POOL_STORE_SUBS {
                return answer::UNKNOWN_OP;
            }
            return (*worker.prov.state).subscriptions() as i32;
        }
        if op == OWNER_RELEASED {
            // An owner going away: its subscriptions go now. (Before the
            // readiness gate: a release never waits for the store. The lazy
            // check before every signal would drop them anyway; this returns
            // their memory early.)
            if !arg.is_null() && arg_len >= 8 {
                let mut owner = [0u8; 8];
                core::ptr::copy_nonoverlapping(arg as *const u8, owner.as_mut_ptr(), 8);
                (*worker.prov.state).owner_released(owner);
            }
            return 0;
        }
        worker.prov.m_calls = worker.prov.m_calls.wrapping_add(1);
        let class = match op {
            store_provider::OBJ_GET => 0,
            store_provider::OBJ_RANGE_GET => 1,
            store_provider::OBJ_PUT => 2,
            store_provider::OBJ_DELETE => 3,
            store_provider::NS_LIST => 4,
            store_provider::NS_SUBSCRIBE => 5,
            store_provider::NS_CHANGES => 6,
            _ => 7,
        };
        worker.prov.m_ops[class] = worker.prov.m_ops[class].wrapping_add(1);
        if !provider_ready(worker) && store_provider::needs_store(op, arg, arg_len) {
            worker.prov.m_not_serving = worker.prov.m_not_serving.wrapping_add(1);
            if worker.disk_phase == DISK_PHASE_QUARANTINED {
                return answer::FAILED;
            }
            // The caller waits for the store to serve; the step it does in
            // tells it to ask again.
            worker.prov.waiters = true;
            return if matches!(op, store_provider::OBJ_PUT | store_provider::OBJ_DELETE) {
                // Not taken yet: asked again, it is taken once the store
                // serves (`RETRY` would say an etag was lost).
                answer::IN_PROGRESS
            } else {
                answer::RETRY
            };
        }
        let pv = &mut *worker.prov.state;
        pv.set_clock(dev_millis(&*worker.syscalls) as u32);
        let mut bufs = provider_bufs(&worker.prov);
        worker.prov.in_call = true;
        let rc = store_provider::dispatch(
            pv,
            &mut WorkerBackend {
                worker: &mut *worker,
            },
            &mut bufs,
            handle,
            op,
            arg,
            arg_len,
            data,
            data_len,
        );
        worker.prov.in_call = false;
        if matches!(rc, answer::RETRY | answer::IN_PROGRESS | answer::BUSY) {
            worker.prov.waiters = true;
        }
        // Work the call took that only the worker's step moves on (a write's
        // record to settle, its answer to collect): stepped for it.
        let pv = &mut *worker.prov.state;
        if pv.owed_step {
            pv.owed_step = false;
            dev_wake_self(&*worker.syscalls);
        }
        // A call refused for a reason other than the contract's own answers
        // (absent, exists, moved, no such op) is the store failing a
        // consumer, which the consumer sees only as a failure of its own:
        // said here, with what was asked. A change read whose batch
        // outgrows the reader's buffer (`NO_MEMORY` on CHANGES) is the
        // contract's answer too: the reader grows its buffer and asks
        // again, so it is not said.
        let changes_grow = rc == answer::NO_MEMORY && op == store_provider::NS_CHANGES;
        if rc < 0
            && !changes_grow
            && !matches!(
                rc,
                answer::NOT_FOUND
                    | answer::EXISTS
                    | answer::RETRY
                    | answer::IN_PROGRESS
                    | answer::UNKNOWN_OP
            )
        {
            worker.prov.m_refused = worker.prov.m_refused.wrapping_add(1);
            let mut buf = [0u8; 80];
            let mut n = write_prefix(&mut buf, 0, b"[kvw] store call refused op=");
            n = write_dec(&mut buf, n, u64::from(op));
            n = write_prefix(&mut buf, n, b" rc=");
            n = write_signed(&mut buf, n, rc);
            n = write_prefix(&mut buf, n, b" arg_len=");
            n = write_dec(&mut buf, n, arg_len as u64);
            log_line(worker, &buf, n);
        }
        rc
    }
}

// ── Module ABI ────────────────────────────────────────────────────────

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
    if state_size < core::mem::size_of::<WorkerState>() {
        return -1;
    }
    let sys_ptr = syscalls.cast::<SyscallTable>();
    let worker = unsafe { &mut *state.cast::<WorkerState>() };
    // A construction the loader is completing (the store twin making its
    // store ready): carry on from where the last call stopped.
    #[cfg(feature = "store_provider")]
    if worker.prov.pending {
        return unsafe { provider_make_ready(worker) };
    }
    worker.init(sys_ptr);
    if !params.is_null() && params_len >= 4 {
        unsafe { parse_tlv(worker, params, params_len) };
    }
    let dir_len = worker.store_dir_len as usize;
    if !worker
        .fs_storage
        .init(sys_ptr, worker.root_path, worker.store_id)
        || (dir_len > 0
            && !worker
                .fs_storage
                .set_dir(&worker.store_dir[..dir_len.min(128)]))
    {
        // A store layout that cannot separate instances (FAT32 root +
        // non-zero store_id, or an out-of-range id) must refuse to
        // start rather than silently share file names with another
        // worker.
        return -1;
    }

    // EFFECTIVE-CONFIG REPORT. Unconditional and
    // mode-independent: it names what the module ACTUALLY parsed out of
    // its params TLV, not what the config intended. A worker that came
    // up in memory mode because `state_store` never landed is
    // visibly a memory-mode worker instead of being indistinguishable
    // from a worker that is silent for any other reason. Emitted from
    // `module_new` so it lands even if the module never gets a step.
    unsafe {
        let mut buf = [0u8; 64];
        let mut n = write_prefix(&mut buf, 0, b"[kvw] init state_store=");
        n = write_dec(&mut buf, n, u64::from(worker.state_store));
        n = write_prefix(&mut buf, n, b" root_path=");
        n = write_dec(&mut buf, n, u64::from(worker.root_path));
        n = write_prefix(&mut buf, n, b" store_id=");
        n = write_dec(&mut buf, n, u64::from(worker.store_id));
        n = write_prefix(&mut buf, n, b" plen=");
        n = write_dec(&mut buf, n, params_len as u64);
        dev_log(&*sys_ptr, DISK_LOG_LEVEL, buf.as_ptr(), n);
        if worker.fault_slow_write_ms != 0 {
            let mut m = [0u8; 112];
            let mut k = write_prefix(
                &mut m,
                0,
                b"[kvw] FAULT INJECTION ON (test only): slow device, a write waits ms=",
            );
            k = write_dec(&mut m, k, u64::from(worker.fault_slow_write_ms));
            k = write_prefix(&mut m, k, b" one in=");
            k = write_dec(&mut m, k, u64::from(worker.fault_slow_write_every.max(1)));
            dev_log(&*sys_ptr, 1, m.as_ptr(), k);
        }
    }

    worker.commands_in = in_chan;
    worker.responses_out = out_chan;

    unsafe {
        let sys = &*sys_ptr;
        worker.committed_in = dev_channel_port(sys, 0, 1);
        worker.expire_in = dev_channel_port(sys, 0, 2);
        worker.epoch_events_in = dev_channel_port(sys, 0, 3);
        worker.snapshot_import_in = dev_channel_port(sys, 0, 4);
        worker.mutations_out = dev_channel_port(sys, 1, 1);
        worker.compaction_floor_out = dev_channel_port(sys, 1, 2);
        worker.snapshot_export_out = dev_channel_port(sys, 1, 3);
        worker.lease_request_out = dev_channel_port(sys, 1, 5);
        worker.expiry_out = dev_channel_port(sys, 1, 6);
        worker.install_ack_out = dev_channel_port(sys, 1, 7);
        worker.sweep_out = dev_channel_port(sys, 1, 8);
        worker.prov_out = dev_channel_port(sys, 1, 9);
        worker.records_out = dev_channel_port(sys, 1, 10);
    }
    // The store twin logs whenever it can provide: a store answers a
    // write in the call, and the log is what makes that answer hold.
    #[cfg(feature = "store_provider")]
    if worker.state_store == STATE_STORE_DISK && worker.sweep_wrap == 0 && worker.committed_in < 0 {
        worker.command_log = 1;
    }
    if worker.command_log != 0 && !unsafe { command_log_new(worker) } {
        return -1;
    }
    #[cfg(feature = "store_provider")]
    unsafe {
        provider_new(worker);
        provider_make_ready(worker)
    }
    #[cfg(not(feature = "store_provider"))]
    0
}

/// Set the command log up at construction: `false` (the module refuses to
/// start) for a configuration it cannot serve.
unsafe fn command_log_new(worker: &mut WorkerState) -> bool {
    let sys = &*worker.syscalls;
    // One line per refusal (a `match` choosing among literals would be a
    // table of pointers a module image cannot hold).
    if worker.state_store != STATE_STORE_DISK {
        let m = b"[kvw] command_log needs state_store=disk";
        dev_log(sys, DISK_LOG_LEVEL, m.as_ptr(), m.len());
        return false;
    }
    if worker.sweep_wrap != 0 || worker.committed_in >= 0 {
        let m = b"[kvw] command_log refused: consensus orders this worker";
        dev_log(sys, DISK_LOG_LEVEL, m.as_ptr(), m.len());
        return false;
    }
    // Both buffers as one allocation: the heap may be elastic, growing in
    // segments an allocation cannot span, and buffers taken one by one
    // would strand a segment's tail the declared arena does not cover.
    let base = (sys.heap_alloc)(CLOG_ARENA as u32);
    worker.clog_buf = base;
    worker.clog_out = if base.is_null() {
        core::ptr::null_mut()
    } else {
        base.add(command_log::PAYLOAD_MAX)
    };
    if worker.clog_buf.is_null() || worker.clog_out.is_null() {
        let m = b"[kvw] command_log: heap refused";
        dev_log(sys, DISK_LOG_LEVEL, m.as_ptr(), m.len());
        return false;
    }
    true
}

/// Maximum commands processed per scheduler tick. Bounded so a busy
/// command channel can't starve the rest of the graph. At
/// `tick_us = 250` (the apply domain in `bare-metal-pi5.yaml`) this
/// keeps the per-step budget at roughly 32 × ~5 µs ≈ 160 µs — well
/// inside one tick. The pre-bound implementation processed one
/// command per tick, which capped redis throughput at ~940 op/s
/// (host Linux, 1 ms ticks); the bound below removes that ceiling
/// for the common case where multiple clients have requests queued.
const PER_TICK_DRAIN_BUDGET: u32 = 32;

/// Microseconds of one `module_step` the command drain may consume.
///
/// A COUNT budget alone is not a bound, because the per-command cost is
/// not a constant — it moves by orders of magnitude the instant the
/// first flush publishes a run.
///
/// Every write goes through `apply_put` -> `store.get_live()`: the
/// engine must read the current record to produce `create_revision`,
/// `version` and `prev_kv`. While the whole dataset is still in the
/// memtable that read is a binary search. Once a run file exists it
/// becomes a merge over the memtable PLUS every run — real synchronous
/// FAT32/NVMe sector reads. So the step immediately after
/// `release_flushed()` drains a backlog accumulated over the flush's 15
/// steps, and each of those commands pays disk I/O the ones before the
/// flush did not. 32 x (a few hundred us) is how a step that looks bounded
/// blows a 16 ms burst ceiling.
///
/// 1500 us leaves the rest of the module's 12000/16000 declared budget
/// to maintenance (measured at <=1 ms per phase with the A/B manifest)
/// with a wide margin. The budget is checked BEFORE starting
/// each additional command and never interrupts one in flight, so a
/// step always makes at least one command of progress and the true
/// worst case is 1500 us plus one command.
const DRAIN_BUDGET_US: u64 = 1500;

/// Only log a drain that went genuinely long.
///
/// Under saturation a step routinely reaches the budget and stops — on
/// host that lands at ~2100 us (1500 budget + the one command already
/// in flight), and logging that would emit a line per step. 5000 us is
/// well clear of normal operation and still less than half the module's
/// declared 12000 us deadline, so the line is a WARNING with room to
/// act on rather than a post-mortem.
///
/// Read the pair: `n` large with a big `us` is aggregate cost (the
/// budget is mis-sized); `n=1` with a big `us` is ONE command that is
/// itself too slow — which no per-step budget can bound, and which
/// would point at the read path's merge over run files.
const DRAIN_LOG_US: u64 = 5000;

/// Number of slots one reclamation sweep visits.
const REAP_BUDGET: usize = 64;

/// `ttl_scheduler`'s expiry-event kinds (`common/ttl_scheduler.rs`).
/// Only the KV kind names a record here; a lease expiry is the lease
/// manager's business and reaches this worker as a revoke instead.
const EXPIRY_KIND_KV: u8 = 0x02;

/// Register (or cancel) a KV record's expiry with `ttl_scheduler`:
/// `[deadline_ms:u64][key_hash:u64]`, deadline `0` = cancel. The hash
/// is taken over the CANONICAL key (identity prefix + user key),
/// which is both what keeps two tenants' entries apart and what lets
/// the resulting expiry event name the record's slot.
///
/// The deadline is computed from the committed clock, so every replica
/// registers the same value from the same log position. The queue that
/// receives it schedules reclamation; visibility is decided by the
/// record's own deadline at apply time, never by this message arriving.
unsafe fn publish_expiry_registration(
    worker: &mut WorkerState,
    body: &[u8],
    now_ms: u64,
    ident: &[u8; kv_store::IDENT_LEN],
) {
    if worker.expiry_out < 0 || worker.syscalls.is_null() {
        return;
    }
    let Some((key_hash, ttl_ms)) = kv_store::put_ttl_registration(body, ident) else {
        return;
    };
    if ttl_ms == 0 {
        // Nothing to schedule, and nothing to withdraw either: a queue
        // entry left over from an earlier TTL on this key fires a sweep
        // that finds the record unexpired and frees nothing. Staying
        // silent here keeps the ordinary write off this path entirely.
        return;
    }
    let deadline = now_ms.saturating_add(ttl_ms);
    let sys = &*worker.syscalls;
    let mut frame = [0u8; 3 + 16];
    frame[0] = MSG_TTL_REGISTER;
    frame[1] = 16;
    frame[2] = 0;
    frame[3..11].copy_from_slice(&deadline.to_le_bytes());
    frame[11..19].copy_from_slice(&key_hash.to_le_bytes());
    let _ = (sys.channel_write)(worker.expiry_out, frame.as_mut_ptr(), frame.len());
}

/// Re-registrations emitted per step while rebuilding the scheduler's
/// expiry queue. A bound on work, not on how many records may carry a
/// deadline: the rebuild resumes from its cursor on the next step.
const TTL_RESUME_BUDGET: usize = 32;

/// Arm the post-install rebuild of everything about expiry that lives
/// outside this worker.
///
/// A snapshot restores the store and — since the frontier travels in
/// its header — this worker's clock. It restores nothing at all in
/// `ttl_scheduler`, whose `now_ms` and expiry queue are arena-only.
/// Left alone, the scheduler would resume from zero, propose ticks far
/// below the frontier just restored, have every one of them discarded
/// as backwards, and hold cluster time still for as long as the
/// previous incarnation had been up. So the worker hands it both
/// halves: the frontier first, then the deadlines.
fn resume_expiry_service(worker: &mut WorkerState) {
    worker.clock_resume_pending = true;
    // The disk provider reclaims through compaction and keeps no
    // slot-addressed arena to walk; only the memory store rebuilds a
    // queue.
    worker.ttl_resume_cursor = if worker.state_store == STATE_STORE_DISK {
        MAX_KEYS as u32
    } else {
        0
    };
    // Reclaim anything the restored frontier has already put past its
    // deadline, without waiting for the rebuilt queue to say so.
    worker.reap_remaining = MAX_KEYS as u32;
}

/// Drive the post-install rebuild forward by one step's worth.
///
/// Every write is offered again next step if the channel refuses it —
/// the frontier because the clock does not restart without it, and the
/// registrations because the queue is the only thing that will ever
/// schedule those records for reclamation.
unsafe fn drive_expiry_resume(worker: &mut WorkerState) {
    if !worker.clock_resume_pending && worker.ttl_resume_cursor >= MAX_KEYS as u32 {
        return;
    }
    if worker.expiry_out < 0 || worker.syscalls.is_null() {
        // No scheduler is wired to this graph; there is nothing to
        // rebuild and nobody to retain the work for.
        worker.clock_resume_pending = false;
        worker.ttl_resume_cursor = MAX_KEYS as u32;
        return;
    }
    let sys = &*worker.syscalls;
    if worker.clock_resume_pending {
        let mut frame = [0u8; 3 + 8];
        frame[0] = MSG_TTL_CLOCK_RESUME;
        frame[1] = 8;
        frame[2] = 0;
        frame[3..11].copy_from_slice(&worker.committed_now_ms.to_le_bytes());
        if (sys.channel_write)(worker.expiry_out, frame.as_mut_ptr(), frame.len())
            != frame.len() as i32
        {
            return;
        }
        worker.clock_resume_pending = false;
    }
    // The frontier goes first and the deadlines follow, so the
    // scheduler can never insert a restored deadline against a clock of
    // zero and fire it immediately.
    let mut budget = TTL_RESUME_BUDGET;
    while budget > 0 && worker.ttl_resume_cursor < MAX_KEYS as u32 {
        let slot = worker.ttl_resume_cursor as usize;
        if let Some((deadline, key_hash)) = worker.store.expiring_at(slot) {
            let mut frame = [0u8; 3 + 16];
            frame[0] = MSG_TTL_REGISTER;
            frame[1] = 16;
            frame[2] = 0;
            frame[3..11].copy_from_slice(&deadline.to_le_bytes());
            frame[11..19].copy_from_slice(&key_hash.to_le_bytes());
            if (sys.channel_write)(worker.expiry_out, frame.as_mut_ptr(), frame.len())
                != frame.len() as i32
            {
                return; // this slot again once the channel drains
            }
            budget -= 1;
        }
        worker.ttl_resume_cursor += 1;
    }
    // The budget stopped it short of the table's end: on in the next pass.
    worker.again |= worker.ttl_resume_cursor < MAX_KEYS as u32;
}

/// Consume expiry events from `ttl_scheduler` and release the slots
/// they name.
///
/// This is reclamation, not mutation: the sweep only frees records the
/// committed clock has already put past their deadline, so it allocates
/// no revision and emits no watch event, and a replica running it
/// earlier or later than another cannot make their observable states
/// differ. The disk provider reclaims through compaction instead and is
/// left alone here.
unsafe fn drain_expire(worker: &mut WorkerState) {
    if worker.syscalls.is_null() || copying_memory(worker) {
        return;
    }
    let sys = &*worker.syscalls;
    if worker.expire_in >= 0 {
        let mut env = [0u8; ENVELOPE_HDR + 32];
        while let Some((_, payload_len)) =
            read_envelope(&mut worker.expire_inbox, sys, worker.expire_in, &mut env)
        {
            let body = &env[..payload_len];
            if worker.state_store == STATE_STORE_DISK {
                // The disk provider reclaims through compaction.
                continue;
            }
            // `[kind:1][payload:8]`. For a KV expiry the payload is the
            // key's `fnv1a64` hash — the identity the record is stored
            // under — so the named record is reclaimed directly instead
            // of hoping a cursor sweep wanders onto it.
            if payload_len >= 9 && body[0] == EXPIRY_KIND_KV {
                let key_hash = le_u64(&body[1..9]);
                worker
                    .store
                    .reap_expired_hash(worker.committed_now_ms, key_hash);
            }
            // …and latch a table sweep behind it. The named record is
            // the common case, but an event that never arrived at all
            // would otherwise leave a slot allocated forever in a
            // bounded table. The latch spends a table's worth of slot
            // VISITS, a budget at a time, across the steps that follow;
            // a visit that reclaims re-examines its slot rather than
            // advancing, so a sweep can end short of a full lap — but
            // only by having freed a slot for each step it fell short,
            // and the next event latches another.
            worker.reap_remaining = MAX_KEYS as u32;
        }
    }
    if worker.state_store == STATE_STORE_DISK || worker.reap_remaining == 0 {
        return;
    }
    let budget = REAP_BUDGET.min(worker.reap_remaining as usize);
    let (cursor, _released) =
        worker
            .store
            .reap_expired(worker.committed_now_ms, worker.reap_cursor as usize, budget);
    worker.reap_cursor = cursor as u32;
    worker.reap_remaining = worker.reap_remaining.saturating_sub(budget as u32);
    // A sweep spends its visits a budget a step: on in the next pass.
    worker.again |= worker.reap_remaining > 0;
}

/// Ask for a timestamp lease when fewer than this many timestamps remain.
const TS_LOW_WATER: u64 = 16384;
/// Milliseconds between lease requests while low.
const TS_REQUEST_RETRY_MS: u64 = 500;

/// When (`dev_millis`) the next timestamp lease request is due, `None`
/// while the lease holds enough (or no allocator is wired).
fn ts_request_due_ms(worker: &WorkerState) -> Option<u64> {
    if worker.lease_request_out < 0
        || worker.ts_lease_end.saturating_sub(worker.ts_lease_next) >= TS_LOW_WATER
    {
        return None;
    }
    Some(if worker.ts_requested {
        worker.ts_request_ms.saturating_add(TS_REQUEST_RETRY_MS)
    } else {
        0
    })
}

/// Demand-driven commit-timestamp lease refill. When the
/// in-band lease runs low, ask the allocator for the next one. The
/// request is an unreplicated HINT — lost requests are retried on a
/// bounded cadence, and the grant itself arrives replicated on the
/// commands channel, so restarts and failovers need no special case.
/// An idle worker with reserve left sends nothing, which is what keeps
/// an idle graph's log quiet.
unsafe fn maybe_request_ts_lease(worker: &mut WorkerState) {
    /// Lease size requested (allocator clamps to its own bounds).
    const TS_REQUEST_SIZE: u32 = 65536;
    if worker.syscalls.is_null() {
        return;
    }
    let now = now_ms(worker);
    if ts_request_due_ms(worker).is_none_or(|at| at > now) {
        return;
    }
    worker.ts_requested = true;
    worker.ts_request_ms = now;
    worker.ts_request_seq = worker.ts_request_seq.wrapping_add(1);
    let sys = &*worker.syscalls;
    // MSG_TS_LEASE_REQUEST [corr_id:u64][requester:u32][size:u32].
    let mut frame = [0u8; 3 + 16];
    frame[0] = MSG_TS_LEASE_REQUEST;
    frame[1] = 16;
    frame[2] = 0;
    frame[3..11].copy_from_slice(&worker.ts_request_seq.to_le_bytes());
    frame[11..15].copy_from_slice(&1u32.to_le_bytes());
    frame[15..19].copy_from_slice(&TS_REQUEST_SIZE.to_le_bytes());
    let _ = (sys.channel_write)(worker.lease_request_out, frame.as_mut_ptr(), frame.len());
}

#[no_mangle]
#[link_section = ".text.module_step"]
pub extern "C" fn module_step(state: *mut u8) -> StepReturn {
    #[cfg(feature = "store_provider")]
    if !state.is_null() {
        // SAFETY: the kernel passes this module's own state.
        let worker = unsafe { &mut *state.cast::<WorkerState>() };
        if worker.prov.provides && !worker.prov.state.is_null() && !worker.syscalls.is_null() {
            // A step for the provider: held write answers age, and an
            // injected wait (test only) lasts until this step.
            unsafe {
                let now = dev_millis(&*worker.syscalls) as u32;
                (*worker.prov.state).set_clock(now);
                (*worker.prov.state).step();
            }
        }
    }
    let rc = step(state);
    #[cfg(feature = "store_provider")]
    if !state.is_null() {
        // SAFETY: the kernel passes this module's own state.
        let worker = unsafe { &mut *state.cast::<WorkerState>() };
        // What a caller was told to wait for may have moved this step (the
        // store serving, a log record durable, a busy step over): it asks
        // again, and is told to wait again if it has not.
        if worker.prov.waiters && !worker.syscalls.is_null() {
            worker.prov.waiters = false;
            unsafe { dev_notify_waiters(&*worker.syscalls) };
        }
    }
    #[cfg(feature = "store_provider")]
    if rc == StepReturn::Continue && !state.is_null() {
        // SAFETY: the kernel passes this module's own state.
        let worker = unsafe { &mut *state.cast::<WorkerState>() };
        // A worker that registered no contract gates nothing: Ready at once,
        // so a configuration that serves no store never freezes the graph
        // behind it (it says why in `[kvw] store provider=0 (...)`).
        let serving = worker.state_store != STATE_STORE_DISK || store_serving(worker);
        let quarantined = worker.disk_phase == DISK_PHASE_QUARANTINED;
        if !worker.prov.signalled && (!worker.prov.provides || serving || quarantined) {
            worker.prov.signalled = true;
            if !worker.syscalls.is_null() {
                // Ready lets the graph go on; only the first says the store does.
                let m: &[u8] = if serving {
                    b"[kvw] store serving: Ready"
                } else if quarantined {
                    b"[kvw] store quarantined, serving nothing: Ready"
                } else {
                    b"[kvw] no store contract, store not serving yet: Ready"
                };
                unsafe { dev_log(&*worker.syscalls, DISK_LOG_LEVEL, m.as_ptr(), m.len()) };
            }
            return StepReturn::Ready;
        }
    }
    rc
}

fn step(state: *mut u8) -> StepReturn {
    if state.is_null() {
        return StepReturn::error(-1);
    }
    let worker = unsafe { &mut *state.cast::<WorkerState>() };
    worker.again = false;
    worker.propose_refused = false;
    worker.offer_refused = false;
    let waits0 = worker.fs_storage.provider_waits();
    unsafe {
        if worker.state_store == STATE_STORE_DISK {
            // Observe FIRST, before any storage action. If
            // `disk_maintenance` blocks inside the FS provider and never
            // returns, this step's snapshot has already been published —
            // so the scrape/log shows the state going INTO the flush and
            // `flush_attempts` exceeding `flush_completions + failures +
            // backpressure` pins the block to the flush call itself.
            // Emitting after the action would report nothing at all: a
            // blackout exactly when the report is needed.
            disk_observe(worker);
            disk_maintenance(worker);
            drive_command_log(worker);
            drain_retirements(worker);
        }
        drain_epoch_events(worker);
        drain_snapshot_ctl(worker);
        answer_marker(worker);
        capture_step(worker);
        tell_records(worker);
        drain_expire(worker);
        drive_expiry_resume(worker);
        publish_retention_claim(worker);
        maybe_request_ts_lease(worker);
        propose_chunk_sweep(worker);
        propose_history_compact(worker);
    }
    let drain_t0 = unsafe { now_us(worker) };
    let scans0 = worker.disk_state.scans_opened.get();
    let skips0 = worker.disk_state.scans_skipped.get();
    let blocks0 = worker.disk_state.blocks_read.get();
    let (reads0, rbytes0, opens0) = worker.fs_storage.read_counters();
    // A reply still waiting for room goes first; until it is written no
    // command is taken (the channel holds them).
    let mut budget = if unsafe { flush_reply(worker) } {
        PER_TICK_DRAIN_BUDGET
    } else {
        0
    };
    let mut drained = 0u32;
    let mut spilled = false;
    // A held (paused) command gets its slice FIRST, inside the drain
    // window so its cost counts against `DRAIN_BUDGET_US` like any
    // other command's.
    if budget > 0 && unsafe { drive_held_command(worker) } {
        budget -= 1;
        drained += 1;
    }
    while budget > 0 {
        // Time check FIRST for every command after the first: a step
        // must always make some progress, but it must never START work
        // it has no budget left for. Whatever is left stays queued and
        // is drained next step — the channel is the spill buffer.
        if drained > 0 && unsafe { now_us(worker) }.wrapping_sub(drain_t0) >= DRAIN_BUDGET_US {
            spilled = true;
            break;
        }
        let made_progress = unsafe { drain_next(worker) };
        if !made_progress {
            break;
        }
        budget -= 1;
        drained += 1;
        let room = if worker.batch_open {
            batch_has_room(worker)
        } else {
            worker.reply_stash_len == 0
        };
        if !room {
            break;
        }
    }
    // What this step's commands logged is synced once, and answered.
    if worker.batch_open {
        unsafe {
            if flush_reply(worker) {
                flush_events(worker);
            }
        }
    }
    unsafe { say_working(worker) };
    // Report the applied position upstream whenever it moved. This is
    // the half of the linearizable-read fence that only this module can
    // supply: consensus knows when IT applied through the fence index,
    // but the store a read actually queries lives here, behind a
    // channel. Reporting on change keeps it off the hot path — the
    // position advances once per committed batch, not once per command.
    //
    // Best-effort: on backpressure `published_applied_index` stays put
    // and the next step retries. A late report can only make the router
    // hold a linearizable read longer (and, past its deadline, fail it
    // closed); it can never release one early.
    unsafe {
        if worker.committed_in >= 0
            && worker.applied_index > worker.published_applied_index
            && worker.responses_out >= 0
        {
            let sys = &*worker.syscalls;
            // Payload `[partition_id:u16][term:u64][index:u64]` (18 bytes).
            // The partition leads so the router fences per-partition.
            let mut env = [0u8; 21];
            env[0] = MSG_APP_APPLIED_POS;
            env[1] = 18;
            env[2] = 0;
            env[3..5].copy_from_slice(&worker.partition_id.to_le_bytes());
            env[5..13].copy_from_slice(&worker.applied_term.to_le_bytes());
            env[13..21].copy_from_slice(&worker.applied_index.to_le_bytes());
            if (sys.channel_write)(worker.responses_out, env.as_mut_ptr(), 21) == 21 {
                worker.published_applied_index = worker.applied_index;
            }
        }
    }
    unsafe {
        let drain_us = now_us(worker).wrapping_sub(drain_t0);
        if drain_us >= DRAIN_LOG_US {
            let mut buf = [0u8; 160];
            let mut n = write_prefix(&mut buf, 0, b"[kvw] drain n=");
            n = write_dec(&mut buf, n, u64::from(drained));
            n = write_prefix(&mut buf, n, b" msg=");
            n = write_dec(&mut buf, n, u64::from(worker.last_msg));
            n = write_prefix(&mut buf, n, b" op=");
            n = write_dec(&mut buf, n, u64::from(worker.last_op));
            n = write_prefix(&mut buf, n, b" us=");
            n = write_dec(&mut buf, n, drain_us);
            n = write_prefix(&mut buf, n, b" spill=");
            n = write_dec(&mut buf, n, u64::from(spilled));
            n = write_prefix(&mut buf, n, b" mem=");
            n = write_dec(&mut buf, n, u64::from(worker.disk_state.mem_count));
            n = write_prefix(&mut buf, n, b" runs=");
            n = write_dec(&mut buf, n, u64::from(worker.disk_state.run_count));
            // Which runs the lookups actually touched. `scan` counts run
            // scans OPENED (block I/O); `skip` counts those the Bloom
            // filter ruled out for free. `n=1` with a big `us` and
            // `scan>=1` is a POSITIVE lookup walking blocks — the case a
            // sparse index would fix. `n=1`, big `us`, `scan=0` means
            // the read path was not involved and the cost is elsewhere.
            n = write_prefix(&mut buf, n, b" scan=");
            n = write_dec(
                &mut buf,
                n,
                worker.disk_state.scans_opened.get().wrapping_sub(scans0),
            );
            n = write_prefix(&mut buf, n, b" skip=");
            n = write_dec(
                &mut buf,
                n,
                worker.disk_state.scans_skipped.get().wrapping_sub(skips0),
            );
            // Run BLOCKS physically loaded. `scan=1 blocks=1` is the
            // sparse index doing its job; `scan=1 blocks=12` means the
            // index is not being consulted and the lookup walked the
            // whole run.
            n = write_prefix(&mut buf, n, b" blocks=");
            n = write_dec(
                &mut buf,
                n,
                worker.disk_state.blocks_read.get().wrapping_sub(blocks0),
            );
            // Storage-level read CALLS and bytes. Each call is a full
            // FS_OPEN + FS_SEEK + FS_READ + FS_CLOSE, and FS_OPEN on
            // FAT32 linearly scans the directory — which the run files
            // keep growing. `us / reads` is therefore the cost of one
            // open, and it is the number that decides whether the
            // remaining time is the block reads or the opens around
            // them. Counted at the storage layer so a footer read or a
            // whole-file verify cannot hide behind the block counter.
            let (reads1, rbytes1, opens1) = worker.fs_storage.read_counters();
            n = write_prefix(&mut buf, n, b" reads=");
            n = write_dec(&mut buf, n, reads1.wrapping_sub(reads0));
            n = write_prefix(&mut buf, n, b" rkb=");
            n = write_dec(&mut buf, n, rbytes1.wrapping_sub(rbytes0) / 1024);
            // FS_OPEN calls the read path actually issued. `reads`
            // climbing while `opens` stays near zero IS the descriptor
            // cache working — proof rather than an inference from
            // timing.
            n = write_prefix(&mut buf, n, b" opens=");
            n = write_dec(&mut buf, n, opens1.wrapping_sub(opens0));
            log_line(worker, &buf, n);
        }
    }
    #[cfg(feature = "store_provider")]
    unsafe {
        provider_step(worker);
    }
    // The drain's budget or time ran out with commands left on the channel:
    // they wait for the next pass, not for the next write.
    worker.again |= spilled || (budget == 0 && drained > 0);
    if worker.syscalls.is_null() {
        return StepReturn::Continue;
    }
    unsafe {
        let sys = &*worker.syscalls;
        let now = dev_millis(sys);
        if waits_for_image(worker) && now.wrapping_sub(worker.waiting_log_ms) >= WAITING_LOG_MS {
            worker.waiting_log_ms = now;
            log_waiting(worker);
        }
        // Memory mode only — in disk mode `disk_observe` already emits
        // ids 0-2 on the wall-clock cadence at the top of the step.
        if worker.state_store != STATE_STORE_DISK
            && telemetry::counters_due(sys, now, &mut worker.counters_ms)
        {
            telemetry::emit_counters(
                &*worker.syscalls,
                &[worker.m_applied, worker.m_reads, worker.m_snapshot_chunks],
            );
            // App-snapshot refusal counter (id 22) — the memory store
            // is exactly where an over-budget body can refuse.
            emit_counters_at(&*worker.syscalls, 22, &[worker.m_snapshot_refusals]);
            // Memory mode reports its effective config too — a scrape
            // must never have to infer the provider from an ABSENCE.
            emit_effective_config_gauges(
                &*worker.syscalls,
                worker.state_store,
                worker.root_path,
                worker.store_id,
            );
        }
        let provider_waited = worker.fs_storage.provider_waits() != waits0;
        arm_wake(worker, sys, provider_waited);
    }
    StepReturn::Continue
}

/// After a storage action the device refused for lack of room, how long
/// before it is asked again when nothing else steps the worker.
const DEVICE_FULL_RETRY_MS: u64 = 1000;

/// Storage work a step moves on, left now: recovery, a flush, a merge, a
/// retired file to delete, the command log to recover, replay or settle,
/// a batch's sync, an image chunk the store has not taken, a paused
/// command, or the store.log import. A device left full waits on
/// [`DEVICE_FULL_RETRY_MS`] instead.
fn storage_owed(worker: &WorkerState) -> bool {
    #[cfg(feature = "store_provider")]
    // SAFETY: the provider's state is this worker's heap, set at
    // construction while `provides`.
    let importing = worker.prov.provides
        && worker.prov.import_phase != IMPORT_NONE
        && store_serving(worker)
        && (worker.sweep_wrap == 0 || unsafe { (*worker.prov.state).report().registered });
    #[cfg(not(feature = "store_provider"))]
    let importing = false;
    if importing || worker.held_active || worker.import_pending {
        return true;
    }
    if worker.state_store != STATE_STORE_DISK {
        return false;
    }
    match worker.disk_phase {
        DISK_PHASE_RECOVERING => true,
        DISK_PHASE_SERVING => {
            let full = worker.disk_state.device_full();
            worker.disk_flush_active
                || (worker.disk_flush_wanted && !full)
                || worker.disk_compact_active
                || worker.disk_state.retire_count > 0
                || worker.batch_open
                || (worker.command_log != 0
                    && (worker.clog_phase != CLOG_LIVE || worker.clog.pending()))
        }
        _ => false,
    }
}

/// Arm the worker's next step before it returns `Continue`: the next pass
/// while work is left that a step moves on (unless the device, answering
/// it to wait, steps the worker itself once it moves), else the earliest
/// deadline: a sweep, a history Compact, the retention claim, the GC floor
/// asked again, a timestamp lease asked again, a command still waiting
/// told to the router, a slow write's hold, a copy given up, a fence given
/// up, the store provider's re-offers, the `[kvw]` lines and the counters.
/// Inputs, and outputs that refused a write, step it without a window.
unsafe fn arm_wake(worker: &mut WorkerState, sys: &SyscallTable, provider_waited: bool) {
    let now = dev_millis(sys);
    let mut w = Wake::new(now);
    w.again_if(worker.again);
    w.again_if(storage_owed(worker) && !provider_waited);
    if !worker.propose_refused && worker.sweep_out >= 0 {
        if let Some(at) = sweep_due_ms(worker, now) {
            w.at(at);
        }
        if let Some(at) = compact_due_ms(worker, now) {
            w.at(at);
        }
    }
    if worker.compaction_floor_out >= 0 {
        w.at(if worker.gc_claimed {
            worker.gc_claim_ms.saturating_add(GC_CLAIM_INTERVAL_MS)
        } else {
            now
        });
    }
    if let Some(at) = ts_request_due_ms(worker) {
        w.at(at);
    }
    if worker.working_owed {
        w.after(worker.working_said_ms, lwire::KV_WORKING_INTERVAL_MS);
    }
    if worker.slow_seen {
        w.ahead(worker.slow_until_ms);
    }
    if let Some(job) = worker.capture {
        let idle = if worker.state_store == STATE_STORE_DISK {
            CAPTURE_IDLE_MS
        } else {
            CAPTURE_IDLE_MEMORY_MS
        };
        w.after(job.since_ms, idle + 1);
    }
    if waits_for_image(worker) {
        w.after(worker.waiting_log_ms, WAITING_LOG_MS);
    }
    if worker.state_store == STATE_STORE_DISK {
        if dev_telemetry_enabled(sys) {
            w.after(worker.disk_observe_ms, DISK_OBSERVE_INTERVAL_MS);
        }
        // The disk heartbeat line is unconditional (see `disk_observe`).
        w.after(worker.disk_heartbeat_ms, DISK_HEARTBEAT_LOG_MS);
        if worker.disk_phase == DISK_PHASE_SERVING {
            if worker.disk_fence_since_ms != NO_FENCE {
                w.after(worker.disk_fence_since_ms, DISK_FENCE_STALL_MS);
            } else if DiskStore::new(&mut worker.disk_state, &mut worker.fs_storage)
                .any_fence_active()
            {
                w.after(now, DISK_FENCE_STALL_MS);
            }
            if worker.disk_flush_wanted && worker.disk_state.device_full() {
                w.after(now, DEVICE_FULL_RETRY_MS);
            }
            let wanted = worker.gc_committed_floor;
            if !worker.disk_flush_active
                && !worker.disk_compact_active
                && wanted > worker.disk_state.compaction_floor
            {
                if worker.floor_asked == wanted {
                    w.after(worker.floor_asked_ms, FLOOR_ASK_MS);
                } else if !provider_waited {
                    w.again();
                }
            }
        }
    } else if let Some(at) = telemetry::counters_next_ms(sys, worker.counters_ms) {
        w.at(at);
    }
    #[cfg(feature = "store_provider")]
    if worker.prov.provides && !worker.prov.state.is_null() {
        let pv = &*worker.prov.state;
        if worker.prov.open || worker.prov.import_phase != IMPORT_NONE {
            w.again_if(pv.step_owed(!worker.offer_refused));
            if let Some(ms) = pv.due_in_ms() {
                w.after(now, u64::from(ms));
            }
        }
        if dev_telemetry_enabled(sys) {
            w.after(worker.provider_hb_ms, PROVIDER_HB_MS);
        }
    }
    w.arm(sys);
}

/// Ids 17-18: the EFFECTIVE `state_store` / `root_path` this instance
/// parsed out of its params TLV. Emitted from
/// BOTH the disk and the memory cadence, so `cfg_state_store` is always
/// present in a scrape and a config/runtime disagreement is one value
/// away instead of an inference from missing metrics.
unsafe fn emit_effective_config_gauges(
    sys: &SyscallTable,
    state_store: u8,
    root_path: u8,
    store_id: u8,
) {
    telemetry::emit_gauges(
        sys,
        17,
        &[
            u64::from(state_store),
            u64::from(root_path),
            u64::from(store_id),
        ],
    );
}

/// One bounded disk-provider storage action per step (disk mode only):
///
/// - `RECOVERING`: attempt `DiskStore::recover()`. answer::RETRY-patient —
///   while the FS provider is still initialising the attempt repeats
///   next step (the WAL's wait idiom); any hard fault QUARANTINES the
///   store (fail closed — never serve over a store that failed
///   recovery validation). Success seeds the engine revision from the
///   recovered `highest_revision` and opens command intake.
/// - `SERVING` with a compaction in flight: one bounded
///   `COMPACT_STEP_RECORDS` compact step.
/// - `SERVING` with `flush_wanted`: one memtable flush (worst-case
///   cost documented in the module docs); a full run set starts the
///   bounded compaction instead.
unsafe fn disk_maintenance(worker: &mut WorkerState) {
    disk_fence_watchdog(worker);
    match worker.disk_phase {
        DISK_PHASE_RECOVERING => {
            // Preallocate the manifest A/B pair BEFORE recovering, one
            // slot per step. Creating a file on FAT32 measured 159 ms
            // on the rig; doing both here in one step would blow the
            // deadline at boot and kill the module before it ever
            // served — the same failure the A/B pair removes from the
            // publish path. One bounded action per step, exactly like
            // every other storage action in this function.
            {
                let mut store = DiskStore::new(&mut worker.disk_state, &mut worker.fs_storage);
                if !store.prepared() {
                    match store.prepare_step() {
                        Ok(Progress::Done) => {}
                        Ok(Progress::InProgress { .. }) => return,
                        // The device could not take the slot's action now
                        // (or is still mounting): asked again next step,
                        // where it stands.
                        Err(StoreError::Backpressure) => {
                            worker.disk_io_waits = worker.disk_io_waits.wrapping_add(1);
                            worker.disk_degraded_steps =
                                worker.disk_degraded_steps.saturating_add(1);
                            return;
                        }
                        Err(_) => {
                            worker.disk_degraded_steps =
                                worker.disk_degraded_steps.saturating_add(1);
                            log_disk_answer(worker, b"[kvw] disk QUARANTINE prepare answer=");
                            worker.disk_phase = DISK_PHASE_QUARANTINED;
                            return;
                        }
                    }
                }
            }
            // One bounded slice of recovery per step; a storage call the
            // device cannot take now is asked again next step, recovery
            // standing exactly where it was (its listing, the run being
            // verified, the delete in flight).
            let outcome = {
                let mut store = DiskStore::new(&mut worker.disk_state, &mut worker.fs_storage);
                store.recover_step()
            };
            if matches!(outcome, Ok(Progress::InProgress { .. })) {
                return;
            }
            let recovered = matches!(outcome, Ok(Progress::Done));
            if recovered {
                // Resume at the position the manifest was published at:
                // the log's next entry is the one after it. The runs may
                // hold records past it (a flush that froze before its
                // position was stamped): their entries apply again, and an
                // op is never published in part, so each replaces its own.
                let durable = worker.disk_state.durable;
                worker.disk_state.pending = durable;
                resume_from(worker, &durable);
                worker.disk_revision = if worker.committed_in >= 0 || worker.command_log != 0 {
                    durable.revision
                } else {
                    // Nothing will bring an entry again: the runs are the
                    // store.
                    worker.disk_state.highest_revision
                };
                // `claim` fails only for a second partition.
                let _ = worker
                    .core
                    .reseed(worker.partition_id, durable.index, durable.term);
                worker.disk_phase = DISK_PHASE_SERVING;
                resume_expiry_service(worker);
                worker.disk_degraded_steps = 0;
                worker.disk_hard_faults = 0;
                worker.disk_fence_since_ms = NO_FENCE;
                if !worker.syscalls.is_null() {
                    let sys = &*worker.syscalls;
                    dev_log(sys, 2, b"[kvw] disk recover ok".as_ptr(), 21);
                }
            } else if outcome == Err(StoreError::Backpressure) {
                // The device (or a provider still mounting) made recovery
                // wait: stay in RECOVERING; the next step continues it.
                // Counted, so a provider that never comes up is visible in
                // the periodic degraded line rather than looking like a
                // silent idle module.
                worker.disk_io_waits = worker.disk_io_waits.wrapping_add(1);
                degraded(worker);
            } else {
                log_disk_answer(worker, b"[kvw] disk QUARANTINE recover answer=");
                worker.disk_phase = DISK_PHASE_QUARANTINED;
            }
        }
        DISK_PHASE_SERVING => {
            // A COMMITTED GC floor above the provider's current one is
            // the only thing that starts a floor-ADVANCING compaction
            // (the GC-floor contract). A flush in flight already holds an
            // open run file and goes first: `compact` refuses while it runs.
            if !worker.disk_flush_active && !worker.disk_compact_active {
                if let Some(floor) = enforceable_floor(worker) {
                    worker.disk_compact_active = true;
                    worker.disk_compact_cursor = 0;
                    worker.disk_compact_floor = floor;
                }
            }
            // Space-driven BACKGROUND merge, armed well before the run set
            // fills. Without it runs only ever merge at MAX_RUNS (a refused
            // flush) or on a committed GC floor (which needs GC enablement),
            // so on a steady write trickle the run count grows without bound
            // — and the READ side pays for it: every merged walk opens every
            // run, and a version scan visits every run's blocks in its span.
            // Only the newest runs of a size are merged, so the count stays
            // bounded without rewriting the whole store each time. The
            // floor stays the one in force: it reclaims nothing.
            if !worker.disk_flush_active
                && !worker.disk_compact_active
                && worker.disk_state.merge_due()
            {
                worker.disk_compact_active = true;
                worker.disk_compact_cursor = 0;
                worker.disk_compact_floor = worker.disk_state.compaction_floor;
            }
            // A memtable that must drain goes before a merge: a write that
            // waits for room (and the command log behind it) waits on the
            // flush alone, never on a merge of every run (seconds on a
            // loaded board). The store lets a flush run while the merge is
            // paused short of its manifest, and the merge publishes over
            // the flushed run (`DiskState::compact_pausable`). With the run
            // set full the flush cannot start: the merge goes first.
            let flush_first = worker.disk_flush_active
                || (worker.disk_flush_wanted
                    && worker.disk_state.flush_may_start()
                    && (worker.disk_state.run_count as usize) < kv_store::disk_store::MAX_RUNS);
            if worker.disk_compact_active && !worker.disk_flush_active && !flush_first {
                // Pinned at start — the provider refuses a mid-flight
                // floor change, and a compaction must not reclaim half
                // its input under one retention rule and half under
                // another. A floor committed while this one runs is
                // picked up by the next cycle.
                // Where the store's compaction stands: a write that needed
                // room may have driven it on, or to its end.
                let (floor, cursor) = match worker.disk_state.compaction_in_flight() {
                    Some(at) => at,
                    None if worker.disk_compact_cursor != 0 => {
                        // Finished for us: the merge is published.
                        worker.disk_compact_active = false;
                        return;
                    }
                    None => (worker.disk_compact_floor, 0),
                };
                let step_t0 = now_us(worker);
                let outcome = {
                    let mut store = DiskStore::new(&mut worker.disk_state, &mut worker.fs_storage);
                    if floor > store.state.compaction_floor {
                        store.compact(floor, cursor)
                    } else {
                        store.merge(floor, cursor)
                    }
                };
                worker.disk_compact_steps = worker.disk_compact_steps.wrapping_add(1);
                // Compaction is bounded per step like the flush, but it
                // merges over run FILES and publishes a manifest, so its
                // step can be long for reasons the flush's cannot. Timed
                // and reported on the same threshold as the drain, so a
                // slow compaction step names itself instead of looking
                // like a mystery gap between heartbeats.
                {
                    let step_us = now_us(worker).wrapping_sub(step_t0);
                    if step_us >= DRAIN_LOG_US {
                        let mut cbuf = [0u8; 96];
                        let mut cn = write_prefix(&mut cbuf, 0, b"[kvw] disk compact step us=");
                        cn = write_dec(&mut cbuf, cn, step_us);
                        cn = write_prefix(&mut cbuf, cn, b" cur=");
                        cn = write_dec(&mut cbuf, cn, cursor);
                        cn = write_prefix(&mut cbuf, cn, b" runs=");
                        cn = write_dec(&mut cbuf, cn, u64::from(worker.disk_state.run_count));
                        log_line(worker, &cbuf, cn);
                    }
                }
                match outcome {
                    Ok(Progress::Done) => {
                        worker.disk_compact_active = false;
                        worker.disk_degraded_steps = 0;
                        worker.disk_hard_faults = 0;
                        worker.disk_fence_since_ms = NO_FENCE;
                    }
                    Ok(Progress::InProgress { cursor: c }) => {
                        // Real forward progress: the fence is doing its
                        // job, so the starvation budget starts over.
                        worker.disk_compact_cursor = c;
                        worker.disk_degraded_steps = 0;
                        worker.disk_hard_faults = 0;
                        worker.disk_fence_since_ms = NO_FENCE;
                    }
                    // The device could not take the merge's storage action
                    // now (its block device is busy — the WAL's writes
                    // share it — or the provider is still mounting). The
                    // merge stands exactly where it was and the next step
                    // asks the same action again: nothing is restarted.
                    // A wait is the device's pace, not a stalled fence.
                    Err(StoreError::Backpressure)
                        if worker.disk_state.io_wait
                            && worker.disk_state.compaction_in_flight().is_some() =>
                    {
                        worker.disk_io_waits = worker.disk_io_waits.wrapping_add(1);
                        worker.disk_fence_since_ms = NO_FENCE;
                    }
                    // Busy (snapshot/install in flight): retry later.
                    //
                    // Counted, because this is the worst silent stall
                    // in the module: `disk_compact_active` stays set,
                    // so this branch `return`s every step and the flush
                    // below never runs at all. A capture or install
                    // that never clears therefore wedges the store with
                    // no fault, no phase change and no I/O — precisely
                    // the shape that reads as a healthy idle worker.
                    Err(StoreError::Backpressure) => {
                        worker.disk_flush_backpressure =
                            worker.disk_flush_backpressure.wrapping_add(1);
                        degraded(worker);
                    }
                    Err(_) => {
                        // Hard fault. Compaction is pure maintenance:
                        // the pre-compaction manifest is still the
                        // published truth, so retry within budget
                        // rather than losing the store outright.
                        worker.disk_compact_active = false;
                        degraded(worker);
                        worker.disk_hard_faults = worker.disk_hard_faults.saturating_add(1);
                        if worker.disk_hard_faults >= DISK_HARD_FAULT_BUDGET {
                            log_disk_answer(worker, b"[kvw] disk QUARANTINE compact answer=");
                            worker.disk_phase = DISK_PHASE_QUARANTINED;
                        }
                    }
                }
                return; // one bounded storage action per step
            }
            if worker.disk_flush_wanted || worker.disk_flush_active {
                // ONE BOUNDED CHUNK OF THE FLUSH PER STEP.
                //
                // A single `store.flush()` here — the whole memtable
                // (up to MEMTABLE_FLUSH_WATERMARK = 384 records,
                // ~1.7 MB) plus a fresh run file plus the manifest
                // plus an fsync, inside ONE `module_step` — would be
                // the only unbounded action in this function, and on
                // FAT32-over-NVMe it blows the step deadline and gets
                // the module TERMINATED (see the manifest's
                // step-deadline note): the graph serves exactly 384
                // writes and dies. No deadline could cover it: the
                // config validator caps the burst at
                // 16 x tick_us, and the flush costs more than that.
                //
                // `flush_step` writes at most FLUSH_STEP_RECORDS per
                // call and carries its partial block across calls, so
                // the run is byte-identical to a single-call flush
                // (the golden vectors in
                // tests/contract_disk_store.rs pin it). Only the
                // final chunk writes the footer, fsyncs and publishes,
                // so atomicity is untouched: a crash at any chunk
                // boundary leaves the previous manifest as truth and
                // the partial run as a recover()-collected orphan.
                //
                // `attempts` is still counted BEFORE the first chunk,
                // so `attempts > completions + failures + backpressure`
                // still means "entered and never returned".
                if !worker.disk_flush_active {
                    worker.disk_flush_attempts = worker.disk_flush_attempts.wrapping_add(1);
                    worker.disk_flush_active = true;
                    worker.disk_flush_chunks = 0;
                    worker.disk_flush_t0 = now_ms(worker);
                    let mut buf = [0u8; 64];
                    let mut n = write_prefix(&mut buf, 0, b"[kvw] disk flush begin mem=");
                    n = write_dec(&mut buf, n, u64::from(worker.disk_state.mem_count));
                    n = write_prefix(&mut buf, n, b" runs=");
                    n = write_dec(&mut buf, n, u64::from(worker.disk_state.run_count));
                    log_line(worker, &buf, n);
                }
                let chunk_t0 = now_ms(worker);
                let (outcome, phase) = {
                    let mut store = DiskStore::new(&mut worker.disk_state, &mut worker.fs_storage);
                    let r = store.flush_step();
                    (r, store.flush_phase())
                };
                worker.disk_flush_chunks = worker.disk_flush_chunks.wrapping_add(1);
                let chunk_ms = now_ms(worker).wrapping_sub(chunk_t0);
                // Per-chunk cost, so one capture shows both the slice
                // cost and (on the last chunk) the irreducible
                // footer+fsync+publish tail.
                {
                    let mut buf = [0u8; 96];
                    let mut n = write_prefix(&mut buf, 0, b"[kvw] disk flush chunk k=");
                    n = write_dec(&mut buf, n, u64::from(worker.disk_flush_chunks));
                    // 0 = records, 1 = run fence poll, 2 = manifest
                    // fence poll. Separates "records are slow" from
                    // "the device fence is slow" in one capture.
                    n = write_prefix(&mut buf, n, b" ph=");
                    n = write_dec(&mut buf, n, u64::from(phase));
                    n = write_prefix(&mut buf, n, b" ms=");
                    n = write_dec(&mut buf, n, chunk_ms);
                    n = write_prefix(&mut buf, n, b" mem=");
                    n = write_dec(&mut buf, n, u64::from(worker.disk_state.mem_count));
                    log_line(worker, &buf, n);
                }
                if matches!(outcome, Ok(Progress::InProgress { .. })) {
                    // Real forward progress. Reset the starvation
                    // counters exactly as the compaction step does — a
                    // healthy multi-step flush must never look like a
                    // stall to the watchdog.
                    worker.disk_degraded_steps = 0;
                    worker.disk_hard_faults = 0;
                    worker.disk_fence_since_ms = NO_FENCE;
                    return; // one bounded storage action per step
                }
                if outcome == Err(StoreError::Backpressure) && worker.disk_state.flush_active() {
                    // The device could not take the flush's storage action
                    // now. The flush stands where it was — its run file,
                    // its blocks, its fence — and the next step asks the
                    // same action again; nothing is written twice and
                    // nothing restarts, however long the device takes.
                    worker.disk_io_waits = worker.disk_io_waits.wrapping_add(1);
                    return;
                }
                worker.disk_flush_active = false;
                {
                    let ms = now_ms(worker).wrapping_sub(worker.disk_flush_t0);
                    let mut buf = [0u8; 96];
                    let mut n = write_prefix(&mut buf, 0, b"[kvw] disk flush end ok=");
                    n = write_dec(&mut buf, n, u64::from(outcome.is_ok()));
                    n = write_prefix(&mut buf, n, b" chunks=");
                    n = write_dec(&mut buf, n, u64::from(worker.disk_flush_chunks));
                    n = write_prefix(&mut buf, n, b" ms=");
                    n = write_dec(&mut buf, n, ms);
                    n = write_prefix(&mut buf, n, b" mem=");
                    n = write_dec(&mut buf, n, u64::from(worker.disk_state.mem_count));
                    n = write_prefix(&mut buf, n, b" runs=");
                    n = write_dec(&mut buf, n, u64::from(worker.disk_state.run_count));
                    log_line(worker, &buf, n);
                }
                let outcome = outcome.map(|_| ());
                match outcome {
                    Ok(()) => {
                        worker.disk_flush_wanted = false;
                        worker.disk_degraded_steps = 0;
                        worker.disk_hard_faults = 0;
                        worker.disk_fence_since_ms = NO_FENCE;
                        worker.disk_flush_completions =
                            worker.disk_flush_completions.wrapping_add(1);
                    }
                    Err(StoreError::Backpressure) => {
                        // Refused before any I/O: the run set is full,
                        // or a capture/install/compaction holds the
                        // store. Run set full → merge in bounded steps
                        // and retry later; anything else just retries.
                        //
                        // Left unrecorded — no counter, no log, no
                        // phase change — a capture or install that
                        // never completes leaves the worker retrying a
                        // permanently-refused flush in total silence.
                        // It is counted and degraded-marked, so the
                        // stall shows up on both channels.
                        worker.disk_flush_backpressure =
                            worker.disk_flush_backpressure.wrapping_add(1);
                        degraded(worker);
                        if worker.disk_state.run_count as usize >= kv_store::disk_store::MAX_RUNS {
                            worker.disk_compact_active = true;
                            worker.disk_compact_cursor = 0;
                            // Space-driven merge, NOT a retention
                            // decision: run at the floor already in
                            // force so it reclaims nothing new. A full
                            // run set is a reason to merge; it is never
                            // a reason to destroy history.
                            worker.disk_compact_floor = worker.disk_state.compaction_floor;
                        }
                    }
                    Err(_) => {
                        // Hard fault. A failed flush publishes nothing:
                        // the memtable still holds every record and the
                        // last published manifest is untouched, so the
                        // durable state is exactly what recovery would
                        // find. Retry within budget — quarantining on
                        // the first device hiccup is a permanent,
                        // unrecoverable loss of the store.
                        worker.disk_flush_failures = worker.disk_flush_failures.wrapping_add(1);
                        degraded(worker);
                        worker.disk_hard_faults = worker.disk_hard_faults.saturating_add(1);
                        if worker.disk_hard_faults >= DISK_HARD_FAULT_BUDGET {
                            log_disk_answer(worker, b"[kvw] disk QUARANTINE flush answer=");
                            worker.disk_phase = DISK_PHASE_QUARANTINED;
                        }
                    }
                }
            }
        }
        _ => {} // QUARANTINED: hold everything (fail closed)
    }
}

/// A step of storage work that got nowhere. A full device is not one: it is
/// waited out, however long that takes.
fn degraded(worker: &mut WorkerState) {
    if !worker.disk_state.device_full() {
        worker.disk_degraded_steps = worker.disk_degraded_steps.saturating_add(1);
    }
}

/// The committed GC floor as far as this store may enforce it now
/// (`kv_store::reclaim_floor`: a live hold, or what a restart would read
/// again, keeps it back), or `None` while that is no higher than the floor
/// in force. Asked once per floor, then every [`FLOOR_ASK_MS`]: a hold can
/// last.
unsafe fn enforceable_floor(worker: &mut WorkerState) -> Option<u64> {
    let wanted = worker.gc_committed_floor;
    let in_force = worker.disk_state.compaction_floor;
    let now = now_ms(worker);
    if wanted <= in_force
        || (worker.floor_asked == wanted
            && now < worker.floor_asked_ms.saturating_add(FLOOR_ASK_MS))
    {
        return None;
    }
    let now_ms = worker.committed_now_ms;
    let store = DiskStore::new(&mut worker.disk_state, &mut worker.fs_storage);
    let mut mat = DiskMaterializer::new(store, worker.disk_revision);
    // `None`: the device deferred the read of the holds. Next step.
    let floor = kv_store::reclaim_floor(&mut mat, wanted, now_ms)?;
    worker.floor_asked = wanted;
    worker.floor_asked_ms = now;
    (floor > in_force).then_some(floor)
}

/// Delete one queued retired run file now, whatever else is wanted: the
/// construction-time import, where no step runs to drain them.
#[cfg(feature = "store_provider")]
unsafe fn drain_retirements_now(worker: &mut WorkerState) {
    if worker.state_store != STATE_STORE_DISK
        || worker.disk_phase != DISK_PHASE_SERVING
        || worker.disk_state.retire_count == 0
    {
        return;
    }
    let mut store = DiskStore::new(&mut worker.disk_state, &mut worker.fs_storage);
    let _ = store.retire_step();
}

/// Drain ONE queued retired-run deletion per step, only when no other
/// storage action ran. Each FAT32 delete frees a whole cluster chain
/// synchronously (~35 ms on the rig), which is why they queue instead
/// of running inside the compaction's manifest-adoption step.
unsafe fn drain_retirements(worker: &mut WorkerState) {
    if worker.state_store != STATE_STORE_DISK
        || worker.disk_phase != DISK_PHASE_SERVING
        || worker.disk_state.retire_count == 0
        // On a full device these give the room the others wait for.
        || (!worker.disk_state.device_full()
            && (worker.disk_flush_active
                || worker.disk_flush_wanted
                || worker.disk_compact_active))
    {
        return;
    }
    let t0 = now_us(worker);
    let outcome = {
        let mut store = DiskStore::new(&mut worker.disk_state, &mut worker.fs_storage);
        store.retire_step()
    };
    let us = now_us(worker).wrapping_sub(t0);
    let mut buf = [0u8; 96];
    let mut n = write_prefix(&mut buf, 0, b"[kvw] disk retire us=");
    n = write_dec(&mut buf, n, us);
    n = write_prefix(&mut buf, n, b" ok=");
    n = write_dec(&mut buf, n, u64::from(matches!(outcome, Ok(true))));
    n = write_prefix(&mut buf, n, b" left=");
    n = write_dec(&mut buf, n, u64::from(worker.disk_state.retire_count));
    log_line(worker, &buf, n);
}

/// Bounded-starvation watchdog: enforce that no exclusion fence holds
/// off the write path for more than [`DISK_FENCE_STALL_MS`].
///
/// See that constant for the reasoning. In short: a snapshot capture or
/// an install refuses `apply` and `flush` with `Backpressure` (a transfer
/// capture refuses neither), a compaction refuses a flush once it stands
/// at its manifest, and an abandoned install stream leaves its fence
/// latched with nothing left to clear it. Every fence is safely
/// abortable and every one of those operations is retryable, so the
/// fence loses the tie against serving writes.
///
/// The abort is loud — one log line naming which fences were held — and
/// counted, because reaching this point always means something upstream
/// (a snapshot stream, a compaction) failed to finish and that is worth
/// investigating even though the store recovers.
///
/// A CHUNKED FLUSH IS DELIBERATELY NOT A FENCE HERE, and this is the
/// load-bearing consequence of chunking. The three fences are watched
/// because they hold off the write path — `apply` refused outright, or
/// the flush a full memtable waits for. A flush does not: `apply` is
/// accepted throughout, right up to the memtable's capacity. So a flush
/// in flight is not starving
/// anything and must not be counted against the stall budget, or this
/// watchdog would abort a perfectly healthy 12-chunk flush partway
/// through and orphan its run file every single time.
///
/// The flush is not unwatched, though. Each successful `flush_step`
/// resets `disk_degraded_steps` / `disk_hard_faults` /
/// `disk_fence_since_ms` exactly as a compaction step does, so a flush
/// that stops making progress still shows up as degraded steps and
/// still spends the hard-fault budget through the error arms below.
unsafe fn disk_fence_watchdog(worker: &mut WorkerState) {
    let held = {
        let store = DiskStore::new(&mut worker.disk_state, &mut worker.fs_storage);
        if !store.any_fence_active() {
            0u8
        } else {
            u8::from(store.install_active()) << 1 | u8::from(store.compact_active()) << 2
        }
    };
    if held == 0 {
        worker.disk_fence_since_ms = NO_FENCE;
        return;
    }
    let now = now_ms(worker);
    if worker.disk_fence_since_ms == NO_FENCE {
        worker.disk_fence_since_ms = now;
    }
    if now
        < worker
            .disk_fence_since_ms
            .saturating_add(DISK_FENCE_STALL_MS)
    {
        return;
    }
    {
        let mut store = DiskStore::new(&mut worker.disk_state, &mut worker.fs_storage);
        store.abort_fences();
    }
    worker.disk_fence_since_ms = NO_FENCE;
    worker.disk_fence_aborts = worker.disk_fence_aborts.wrapping_add(1);
    // An aborted install leaves the store EMPTY by REPLACE semantics.
    if held & 0b010 != 0 {
        fail_install(worker, b"stalled");
    }
    // A compaction abandoned mid-flight must not be resumed: its cursor
    // refers to a fence that no longer exists.
    if held & 0b100 != 0 {
        worker.disk_compact_active = false;
        worker.disk_compact_cursor = 0;
    }
    if !worker.syscalls.is_null() {
        let mut buf = [0u8; 96];
        let mut n = write_prefix(&mut buf, 0, b"[kvw] disk FENCE ABORT held=");
        n = write_dec(&mut buf, n, u64::from(held));
        n = write_prefix(&mut buf, n, b" (2=install 4=compact) ms=");
        n = write_dec(&mut buf, n, DISK_FENCE_STALL_MS);
        dev_log(&*worker.syscalls, DISK_LOG_LEVEL, buf.as_ptr(), n);
    }
}

/// Disk state-store observability, on a WALL-CLOCK cadence, emitted at
/// the top of every step BEFORE any storage action is attempted.
///
/// Two channels, because they fail differently:
///
/// - **Metrics** (the telemetry ring → `fluxor-collect`). The scrape survives a wedged request
///   path, so this is the reliable channel. Ids follow the manifest's
///   `[observability] metrics` order: 0-2 the pre-existing counters,
///   9-13 the disk counters, 3-8 the disk gauges.
/// - **A heartbeat log line**, unconditional whenever the disk store is
///   selected. Unconditional is the point: a line that only appears when
///   something is wrong cannot distinguish "healthy" from "the log
///   channel is dead" from "the module is blocked mid-step". With an
///   always-on heartbeat, ABSENT means the channel or the step loop is
///   dead, FROZEN means the module is blocked inside a step, and
///   ADVANCING means the numbers on it are the truth.
unsafe fn disk_observe(worker: &mut WorkerState) {
    if worker.syscalls.is_null() {
        return;
    }
    let sys = &*worker.syscalls;
    let now = dev_millis(sys);

    if now.wrapping_sub(worker.disk_observe_ms) >= DISK_OBSERVE_INTERVAL_MS {
        worker.disk_observe_ms = now;
        telemetry::emit_counters(
            sys,
            &[worker.m_applied, worker.m_reads, worker.m_snapshot_chunks],
        );
        telemetry::emit_gauges(
            sys,
            3,
            &[
                u64::from(worker.disk_phase),
                u64::from(worker.disk_degraded_steps),
                u64::from(worker.disk_hard_faults),
                // Metrics are unsigned and every answer here is <= 0, so
                // the magnitude is emitted and the sign is implied.
                // 0 = none, 11 = answer::RETRY, 2 = NOT_FOUND, 5 = IO_FAILED,
                // 28 = NO_SPACE, 38 = UNKNOWN_OP.
                answer_magnitude(worker.fs_storage.last_answer()),
                u64::from(worker.disk_state.mem_count),
                u64::from(worker.disk_state.run_count),
            ],
        );
        // Counters share the same declaration order, continuing at 9.
        emit_counters_at(
            sys,
            9,
            &[
                worker.disk_flush_attempts,
                worker.disk_flush_completions,
                worker.disk_flush_failures,
                worker.disk_flush_backpressure,
                worker.disk_cmd_flush_faults,
                worker.disk_fence_aborts,
                worker.gc_floor_commits,
                worker.gc_claims_published,
            ],
        );
        emit_effective_config_gauges(sys, worker.state_store, worker.root_path, worker.store_id);
        // Commit-timestamp assignment counters (ids 20, 21), the
        // app-snapshot refusal counter (id 22) and the chunk sweeps
        // (ids 23, 24).
        emit_counters_at(
            sys,
            20,
            &[
                worker.m_ts_stamped,
                worker.m_ts_unstamped,
                worker.m_snapshot_refusals,
                worker.sweeps_proposed,
                worker.sweeps_applied,
            ],
        );
    }

    if now.wrapping_sub(worker.disk_heartbeat_ms) < DISK_HEARTBEAT_LOG_MS {
        return;
    }
    worker.disk_heartbeat_ms = now;
    // ph=phase fw=flush_wanted ca=compact_active deg=degraded_steps
    // hard=hard_faults answer=last_answer fault=last_fault (LocalFault as u8:
    // 0 none, 1 list overflow, 2 fence lost, 3 past seek range)
    // mem=memtable runs=run_files
    // fa/fc/ff/fb=flush attempts/completions/failures/backpressure
    let mut buf = [0u8; 448];
    // `ss`/`rp` are the EFFECTIVE params — repeated on
    // every heartbeat so a capture that misses the init line still
    // proves which provider this worker actually selected.
    let mut n = write_prefix(&mut buf, 0, b"[kvw] disk hb ss=");
    n = write_dec(&mut buf, n, u64::from(worker.state_store));
    n = write_prefix(&mut buf, n, b" rp=");
    n = write_dec(&mut buf, n, u64::from(worker.root_path));
    n = write_prefix(&mut buf, n, b" ph=");
    n = write_dec(&mut buf, n, u64::from(worker.disk_phase));
    n = write_prefix(&mut buf, n, b" fw=");
    n = write_dec(&mut buf, n, u64::from(worker.disk_flush_wanted));
    n = write_prefix(&mut buf, n, b" ca=");
    n = write_dec(&mut buf, n, u64::from(worker.disk_compact_active));
    n = write_prefix(&mut buf, n, b" deg=");
    n = write_dec(&mut buf, n, u64::from(worker.disk_degraded_steps));
    n = write_prefix(&mut buf, n, b" hard=");
    n = write_dec(&mut buf, n, u64::from(worker.disk_hard_faults));
    n = write_prefix(&mut buf, n, b" answer=");
    n = write_signed(&mut buf, n, worker.fs_storage.last_answer());
    n = write_prefix(&mut buf, n, b" fault=");
    n = write_dec(&mut buf, n, u64::from(worker.fs_storage.last_fault() as u8));
    n = write_prefix(&mut buf, n, b" mem=");
    n = write_dec(&mut buf, n, u64::from(worker.disk_state.mem_count));
    n = write_prefix(&mut buf, n, b" runs=");
    n = write_dec(&mut buf, n, u64::from(worker.disk_state.run_count));
    n = write_prefix(&mut buf, n, b" fa=");
    n = write_dec(&mut buf, n, worker.disk_flush_attempts);
    n = write_prefix(&mut buf, n, b" fc=");
    n = write_dec(&mut buf, n, worker.disk_flush_completions);
    n = write_prefix(&mut buf, n, b" ff=");
    n = write_dec(&mut buf, n, worker.disk_flush_failures);
    n = write_prefix(&mut buf, n, b" fb=");
    n = write_dec(&mut buf, n, worker.disk_flush_backpressure);
    n = write_prefix(&mut buf, n, b" cf=");
    n = write_dec(&mut buf, n, worker.disk_cmd_flush_faults);
    // Device waits: storage actions asked again where they stood (iow),
    // `Again` answers from the FS provider (ag), and commands undone and
    // applied again (cw).
    n = write_prefix(&mut buf, n, b" iow=");
    n = write_dec(&mut buf, n, worker.disk_io_waits);
    n = write_prefix(&mut buf, n, b" ag=");
    n = write_dec(&mut buf, n, worker.fs_storage.agains());
    n = write_prefix(&mut buf, n, b" cw=");
    n = write_dec(&mut buf, n, worker.m_cmd_waits);
    // The committed GC floor — 0 means no floor has ever
    // committed, i.e. the reclamation loop is NOT running.
    n = write_prefix(&mut buf, n, b" gcf=");
    n = write_dec(&mut buf, n, worker.gc_committed_floor);
    // Which exclusion fence (if any) is refusing writes right now, and
    // for how long — the direct readout of the starvation invariant.
    n = write_prefix(&mut buf, n, b" fence=");
    let store = DiskStore::new(&mut worker.disk_state, &mut worker.fs_storage);
    let held = u8::from(store.install_active()) << 1 | u8::from(store.compact_active()) << 2;
    n = write_dec(&mut buf, n, u64::from(held));
    n = write_prefix(&mut buf, n, b" fms=");
    let fenced_ms = if worker.disk_fence_since_ms == NO_FENCE {
        0
    } else {
        dev_millis(sys).saturating_sub(worker.disk_fence_since_ms)
    };
    n = write_dec(&mut buf, n, fenced_ms);
    n = write_prefix(&mut buf, n, b" fab=");
    n = write_dec(&mut buf, n, worker.disk_fence_aborts);
    // CUMULATIVE lookup/storage totals.
    //
    // The per-drain line only fires above its threshold and, crucially,
    // a step that is KILLED never emits its own line — the numbers for
    // the fatal step are lost. These totals ride the 2 s heartbeat, so a
    // capture shows the TREND right up to the kill even though the last
    // step is silent. That is what makes "does `op` stay near zero" and
    // "does `sc`/`bl` climb with run count" answerable from a capture
    // that ends in a termination.
    //
    //   rd = storage read calls   op = FS_OPEN calls (cache misses)
    //   bl = run blocks loaded    sc = run scans opened
    //   sk = run scans the Bloom skipped
    //   cs = bounded compaction steps run
    let (rd, _rb, op) = worker.fs_storage.read_counters();
    n = write_prefix(&mut buf, n, b" rd=");
    n = write_dec(&mut buf, n, rd);
    n = write_prefix(&mut buf, n, b" op=");
    n = write_dec(&mut buf, n, op);
    n = write_prefix(&mut buf, n, b" bl=");
    n = write_dec(&mut buf, n, worker.disk_state.blocks_read.get());
    //   hit = run blocks served from the block cache (no storage call)
    n = write_prefix(&mut buf, n, b" hit=");
    n = write_dec(&mut buf, n, worker.disk_state.block_cache.hits.get());
    n = write_prefix(&mut buf, n, b" sc=");
    n = write_dec(&mut buf, n, worker.disk_state.scans_opened.get());
    n = write_prefix(&mut buf, n, b" sk=");
    n = write_dec(&mut buf, n, worker.disk_state.scans_skipped.get());
    n = write_prefix(&mut buf, n, b" cs=");
    n = write_dec(&mut buf, n, worker.disk_compact_steps);
    //   held = a paused command is being re-driven right now
    //   sp   = version-scan slices that paused (cumulative)
    //   sa   = re-issued requests adopted into the hold slot
    //   hr   = pausable frames refused by the slot (oversized)
    n = write_prefix(&mut buf, n, b" held=");
    n = write_dec(&mut buf, n, u64::from(worker.held_active));
    n = write_prefix(&mut buf, n, b" sp=");
    n = write_dec(&mut buf, n, worker.m_scan_pauses);
    n = write_prefix(&mut buf, n, b" sa=");
    n = write_dec(&mut buf, n, worker.m_scan_retries_adopted);
    n = write_prefix(&mut buf, n, b" hr=");
    n = write_dec(&mut buf, n, worker.m_scan_hold_refusals);
    //   rr   = the recover step refused at (0 = recovered; DiskState docs)
    //   qe   = the FS answer at the last quarantine-class refusal logged
    //   qf   = the run storage's own fault there (as `fault=` above)
    n = write_prefix(&mut buf, n, b" rr=");
    n = write_dec(&mut buf, n, u64::from(worker.disk_state.recover_refusal));
    n = write_prefix(&mut buf, n, b" qe=");
    n = write_signed(&mut buf, n, worker.disk_quarantine_answer);
    n = write_prefix(&mut buf, n, b" qf=");
    n = write_dec(&mut buf, n, u64::from(worker.disk_quarantine_fault));
    //   rm/rl/rf = recovery: the run a manifest named but the listing
    //   lacked, runs listed, fallbacks to the other manifest slot
    n = write_prefix(&mut buf, n, b" rm=");
    n = write_dec(&mut buf, n, u64::from(worker.disk_state.recover_missing_id));
    n = write_prefix(&mut buf, n, b" rl=");
    n = write_dec(&mut buf, n, u64::from(worker.disk_state.recover_listed));
    n = write_prefix(&mut buf, n, b" rf=");
    n = write_dec(&mut buf, n, u64::from(worker.disk_state.recover_fallbacks));
    //   sw = orphan runs a recovery deleted because its listing overflowed
    n = write_prefix(&mut buf, n, b" sw=");
    n = write_dec(&mut buf, n, u64::from(worker.disk_state.recover_swept));
    //   ma/mb = each manifest slot at the last recovery: verdict | gen << 4
    //   (7 valid, 6 CRC, 1 absent …); ra/rb = the highest run it names
    n = write_prefix(&mut buf, n, b" ma=");
    n = write_dec(
        &mut buf,
        n,
        u64::from(worker.disk_state.manifest_seen[0].get()),
    );
    n = write_prefix(&mut buf, n, b" mb=");
    n = write_dec(
        &mut buf,
        n,
        u64::from(worker.disk_state.manifest_seen[1].get()),
    );
    n = write_prefix(&mut buf, n, b" ra=");
    n = write_dec(
        &mut buf,
        n,
        u64::from(worker.disk_state.manifest_runs[0].get()),
    );
    n = write_prefix(&mut buf, n, b" rb=");
    n = write_dec(
        &mut buf,
        n,
        u64::from(worker.disk_state.manifest_runs[1].get()),
    );
    //   cap  = snapshot captures: requests seen / flushes asked / markers emitted
    n = write_prefix(&mut buf, n, b" cap=");
    n = write_dec(&mut buf, n, u64::from(worker.m_cap_req));
    n = write_prefix(&mut buf, n, b"/");
    n = write_dec(&mut buf, n, u64::from(worker.m_cap_ask));
    n = write_prefix(&mut buf, n, b"/");
    n = write_dec(&mut buf, n, u64::from(worker.m_cap_emit));
    dev_log(sys, DISK_LOG_LEVEL, buf.as_ptr(), n);
}

/// Magnitude of a (non-positive) answer for unsigned metric transport.
fn answer_magnitude(e: i32) -> u64 {
    if e < 0 {
        (-(e as i64)) as u64
    } else {
        e as u64
    }
}

/// `telemetry::emit_counters` with a manifest id offset, so one module
/// can emit two disjoint counter ranges out of the same declaration
/// order (ids 0-2 and 9-13 here).
unsafe fn emit_counters_at(sys: &SyscallTable, base: u16, values: &[u64]) {
    let me = dev_self_index(sys);
    if me < 0 {
        return;
    }
    let t = dev_micros(sys);
    let counter = abi::contracts::telemetry::METRIC_COUNTER;
    let mut i: u16 = 0;
    while (i as usize) < values.len() {
        dev_telemetry_metric(sys, -1, me as u16, t, counter, base + i, values[i as usize]);
        i += 1;
    }
}

/// Append `src` to `buf` at `at`, bounded; returns the new length.
fn write_prefix(buf: &mut [u8], at: usize, src: &[u8]) -> usize {
    let mut n = at;
    for &b in src {
        if n >= buf.len() {
            break;
        }
        buf[n] = b;
        n += 1;
    }
    n
}

/// Append `v` in decimal, bounded; returns the new length.
fn write_dec(buf: &mut [u8], at: usize, v: u64) -> usize {
    let mut digits = [0u8; 20];
    let mut d = 0usize;
    let mut v = v;
    loop {
        digits[d] = b'0' + (v % 10) as u8;
        d += 1;
        v /= 10;
        if v == 0 {
            break;
        }
    }
    let mut n = at;
    while d > 0 && n < buf.len() {
        d -= 1;
        buf[n] = digits[d];
        n += 1;
    }
    n
}

/// Append a possibly-negative answer in decimal; returns the new length.
fn write_signed(buf: &mut [u8], at: usize, v: i32) -> usize {
    let mut n = at;
    let mag = if v < 0 {
        if n < buf.len() {
            buf[n] = b'-';
            n += 1;
        }
        (-(v as i64)) as u64
    } else {
        v as u64
    };
    write_dec(buf, n, mag)
}

/// Monotonic MICROseconds, or 0 when the syscall table is unset. The
/// drain budget needs sub-millisecond resolution — at ms granularity a
/// 1500 us bound is unmeasurable.
unsafe fn now_us(worker: &WorkerState) -> u64 {
    if worker.syscalls.is_null() {
        return 0;
    }
    dev_micros(&*worker.syscalls)
}

/// Monotonic ms, or 0 when the syscall table is unset. Used only for
/// diagnostic durations, so a 0 is a missing measurement, never a
/// control-flow input.
unsafe fn now_ms(worker: &WorkerState) -> u64 {
    if worker.syscalls.is_null() {
        return 0;
    }
    dev_millis(&*worker.syscalls)
}

/// Steps between the lines that say the worker holds no state.
/// Milliseconds between `[kvw] holding no state` lines.
const WAITING_LOG_MS: u64 = 5000;

/// Whether the store holds nothing and waits for an image from a peer.
fn waits_for_image(worker: &WorkerState) -> bool {
    worker.need_image != 0 && !worker.importing
}

/// `[kvw] holding no state`, while a failed image has left the store empty
/// and only another, from a peer, can fill it again.
unsafe fn log_waiting(worker: &WorkerState) {
    if !waits_for_image(worker) {
        return;
    }
    let mut buf = [0u8; 160];
    let mut n = write_prefix(
        &mut buf,
        0,
        b"[kvw] holding no state: serving nothing until a peer sends an image at index>=",
    );
    n = write_dec(&mut buf, n, worker.need_image);
    n = write_prefix(
        &mut buf,
        n,
        b" (a single node has no peer: clear its store)",
    );
    log_line(worker, &buf, n);
}

/// Null-checked `dev_log` at `DISK_LOG_LEVEL`.
unsafe fn log_line(worker: &WorkerState, buf: &[u8], n: usize) {
    if worker.syscalls.is_null() {
        return;
    }
    dev_log(&*worker.syscalls, DISK_LOG_LEVEL, buf.as_ptr(), n);
}

/// Log a static prefix plus the storage backend's last answer (decimal,
/// possibly negative) and its own fault (` fault=`, `LocalFault as u8`) —
/// quarantine diagnostics.
unsafe fn log_disk_answer(worker: &mut WorkerState, prefix: &[u8]) {
    // Kept for the heartbeat (`qe=`/`qf=`): the line itself is emitted
    // once, at boot, before a rig's capture attaches.
    worker.disk_quarantine_answer = worker.fs_storage.last_answer();
    worker.disk_quarantine_fault = worker.fs_storage.last_fault() as u8;
    if worker.syscalls.is_null() {
        return;
    }
    let mut buf = [0u8; 160];
    let mut n = write_prefix(&mut buf, 0, prefix);
    n = write_signed(&mut buf, n, worker.disk_quarantine_answer);
    n = write_prefix(&mut buf, n, b" fault=");
    n = write_dec(&mut buf, n, u64::from(worker.disk_quarantine_fault));
    dev_log(&*worker.syscalls, DISK_LOG_LEVEL, buf.as_ptr(), n);
}

/// Publish this worker's ACTIVE-READ retention claim.
///
/// Republished on a cadence rather than on change because the claim
/// carries a freshness bound: the coordinator must be able to tell "the
/// worker needs nothing older" from "the worker is gone", and only a
/// heartbeat distinguishes those. Going quiet therefore *blocks* floor
/// advancement rather than unblocking it — the fail-closed direction.
unsafe fn publish_retention_claim(worker: &mut WorkerState) {
    if worker.compaction_floor_out < 0 || worker.syscalls.is_null() {
        return;
    }
    let sys = &*worker.syscalls;
    let now = dev_millis(sys);
    if worker.gc_claimed && now < worker.gc_claim_ms.saturating_add(GC_CLAIM_INTERVAL_MS) {
        return;
    }
    worker.gc_claimed = true;
    worker.gc_claim_ms = now;
    let floor = match worker.gc_claim_mode {
        // Tighter claim: a restart applies the log from the position the
        // manifest was published at, so nothing below its revision is read
        // again. The memory store, rebuilt whole, keeps no history.
        GC_CLAIM_MODE_SNAPSHOT if worker.state_store == STATE_STORE_DISK => {
            worker.disk_state.durable.revision
        }
        GC_CLAIM_MODE_SNAPSHOT => worker.store.revision,
        // `pin` (default): retain everything. See the param docs.
        _ => 0,
    };
    worker.gc_claim_seq = worker.gc_claim_seq.wrapping_add(1);
    let claim = RetentionClaim {
        kpg_id: worker.gc_claim_kpg,
        source: CLAIM_SOURCE_ACTIVE_READ,
        claim_id: u64::from(worker.cluster_epoch),
        floor_revision: floor,
        expiry_unix_ms: dev_millis(sys).saturating_add(GC_CLAIM_TTL_MS),
        seq: worker.gc_claim_seq,
    };
    send_retention_claim(worker, &claim);
    // The store's retention holds (`KV_OP_RETAIN`: a backup reading at one
    // revision): the lowest live one's floor, `u64::MAX` (needs nothing)
    // with none. Asked of the store itself each time, so a hold that
    // lapsed stops holding and one taken through another replica counts
    // once it has applied here. A store that cannot say claims nothing
    // new: the last claim stands until it is stale.
    let query = [0u8; 18];
    let mut ans = [0u8; types::RETAIN_ANSWER_LEN];
    let a = apply_to_store(
        worker,
        types::KV_OP_RETAIN,
        (0, 0, 0),
        kv_store::ReadPolicy::LATEST.consistency,
        0,
        &query,
        &mut ans,
    );
    if a.result != KV_RESULT_OK || a.len != types::RETAIN_ANSWER_LEN {
        return;
    }
    let held = u64::from_le_bytes(ans[16..24].try_into().unwrap_or([0; 8]));
    let claim = RetentionClaim {
        kpg_id: worker.gc_claim_kpg,
        source: CLAIM_SOURCE_BACKUP,
        claim_id: u64::from(worker.cluster_epoch),
        floor_revision: held,
        expiry_unix_ms: dev_millis(&*worker.syscalls).saturating_add(GC_CLAIM_TTL_MS),
        seq: worker.gc_claim_seq,
    };
    send_retention_claim(worker, &claim);
}

/// One `MSG_RETENTION_CLAIM` on `compaction_floor_out`, counted when the
/// channel takes it whole.
unsafe fn send_retention_claim(worker: &mut WorkerState, claim: &RetentionClaim) {
    let sys = &*worker.syscalls;
    let mut body = [0u8; GC_CLAIM_WIRE_LEN];
    if claim.encode(&mut body).is_none() {
        return;
    }
    let total = 3 + GC_CLAIM_WIRE_LEN;
    if total > worker.scratch.len() {
        return;
    }
    worker.scratch[0] = MSG_RETENTION_CLAIM;
    worker.scratch[1] = (GC_CLAIM_WIRE_LEN & 0xFF) as u8;
    worker.scratch[2] = ((GC_CLAIM_WIRE_LEN >> 8) & 0xFF) as u8;
    worker.scratch[3..total].copy_from_slice(&body);
    let n = (sys.channel_write)(
        worker.compaction_floor_out,
        worker.scratch.as_mut_ptr(),
        total,
    );
    if n == total as i32 {
        worker.gc_claims_published = worker.gc_claims_published.wrapping_add(1);
    }
}

/// Pull at most one `MSG_PLACEMENT_EPOCH_EVENT` per tick and advance
/// the worker's `cluster_epoch`. Monotonic — a stale or duplicate
/// event is a no-op. Wire shape:
///   `[kpg_id:u16 LE][epoch:u32 LE][reason:u8]`.
unsafe fn drain_epoch_events(worker: &mut WorkerState) {
    let sys_ptr = worker.syscalls;
    if sys_ptr.is_null() || worker.epoch_events_in < 0 {
        return;
    }
    let sys = &*sys_ptr;
    let mut buf = [0u8; ENVELOPE_HDR + 64];
    while let Some((kind, payload_len)) = read_envelope(
        &mut worker.epoch_events_inbox,
        sys,
        worker.epoch_events_in,
        &mut buf,
    ) {
        if kind != MSG_PLACEMENT_EPOCH_EVENT || payload_len < 7 {
            continue;
        }
        let new_epoch = u32::from_le_bytes([buf[2], buf[3], buf[4], buf[5]]);
        if new_epoch > worker.cluster_epoch {
            worker.cluster_epoch = new_epoch;
        }
    }
}

/// Service the snapshot-control channel: durability's capture requests, and
/// the images it has this worker install (its own snapshot at boot, or a
/// leader's). Every frame names its partition in clustor's partitioned
/// envelope; what an image's frames mean is `committed_core`'s to say.
///
/// A frame is taken once it is placed. While the store has not taken a
/// chunk, or an acknowledgement waits for room, the channel holds the rest.
unsafe fn drain_snapshot_ctl(worker: &mut WorkerState) {
    if worker.syscalls.is_null() || worker.snapshot_import_in < 0 {
        return;
    }
    if worker.state_store == STATE_STORE_DISK && worker.disk_phase != DISK_PHASE_SERVING {
        // What the store holds is not known yet, so no image can be judged
        // against it: the channel keeps the boot restore meanwhile.
        return;
    }
    let sys = &*worker.syscalls;
    let mut frame = [0u8; APP_SNAPSHOT_FRAME_MAX];
    for _ in 0..SNAPSHOT_FRAMES_PER_STEP {
        if !send_install_ack(worker) || (worker.import_pending && !install_chunk(worker)) {
            return;
        }
        let (partition, kind, len) =
            match wire_channels::peek_partitioned(sys, worker.snapshot_import_in, &mut frame) {
                wire_channels::Read::Frame((p, t), n) => (p, t, n),
                // Larger than any frame of this channel: dropped whole.
                wire_channels::Read::Oversize(_) => continue,
                wire_channels::Read::Empty => return,
            };
        if partition == worker.partition_id {
            let payload = &frame[..usize::from(len)];
            match committed_core::capture_request(kind, payload) {
                Some(what) => request_capture(worker, what),
                None => install_frame(worker, kind, payload),
            }
        }
        wire_channels::discard_partitioned(sys, worker.snapshot_import_in, len);
    }
    // The bound stopped it, not an empty channel: on in the next pass.
    worker.again = true;
}

// ── Installing an image ───────────────────────────────────────────────

/// Place one frame of an image.
unsafe fn install_frame(worker: &mut WorkerState, kind: u8, payload: &[u8]) {
    if kind != MSG_APP_SNAPSHOT_RESET && kind != MSG_APP_SNAPSHOT_CHUNK {
        return;
    }
    let Some((_, index)) = wire::decode_term_index(payload) else {
        return;
    };
    if index < worker.need_image {
        // It lacks entries the failed image cost the state. Never
        // acknowledged, it makes way for a later one.
        return;
    }
    if kind == MSG_APP_SNAPSHOT_CHUNK
        && worker.state_store == STATE_STORE_DISK
        && index > worker.applied_index
    {
        if let Some((_, _, 0, _, hdr)) = wire::decode_app_snapshot_chunk(payload) {
            if kv_store::disk_store::is_marker(&payload[hdr..]) {
                refuse_marker(worker, index);
                return;
            }
        }
    }
    let (body, begins, last) = match worker.core.install(worker.partition_id, kind, payload) {
        Ok(None) => return,
        Ok(Some(Install::Begin { index, .. })) => {
            begin_install(worker, index);
            return;
        }
        Ok(Some(Install::Chunk { body, begins, .. })) => (body, begins, false),
        Ok(Some(Install::Reset { body, begins, .. })) => (body, begins, true),
        Ok(Some(Install::Held { base_index, .. })) => {
            // The store holds all of it, and the entries after it, which
            // the stream does not bring again.
            worker.ack_owed = base_index;
            return;
        }
        Ok(Some(Install::Abandoned { .. })) => {
            if worker.importing {
                fail_install(worker, b"out of order");
            }
            return;
        }
        Err(_) => {
            commit_fault(worker, b"image", index, worker.applied_index);
            return;
        }
    };
    if begins {
        begin_install(worker, index);
    }
    if !worker.importing {
        // The store refused an earlier chunk of this image.
        return;
    }
    let Some(dst) = worker.import_buf.get_mut(..body.len()) else {
        fail_install(worker, b"chunk too large");
        return;
    };
    dst.copy_from_slice(body);
    worker.import_len = body.len();
    worker.import_last = last;
    worker.import_pending = last || !body.is_empty();
    if worker.import_pending {
        install_chunk(worker);
    }
}

/// A disk store's marker says the state up to its position is in this
/// node's own runs, and recovery found less: the other manifest slot was
/// served, or the directory was replaced. The log below the marker is gone,
/// so replay cannot bring the store forward; only a portable image can.
/// What the store holds is kept, unserved, until that image replaces it.
unsafe fn refuse_marker(worker: &mut WorkerState, index: u64) {
    let _ = worker.core.reseed(
        worker.partition_id,
        worker.applied_index,
        worker.applied_term,
    );
    worker.importing = false;
    worker.import_pending = false;
    worker.need_image = index;
    let mut buf = [0u8; 112];
    let mut n = write_prefix(&mut buf, 0, b"[kvw] snapshot marker refused: index=");
    n = write_dec(&mut buf, n, index);
    n = write_prefix(&mut buf, n, b" store holds=");
    n = write_dec(&mut buf, n, worker.applied_index);
    n = write_prefix(&mut buf, n, b"; waiting for a portable image");
    log_line(worker, &buf, n);
}

/// An image as of `index` begins: whatever was being copied out or
/// installed is moot. The memory store goes now; the disk store's own
/// install destroys it with the first chunk, once the body is known to be
/// no marker.
unsafe fn begin_install(worker: &mut WorkerState, index: u64) {
    end_capture(worker);
    if worker.state_store == STATE_STORE_DISK {
        let mut store = DiskStore::new(&mut worker.disk_state, &mut worker.fs_storage);
        if store.install_active() {
            store.abort_fences();
        }
    } else {
        worker.store.install_begin(&mut worker.image_installer);
    }
    worker.held_active = false;
    worker.importing = true;
    worker.import_pending = false;
    worker.import_index = index;
    worker.import_off = 0;
}

/// Offer the store the pending chunk. `false` while it cannot take it: the
/// same chunk is offered next step.
unsafe fn install_chunk(worker: &mut WorkerState) -> bool {
    let data = &worker.import_buf[..worker.import_len];
    let last = worker.import_last;
    let installed = if worker.state_store == STATE_STORE_DISK {
        let request = SnapshotRequest {
            applied_index: worker.import_index,
            range_generation: worker.disk_state.range_generation,
        };
        let chunk = SnapshotChunk {
            offset: worker.import_off,
            data,
            last,
        };
        let outcome =
            DiskStore::new(&mut worker.disk_state, &mut worker.fs_storage).install(request, chunk);
        match outcome {
            Err(StoreError::Backpressure) => {
                if worker.disk_state.io_wait {
                    // The device's pace, not a stalled fence.
                    worker.disk_fence_since_ms = NO_FENCE;
                }
                return false;
            }
            Ok(Progress::InProgress { .. }) => Ok(None),
            Ok(Progress::Done) => Ok(Some(worker.disk_state.durable)),
            Err(e) => Err(e),
        }
    } else {
        worker
            .store
            .install_chunk(&mut worker.image_installer, data, last)
    };
    let first = worker.import_off == 0;
    worker.import_pending = false;
    worker.import_off += worker.import_len as u64;
    worker.disk_fence_since_ms = NO_FENCE;
    let mut why = [0u8; 96];
    let n = match installed {
        Ok(Some(meta)) if last && meta.index == worker.import_index => {
            finish_install(worker, &meta);
            return true;
        }
        Ok(None) if !last => return true,
        Ok(Some(meta)) => {
            let n = write_prefix(&mut why, 0, b"the store stands at index=");
            write_dec(&mut why, n, meta.index)
        }
        Ok(None) => write_prefix(&mut why, 0, b"the store found no end"),
        Err(e) => {
            let n = write_prefix(&mut why, 0, b"refused by the store: ");
            let n = write_prefix(&mut why, n, e.name());
            let foreign = first
                && data.first_chunk::<4>()
                    == Some(&kv_store::disk_store::IMAGE_MAGIC.to_le_bytes())
                && kv_store::disk_store::ImageHeader::decode(data).is_none();
            if foreign {
                // Formats change in place: one an older build wrote is not read.
                write_prefix(&mut why, n, b", its header another build's format")
            } else {
                n
            }
        }
    };
    fail_install(worker, &why[..n]);
    true
}

/// The image is the store's state: resume the state machine where it was
/// taken, and bring back what lives outside this worker.
unsafe fn finish_install(worker: &mut WorkerState, meta: &AppliedMeta) {
    worker.importing = false;
    worker.need_image = 0;
    resume_from(worker, meta);
    if worker.state_store == STATE_STORE_DISK {
        worker.disk_revision = meta.revision;
    }
    worker.m_xfer_installs = worker.m_xfer_installs.wrapping_add(1);
    worker.ack_owed = meta.index;
    resume_expiry_service(worker);
    // The store provider's writes the image skipped are decided in its
    // origin record.
    #[cfg(feature = "store_provider")]
    provider_resync(worker);
    let mut buf = [0u8; 64];
    let mut n = write_prefix(&mut buf, 0, b"[kvw] image installed: index=");
    n = write_dec(&mut buf, n, meta.index);
    log_line(worker, &buf, n);
}

/// The image cannot be completed, and the state is gone (both stores are
/// left empty): nothing is served, and no entry applies, until an image
/// that covers every entry the state lost. This one is never acknowledged,
/// so its sender tries again.
unsafe fn fail_install(worker: &mut WorkerState, why: &[u8]) {
    if worker.state_store == STATE_STORE_DISK {
        DiskStore::new(&mut worker.disk_state, &mut worker.fs_storage).abort_fences();
        // Its files go with the next flush.
        worker.disk_flush_wanted = true;
        worker.disk_revision = 0;
    }
    worker.importing = false;
    worker.import_pending = false;
    worker.need_image = worker.need_image.max(worker.import_index);
    worker.applied_term = 0;
    worker.applied_index = 0;
    let _ = worker.core.reseed(worker.partition_id, 0, 0);
    let mut buf = [0u8; 160];
    let mut n = write_prefix(&mut buf, 0, b"[kvw] image failed (");
    n = write_prefix(&mut buf, n, why);
    n = write_prefix(&mut buf, n, b"): index=");
    n = write_dec(&mut buf, n, worker.import_index);
    log_line(worker, &buf, n);
}

/// Say the store holds the state of the image installed (or already held):
/// what lets durability tell raft it landed. `false` while the channel has
/// no room.
unsafe fn send_install_ack(worker: &mut WorkerState) -> bool {
    if worker.ack_owed != 0 && worker.install_ack_out >= 0 {
        let body = committed_core::encode_install_ack(worker.ack_owed);
        worker.scratch[PARTITIONED_HDR..PARTITIONED_HDR + body.len()].copy_from_slice(&body);
        if !write_partitioned(
            worker,
            worker.install_ack_out,
            MSG_APP_SNAPSHOT_INSTALLED,
            body.len(),
        ) {
            return false;
        }
    }
    worker.ack_owed = 0;
    true
}

/// Write `len` payload bytes, already in `scratch` past the header's room,
/// to `chan` in this partition's envelope.
unsafe fn write_partitioned(worker: &mut WorkerState, chan: i32, kind: u8, len: usize) -> bool {
    wire::encode_partitioned_header(&mut worker.scratch, worker.partition_id, kind, len as u16);
    let total = PARTITIONED_HDR + len;
    let sys = &*worker.syscalls;
    (sys.channel_write)(chan, worker.scratch.as_ptr(), total) == total as i32
}

// ── Copying the state out ─────────────────────────────────────────────

/// Durability asks for a copy of the state: its own snapshot (`Local`), or
/// a portable one for a peer.
///
/// The disk store's own snapshot is its manifest: it answers with a marker
/// naming the position the runs reconstruct, and the log stays the truth
/// past it. Every other copy is the whole state, streamed.
unsafe fn request_capture(worker: &mut WorkerState, what: Capture) {
    if worker.snapshot_export_out < 0 || worker.applied_index == 0 {
        // Nothing applied: there is no position to label a copy with.
        return;
    }
    if worker.capture.is_some_and(|c| same_kind(c.what, what)) {
        // A new ask supersedes one under way: its asker gave up on it.
        end_capture(worker);
    }
    match what {
        Capture::Local { capture_id } => {
            worker.m_cap_req = worker.m_cap_req.wrapping_add(1);
            if worker.state_store == STATE_STORE_DISK {
                worker.marker_wanted = Some(capture_id);
                worker.marker_at = worker.applied_index;
                if worker.disk_state.durable.index < worker.applied_index {
                    worker.m_cap_ask = worker.m_cap_ask.wrapping_add(1);
                }
            } else {
                worker.local_wanted = Some(capture_id);
            }
        }
        Capture::Portable { xfer_id } => worker.portable_wanted = Some(xfer_id),
    }
}

const fn same_kind(a: Capture, b: Capture) -> bool {
    matches!(
        (a, b),
        (Capture::Local { .. }, Capture::Local { .. })
            | (Capture::Portable { .. }, Capture::Portable { .. })
    )
}

/// Answer the disk store's own capture once its manifest stands where the
/// worker did when it was asked. An idle group writes too little to reach
/// the flush watermark, so the flush is asked for here; without it the log
/// would never be trimmed.
unsafe fn answer_marker(worker: &mut WorkerState) {
    let Some(capture_id) = worker.marker_wanted else {
        return;
    };
    if worker.disk_phase != DISK_PHASE_SERVING || !store_serving(worker) {
        return;
    }
    if worker.disk_state.durable.index < worker.marker_at {
        worker.disk_flush_wanted = true;
        return;
    }
    let mut body = [0u8; kv_store::disk_store::MARKER_LEN];
    let Some(len) = kv_store::disk_store::encode_marker(&worker.disk_state, &mut body) else {
        worker.m_snapshot_refusals = worker.m_snapshot_refusals.wrapping_add(1);
        worker.marker_wanted = None;
        return;
    };
    let at = worker.disk_state.durable;
    let what = Capture::Local { capture_id };
    if send_chunk(worker, what, at.term, at.index, 0, true, &body[..len]) {
        worker.marker_wanted = None;
        worker.m_cap_emit = worker.m_cap_emit.wrapping_add(1);
    }
}

/// One chunk of a copy on `snapshot_export`. `false` when the channel has
/// no room for it.
unsafe fn send_chunk(
    worker: &mut WorkerState,
    what: Capture,
    term: u64,
    index: u64,
    offset: u64,
    last: bool,
    body: &[u8],
) -> bool {
    let Some((kind, len)) = committed_core::encode_capture_chunk(
        &mut worker.scratch[PARTITIONED_HDR..],
        what,
        term,
        index,
        offset,
        last,
        body,
    ) else {
        return false;
    };
    if !write_partitioned(worker, worker.snapshot_export_out, kind, len) {
        return false;
    }
    worker.m_snapshot_chunks = worker.m_snapshot_chunks.wrapping_add(1);
    true
}

/// Stop the copy under way, if any.
unsafe fn end_capture(worker: &mut WorkerState) {
    let Some(job) = worker.capture.take() else {
        return;
    };
    if job.begun && worker.state_store == STATE_STORE_DISK {
        DiskStore::new(&mut worker.disk_state, &mut worker.fs_storage).transfer_abort();
    }
}

/// One step of the copy under way: read it as of the position it is
/// labelled with, and hand it out for as long as the channel takes it, a
/// bounded walk at a time. The disk store's goes on beside writes; the
/// memory store's holds them ([`copying_memory`]).
unsafe fn capture_step(worker: &mut WorkerState) {
    if worker.syscalls.is_null() {
        return;
    }
    let now = dev_millis(&*worker.syscalls);
    let Some(mut job) = worker.capture.or_else(|| next_capture(worker, now)) else {
        return;
    };
    let disk = worker.state_store == STATE_STORE_DISK;
    if !job.begun {
        if !store_serving(worker) || worker.applied_index == 0 {
            worker.capture = Some(job);
            return;
        }
        let meta = applied_meta(worker);
        if disk {
            let mut store = DiskStore::new(&mut worker.disk_state, &mut worker.fs_storage);
            if store.transfer_begin(&meta).is_err() {
                worker.capture = Some(job);
                return;
            }
        } else {
            worker.store.image_begin(&mut worker.image_encoder, &meta);
        }
        job.begun = true;
        job.term = meta.term;
        job.index = meta.index;
        worker.m_xfer_exports = worker.m_xfer_exports.wrapping_add(1);
    }
    worker.capture = Some(job);
    let idle = if disk {
        CAPTURE_IDLE_MS
    } else {
        CAPTURE_IDLE_MEMORY_MS
    };
    if now.saturating_sub(job.since_ms) > idle {
        fail_capture(worker, b"[kvw] copy abandoned: not taken");
        return;
    }
    let room = match job.what {
        Capture::Local { .. } => APP_SNAPSHOT_CHUNK_BODY,
        Capture::Portable { .. } => XFER_CHUNK_BODY,
    };
    for _ in 0..CAPTURE_FRAMES_PER_STEP {
        if job.pos == job.len && !job.ended {
            let produced = if disk {
                match DiskStore::new(&mut worker.disk_state, &mut worker.fs_storage)
                    .transfer_step(&mut worker.capture_buf, CAPTURE_STEP_RECORDS)
                {
                    Ok((n, p)) => Some((n, matches!(p, Progress::Done))),
                    Err(StoreError::Backpressure) => return,
                    Err(_) => None,
                }
            } else {
                worker
                    .store
                    .image_step(&mut worker.image_encoder, &mut worker.capture_buf)
            };
            let Some((n, ended)) = produced else {
                fail_capture(worker, b"[kvw] copy failed");
                return;
            };
            (job.pos, job.len, job.ended) = (0, n, ended);
            worker.capture = Some(job);
            if n == 0 && !ended {
                // A walk that produced nothing yet: on in the next pass.
                worker.again = true;
                return;
            }
        }
        let n = (job.len - job.pos).min(room);
        let last = job.ended && job.pos + n == job.len;
        let mut body = [0u8; APP_SNAPSHOT_CHUNK_BODY];
        body[..n].copy_from_slice(&worker.capture_buf[job.pos..job.pos + n]);
        if !send_chunk(
            worker,
            job.what,
            job.term,
            job.index,
            job.offset,
            last,
            &body[..n],
        ) {
            return; // the same chunk next step
        }
        if last {
            worker.capture = None;
            return;
        }
        job.pos += n;
        job.offset += n as u64;
        job.since_ms = now;
        worker.capture = Some(job);
    }
    // The bound stopped it, the channel still taking: on in the next pass.
    worker.again = true;
}

/// The next copy asked for, as a job not yet begun.
fn next_capture(worker: &mut WorkerState, now: u64) -> Option<CaptureJob> {
    let what = match worker.local_wanted.take() {
        Some(capture_id) => Capture::Local { capture_id },
        None => Capture::Portable {
            xfer_id: worker.portable_wanted.take()?,
        },
    };
    Some(CaptureJob {
        what,
        begun: false,
        ended: false,
        term: 0,
        index: 0,
        offset: 0,
        len: 0,
        pos: 0,
        since_ms: now,
    })
}

/// Give a copy up: durability, hearing no more of it, asks again.
unsafe fn fail_capture(worker: &mut WorkerState, why: &[u8]) {
    end_capture(worker);
    worker.m_snapshot_refusals = worker.m_snapshot_refusals.wrapping_add(1);
    log_line(worker, why, why.len());
}

/// Read a little-endian u64 from an 8-byte slice.
fn le_u64(b: &[u8]) -> u64 {
    u64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]])
}
