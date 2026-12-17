//! Wire format helpers for Lattice inter-module channel messages.
//!
//! Lattice reuses Clustor's 3-byte envelope format:
//!   [msg_type: u8] [len: u16 LE] [payload: len bytes]
//!
//! Lattice MSG_* constants live in the 0xC0..=0xEF range to avoid
//! colliding with Clustor's (0x01..=0x6F) and Quantum's (0x90..=0xBF)
//! ranges, and continue in 0xF0..=0xFF (no contract in fluxor, clustor or
//! quantum names a message there). See ~/Development/nanocloudio/standards/wire-registry.md once
//! the registry stabilises.
//!
//! ## Stability — DRAFT
//!
//! Every `MSG_*` constant and payload layout in this file is treated as
//! draft until the Lattice facade in `modules/common/replica_facade.rs`
//! is promoted to v1. External consumers MUST go through the facade,
//! not these constants. Numeric ids and payload field orders may change
//! without notice.

// ── Envelope header ────────────────────────────────────────────────────

/// 3-byte envelope header: `[msg_type:u8][len:u16 LE]`. Total wire
/// frame is 3 bytes header + `len` bytes payload.
pub const ENVELOPE_HDR: usize = 3;

// ── KV path (router ↔ workers ↔ anchors) ───────────────────────────────
//
// Field discipline across the four KV envelopes:
//   - `corr_id` is opaque to every hop except the originating anchor;
//     anchors use it as the inflight key in their per-slot reply path.
//   - `conn_id` rides every hop so the response path is anchor-slot
//     identifiable without lookups. The worker treats it as opaque.
//   - `kpg_id` enters at the router (it's the routing decision) and
//     is preserved by the worker on its reply.
//   - `tenant_id` is needed by the router for quota/auth admission;
//     the worker only needs it for log/diagnostic context, so we keep
//     it in COMMAND but drop it from APPLIED (recoverable from inflight).

/// Anchor → router. Carries the original request as parsed at the
/// edge, including the protocol of origin so the router knows which
/// output port to send the eventual response on.
/// Payload: `[corr_id:u64 LE][protocol:u8][tenant_id:u32 LE]
///           [conn_id:u8][consistency:u8][op:u8][body_len:u16 LE][body…]`
pub const MSG_KV_REQUEST: u8 = 0xC0;

/// Largest `MSG_KV_REQUEST` payload the router accepts (its ingress
/// scratch): a 4 KiB body and the head. A larger one is not carried —
/// a caller that builds requests (an executor composing a transaction)
/// refuses too-large before sending rather than wait on an answer that
/// cannot come. 4160 = a 4096-byte body and 64 bytes of head.
pub const KV_REQUEST_PAYLOAD_MAX: usize = 4160;

/// Router → anchor. The router preserves `corr_id` from the request
/// verbatim and stamps `conn_id` back in so the anchor can look up the
/// originating slot without decoding tricks. Body shape is
/// protocol-neutral; each anchor maps `result` + body to its protocol
/// reply format (RESP, etcd v3, memcached ASCII).
/// Payload: `[corr_id:u64 LE][conn_id:u8][result:u8][revision:u64 LE]
///           [body_len:u16 LE][body…][fence tail]`
///
/// The fence tail is `[applied_index:u64 LE][applied_term:u64 LE]
/// [source_id:u32 LE][durability:u8][catalog_generation:u64 LE]
/// [commit_frontier:u64 LE]` — [`KV_RESPONSE_FENCE_TAIL_LEN`] bytes,
/// always present.
///
/// It sits AFTER the body rather than in the head because every one of
/// the fifteen consumers reads `body_len` at offset 18 and slices
/// `[20..20+body_len]`, checking `payload_len >= 20 + body_len` — a
/// bound, not an equality. Appending is therefore invisible to all of
/// them, while widening the head would move `body_len` and break every
/// one at once.
///
/// It exists because a `lattice.data` response must carry an applied
/// index and source-aware consistency/durability fences, and this
/// envelope is what `lattice_data_anchor` builds one out of. `revision` alone cannot: it is the MVCC position
/// of the answer, not evidence about which authority produced it or
/// what it managed to make durable.
///
/// What the router can honestly fill, and nothing beyond it:
///
/// - `applied_index` / `applied_term` — the worker's applied position,
///   which the router already tracks for the linearizable-read fence
///   (`MSG_APP_APPLIED_POS` carries both).
/// - `source_id` — the partition group that answered, from the
///   `MSG_KV_APPLIED` reply. Identity must travel with the epoch, and
///   this is the identity half.
/// - `durability` — [`crate::db_context::Durability`]'s byte. A
///   consensus-path write reports `ReplicatedVolatile`, a committed Raft
///   entry being on a quorum, or `ReplicatedDurable` while clustor's
///   `leader_state` says the group's quorum syncs before it commits.
///   Everything else reports `Volatile`. Reads make nothing durable.
/// - `catalog_generation` — the schema generation, counted by
///   the worker (see `kv_state_worker`) and relayed from
///   `MSG_KV_APPLIED`. It rides the fence tail because it answers the
///   same shape of question the rest of the tail does: not "what is the
///   answer" but "what was true when the answer was produced".
///   `relational_executor` uses it to decide whether a cached table
///   name -> id mapping was still valid AT THE MOMENT the read
///   executed, which is the only instant that makes the answer sound.
pub const MSG_KV_RESPONSE: u8 = 0xC1;

/// Size of [`MSG_KV_RESPONSE`]'s trailing fence record.
pub const KV_RESPONSE_FENCE_TAIL_LEN: usize = 8 + 8 + 4 + 1 + 8 + 8;

/// Largest [`MSG_KV_RESPONSE`] body: what one channel frame holds after
/// the response head and the fence tail. A store answer longer than this
/// cannot reach the caller, so it is the bound a worker answers within
/// (a byte-bound page such as a `KV_OP_RANGE_SCAN`'s comes back short of
/// its `limit` instead), and a caller that reads a KV response into a
/// buffer of `ENVELOPE_HDR + FRAME_PAYLOAD_MAX` takes every answer whole.
pub const KV_RESPONSE_BODY_MAX: usize =
    FRAME_PAYLOAD_MAX - KvResponseHead::LEN - KV_RESPONSE_FENCE_TAIL_LEN;

/// Router → worker. Stamps the routing decision as `kpg_id` and carries
/// the canonical identity `(tenant, database, keyspace)` the worker
/// scopes the store to. `route_epoch` is omitted while there is a single
/// KPG; a multi-KPG deployment appends `route_epoch:u32 LE` at the tail.
/// The head layout is owned by [`KvCommandHead`] — build and parse it
/// there, never by hand, or the router and worker drift.
/// Payload: `[corr_id:u64 LE][kpg_id:u16 LE][conn_id:u8][consistency:u8]
///           [op:u8][tenant:u32 LE][database:u32 LE][keyspace:u32 LE]
///           [body_len:u16 LE][body…]`
pub const MSG_KV_COMMAND: u8 = 0xC2;

/// Worker → router. Carries the deterministic result and the new
/// revision; preserves `corr_id`, `kpg_id`, and `conn_id` from the
/// inbound COMMAND so the router can re-protocol the reply without
/// needing its own inflight table for those fields.
/// Payload: `[corr_id:u64 LE][kpg_id:u16 LE][conn_id:u8][result:u8]
///           [revision:u64 LE][body_len:u16 LE][body…]
///           [catalog_generation:u64 LE]`
///
/// The generation trails the body for the same reason the fence tail
/// trails MSG_KV_RESPONSE's: the router reads `body_len` at a fixed
/// offset and slices, so a field after the body is seen only by a reader
/// that looks past it.
pub const MSG_KV_APPLIED: u8 = 0xC3;

/// Worker → router (`responses` → `kv_in`): the command at the head of the
/// worker's command channel is still being worked on — the device made it
/// wait, its reply waits for the command log, or it is a paused walk being
/// driven on. Payload: `[kpg_id:u16 LE][corr_id:u64 LE]`.
///
/// Sent at most once per `KV_WORKING_INTERVAL_MS` while such a command
/// waits. The worker takes its commands in channel order and answers each
/// one it takes (a paused walk from its hold slot), so every direct command
/// routed to that partition is held, at the head or behind it, and is being
/// worked on: the router keeps each in flight (its deadline renewed) and
/// tells in-graph callers (`MSG_KV_PENDING`). A command no one is working on
/// — a worker that stopped, a store quarantined — hears no notice, and the
/// deadline answers it.
pub const MSG_KV_WORKING: u8 = 0xF4;
pub const KV_WORKING_LEN: usize = 10;
/// How often a worker says a waiting command is still being worked on: well
/// inside the router's in-flight deadline, so a live worker's commands are
/// never answered fail-closed for taking long.
pub const KV_WORKING_INTERVAL_MS: u64 = 1_000;

/// Router → in-graph caller (`compute_out`, the internal protocols'
/// outputs): the request `corr_id` is still being worked on by its store,
/// and will be answered — the caller's own wedge timer starts again.
/// Payload: `[corr_id:u64 LE][conn_id:u8]`. A caller that keeps no timer
/// ignores it, as every reader ignores a message type it does not take.
pub const MSG_KV_PENDING: u8 = 0xF5;
pub const KV_PENDING_LEN: usize = 9;

// ── Relational path (connector ↔ executor) ─────────────────────────────
//
// The connectors send SQL TEXT and receive TYPED rows. Two boundaries
// are being drawn deliberately:
//
//   - The connector does not parse. Parsing and binding are a SHARED
//     relational module, so `pg_edge_anchor` and
//     `mysql_edge_anchor` both ship the statement text and let one
//     parser decide what it means. Two parsers would eventually
//     disagree and nothing would surface the disagreement.
//   - The executor does not format. Each connector has its own result
//     encoding, and the two genuinely differ (PostgreSQL
//     renders a boolean `t`/`f`, MySQL `1`/`0`), so values travel typed
//     and each connector renders them.

/// Connector → executor: one statement to execute.
/// Payload: `[corr_id:u64 LE][dialect:u8][tenant_id:u32 LE][conn_id:u8]
///           [session:u32 LE][kind:u8][sql_len:u16 LE][sql…]`,
/// `kind` a statement or the end of the session.
/// See `modules/common/sql_exec.rs` for the codec.
pub const MSG_SQL_REQUEST: u8 = 0xC4;

/// Executor → connector: the outcome, and the result set when there is
/// one.
/// Payload: `[corr_id:u64 LE][conn_id:u8][outcome:u8][tag:u8]
///           [affected:u64 LE][col_count:u16 LE][session_state:u8]`
///          then per column `[type:3][name_len:u8][name…]`
///          then `[row_count:u16 LE]` and per cell
///          `[len:u32 LE | 0xFFFFFFFF = NULL][value…]`
///
/// `corr_id` and `conn_id` come back verbatim so the connector finds the
/// originating slot without a lookup, exactly as on the KV path.
pub const MSG_SQL_RESPONSE: u8 = 0xC5;

/// Dialect → document executor: one canonical document operation.
/// Payload: `[corr_id:u64 LE][dialect:u8][tenant_id:u32 LE]
///           [conn_id:u32 LE][op:u8][flags:u8]` then `{[field:u8][len:u32 LE][body]}…`.
/// See `modules/common/doc_exec.rs` for the codec.
pub const MSG_DOC_REQUEST: u8 = 0xC9;

/// Document executor → dialect: the outcome, the documents, and a
/// continuation when the answer is partial.
/// Payload: `[corr_id:u64 LE][conn_id:u32 LE][outcome:u8][flags:u8]
///           [revision:u64 LE]` then `{[field:u8][len:u32 LE][body]}…`.
pub const MSG_DOC_RESPONSE: u8 = 0xF0;

/// JSON document client (Chronicle's store adapters) → `doc_json_dialect`:
/// a canonical document operation stated in JSON text, with the view and
/// table it is read through. The head and field framing are
/// [`MSG_DOC_REQUEST`]'s; see `modules/common/doc_json.rs` for the fields.
pub const MSG_JSON_DOC_REQUEST: u8 = 0xF2;

/// `doc_json_dialect` → JSON document client: the outcome and the answer
/// rendered as JSON text by the collection's schema. The head and field
/// framing are [`MSG_DOC_RESPONSE`]'s.
pub const MSG_JSON_DOC_RESPONSE: u8 = 0xF3;

/// relational_executor → txn_coordinator: submit a cross-range write set
/// for two-phase commit. The executor reaches this after the router
/// refuses its single-range `KV_OP_TXN` with `KV_RESULT_CROSS_RANGE`. The
/// executor forwards the SAME `KV_OP_TXN` body it built (a set of
/// mod-revision comparisons and a set of PUTs); the coordinator splits it
/// per row — one participant per (comparison, PUT) pair — and drives
/// two-phase commit with non-targeted participant ops the router routes
/// by key, so
/// the coordinator needs no partition map. It answers
/// `MSG_TXN_SUBMIT_RESULT` with the outcome.
///
/// Payload: `[client_corr:u64 LE][proto:u8][conn:u8]
///           [txn_body_len:u16 LE][txn_body…]`, where `txn_body` is a
/// `KV_OP_TXN` body: `[cmp_count:u16][cmps…][then_count:u16][puts…]
/// [else_count:u16][elses…]`. The initial coordinator handles the
/// INSERT shape — `cmp_count == then_count`, each comparison a
/// `TXN_CMP_MOD_EQUAL` absence check paired by order with its PUT.
pub const MSG_TXN_SUBMIT: u8 = 0xC6;

/// txn_coordinator → relational_executor: the outcome of a submitted
/// cross-range transaction. `client_corr`/`proto`/`conn` echo the submit
/// so the executor finds the originating statement.
/// Payload: `[client_corr:u64 LE][proto:u8][conn:u8][outcome:u8]`,
/// `outcome` one of the `TXN_SUBMIT_*` bytes.
pub const MSG_TXN_SUBMIT_RESULT: u8 = 0xC7;

/// Every write of the transaction is committed, on every range.
pub const TXN_SUBMIT_COMMITTED: u8 = 0;
// The next four: none of its writes is applied, nor will be.
/// A comparison failed: a key the transaction needs absent is there.
pub const TXN_SUBMIT_KEY_EXISTS: u8 = 1;
/// Another transaction, undecided, holds one of the keys. Submitting again
/// is the cure.
pub const TXN_SUBMIT_CONFLICT: u8 = 2;
/// A fault, a range that could not be reached in time, or no timestamp to
/// commit at. Submitting again may do.
pub const TXN_SUBMIT_REFUSED: u8 = 3;
/// A shape the coordinator does not take (more rows than participants,
/// index entries, an operand too long). Submitting again will not do.
pub const TXN_SUBMIT_UNSUPPORTED: u8 = 4;
/// The coordinator lost sight of its own decision: the writes may all be
/// applied, or none.
pub const TXN_SUBMIT_UNKNOWN: u8 = 5;

/// placement_advisor → range_supervisor: execute a split at
/// `split_key` NOW. The advisor emits this only under an explicit
/// `auto_execute` opt-in (execution stays operator-gated — the
/// operator both enables the automation and pre-declares the split key,
/// so the recommender never invents a split point). It automates the
/// *timing* (fire when load crosses the policy threshold), not the
/// judgement of where to split. The supervisor honours it only when
/// idle and configured to accept runtime commands (`op_kind = 4`).
/// Payload: `[split_key_len:u16 LE][split_key…]`.
pub const MSG_PLACEMENT_SPLIT_CMD: u8 = 0xCD;

/// Rebalancer → range_supervisor: relocate a range's replica set from
/// one node to another. Like the split command it carries only the
/// *decision*, not consensus: an ARMED op_kind-3 supervisor (no
/// `reloc_*` declaration, `cmd_in` wired) takes the move from this
/// command and runs the `RelocatePhase` machine against clustor's
/// membership. Payload:
/// `[partition_id:u16 LE][source_node:u8][target_node:u8]`.
pub const MSG_PLACEMENT_RELOCATE_CMD: u8 = 0xCE;

// ── Watch service (registry ↔ fanout ↔ anchor) ─────────────────────────
//
// Session lifecycle — attach / detach / drain / export / resume — is
// Fluxor's SessionCtrlV1 (`session_core::session_ctrl`, opcodes
// `0x70..=0x9F`) on the same anchor ↔ registry channel pair as the
// data-plane envelopes below. Every session-scoped data envelope opens
// with the contract's session header, `[session_id:16][epoch:4 LE]`,
// stamped by the anchor at the moment it forwards; the worker admits it
// only at the session's current epoch.

/// Anchor → registry: the watch definition for a session the anchor
/// has ATTACHed (or is attaching — the anchor orders it after
/// `CMD_SC_ATTACH` on the same channel), and progress pings.
/// Payload: `[session_id:16][epoch:4 LE][ctrl:u8]` then, for
/// `ctrl = WATCH_CTRL_DEFINE`:
///   `[watch_id:u64 LE][tenant_id:u32 LE][start_revision:i64 LE]
///    [filters:u8][progress_notify:u8][key_len:u16 LE][key…]
///    [range_end_len:u16 LE][range_end…]`
/// Cancel is `CMD_SC_DETACH`; there is no ack envelope — the SessionCtrlV1
/// replies are the acks.
pub const MSG_WATCH_CTRL: u8 = 0xC8;
pub const WATCH_CTRL_DEFINE: u8 = 0;
pub const WATCH_CTRL_PROGRESS: u8 = 3;

/// The largest `MSG_WATCH_EVENT` payload: a key (≤ 256 bytes), a value
/// and the value it replaced (≤ 4096 bytes each), and the metadata tail.
/// Every stage of the watch path — the worker's emit, watch_registry,
/// watch_fanout, the anchor's read — holds one this large, so no event
/// the store can produce is dropped for its size.
pub const WATCH_EVENT_MAX: usize = 8704;

/// kv_state_worker → registry / fanout: durable mutation event for fanout.
/// Payload: `[kpg_id:u16 LE][revision:u64 LE][op:u8]
///           [key_len:u16 LE][key…][value_len:u16 LE][value…]`
/// `op` `KV_OP_PUT_MANIFEST`: a put whose value is a large value's
/// manifest (`kv_chunks.rs`) — a watcher resolves it, or refuses the
/// watch, and never renders the manifest as the value. A metadata tail
/// may follow: `[create:8][version:8][lease:8][prev:1]` and, when `prev`
/// is not 0, `[pvlen:2][pvalue][pcreate:8][pmod:8][pversion:8]
/// [please:8]` — `prev` 2 when the replaced value is itself a manifest
/// (`types::JOURNAL_PREV_MANIFEST`), resolved the same way.
pub const MSG_WATCH_EVENT: u8 = 0xCA;

/// Fanout → anchor: framed watch response ready for client delivery.
/// Body: `[watch_id:u64 LE][kpg:2][rev:8][op:1][klen:2][k][vlen:2][v]`
/// where `op` is `KV_OP_PUT` / `KV_OP_DELETE`, or
/// [`WATCH_FRAME_OP_COMPACTED`]: the replay window the watch needed
/// has fallen behind the compaction floor and the watch is refused
/// explicitly — `rev` carries the compact revision, the anchor answers
/// `WatchResponse{canceled, compact_revision}` and closes the stream.
pub const MSG_WATCH_FRAME: u8 = 0xCB;
pub const WATCH_FRAME_OP_COMPACTED: u8 = 0xFE;

/// Registry → fanout: replay-plan delta after worker rebind.
/// Payload: `[watch_id:u64 LE][from_revision:u64 LE][to_revision:u64 LE]`
///          `[key_len:u16 LE][key…][range_end_len:u16 LE][range_end…]`
///
/// The KEY SPAN rides along because the fanout has no watch table — it
/// is deliberately transformation-free and holds no per-watch state.
/// Without the span it could only backfill by scanning the whole
/// keyspace and discarding, which turns one client's reconnect into a
/// full-database read. The registry already knows the span; carrying it
/// keeps the cost proportional to what the watcher actually watches.
///
/// `from_revision` is EXCLUSIVE and `to_revision` inclusive, with `0`
/// meaning "up to now" — the same window convention `KV_OP_SCAN_VERSIONS`
/// uses, because the fanout passes these straight through to it. The
/// registry sets `from` to the watch's `last_sent_revision`, so a
/// reconnect resumes immediately above what the client already has
/// rather than re-delivering the last event it saw.
pub const MSG_WATCH_REPLAY_PLAN: u8 = 0xCC;

/// Fanout → registry: one frame was put on the wire toward the anchor
/// (`kind = WATCH_PROGRESS_DELIVERED`), or a replay the registry asked
/// for could not be serviced and the watch was refused
/// (`kind = WATCH_PROGRESS_COMPACTED`; the registry drops the record),
/// or a replay plan is finished with (`kind = WATCH_PROGRESS_REPLAYED`).
/// One DELIVERED ack per frame, live or replayed: it is the watch's
/// delivery cursor as well as its acked revision, and the registry
/// advances both in one step. A plan's REPLAYED ack follows the
/// DELIVERED acks of every frame it sent and carries their number in
/// place of a revision — the registry's count of replayed frames it
/// owes the cursor, and its sign that no frame of that plan is still to
/// come. Every plan the fanout serves gets exactly one; a plan it refuses
/// (history compacted past it, or no room to serve it) refuses its watch
/// with a COMPACTED frame instead.
/// It also carries the plan's upper bound as scanned — for a plan up to
/// "now", the ceiling the provider pinned on the first page; 0 when no
/// page was read — which the registry continues the watch's catch-up
/// from.
/// Payload: `[watch_id:u64 LE][revision | frames:u64 LE][kind:u8]`,
/// then for REPLAYED `[through:u64 LE]`.
pub const MSG_WATCH_PROGRESS: u8 = 0xCF;
pub const WATCH_PROGRESS_DELIVERED: u8 = 0;
pub const WATCH_PROGRESS_COMPACTED: u8 = 1;
pub const WATCH_PROGRESS_REPLAYED: u8 = 2;

// ── Lease service (manager ↔ scheduler ↔ anchor) ───────────────────────

/// Anchor → manager: grant / revoke / keepalive / time_to_live.
/// Session-scoped: a lease is a session (`session_id =
/// [anchor_id:8][lease_id:8]`), ATTACHed by the anchor before the
/// grant on the same channel. `ctrl`: 0=grant, 1=revoke, 2=keepalive,
/// 3=time_to_live. An all-zero session id addresses a lease the anchor
/// holds no session for (a client-supplied id it never saw granted);
/// the manager answers by `lease_id` alone.
/// Payload: `[session_id:16][epoch:4 LE][ctrl:u8][lease_id:u64 LE]
///           [ttl_ms:u32 LE][tenant_id:u32 LE]`
pub const MSG_LEASE_CTRL: u8 = 0xD0;

/// Manager → anchor: committed lease state response, echoing the
/// request's session header. `status` 0 = the lease exists (grant
/// succeeded / keepalive refreshed / ttl read); 1 = no such lease
/// (a revoke of a gone lease is fine; a grant that could not allocate
/// is not; a keepalive answers with `ttl_ms = 0`, which etcd clients
/// read as expiry).
/// Payload: `[session_id:16][epoch:4 LE][lease_id:u64 LE][status:u8]
///           [ttl_ms:u32 LE][granted_at_ms:u64 LE]
///           [keepalive_deadline_ms:u64 LE][now_ms:u64 LE]` — `now_ms` is
/// the manager's clock, so a reader can turn the deadline into a
/// remaining TTL.
pub const MSG_LEASE_STATE: u8 = 0xD1;
pub const LEASE_STATE_OK: u8 = 0;
pub const LEASE_STATE_GONE: u8 = 1;

/// The cluster clock: a committed tick carrying the current time.
/// Payload: `[tick_ms:u64 LE]`
///
/// `ttl_scheduler` proposes one on a cadence; it reaches consumers only
/// after it commits, wrapped in [`LATTICE_RECORD_TAG`] in a replicated
/// graph and emitted directly onto the command channel in a graph with
/// no replication. `kv_state_worker` reads it in-band on `commands`, so
/// it is ordered against the mutations around it, and `lease_manager`
/// reads it via the scheduler's `tick_out`. Nothing downstream of this
/// message samples a local timer for a TTL decision.
pub const MSG_LEASE_TICK: u8 = 0xD2;

/// Manager → etcd anchor: a lease's TTL passed. The anchor deletes the
/// keys attached to it (`KV_OP_LEASE_REVOKE`), as it does of its own accord
/// for a lease a client revokes.
/// Payload: `[lease_id:u64 LE][reserved:4]`
pub const MSG_LEASE_REVOKE: u8 = 0xD3;

/// Substrate `control_plane` → placement-aware app modules
/// (`watch_registry`, `lease_manager`, `kv_state_worker`,
/// `session_relocator`): the cluster's placement epoch has advanced.
/// The placement epoch is held by each module and is never stamped
/// into a session: a session's epoch advances only through an
/// authoritative rebind.
///
/// Payload (7 bytes): `[kpg_id:u16 LE][epoch:u32 LE][reason:u8]` — the
/// substrate's declaration (clustor `wire.rs`), decoded by
/// `session_core::placement_event_epoch`.
pub const MSG_PLACEMENT_EPOCH_EVENT: u8 = 0xD5;

/// `session_relocator` → an edge anchor: move every continuity
/// session from the other worker onto `target_worker` (0 or 1), one
/// SessionCtrlV1 handoff each, then attach new sessions there.
/// Payload: `[target_worker:u8]`
pub const MSG_SESSION_RELOCATE: u8 = 0xD7;

// ── Pub/sub service (redis anchor ↔ pubsub_worker) ─────────────────────
//
// A subscriber connection is a session (`session_id =
// [anchor_id:8][conn_generation:8]`), ATTACHed when the connection first
// subscribes, DETACHed when it leaves pub/sub mode or closes, and handed
// off between workers like any other. Command traffic on the same
// connection is not a session and stays `drain_only`.

/// Anchor → worker: subscription changes for a session.
/// Payload: `[session_id:16][epoch:4 LE][ctrl:u8][count:u8]`
///          then `count × [name_len:u16 LE][name…]`.
/// `ctrl`: 0=subscribe, 1=unsubscribe, 2=psubscribe, 3=punsubscribe.
/// A `count` of 0 on unsubscribe / punsubscribe means "all".
pub const MSG_PUBSUB_CTRL: u8 = 0xDC;
pub const PUBSUB_CTRL_SUBSCRIBE: u8 = 0;
pub const PUBSUB_CTRL_UNSUBSCRIBE: u8 = 1;
pub const PUBSUB_CTRL_PSUBSCRIBE: u8 = 2;
pub const PUBSUB_CTRL_PUNSUBSCRIBE: u8 = 3;

/// Anchor → worker: a PUBLISH. Not session-scoped (the publisher is
/// command traffic); `corr_id` correlates the receiver count back.
/// Payload: `[corr_id:u64 LE][channel_len:u16 LE][channel…]
///           [message_len:u16 LE][message…]`
pub const MSG_PUBSUB_PUBLISH: u8 = 0xDD;

/// Worker → anchor: the receiver count for a PUBLISH.
/// Payload: `[corr_id:u64 LE][receivers:u32 LE]`
pub const MSG_PUBSUB_PUBLISHED: u8 = 0xDE;

/// Worker → anchor: a push toward a subscriber session — a
/// subscription acknowledgement or a delivered message.
/// Payload: `[session_id:16][epoch:4 LE][kind:u8][count:u32 LE]
///           [channel_len:u16 LE][channel…][pattern_len:u16 LE][pattern…]
///           [message_len:u16 LE][message…]`
/// `kind`: 0=subscribe, 1=unsubscribe, 2=message, 3=pmessage,
/// 4=psubscribe, 5=punsubscribe. `count` is the session's subscription
/// count after the change (acks) and unused for messages.
pub const MSG_PUBSUB_MSG: u8 = 0xDF;
pub const PUBSUB_KIND_SUBSCRIBE: u8 = 0;
pub const PUBSUB_KIND_UNSUBSCRIBE: u8 = 1;
pub const PUBSUB_KIND_MESSAGE: u8 = 2;
pub const PUBSUB_KIND_PMESSAGE: u8 = 3;
pub const PUBSUB_KIND_PSUBSCRIBE: u8 = 4;
pub const PUBSUB_KIND_PUNSUBSCRIBE: u8 = 5;

/// `kv_state_worker` → `ttl_scheduler`: a KV record's expiry deadline.
/// Payload: `[deadline_ms:u64 LE][key_hash:u64 LE]`, deadline `0` =
/// cancel any pending entry for the key.
///
/// The deadline is computed from the committed clock at apply time, so
/// every replica registers the same value from the same log position.
/// The entry schedules RECLAMATION only — whether a record is visible
/// is decided by its own stored deadline when a command touches it, so
/// a lost, late, or duplicated registration changes when a slot is
/// released and nothing a client can observe. For the same reason a
/// write that carries no TTL sends nothing: a stale entry left behind
/// fires a sweep that frees nothing.
pub const MSG_TTL_REGISTER: u8 = 0xD4;

/// `kv_state_worker` → `ttl_scheduler`: resume the clock at this
/// frontier. Payload: `[frontier_ms:u64 LE]`.
///
/// Sent once after a snapshot install, ahead of the re-registrations
/// that rebuild the queue. A snapshot restores the records and the
/// clock they were deadlined against (see
/// `kv_store::snapshot_clock_ms`), but the scheduler's own `now_ms`
/// and its expiry queue live only in its arena, so without this it
/// would resume from ZERO and propose ticks far below the frontier the
/// worker just restored — every one of them discarded as backwards,
/// freezing expiry for as long as the previous incarnation had been up.
///
/// This is a HINT and cannot be anything else: it only moves what the
/// scheduler PROPOSES, and a proposal becomes the time only once it
/// comes back committed. A replica that misses it proposes low values
/// that are discarded, which is the same outcome as not restarting.
pub const MSG_TTL_CLOCK_RESUME: u8 = 0xD6;

// ── Clustor consensus bridge ──────────────────────────────────────────
//
// Byte-compatible with clustor's `gateway.client_requests` ingress (see
// `clustor/modules/common/wire.rs::MSG_CLIENT_PROPOSAL`). When the
// proposal adapter is wired (`kv_request_router.proposal_out`
// → `gateway.client_requests`), each write KV_COMMAND is re-emitted as
// a `MSG_CLIENT_REQUEST` envelope. the gateway codec parses the wrapper,
// stamps a correlation_id, and forwards `MSG_CLIENT_PROPOSAL` into
// the Raft ingestion pipeline. The state worker then applies the
// committed copy from consensus.
//
// Payload: `[conn_id:u8][kv_command_payload…]` where the body is the
// raw MSG_KV_COMMAND payload (15-byte head + op body, no 3-byte
// envelope prefix — clustor's outer framing supplies that).
pub const MSG_CLIENT_PROPOSAL: u8 = 0x10;

// MVCC timestamp-lease opcodes and grant-frame width, shared by the
// timestamp allocator and the state worker. Mirror the
// canonical protocol definitions in `mvcc.rs` (mounted by the allocator);
// modules that do not mount `mvcc.rs` reference these rather than inlining
// the byte. The grant frame is `[corr_id:u64][TimestampLease:40]`.
pub const MSG_TS_LEASE_REQUEST: u8 = 0xE3;
pub const MSG_TS_LEASE_GRANT: u8 = 0xE4;
pub const TS_LEASE_GRANT_WIRE_LEN: usize = 48;

// ── Gateway reject feedback (clustor → router) ────────────────────────
//
// **Byte-identical to `clustor/modules/common/wire.rs` by
// requirement** (`MSG_CLIENT_REJECT`, `CLIENT_REJECT_NOT_LEADER`),
// inlined like `MSG_CLIENT_PROPOSAL` above to avoid build-time coupling
// to a sibling crate's source path.
//
// A reject names only the CONN the proposal was sent with, never a
// corr_id: the gateway echoes the `[conn_id:u16]` of the proposal it
// refuses. The router therefore sends each replicated write with a conn
// id of its own — a TICKET unique among its writes in flight — and a
// reject names exactly one op; see `drain_gateway_rejects`.
//
// A write on a follower is forwarded to the leader of its term (clustor
// follower forwarding) and answered like a leader's: applied, or refused
// with one of the statuses below. Every refusal but OUTCOME_UNKNOWN
// means "not appended anywhere"; OUTCOME_UNKNOWN means the forward
// reached a leader that may have appended it before failing.
//
// Frame on `gateway.responses` (per `gateway/surface.rs::send_response`
// — NOT the standard 3-byte envelope):
//   `[conn_id:u8][msg_type:u8][len:u16 LE][payload…]`
// For `MSG_CLIENT_REJECT` the payload is `CLIENT_REJECT_BODY_LEN`
// bytes: `[status:u8][reserved:u8][retry_after_ms:u16 LE]
// [entry_credits:i16 LE][byte_credits:i32 LE]`, where `reserved`
// carries the believed LEADER ID when status is NOT_LEADER — the hint
// a failover-capable client needs.
pub const MSG_CLIENT_REJECT: u8 = 0x15;
/// Leader backpressure (uncommitted window, WAL deferral): not appended.
pub const CLIENT_REJECT_THROTTLED: u8 = 0x01;
/// Not appended: no leader known past the hold, the asked node no longer
/// led the term, or the assigned position applied another term's entry.
pub const CLIENT_REJECT_NOT_LEADER: u8 = 0x02;
/// The gateway saw a newer placement epoch than the request: not appended.
pub const CLIENT_REJECT_STALE_EPOCH: u8 = 0x03;
/// The leader is frozen in strict fallback: not appended.
pub const CLIENT_REJECT_FALLBACK: u8 = 0x04;
/// The proposal is larger than one log entry carries (clustor's
/// `CLIENT_REJECT_TOO_LARGE`): no retry can succeed.
pub const CLIENT_REJECT_TOO_LARGE: u8 = 0x06;
/// A forwarded write whose leader went silent before saying whether it
/// appended it: it may yet commit, or never (clustor never re-proposes
/// it). The one refusal that is not "not appended".
pub const CLIENT_REJECT_OUTCOME_UNKNOWN: u8 = 0x07;
/// The leader's disk is full: not appended.
pub const CLIENT_REJECT_NO_SPACE: u8 = 0x08;
pub const CLIENT_REJECT_BODY_LEN: usize = 10;

/// The largest proposal body the replicated path carries: one clustor
/// WAL entry body (`wal_frame::MAX_ENTRY_BODY`, 2048) less the gateway's
/// correlation tag (`wire::TAGGED_PROPOSAL_HDR`, 8). A lattice proposal
/// is `[LATTICE_ENTRY_TAG][command]`; a larger one is refused as too
/// large before it is proposed. Held equal to clustor's contract by
/// `tests/contract_clustor_limits.rs`.
pub const CONSENSUS_PROPOSAL_BODY_MAX: usize = 2040;

/// Leading byte of every lattice-replicated Raft entry body.
///
/// REQUIRED FOR CORRECTNESS — not a version field. Clustor's consensus
/// infers an entry's *type* by sniffing the first byte of the committed
/// body (`clustor/modules/app/consensus/apply.rs`, `emit_committed_entry`):
///
///   `0xAD` (`ADMIN_MARKER`)         → applied as an admin command
///   `0xCC` (`CONFIG_CHANGE_MARKER`) → applied as a Raft config change
///
/// The body it sniffs is documented as opaque application data, and
/// lattice's `MSG_KV_COMMAND` payload begins with `[corr_id:u64 LE]` —
/// a dense counter. Its low byte therefore cycles through every value
/// each 256 writes, so an unprefixed lattice cluster hands consensus a
/// forged admin command on write 173 and a forged config change on
/// write 204, and on write 460 the C_new path removes the node from its
/// own voter set. Writes then stop permanently while reads keep serving
/// from local state: on the rig, `[raft] removed self` at exactly the
/// 460th SET, reproducibly, independent of request rate, credit wiring
/// and `segment_bytes`.
///
/// Prefixing the body with a constant that is neither marker makes the
/// collision structurally impossible. The state worker strips this
/// byte before it applies the command.
///
/// An explicit type field in the log entry, rather than a sniffed
/// prefix, would remove the hazard at its source; that is a clustor WAL
/// format change, and this tag keeps lattice correct against the entry
/// format clustor has.
pub const LATTICE_ENTRY_TAG: u8 = 0x4C; // 'L'

/// Leading bytes of a lattice-replicated **record** entry body — the
/// second entry kind next to [`LATTICE_ENTRY_TAG`], for replicated
/// control records that are NOT KV commands and must not reach the
/// state machine (timestamp-allocator leases, GC floor records).
///
/// Body layout after the tag: `[record_msg_type:u8][record bytes…]`.
/// The state worker demuxes on this tag and sends the record on its
/// `records_out` port as an ordinary `[record_msg_type]` envelope, in
/// commit order — which is what lets `timestamp_allocator.committed_state`
/// (and the GC floor loop) be fed from the same committed log as
/// everything else, with no second durability channel. The log can be
/// trimmed below the worker's position, so after a restart or an installed
/// image the worker sends the newest allocator record again before any
/// later one; a reader must take a record it already holds as no change.
///
/// Two bytes, because a log also carries clustor's own records and every
/// reader sniffs an entry's kind from its first bytes: `R` alone begins
/// clustor's `RE`, `RG` and `RS`. Neither lattice tag may begin, or be
/// begun by, a tag in clustor's `registry.rs::ENTRY_TAGS`; held by
/// `tests/contract_clustor_limits.rs`.
pub const LATTICE_RECORD_TAG: [u8; 2] = *b"RL";

/// What a log entry's body is to lattice.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Entry<'a> {
    /// A [`MSG_KV_COMMAND`] payload for the state machine.
    Command(&'a [u8]),
    /// A control record: its message type, then its bytes.
    Record(u8, &'a [u8]),
    /// Not lattice's (a clustor entry, or no entry of ours): it advances
    /// the log position and means nothing else.
    Foreign,
}

/// Classify a log entry's body by its tag, and strip the tag.
pub fn strip_entry(body: &[u8]) -> Entry<'_> {
    if let Some(command) = body.strip_prefix(&[LATTICE_ENTRY_TAG]) {
        return Entry::Command(command);
    }
    match body.strip_prefix(&LATTICE_RECORD_TAG) {
        Some([record_type, record @ ..]) => Entry::Record(*record_type, record),
        _ => Entry::Foreign,
    }
}

/// Bytes in front of the record in a [`write_record_proposal`] frame:
/// envelope, conn id, tag, record type.
pub const RECORD_PROPOSAL_HDR: usize = ENVELOPE_HDR + 2 + LATTICE_RECORD_TAG.len() + 1;

/// Build the whole [`MSG_CLIENT_PROPOSAL`] frame that proposes a control
/// record, `[conn_id:u16 = 0][LATTICE_RECORD_TAG][record_type][record…]`,
/// into `out`: its length, `None` when `out` is short. Conn id 0 names no
/// client: a record's proposer learns its fate from the committed log.
pub fn write_record_proposal(out: &mut [u8], record_type: u8, record: &[u8]) -> Option<usize> {
    let total = RECORD_PROPOSAL_HDR + record.len();
    let out = out.get_mut(..total)?;
    if !write_envelope_hdr(out, MSG_CLIENT_PROPOSAL, total - ENVELOPE_HDR) {
        return None;
    }
    let [_, _, _, c0, c1, t0, t1, ty, rest @ ..] = out else {
        return None;
    };
    [*c0, *c1] = [0, 0];
    [*t0, *t1] = LATTICE_RECORD_TAG;
    *ty = record_type;
    for (d, b) in rest.iter_mut().zip(record) {
        *d = *b;
    }
    Some(total)
}

// ── Linearizable-read fence (ReadIndex) ──────────────────────────────
//
// Byte-compatible with clustor's consensus read protocol. The
// router SUBMITS a fence request carrying only the correlation id
// (`MSG_CLIENT_READ_REQUEST [corr_id:u64 LE]` — the stashed read body
// stays router-side), and consensus answers on its `applied`
// stream once leadership is probe-confirmed AND `apply_index` has
// reached the fence commit horizon with a fresh read permit:
//   MSG_CLIENT_READ_RESPONSE  [corr_id:u64]     → release the read
//   MSG_CLIENT_REJECT_INTERNAL [corr_id:u64]…   → LIN-BOUND fail-closed
// The same `applied` stream also carries per-entry MSG_CLIENT_RESPONSE
// write acks — a release drain must filter by msg type.
pub const MSG_CLIENT_RESPONSE: u8 = 0x11;
pub const MSG_CLIENT_READ_REQUEST: u8 = 0x16;
pub const MSG_CLIENT_REJECT_INTERNAL: u8 = 0x17;
pub const MSG_CLIENT_READ_RESPONSE: u8 = 0x18;

// ── Auth / quota / throttle ────────────────────────────────────────────

/// Anchor → auth_manager: principal mapping request.
/// Payload: `[protocol:u8][tenant_id:u32 LE][cred_len:u16 LE][cred…]`
pub const MSG_AUTH_REQUEST: u8 = 0xD8;

/// Auth_manager → anchor: decision (allow/deny + role token).
/// Payload: `[decision:u8][principal_len:u8][principal…]`
pub const MSG_AUTH_DECISION: u8 = 0xD9;

/// Quota_manager → router / anchor: throttle envelope.
/// Payload: `[tenant_id:u32 LE][reason:u8][retry_after_ms:u32 LE]`
pub const MSG_QUOTA_THROTTLE: u8 = 0xDA;

/// Quota_manager → anchor: connection disconnect signal (noisy neighbour).
/// Payload: `[conn_id:u8][reason:u8]`
pub const MSG_QUOTA_DISCONNECT: u8 = 0xDB;

// ── Compaction / retention ─────────────────────────────────────────────

/// Module → compaction_coordinator: declare a retention floor below
/// which compaction must not advance.
/// Payload: `[source:u8][kpg_id:u16 LE][floor_revision:u64 LE]`
pub const MSG_RETENTION_FLOOR: u8 = 0xE0;

/// Compaction_coordinator → durability: aggregated floor input.
/// Payload: `[kpg_id:u16 LE][floor_revision:u64 LE]`
pub const MSG_COMPACTION_FLOOR: u8 = 0xE1;

// ── MVCC GC floor ────────────────────────────────────────────────────
//
// The 0xE0 operational band, continued. Taken before this block:
// 0xE0 retention floor, 0xE1 compaction floor, 0xE2 ttl map update,
// 0xE3/0xE4/0xE6/0xE7 timestamp-allocator lease traffic (see
// `modules/common/mvcc.rs`), 0xE5 applied position, 0xE8/0xE9 adapter
// metrics. Three of 0xEA..0xEF are allocated here. (The CDC
// pump and its sink speak the fluxor SDK exchange contract — records, not
// MSG_* codes — so no code in this band is theirs.)
//
// Why these exist when MSG_RETENTION_FLOOR / MSG_COMPACTION_FLOOR
// already do: those two are a purely LOCAL aggregation — a source
// declares a number, the coordinator takes a min, and whoever listens
// may act. GC requires the opposite shape. Reclaiming history
// is irreversible, so the floor it happens behind must be a
// REPLICATED DECISION: proposed, committed, and only then acted on.
// A locally-computed floor would let a leader that is about to lose
// leadership destroy versions the next leader still owes to a reader.
// The claim/propose/commit triple below is that decision path, and the
// worker's compaction is gated on the committed record alone.

/// Claim source → compaction_coordinator: a fenced retention claim
/// (the claim set). Richer than `MSG_RETENTION_FLOOR`, which carries
/// no identity and no freshness and therefore cannot distinguish "this
/// source has nothing to protect" from "this source is gone".
///
/// Payload (`GC_CLAIM_WIRE_LEN`, integers LE):
///
/// ```text
/// [version:u16][payload_len:u16]   // = GC_CLAIM_WIRE_LEN - 4
/// [kpg_id:u16][source:u8][rsvd:u8]
/// [claim_id:u64]                   // holder identity within `source`
/// [floor_revision:u64]             // oldest revision the holder needs
/// [expiry_unix_ms:u64]             // 0 = no expiry; else freshness bound
/// [seq:u32][rsvd2:u32]             // monotone per (source, claim_id)
/// ```
///
/// `expiry_unix_ms` is a LIVENESS bound, not an ordering input: a claim
/// past its expiry is STALE, and a stale required source BLOCKS
/// advancement rather than being read as "claims nothing": a missing or
/// stale claim source blocks unsafe advancement.
pub const MSG_RETENTION_CLAIM: u8 = 0xEC;

/// compaction_coordinator → consensus: PROPOSE a GC floor advance.
/// Payload: one encoded GC floor record (`GC_FLOOR_WIRE_LEN` bytes,
/// layout in `modules/common/compaction_floor.rs::GcFloorRecord`).
///
/// A proposal grants NOTHING. Nothing may be reclaimed on the strength
/// of it, and a coordinator that loses leadership between proposing and
/// committing simply never sees the confirmation — the same shape as
/// the timestamp allocator's `AwaitingCommit` (see `mvcc.rs`).
pub const MSG_GC_FLOOR_PROPOSE: u8 = 0xEA;

/// consensus → kv_state_worker, and from it to
/// compaction_coordinator: a COMMITTED GC floor.
///
/// Payload is byte-identical to `MSG_GC_FLOOR_PROPOSE` by design: the
/// durable record IS the statement "versions below `floor` are no
/// longer owed to anyone", and it is the ONLY thing that authorizes
/// physical reclamation. `kv_state_worker` calls
/// `DiskStore::compact(floor)` for a floor it has seen in one of these
/// and for no other floor.
pub const MSG_GC_FLOOR_COMMITTED: u8 = 0xEB;

// ── App state-machine snapshot ────────────────────────────────────────
//
// The state half of a Raft snapshot. Without it a snapshot is a bare
// `(term, index)` manifest, so replay from a compaction floor cannot
// reconstruct KV state and compaction is only safe on a `skip_replay`
// bench rig.
//
// These opcodes and payload shapes are DEFINED BY CLUSTOR
// (`clustor/modules/common/wire.rs`) — lattice is one
// consumer of that contract alongside loam. They are mirrored here
// verbatim because lattice modules can't include clustor's wire.rs;
// they must not be renumbered independently.
//
//   durability → worker : MSG_APP_SNAPSHOT_REQUEST (capture now)
//   worker → durability : MSG_APP_SNAPSHOT_CHUNK   (encoded state)
//   durability → worker : MSG_APP_SNAPSHOT_DURABLE (export now persisted)
//   durability → worker : MSG_APP_SNAPSHOT_RESET   (discard state)
//                              then MSG_APP_SNAPSHOT_CHUNK stream
//
// A worker that cannot encode within its export budget stays SILENT
// rather than emitting a short body: no snapshot means compaction does
// not advance, which is safe, whereas a truncated body loses keys.

/// State-machine snapshot chunk. App → engine on the export path,
/// engine → app on the install path. Payload:
/// `[term:u64 LE][last_included_index:u64 LE][offset:u64 LE]
///  [done:u8][reserved:u8;3][body…]`, body = `kv_store::snapshot_encode`.
///
/// On the export path the (term, index) is the app's OWN applied
/// position — NOT an echo of the request. This is load-bearing: the
/// label must name exactly the entry whose effects the body contains.
/// A label behind the true state makes a restoring follower replay
/// entries already folded in (double-applying `INCR`); a label ahead
/// of it silently drops entries. The requested position is only a hint
/// about when to capture — by the time the app answers it may have
/// applied further, and the engine takes the body's label as
/// authoritative.
pub const MSG_APP_SNAPSHOT_CHUNK: u8 = 0x57;

/// durability → app: capture current state now.
/// Payload: `[term:u64 LE][last_included_index:u64 LE]`.
pub const MSG_APP_SNAPSHOT_REQUEST: u8 = 0x58;

/// durability → app: discard current state; a chunk stream for a
/// snapshot ahead of the app's apply position follows.
/// Payload: `[term:u64 LE][last_included_index:u64 LE]`.
pub const MSG_APP_SNAPSHOT_RESET: u8 = 0x59;

/// orchestrator → app (elastic split): capture
/// ONLY the keys in a half-open span and ship them as a `MSG_APP_SNAPSHOT_CHUNK`
/// stream, so a span can be moved to a demand-provisioned partition without
/// copying the whole store. Payload:
/// `[term:u64 LE][last_included_index:u64 LE][start_len:u16 LE][start…][end_len:u16 LE][end…]`
/// (bounds are STORED-key bytes; empty start = MIN, empty end = MAX). The
/// answer is a `MSG_APP_SNAPSHOT_RESET` then the span as key-ordered batches,
/// each a complete span body (a whole-store snapshot of part of the span) in
/// its own chunk sequence; every batch but the last carries
/// `kv_store::SNAPSHOT_FLAG_SPAN_MORE`, and the target merges them, installing
/// the copy at the last.
pub const MSG_APP_SNAPSHOT_SPAN_REQUEST: u8 = 0x5A;

/// durability → app: the exported snapshot at `last_included_index` is now
/// DURABLE (body written crash-atomically AND its boot pointer persisted).
/// Payload: `[term:u64 LE][last_included_index:u64 LE]`.
///
/// The acknowledgement a GC-snapshot-mode worker requires before it may
/// advance `gc_snapshot_revision` past `last_included_index`: local export
/// completion is NOT proof of durability, and a floor advanced onto a
/// not-yet-durable snapshot is read back as `Compacted` after a crash
/// (see `kv_store` replay). Leader-local, like the durable snapshot itself.
/// Clustor-defined (0x5B); mirrored here verbatim, not renumbered.
pub const MSG_APP_SNAPSHOT_DURABLE: u8 = 0x5B;

/// app → orchestrator: a snapshot install completed and the installed
/// state is resident and serving. Emitted on the state worker's
/// `install_ack_out` (unwired in most graphs); the elastic-split driver
/// gates its routing cutover on this ack rather than a wall-clock guess.
/// Payload: `[partition_id:u16 LE][applied_index:u64 LE]`.
pub const MSG_APP_SNAPSHOT_INSTALLED: u8 = 0x5C;

/// durability → app: export a PORTABLE copy of the state for another
/// replica's install (clustor-defined, mirrored). Payload:
/// `[term:u64 LE][index:u64 LE][xfer_id:u32 LE]` — `term`/`index` are the
/// leader's ask, informational: the copy is labelled where the app is.
/// Unlike `MSG_APP_SNAPSHOT_REQUEST` (the local capture, which a disk store
/// answers with a marker valid only for itself) the answer carries the
/// state, streamed: `MSG_APP_SNAPSHOT_EXPORT_CHUNK`s at increasing offsets
/// until one marked done.
pub const MSG_APP_SNAPSHOT_EXPORT_REQUEST: u8 = 0x5D;

/// app → durability: one chunk of a portable export, the 28-byte
/// `APP_SNAPSHOT_HDR` (`[term][index][offset:u64][done:u8]` + 3 bytes
/// carrying the request's `xfer_id`, low 24 bits) then at most
/// `XFER_CHUNK_BODY` bytes. `term`/`index` label the copy: the position the
/// app had applied when it began (committed by construction).
pub const MSG_APP_SNAPSHOT_EXPORT_CHUNK: u8 = 0x5E;

/// The most body one export chunk carries — what one install frame on the
/// peer link carries whole (clustor's carry bound), so durability relays
/// chunk for frame.
pub const XFER_CHUNK_BODY: usize = 2048;

/// `MSG_APP_SNAPSHOT_CHUNK` fixed header size; body follows.
pub const APP_SNAPSHOT_HDR: usize = 28;

/// kv_state_worker → kv_request_router: "every command committed at or
/// below (term, index) is applied here". Payload:
/// `[term:u64 LE][index:u64 LE]`.
///
/// Rides the reply channel, so a reader cannot see a position before the
/// replies of the commands it covers.
pub const MSG_APP_APPLIED_POS: u8 = 0xE5;

// ── KV envelope head codecs ────────────────────────────────────────────
//
// The fixed heads that precede an op body on the KV path. Each layout
// lives in exactly ONE place — a struct with `encode`/`decode` and a
// `LEN` — so a field added to a head changes every producer and consumer
// at once. Hand-written offsets in each module would drift instead: a
// head and a stale comment disagreeing on its width.

/// The head of a [`MSG_KV_COMMAND`] payload — everything the router
/// stamps before the op body. Built by the router, parsed by the worker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KvCommandHead {
    pub corr_id: u64,
    pub kpg_id: u16,
    pub conn_id: u8,
    pub consistency: u8,
    pub op: u8,
    /// The canonical identity the worker scopes the store to.
    pub tenant: u32,
    pub database: u32,
    pub keyspace: u32,
    /// MVCC commit timestamp for the command's writes.
    /// Stamped by the proposer from a `timestamp_allocator` lease
    /// BEFORE the command enters consensus, so it is part of the
    /// committed bytes and every replica materializes the same value.
    /// `0` = no allocator wired/established — versions then carry no
    /// timestamp, which the feed surface reports rather than hides.
    pub commit_ts: u64,
    pub body_len: u16,
}

impl KvCommandHead {
    /// Wire length of the head; the op body follows immediately.
    pub const LEN: usize = 8 + 2 + 1 + 1 + 1 + 4 + 4 + 4 + 8 + 2;

    /// Encode into `out[..LEN]`. `false` if `out` is too short.
    pub fn encode(&self, out: &mut [u8]) -> bool {
        if out.len() < Self::LEN {
            return false;
        }
        out[0..8].copy_from_slice(&self.corr_id.to_le_bytes());
        out[8..10].copy_from_slice(&self.kpg_id.to_le_bytes());
        out[10] = self.conn_id;
        out[11] = self.consistency;
        out[12] = self.op;
        out[13..17].copy_from_slice(&self.tenant.to_le_bytes());
        out[17..21].copy_from_slice(&self.database.to_le_bytes());
        out[21..25].copy_from_slice(&self.keyspace.to_le_bytes());
        out[25..33].copy_from_slice(&self.commit_ts.to_le_bytes());
        out[33..35].copy_from_slice(&self.body_len.to_le_bytes());
        true
    }

    /// Decode from `src[..LEN]`. `None` if `src` is too short.
    pub fn decode(src: &[u8]) -> Option<Self> {
        if src.len() < Self::LEN {
            return None;
        }
        Some(Self {
            corr_id: u64::from_le_bytes(src[0..8].try_into().ok()?),
            kpg_id: u16::from_le_bytes([src[8], src[9]]),
            conn_id: src[10],
            consistency: src[11],
            op: src[12],
            tenant: u32::from_le_bytes(src[13..17].try_into().ok()?),
            database: u32::from_le_bytes(src[17..21].try_into().ok()?),
            keyspace: u32::from_le_bytes(src[21..25].try_into().ok()?),
            commit_ts: u64::from_le_bytes(src[25..33].try_into().ok()?),
            body_len: u16::from_le_bytes([src[33], src[34]]),
        })
    }
}

/// The head of a [`MSG_KV_APPLIED`] payload — the worker's reply head.
/// The op body follows, then `[catalog_generation:u64 LE]` (not part of
/// this head — it trails the body so the router can slice by `body_len`
/// without knowing it is there).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KvAppliedHead {
    pub corr_id: u64,
    pub kpg_id: u16,
    pub conn_id: u8,
    pub result: u8,
    pub revision: u64,
    /// The range's closed timestamp as of `revision`: every version it
    /// has or will ever have with a commit timestamp at or below this is
    /// at or below that revision. Held under the lowest timestamp an
    /// unresolved transaction may still commit at. `0` = nothing can be
    /// said (no timestamp authority yet, or an answer about an older
    /// revision). A `KV_OP_SCAN_VERSIONS` that names its own upper bound is
    /// told what is closed at the present revision instead: the versions
    /// past its bound, some at or below this, are the reader's to ask for.
    /// So a window read over several answers is complete through the
    /// frontier of the one that opened it, once all of it is read, and
    /// never through a later page's.
    pub commit_frontier: u64,
    pub body_len: u16,
}

impl KvAppliedHead {
    pub const LEN: usize = 8 + 2 + 1 + 1 + 8 + 8 + 2;

    pub fn encode(&self, out: &mut [u8]) -> bool {
        if out.len() < Self::LEN {
            return false;
        }
        out[0..8].copy_from_slice(&self.corr_id.to_le_bytes());
        out[8..10].copy_from_slice(&self.kpg_id.to_le_bytes());
        out[10] = self.conn_id;
        out[11] = self.result;
        out[12..20].copy_from_slice(&self.revision.to_le_bytes());
        out[20..28].copy_from_slice(&self.commit_frontier.to_le_bytes());
        out[28..30].copy_from_slice(&self.body_len.to_le_bytes());
        true
    }

    pub fn decode(src: &[u8]) -> Option<Self> {
        if src.len() < Self::LEN {
            return None;
        }
        Some(Self {
            corr_id: u64::from_le_bytes(src[0..8].try_into().ok()?),
            kpg_id: u16::from_le_bytes([src[8], src[9]]),
            conn_id: src[10],
            result: src[11],
            revision: u64::from_le_bytes(src[12..20].try_into().ok()?),
            commit_frontier: u64::from_le_bytes(src[20..28].try_into().ok()?),
            body_len: u16::from_le_bytes([src[28], src[29]]),
        })
    }
}

/// The head of a [`MSG_KV_RESPONSE`] payload — the router's reply head.
/// The op body follows, then a [`FenceTail`] (always present).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KvResponseHead {
    pub corr_id: u64,
    pub conn_id: u8,
    pub result: u8,
    pub revision: u64,
    pub body_len: u16,
}

impl KvResponseHead {
    pub const LEN: usize = 8 + 1 + 1 + 8 + 2;

    pub fn encode(&self, out: &mut [u8]) -> bool {
        if out.len() < Self::LEN {
            return false;
        }
        out[0..8].copy_from_slice(&self.corr_id.to_le_bytes());
        out[8] = self.conn_id;
        out[9] = self.result;
        out[10..18].copy_from_slice(&self.revision.to_le_bytes());
        out[18..20].copy_from_slice(&self.body_len.to_le_bytes());
        true
    }

    pub fn decode(src: &[u8]) -> Option<Self> {
        if src.len() < Self::LEN {
            return None;
        }
        Some(Self {
            corr_id: u64::from_le_bytes(src[0..8].try_into().ok()?),
            conn_id: src[8],
            result: src[9],
            revision: u64::from_le_bytes(src[10..18].try_into().ok()?),
            body_len: u16::from_le_bytes([src[18], src[19]]),
        })
    }
}

/// The fence tail that trails every [`MSG_KV_RESPONSE`] body — the proof
/// the answering group carried, plus the schema generation the
/// compute-side catalog cache validates against. It trails the body (not
/// the head) so a consumer reading only `body_len` never has to know it
/// is there; [`KV_RESPONSE_FENCE_TAIL_LEN`] is its width. It is owned in
/// one place so producers and consumers cannot disagree on its shape.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FenceTail {
    pub applied_index: u64,
    pub applied_term: u64,
    pub source_id: u32,
    pub durability: u8,
    pub catalog_generation: u64,
    /// The answering range's closed timestamp,
    /// copied from [`KvAppliedHead::commit_frontier`]. Feed consumers
    /// read the resolved frontier from here on every response.
    pub commit_frontier: u64,
}

impl FenceTail {
    pub const LEN: usize = KV_RESPONSE_FENCE_TAIL_LEN;

    pub fn encode(&self, out: &mut [u8]) -> bool {
        if out.len() < Self::LEN {
            return false;
        }
        out[0..8].copy_from_slice(&self.applied_index.to_le_bytes());
        out[8..16].copy_from_slice(&self.applied_term.to_le_bytes());
        out[16..20].copy_from_slice(&self.source_id.to_le_bytes());
        out[20] = self.durability;
        out[21..29].copy_from_slice(&self.catalog_generation.to_le_bytes());
        out[29..37].copy_from_slice(&self.commit_frontier.to_le_bytes());
        true
    }

    pub fn decode(src: &[u8]) -> Option<Self> {
        if src.len() < Self::LEN {
            return None;
        }
        Some(Self {
            applied_index: u64::from_le_bytes(src[0..8].try_into().ok()?),
            applied_term: u64::from_le_bytes(src[8..16].try_into().ok()?),
            source_id: u32::from_le_bytes(src[16..20].try_into().ok()?),
            durability: src[20],
            catalog_generation: u64::from_le_bytes(src[21..29].try_into().ok()?),
            commit_frontier: u64::from_le_bytes(src[29..37].try_into().ok()?),
        })
    }
}

// ── Message parts ──────────────────────────────────────────────────────
//
// A logical message larger than one channel frame (a document past a
// frame, its answer) crosses an edge as parts: `MSG_PART` frames, each
// `[stream:u32][offset:u32][total:u32][msg_type:u8][bytes]`, sent in
// order and whole — a sender finishes one message's parts before it
// starts another's on the same channel — and reassembled by the receiver
// into a buffer its policy sizes. A message that fits one frame is sent
// as itself, never as parts.

/// A part of a logical message larger than one frame.
pub const MSG_PART: u8 = 0xF1;
/// One channel frame's payload: the SDK's `CHANNEL_BUFFER_SIZE` (8192)
/// less the envelope header.
pub const FRAME_PAYLOAD_MAX: usize = 8189;
/// A part's head: stream, offset, total, the message's own type.
pub const PART_HEAD: usize = 4 + 4 + 4 + 1;
/// The message bytes one part carries at most.
pub const PART_BYTES_MAX: usize = FRAME_PAYLOAD_MAX - PART_HEAD;

/// Cuts one message into its parts.
#[derive(Clone, Copy, Debug)]
pub struct PartWriter {
    stream: u32,
    msg_type: u8,
    total: usize,
    sent: usize,
}

impl PartWriter {
    /// For `total` bytes of a `msg_type` message, as stream `stream`.
    pub const fn new(stream: u32, msg_type: u8, total: usize) -> Self {
        PartWriter {
            stream,
            msg_type,
            total,
            sent: 0,
        }
    }

    /// Every part written?
    pub fn done(&self) -> bool {
        self.sent >= self.total
    }

    /// The next part of `msg` as a whole `MSG_PART` envelope into `out`
    /// (room for `3 + FRAME_PAYLOAD_MAX`): its length, `None` when every
    /// part is out or `out`/`msg` are short. Call [`PartWriter::sent`]
    /// once it is written.
    pub fn frame(&self, msg: &[u8], out: &mut [u8]) -> Option<usize> {
        if self.done() || msg.len() != self.total || u32::try_from(self.total).is_err() {
            return None;
        }
        let n = (self.total - self.sent).min(PART_BYTES_MAX);
        let payload = PART_HEAD + n;
        let bytes = msg.get(self.sent..self.sent + n)?;
        let o = out.get_mut(..ENVELOPE_HDR + payload)?;
        if !write_envelope_hdr(o, MSG_PART, payload) {
            return None;
        }
        let head = o.get_mut(ENVELOPE_HDR..ENVELOPE_HDR + PART_HEAD)?;
        head.get_mut(0..4)?
            .copy_from_slice(&self.stream.to_le_bytes());
        head.get_mut(4..8)?
            .copy_from_slice(&(self.sent as u32).to_le_bytes());
        head.get_mut(8..12)?
            .copy_from_slice(&(self.total as u32).to_le_bytes());
        *head.get_mut(12)? = self.msg_type;
        // Zip, not copy_from_slice: no length-mismatch panic path in PIC.
        for (d, b) in o.get_mut(ENVELOPE_HDR + PART_HEAD..)?.iter_mut().zip(bytes) {
            *d = *b;
        }
        Some(ENVELOPE_HDR + payload)
    }

    /// The part [`PartWriter::frame`] built was written.
    pub fn sent(&mut self) {
        self.sent = (self.sent + PART_BYTES_MAX).min(self.total);
    }
}

/// Why a part was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartError {
    /// Not a part's shape.
    Malformed,
    /// The message is larger than the receiver's buffer.
    TooLarge,
    /// A part out of order, or of another stream mid-message: the message
    /// in progress is abandoned.
    OutOfOrder,
}

/// Reassembles one message at a time from its parts.
#[derive(Clone, Copy, Debug, Default)]
pub struct Reassembly {
    stream: u32,
    msg_type: u8,
    total: usize,
    got: usize,
    active: bool,
}

impl Reassembly {
    pub const fn new() -> Self {
        Reassembly {
            stream: 0,
            msg_type: 0,
            total: 0,
            got: 0,
            active: false,
        }
    }

    /// Is a message part-way in?
    pub fn active(&self) -> bool {
        self.active
    }

    /// Abandon the message in progress.
    pub fn reset(&mut self) {
        self.active = false;
    }

    /// Take one `MSG_PART` payload into `buf`: `Ok(Some((msg_type,
    /// total)))` when the message is whole in `buf[..total]`, `Ok(None)`
    /// while parts remain. A part that does not continue the message in
    /// progress abandons it (a new message's first part starts over).
    pub fn take(&mut self, part: &[u8], buf: &mut [u8]) -> Result<Option<(u8, usize)>, PartError> {
        use PartError::*;
        let rd = |at: usize| -> Option<usize> {
            Some(u32::from_le_bytes(part.get(at..at + 4)?.try_into().ok()?) as usize)
        };
        let (Some(stream), Some(offset), Some(total), Some(&msg_type)) =
            (rd(0), rd(4), rd(8), part.get(12))
        else {
            return Err(Malformed);
        };
        let bytes = part.get(PART_HEAD..).ok_or(Malformed)?;
        let stream = stream as u32;
        if offset == 0 {
            // A message's first part: whatever was in progress is gone.
            self.active = true;
            self.stream = stream;
            self.msg_type = msg_type;
            self.total = total;
            self.got = 0;
        } else if !self.active
            || stream != self.stream
            || offset != self.got
            || total != self.total
            || msg_type != self.msg_type
        {
            self.active = false;
            return Err(OutOfOrder);
        }
        if total > buf.len() {
            self.active = false;
            return Err(TooLarge);
        }
        let end = offset + bytes.len();
        let Some(dst) = buf.get_mut(offset..end).filter(|_| end <= total) else {
            self.active = false;
            return Err(Malformed);
        };
        for (d, b) in dst.iter_mut().zip(bytes) {
            *d = *b;
        }
        self.got = end;
        if self.got == self.total {
            self.active = false;
            return Ok(Some((self.msg_type, self.total)));
        }
        Ok(None)
    }
}

// ── Helpers ────────────────────────────────────────────────────────────

/// Write a 3-byte envelope header at `out[0..3]`. Returns true on
/// success, false if `len > u16::MAX` or `out.len() < 3`.
pub fn write_envelope_hdr(out: &mut [u8], msg_type: u8, len: usize) -> bool {
    if out.len() < ENVELOPE_HDR || len > u16::MAX as usize {
        return false;
    }
    out[0] = msg_type;
    let len16 = len as u16;
    out[1] = (len16 & 0xFF) as u8;
    out[2] = (len16 >> 8) as u8;
    true
}

/// Parse a 3-byte envelope header. Returns `Some((msg_type, payload_len))`
/// on success, `None` if `bytes.len() < 3`.
pub fn read_envelope_hdr(bytes: &[u8]) -> Option<(u8, usize)> {
    if bytes.len() < ENVELOPE_HDR {
        return None;
    }
    let msg_type = bytes[0];
    let len = u16::from_le_bytes([bytes[1], bytes[2]]) as usize;
    Some((msg_type, len))
}

/// Read a little-endian u64 starting at `bytes[offset]`. Returns
/// `None` on short input.
pub fn read_u64_le(bytes: &[u8], offset: usize) -> Option<u64> {
    if bytes.len() < offset + 8 {
        return None;
    }
    let mut buf = [0u8; 8];
    buf.copy_from_slice(&bytes[offset..offset + 8]);
    Some(u64::from_le_bytes(buf))
}

/// Read a little-endian u32 starting at `bytes[offset]`.
pub fn read_u32_le(bytes: &[u8], offset: usize) -> Option<u32> {
    if bytes.len() < offset + 4 {
        return None;
    }
    let mut buf = [0u8; 4];
    buf.copy_from_slice(&bytes[offset..offset + 4]);
    Some(u32::from_le_bytes(buf))
}

/// Read a little-endian u16 starting at `bytes[offset]`.
pub fn read_u16_le(bytes: &[u8], offset: usize) -> Option<u16> {
    if bytes.len() < offset + 2 {
        return None;
    }
    Some(u16::from_le_bytes([bytes[offset], bytes[offset + 1]]))
}

/// Write a little-endian u64 to `out[offset..offset+8]`. Returns true
/// on success, false if `out` is too short.
pub fn write_u64_le(out: &mut [u8], offset: usize, value: u64) -> bool {
    if out.len() < offset + 8 {
        return false;
    }
    out[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
    true
}

/// Write a little-endian u32 to `out[offset..offset+4]`.
pub fn write_u32_le(out: &mut [u8], offset: usize, value: u32) -> bool {
    if out.len() < offset + 4 {
        return false;
    }
    out[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
    true
}

/// Write a little-endian u16 to `out[offset..offset+2]`.
pub fn write_u16_le(out: &mut [u8], offset: usize, value: u16) -> bool {
    if out.len() < offset + 2 {
        return false;
    }
    out[offset..offset + 2].copy_from_slice(&value.to_le_bytes());
    true
}
