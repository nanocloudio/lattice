# Lattice specification

Lattice is a multi-protocol data store built as a set of fluxor PIC
modules on the clustor Raft consensus substrate. There is no
standalone binary: a node is a `fluxor run` over a graph config.
Lattice maps client protocols onto one KV state machine.

On the replicated path Clustor is authoritative for Raft, durability
modes, the WAL and snapshots, read gates, strict fallback, and ledger
ordering, and Lattice does not redefine any of them. A single-node
disk worker that nothing orders keeps its own write-ahead command
log instead. Lattice provides no separate edge daemon
(listeners are per-config PIC anchors), and inherits the crash-only
fault model.

This document describes the implemented system. Contract points that
are design targets rather than wired behaviour are collected in
[Design targets](#design-targets-not-wired) at the end; everything
else is present-tense fact with its defining source file.

## Invariants

- **KVSOURCE** — every observable KV effect on the replicated path
  derives from committed log entries or installed snapshots; that
  WAL belongs to the substrate's `durability` module. The one durable
  channel Lattice writes itself is the command log of a single-node
  disk worker (`kv_state_worker` param `command_log: 1`,
  `modules/common/command_log.rs`): every op that is not a pure read
  is made durable before it is answered and replayed over the
  recovered runs after a restart. It is refused on a worker that
  consensus orders.
- **REV-MONOTONE** — the store revision strictly increases per
  partition; every mutation records a unique `mod_revision`.
  Source: `modules/common/kv_store.rs`.
- **LIN-BOUND** — a fenced operation (a read classified
  linearizable) succeeds only when the ReadIndex fence releases it;
  when no authority is available the operation fails closed with a
  protocol-specific error rather than degrading. Source:
  `modules/app/kv_request_router/mod.rs`.
- **TTL determinism** — every deadline is assigned and tested
  against the committed tick, which the state machine reads on the
  same channel as the commands it orders against. No apply or read
  samples a local timer. Source:
  `modules/app/kv_state_worker/mod.rs`.
- **WHOLE-ENVELOPE** — a module takes an envelope
  (`[msg_type:u8][len:u16 LE][payload]`) off a channel only once the
  whole of it is there. A channel with several producers is fanned in
  by the kernel's byte-stream merge, which can deliver a frame over
  several steps when the consumer is short of room; read header first,
  such a frame would be lost and the rest of the stream misread. An
  envelope longer than the reader's buffer is discarded whole, across
  steps if it must be, and counted — never half-read. Every input is
  read through one `Inbox` per channel. Source:
  `modules/common/envelope.rs`.
- **APPLY-ONCE** — the state worker applies each committed entry
  exactly once, in log order: its commands arrive whole
  (WHOLE-ENVELOPE), and it never installs a snapshot at or below its
  applied position (see
  [Snapshots and compaction](#snapshots-and-compaction)). Source:
  `modules/app/kv_state_worker/mod.rs`.

## Terminology

| Term | Definition |
|---|---|
| anchor | A protocol module mapping an external wire protocol to the KV request envelope. |
| range | A half-open key span `[start, end)` in the ordered routing map, hosted by one partition. |
| KPG | Key-value partition group: the partition hosting one KV state machine instance. |
| revision | Monotone commit counter per partition. A mutation's `mod_revision` is the revision that performed it. |
| routing epoch | Counter fencing the routing map; requests routed under an older map are refused. |
| consistency class | Per-request byte: serializable (default) or linearizable. |
| identity | The `(tenant, database, keyspace)` triple prefixed to every stored key. |

## System model

<p align="center">
  <img src="../diagrams/architecture.svg"
       alt="One node of a replicated graph. The protocol anchors and the change feed send KV requests to the request router. Writes go through clustor's gateway and consensus, backed by its log and peers, and come back to the state worker as committed entries. Reads go straight to the state worker, which keeps the store and feeds watches, leases and TTL."
       width="920">
</p>

A node is a `fluxor run` over a graph config: it runs the enabled
protocol anchors, the KV modules, and the clustor substrate modules,
wired by the graph's channel edges. The canonical single-node and
three-node graphs are embedded in the
[run guide](../guides/running.md). Voter count, peers, durability
mode, and listen ports are module params in that graph.

## Data model

Each partition hosts one MVCC KV store
(`modules/common/kv_store.rs`), in memory or on disk
(`kv_state_worker` param `state_store`: 0 memory, 1 ordered disk
runs with recovery before serving). The `kv_state_worker_store`
build of the worker also serves fluxor's `storage.object` and
`storage.namespace` contracts over its store
([store_provider.md](store_provider.md)).

- **KV record** — key → value plus `create_revision`,
  `mod_revision`, `version` (increments per mutation), and an
  optional expiry deadline.
- **Internal key layout** — every stored key is prefixed with a
  12-byte binary identity `[tenant:u32][database:u32][keyspace:u32]`
  followed by the user key; MVCC versions order below it. Source:
  `modules/common/internal_key.rs`.
- **Lease** — lease id → TTL, grant time, keepalive deadline,
  attached keys, and a per-session epoch that advances on each
  authoritative rebind, so a keepalive carrying a stale epoch is fenced
  rather than refreshing a lease whose session has moved. Source:
  `modules/app/lease_manager/mod.rs`.
- **Watch state** — watch id → key range, filters, and
  `last_sent_revision`, the replay low-water mark. Source:
  `modules/app/watch_registry/mod.rs`.

<p align="center">
  <img src="../diagrams/key-layout.svg"
       alt="A stored key is tenant, database and keyspace as big-endian u32s, then the escaped user key, then in the disk store an inverted revision and a kind byte. A record carries its value, create and mod revisions, version, lease, expiry and commit timestamp."
       width="920">
</p>

## Partitioning and routing

The request router (`kv_request_router`) routes by key through one
of two map kinds, both defined in
`modules/common/partition_map.rs`:

- **Ordered range map** — gap-free, non-overlapping half-open key
  ranges covering the whole keyspace; the owning range is resolved
  by key bytes. Range scans are clamped to the owning range and
  continued across ranges through tagged scan cursors.
- **Hash-slot map** — `fnv1a64(key) % 1024` slots with per-slot
  bindings.

Both lookups are generation-checked: a request resolved under a
stale map generation or routing epoch is refused with the
`dirty_epoch` result rather than served against the wrong owner.
Within a partition, writes are WAL-ordered and revisions compare;
across partitions there is no total order, and multi-key operations
(`MSET`, multi-key `DELETE`/`MGET`, whole-store flush, keys-only
scans) are accepted only when one range owns the whole keyspace —
otherwise they are refused with the cross-range result.

Range **split and merge** are online operations driven by
`range_supervisor` (`modules/common/range_move.rs`), and one mechanism
does both: a split moves the part of a range above a key to another
partition, a merge moves a whole range to its neighbour's. The records
of the span are copied while the source serves them; the source then
commits a fence, which refuses writes to the span retryably, and a
second pass copies what changed meanwhile; the new map is committed in
one transaction with the move's own record and published with a bumped
routing epoch; only then are the records dropped from the source. Every
step is a command in a partition's log (`modules/common/span_move.rs`),
numbered so that one repeated, late or out of order changes nothing, and
no step waits on a clock. The move's record is in partition 0: a
restarted supervisor goes on from it, and a move that cannot be
completed before its map is committed lifts the fence and leaves the
source serving. The copy keeps each record's revisions, lease, expiry and
commit timestamp; version history stays behind, because the destination
partition's revision space is its own.

<p align="center">
  <img src="../diagrams/range-move.svg"
       alt="The five steps of a move. The source serves while the span is copied, is fenced against writes for a second pass, and stays fenced while one transaction commits the new map; then it refuses the span, the target opens, and the source drops the records. Before the cut over a failure leaves the source serving; after it the move is always finished."
       width="920">
</p>

`placement_advisor`
(`modules/common/placement.rs`) recommends splits from observed load
and is advice-only by default: autonomous execution requires both an
explicit opt-in param and a deliberately wired command port, and even
then one command is in flight at a time.

A range's replica set can be **relocated** to a different node.
`range_supervisor` (core logic in
`modules/common/relocation_driver.rs`) drives the substrate's Raft
membership changes — add the destination as a learner, wait until it
has caught up, promote it to voter, remove the source voter — taking
each next step from the group's committed configuration, never from an
acceptance. The moved binding and leaseholder then publish with a
bumped placement epoch. The move is named either by declaration
(`reloc_*` params, starting at boot) or at runtime: a supervisor
armed with no declaration waits for a relocation command on its
command intake and takes partition, source, and target from it.

The **rebalancer** (`modules/app/rebalancer/mod.rs`) asks the
cluster-level questions a single range cannot: it surveys the key
count of every range, reads each range's leaseholder from the map,
and reports per-range split/merge advice plus a relocation
recommendation that evens load across nodes. It follows the same
advice-only, opt-in, one-command-at-a-time contract as the advisor;
its opt-in port emits the recommended relocation as the command an
armed supervisor consumes.

**Dense hosting** lifts the router's per-partition port cost. In
`partition_fanout` mode the router prefixes each partition-bound
frame with a `[partition_id:u16]` tag and writes one multiplexed
output; `partition_demux` strips the tag and fans each frame to its
partition's port, so N partitions cost the router one output pair
instead of N. Partition 0 keeps its direct ports, targeted lifecycle
operations still address the direct ports only, and a graph that
leaves the mode off uses classic per-partition ports with untagged
frames.

## Read and write semantics

Every request carries a consistency byte
(`REQ_SERIALIZABLE`/`REQ_LINEARIZABLE`,
`modules/common/types.rs`); the router chooses one of three paths
(`modules/app/kv_request_router/mod.rs`):

| Path | Taken by | Semantics |
|---|---|---|
| consensus | writes, when the graph is replicated (`replicated: 1` and `proposal_out` wired) | Proposed through the gateway, Raft-committed, applied in log order; the acknowledgement follows quorum durability. |
| fence | reads classified linearizable (`lin_reads: 1`, or a read stamped `REQ_LINEARIZABLE`) | Held until the ReadIndex fence releases at the apply horizon; refused with the LIN-BOUND result on timeout or lost authority. |
| direct | all other reads | Served from local applied state: committed data, no fence, may lag the leader. |

<p align="center">
  <img src="../diagrams/request-paths.svg"
       alt="Three lanes. Writes go through the gateway, consensus and a quorum before the worker applies them and the answer is sent. Linearizable reads wait for the leader's read index and the apply horizon, and are refused without authority. Every other read goes straight to the worker."
       width="920">
</p>


The `replicated` param is checked against the wiring at init: a
graph that declares replication but leaves `proposal_out` unwired
refuses to start rather than silently serving writes locally. The
same fail-closed check applies to `lin_reads` without the fence
edges. On a graph hosting several local partitions the fence is
partition-aware end to end in fanout mode: the router tags each
ReadIndex probe with the read's partition, a demux routes it to that
partition's consensus instance, the grant streams fan back in
(matched by correlation id), and the applied-index wait and the
released read's forward both target the read's own partition. With
direct multi-partition ports the probe would reach a single consensus
instance, so that combination is refused at init.

Two consequences worth stating plainly:

- A read takes the fence when it asks to be linearizable or the
  router runs with `lin_reads: 1` (every read fenced), and the graph
  wires the router's `lin_read_out` / `read_release` pair; otherwise
  it is served from local state. The etcd anchor stamps a Range
  `REQ_LINEARIZABLE` unless the client sets `serializable`; the Redis
  and Memcached anchors stamp reads `REQ_SERIALIZABLE` and carry no
  per-request linearizable flag.
- A follower takes writes too: its consensus forwards each to the
  leader, and the client is answered once the entry has applied. With no
  leader to forward to, the write is refused as not applied; one whose
  leader failed before saying is answered as of unknown outcome. Direct
  reads are served from local applied state.

## Snapshots and compaction

Log snapshots and their transfer are the substrate's. The state
worker implements the app side: on request it encodes its state,
labelled with its applied position, and streams it in chunks; on
install it replaces its state with the body's, at the body's label.
Disk state stores answer with a small disk-resident marker (the
store's on-disk runs are the snapshot); memory-store bodies are
size-bound by the worker's transfer buffer, and an over-budget encode
is refused, leaving the WAL authoritative (the ceilings are in the
[limit register](limit_register.md)). A replica the log can no
longer catch up (it lost its disk, or fell behind the compacted log)
is sent a portable copy of the leader's store instead: read as of
the leader's applied position while writes go on, and streamed into
the replica's store a chunk at a time. Source:
`modules/app/kv_state_worker/mod.rs`.

An install at or below the worker's applied position is never
applied. The store already holds that state and the entries after
it, and the substrate keeps its log past such a snapshot, so those
entries are not delivered again: replacing the state would lose them,
acknowledged writes among them. The worker drains the stream and
acknowledges it, and the store stays as it stands. This happens
whenever a leader sends a copy on a stale view of a follower's
progress.

A disk store's marker is labelled at its manifest's applied position,
which only a flush publish moves, so a snapshot request that finds
the manifest behind the applied position asks for a flush and answers
once it publishes — otherwise an idle store would never let the log
compact. The manifest is a pair of slots written alternately. Recovery
serves the higher valid generation; when that generation names a run
the disk no longer holds (a power cut after its publish), it serves
the other slot's older state instead, counted as a fallback, and with
no usable slot at all it quarantines rather than serve an empty
store. An older state is only correct while the log still holds what
came after it, so a recovered store adopts an incoming marker only
when its own manifest covers the marker's position; otherwise it
refuses the marker and fails closed — it must be brought up from
another replica's state — rather than be labelled past writes it
does not hold. Source:
`modules/common/disk_store.rs`.

MVCC garbage collection is claim-based
(`modules/common/compaction_floor.rs`): active readers, watches,
backups, and operators register retention claims; the candidate
floor is the minimum over live claims, clamped to the committed
high-water; a missing or stale claim blocks advancement (fail
closed). The committed floor moves only when the floor record
commits through the KV path. Historical reads below the floor return
the compacted result.

`backup_coordinator` (`modules/app/backup_coordinator/mod.rs`)
produces a consistent backup by reading every live key with its
metadata at one revision R; a compacted answer aborts the backup rather
than exporting a partial. Restore verifies manifest completeness and
writes the pages exactly (`KV_OP_RESTORE`: each key's create and mod
revision, version and lease preserved, the store's revision past R)
into a fresh store fenced under the backup's epoch, then checks the
restored digest against R's.

## TTL, leases, and watches

<p align="center">
  <img src="../diagrams/committed-clock.svg"
       alt="ttl_scheduler proposes an elapsed interval, consensus orders it in the log beside the commands, and the worker's time moves only when it applies the tick. The committed tick returns to the scheduler, which tells the worker which expired slots to free."
       width="920">
</p>

Expiry runs on one clock, and that clock is a committed log entry.
`ttl_scheduler` proposes a tick on a cadence and the tick becomes the
cluster's time only once it returns committed, on the same channel as
the commands it is ordered against. A deadline is therefore a function
of the log position that set it: replicas applying the same log agree,
and a replay reaches the same answer again.

The proposal carries an elapsed interval added to the current
committed time rather than a reading of the proposer's own clock. Two
consequences follow. A node whose clock is wrong cannot move expiry,
and a cluster that is down does not age its TTLs — when it returns,
expiry resumes from where the log left off, so keys outlive an outage
rather than expiring unobserved during one.

A record's own deadline decides whether it is visible. The scheduler's
queue schedules the release of the slot behind it, which allocates no
revision and emits no event, so replicas may reclaim at different
moments without their answers differing.

Every graph that runs a state worker wires the clock, and the port is
declared required: a graph that omits it fails `fluxor build` rather
than running with expiry silently stopped. A required port only proves
an edge exists, so the shape is checked separately (`tools/ci/
clock_lint`, a CI gate over every config): the tick a graph applies
must be one this scheduler proposed and got back through the same
ordering its commands went through — directly on the command channel
where there is no consensus, out of the commit stream where there is.
A graph that satisfies the port by wiring some other producer to it is
refused with the reason.

Lease keepalives move the keepalive deadline against the same clock; a
keepalive carrying a stale session epoch — one left behind when the
lease was rebound to another worker — is fenced rather than refreshing
the lease. Watch delivery
(`watch_registry` + `watch_fanout`) replays a revision window
through versioned scans: every version in `(from, to]` is delivered
in order, tombstones included, and a compacted answer abandons the
backfill rather than delivering a partial tail. A replay the fanout
cannot take (its plan queue full, or no history provider wired) is
refused the same way, and a mutation matching more watches than the
registry's per-mutation match budget reaches resyncs the rest: each such
client is cancelled with a compacted revision and relists, never left
short of a window. While a watch's replay
is open nothing is matched live for it; when the replay closes, what
committed meanwhile is delivered first (from the registry's recent
mutations, or by a further replay), so a watch sees revisions in order
with no gap or repeat. A watch moved to another registry (a session
handoff) moves only once every frame its registry sent has reached the
anchor, and resumes from the revision its old registry had matched up
to, so a move neither loses nor repeats an event. Watch and lease
state is held in memory: it does not survive a node restart (see
[Design targets](#design-targets-not-wired)). A record's TTL does
survive one: the deadline lives in the record, and the clock it is
measured against is restored with it. A full replay re-establishes the
clock from the ticks in the log; where the log has been compacted the
frontier travels in the snapshot header — and, for the disk provider,
in the manifest — so a store recovered from a compacted log resumes at
the time its deadlines were written against rather than at zero. On
restore the worker hands the scheduler that frontier and re-registers
the restored deadlines, since the scheduler's clock and queue live
only in its arena.

## Error mapping

Result codes are defined in `modules/common/types.rs`; each anchor
renders them on its own wire. The conditions clients most often see:

| Condition | Redis | Memcached | etcd v3 |
|---|---|---|---|
| Routing epoch advanced / stale map | `-MOVED routing epoch advanced` | `SERVER_ERROR not served, retry` | status 14, "etcdserver: leader changed" |
| No authority for a fenced operation | `-CLUSTERDOWN no authority available for this operation` | `SERVER_ERROR not served, retry` | status 14, "etcdserver: request timed out" |
| A request or answer past what its path carries (a value over one log entry is stored as chunks first) | `-ERR value too large` | `SERVER_ERROR object too large for cache` | status 3, "etcdserver: request is too large" |
| A command that cannot apply to a large value (APPEND, INCR over one) | `-ERR the command does not apply to a large value` | `SERVER_ERROR object too large for cache` (`incr`, `decr`: as a wrong value type) | — |
| Wrong value type | `-WRONGTYPE Operation against a key holding the wrong kind of value` | `CLIENT_ERROR cannot increment or decrement non-numeric value` | — |
| Read below the compaction floor | — | — | status 11 (OUT_OF_RANGE, matching etcd's compacted error) |
| Quota refused | `-BUSY tenant quota exceeded` | `SERVER_ERROR not served, retry` | status 8, "etcdserver: too many requests" |
| Cross-range multi-key operation | `-ERR internal error (result 16)` | — | status 9 |

The Redis `-MOVED`/`-CLUSTERDOWN` strings reuse the closest standard
client-retry signals so an unmodified client re-resolves routing on
an epoch flip; they are not Redis Cluster redirection and carry no
slot or address. The Memcached ASCII surface has no dedicated
routing or linearizability strings: a command that was not served
answers `SERVER_ERROR`, never a miss, `NOT_STORED` or `NOT_FOUND`, which
would say something about its key; `SERVER_ERROR busy, retry` is the
anchor's answer when it cannot hand a write to the router. The etcd surface answers with
etcd's own status and `grpc-message` text (the full table is in
[the etcd guide](../guides/etcd.md#errors)); the routing-epoch and
no-authority results are UNAVAILABLE, which etcd's clients retry, and
a key miss is status 0 with absence expressed in the response body. The generic `-ERR internal error` rendering of the
cross-range refusal on the Redis surface is a known gap.

## Multi-tenancy

The key layout, the request envelope, and the quota and auth tables
all carry tenant identity. The protocol anchors (Redis, Memcached,
etcd, SQL) stamp tenant 0, so their traffic shares one tenant, and
whole-store operations
(`FLUSHALL`, memcached `flush_all`) affect the one shared keyspace
across all anchors in the graph. A router given a `tenant_rate` holds
each tenant to it ([tuning.md](../guides/tuning.md#tenant-rates)).
`AUTH` authenticates a connection
(constant-time `requirepass` comparison on the Redis surface); it
does not select a tenant. The data surface (`lattice_data_anchor`) carries each
request's tenant, database and keyspace into the key layout and
refuses tenant 0.

## Observability

Every module reports counters and gauges on fluxor's telemetry ring, by
position in its manifest's `[observability] metrics` list
(`modules/common/telemetry.rs`); a module may declare richer instruments
there, histograms with fixed bucket bounds and enumerated dimensions
(`relational_executor`'s `query_latency_us` is one). The declaration is
the contract: records carry ids only, and are resolved through the graph's
exported id-table (`fluxor id-table`) by `fluxor-collect`, which serves
them as Prometheus text. `operations` answers `/readyz` (one byte; 200
when every partition the node hosts reports ready) and `/status` (one
line per partition) from `consensus.partition_state`.
`tools/load/lattice-bench` ships `lattice-scrape`, which records a window
of the collected metrics as JSON.
`telemetry/catalog.json` names the intended stable metric surface;
it is a catalogue, not a wired exporter format.

## Design targets (not wired)

**Status: design target, not wired.** The following are contract
points the implementation has not reached. They are listed here so
the rest of this document can stay strictly factual; none of them is
observable behaviour.

- **Tenant identity on connections** — per-connection tenant
  resolution (from credentials or transport identity), tenant
  manifests, per-tenant partition counts, and tenant-scoped
  whole-store operations.
- **Control-plane policy** — a real control-plane feed driving
  routing plans, cache freshness (fresh/cached/stale/expired) with
  strict fallback on staleness, command allowlists, feature gates,
  and PKI. The `control_plane` substrate module emits a synthetic
  proof on a fixed schedule, and the router's control-plane input
  ports are not consumed.
- **Per-request read consistency on the Redis wire** — a Redis-side
  linearizable read opt-in mapped to the fence path per request (etcd's
  `serializable` flag is honoured).
- **Idempotent retry ledger** — a keyed table of acknowledged
  outcomes so adapter retries are deduplicated; the data-surface
  envelope carries an idempotency-key field that nothing consumes.
- **Distinct error strings on the Memcached surface** — dedicated
  routing-epoch and linearizability errors in place of each command's
  ordinary failure reply.
- **General transactions** — `txn_coordinator`'s two-phase commit
  serves SQL INSERT batches and `BEGIN` … `COMMIT` INSERT blocks that
  span ranges; reads, UPDATE and DELETE inside a transaction are
  refused, and no other surface offers a cross-partition
  transaction. A client that drives the protocol itself over the
  `lattice.data` surface opens its record with every key the
  transaction writes (one without is refused as unsupported). What it
  leaves unfinished, the sweep of any `txn_coordinator` in the graph
  settles by those keys, whichever tenant's it is; a graph without one
  leaves that to the client.
