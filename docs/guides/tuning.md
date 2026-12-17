# Tuning

All tuning is done in the graph YAML: module `params:` and wiring
attributes. There is no separate tuning config. The knobs below are
the ones that exist; anything else should be measured before it is
believed. The reference graphs are in the
[run guide](running.md).

## Scheduler pacing — `tick_us`

The top-level `tick_us` sets the cooperative scheduler cadence and
is the dominant latency lever on constrained targets: every hop in
the anchor → router → consensus → WAL → apply → response pipeline is
paced by it. Lower ticks cut request latency until the WAL fsync no
longer fits the cadence; past that point a shorter tick buys nothing
and costs CPU.

## Durability (`durability` module `params:`)

- `fsync_mode` — 0 fsyncs per entry; 1 groups entries per fsync.
  Group fsync raises the write-throughput ceiling without weakening
  durability: acknowledgement still follows the fsync.
- `group_window_ms` / `group_max_pending` — the group-fsync batch
  window and depth. A zero window flushes every poll and still
  batches under burst via the pending depth; a wall-clock window
  adds its own width to acknowledgement latency.
- `fence_depth` — in-flight asynchronous fsync fences. Deeper
  fencing overlaps WAL writes with fsyncs and lifts durable-write
  throughput; it pairs with rate-classing the entry edge (below).
- `segment_bytes` — WAL segment size. Rotation runs a synchronous
  snapshot persist, so small segments put that stall into tail
  latency; larger segments make rotation rarer.

## Rate classing the WAL edge

The `consensus.log_append → durability.entries` wiring edge must
carry `rate: transaction`. Without a rate class the WAL entry pump
receives a zero byte-grant and processes one entry per tick
regardless of backlog — the single biggest write-throughput cliff in
a lattice graph. This is a wiring attribute, not a param.

## Fan-out ring sizing

`linux_net.net_out` fans out to every network consumer in the graph
(peer router, anchors, operations) through a tee that stalls whole
when any consumer's ring fills. On multi-node graphs, size each
consumer edge's `buffer_bytes` generously (the run guide's
three-node graph uses 256 KiB) so one slow or idle consumer cannot
gate the others.

## Consensus (`consensus` module `params:`)

- `heartbeat_interval_ms` — leader heartbeat cadence.
- `election_timeout_ms` — how long a follower waits before starting
  an election. Widen it when several runtimes share one machine's
  cores, where scheduler jitter can delay heartbeats and churn
  elections; tighten it on dedicated hardware for faster failover.

## Read classification (`kv_request_router` `params:`)

`lin_reads: 0` serves reads from local applied state with no fence:
the lowest read latency, at snapshot consistency. `lin_reads: 1`
sends every read through the leader ReadIndex fence: linearizable,
at the cost of a fence round trip per read, and reads fail closed
when no authority is available.

## Tenant rates

`tenant_rate` on `kv_request_router` is the requests a second each tenant
may make, and `tenant_burst` how many at once (0: a second's worth). The
default rate, 0, is no limit. A request past it has no effect and is
answered busy: `-BUSY tenant quota exceeded`, memcached's `SERVER_ERROR not
served, retry`, etcd's status 8. `quota_rejects` counts them.

A tenant's surfaces share one allowance, and each router counts for itself,
so a tenant served by three nodes may make three times the rate. The Redis,
Memcached, etcd and SQL anchors are all tenant 0. What counts is each
request the router takes: a SQL statement or document operation makes
several, and so does a large value stored in chunks. The graph's own work
(sweeps, range moves, watches, backfill) is not counted.

## Measuring

Judge changes by the node's own telemetry: collect its metrics with
`fluxor-collect` ([running.md](running.md#metrics)) and record a window
of them with `lattice-scrape` (`tools/load`). They carry per-module counters and step histograms, so a
pacing change shows up as shifted step and flush distributions, not
just end-to-end numbers.
