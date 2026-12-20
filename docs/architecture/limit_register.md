# Limit register

This is the inventory of Lattice's deliberate finite bounds. A capacity or
semantic ceiling present in source but absent here is a defect. The register is
also the review point for composed deployments: the first bound encountered
across Lattice, Clustor, Fluxor, and a protocol client is the effective bound.

`Capacity` limits retained work or state; `shape` limits one key, value, row, or
request; `semantic` changes the guarantee delivered when exhausted; `pacing`
only limits work per step and must eventually make progress. “Reject” means an
explicit error; “backpressure” retains the operation for retry; “defer” moves
work to a later step; “drop/evict” is lossy and therefore called out explicitly.

Every checkable row's `Symbol` must exist in its `Source` as a `const` whose
value matches `Value`. `—` marks a derived or typed constant which still
requires review but is not checked by the simple integer-value guard.

## Profiles

A module built two ways declares some bounds per build; a machine-checked row
for such a constant names the build it describes. `bounded` is a module's
default build, every buffer inline in its state; `big` is the variant of
`document_executor_big`, whose whole-document buffers are one heap arena sized
at load. A row with no profile holds for every build.

```limit-register-profiles
bounded | not(feature = "big")
big     | feature = "big"
pi5     | not(any(feature = "profile_rp2350", feature = "profile_server"))
rp2350  | feature = "profile_rp2350"
server  | feature = "profile_server"
```

The capacity profiles `pi5` (the default build, neither feature set),
`rp2350` (`profile_rp2350`) and `server` (`profile_server`) size the
watch, subscription, replay and partition-map ceilings: `MAX_WATCHES`,
`DEFAULT_SUB_QUOTA`, `MAX_PENDING_PLANS`, `WINDOW_BYTES`,
`WINDOW_FRAMES`, `PREV_BYTES` and `MAX_RANGES`. Every module whose
build includes one of them declares the three as `[[variant]]`s — `pi5`
(the default), `rp2350` and `server`, or `store`, `store_rp2350` and
`store_server` for `kv_state_worker_store` — and a graph builds all of
its modules in one profile, so every holder of a shared bound (a
partition map) agrees on it. [route_catalogue.md](route_catalogue.md)
derives the values from the catalogue workloads they serve. A profiled
row's Value column and the gate's first-declaration check carry the
`pi5` value, and its prose names the other two; the machine-checked
block carries one row per profile, and the gate compares the whole set
pairwise, so a profile added, removed or retuned in source without its
row fails.

## Core state and storage

| Limit | Kind | Symbol | Source | Value | Exhaustion behaviour |
|---|---|---|---|---:|---|
| In-memory keys per store | Capacity | `MAX_KEYS` | modules/common/kv_store.rs | 1024 | Rejects a new key; updates to existing keys remain possible. This bounds both raw-memory mode and each replicated memory-state worker. |
| Document id key | Semantic | `MAX_DOCUMENT_ID_KEY` | modules/common/models.rs | 1024 | A policy: MongoDB's historical index-key limit; Kubernetes' longest object id (namespace + name) is about a third of it. A longer id is refused before a key is built. |
| In-memory physical-key slot | Shape | `MAX_KEY_LEN` | modules/common/kv_store.rs | 2584 | Derived: the 12-byte identity, a keyspace, and the longest model key (a document index entry at `MAX_DOCUMENT_ID_KEY`, worst-case escaped); a contract test holds it to the derivation. A longer composed key is rejected; what one replicated write carries is the consensus entry's bound. |
| Command key | Shape | `MAX_COMMAND_KEY` | modules/common/kv_store.rs | — | Derived: `MAX_KEY_LEN` less the 12-byte identity. A longer key is absent to every read and refused `KV_RESULT_TOO_LARGE` by every write, on either store. |
| Undo log per op | Capacity | `UNDO_BYTES` | modules/common/kv_store.rs | — | `512 * 1024` bytes of before-images the memory store keeps so a refused op leaves nothing; an op that writes over more is refused whole (`KV_RESULT_TOO_LARGE`). |
| In-memory value bytes | Shape | `MAX_VALUE_LEN` | modules/common/kv_store.rs | 4096 | Rejects the operation. |
| State-worker scratch | Capacity | `SCRATCH_BUF_SIZE` | modules/app/kv_state_worker/mod.rs | 8192 | A command frame whose payload is longer is discarded whole (never half-read) and counted; an over-budget memory snapshot export is refused, the WAL remaining authoritative. |
| Worker answer body | Shape | `RESULT_BODY_MAX` | modules/app/kv_state_worker/mod.rs | — | The smaller of `APPLIED_BODY_MAX` and `KV_RESPONSE_BODY_MAX` (8132 bytes): the store answers into exactly what reaches the caller, so no answer is built that would go unsent; a byte-bound page (`KV_OP_RANGE_SCAN`) comes back short of its `limit` instead. |
| Applied-answer room | Shape | `APPLIED_BODY_MAX` | modules/app/kv_state_worker/mod.rs | — | Derived as `SCRATCH_BUF_SIZE` less the `MSG_KV_APPLIED` envelope (8151 bytes): the room an answer has leaving the worker. |
| KV response body | Shape | `KV_RESPONSE_BODY_MAX` | modules/common/wire.rs | — | Derived as `FRAME_PAYLOAD_MAX` less the response head and fence tail (8132 bytes): one `MSG_KV_RESPONSE` frame's body. A caller reading KV responses into `ENVELOPE_HDR + FRAME_PAYLOAD_MAX` takes every answer whole. |
| Parked watch session frame | Shape | `WATCH_PARK_MAX` | modules/app/etcd_edge_anchor/mod.rs | 128 | The largest session frame the etcd anchor holds back while a registry's output is still in transit to it (an `EXPORT_BEGIN`); a larger one is handled at once, and the handoff's cursor check refuses it if output is missing. |
| Disk provider user key | Shape | `MAX_USER_KEY` | modules/common/disk_store.rs | 2584 | Equal to `kv_store::MAX_KEY_LEN` (a contract test holds them together). |
| Encoded disk key | Shape | `MAX_ENCODED_KEY` | modules/common/disk_store.rs | — | Derived: `internal_key::encoded_max_len(MAX_USER_KEY)`. Rejects keys whose escaped/on-disk representation cannot fit. |
| Disk value record | Shape | `MAX_VALUE_LEN` | modules/common/disk_store.rs | — | Derived as 4150 bytes to include metadata around the 4096-byte public value. |
| Memtable entries | Capacity | `MEMTABLE_MAX_ENTRIES` | modules/common/disk_store.rs | 512 | Backpressures mutation while flush catches up. |
| Memtable flush watermark | Pacing | `MEMTABLE_FLUSH_WATERMARK` | modules/common/disk_store.rs | 384 | Starts flush early; not a refusal ceiling. |
| Run-block cache | Capacity | `BLOCK_CACHE_SLOTS` | modules/common/disk_store.rs | 256 | Blocks of immutable runs kept for re-reads (~1.2 MiB of state, CLOCK eviction): a store-with-history's hot read set. A miss costs one storage call; a version scan counts cached blocks toward its step budget like loaded ones. |
| Run sparse index | Capacity | `SPARSE_INDEX_ENTRIES` | modules/common/disk_store.rs | 256 | Block boundaries one run's index keeps, each with 76 bytes of encoded key (`INDEX_KEY_BYTES`: the 12-byte identity and 64 bytes of escaped user key): dense enough that keys sharing long prefixes, as an API server's do (`/events/default/…`), seek to one block instead of walking a region. A run of more blocks is not refused: the index keeps every other entry and doubles its stride, so a seek may start up to a stride of blocks early and walk forward — more reads, never a wrong answer. |
| Version-scan blocks per step | Pacing | `SCAN_STEP_BLOCKS` | modules/common/disk_store.rs | 2 | Blocks crossed per call, from storage or the block cache alike; the walk pauses holding its position and the worker re-drives it next step. Bounds work per step, not the window. |
| Version-scan records per step | Pacing | `SCAN_STEP_RECORDS` | modules/common/disk_store.rs | — | Derived as `MEMTABLE_MAX_ENTRIES` (512); bounds the memtable-resident part of a walk, which loads no blocks. |
| Range walk stale-version skip | Pacing | `SKIP_STALE_VERSIONS` | modules/common/disk_store.rs | 4 | Older versions of one key a current-value range walk passes over in a row before it seeks every source past the key through its sparse index; below it the versions share the loaded block. |
| Parked version-scan page | Capacity | `SCAN_PAGE_MAX` | modules/common/disk_store.rs | 8192 | The reply prefix kept across a pause. The engine caps every page at this budget, so a park can never be refused; the cap therefore bounds one command's reply, not a refusal path. |
| Version-scan entry shrink | Shape | `VERSIONS_TRANSCODE_SLACK` | modules/common/kv_store.rs | 6 | The least a reply entry is smaller than its raw record; the engine sizes each store request by it, so a record the store hands over always fits the page (an overflow record is stashed against the held ordinal, so the cursor never runs ahead of the caller). |
| Held command frame | Shape | `HELD_FRAME_MAX` | modules/app/kv_state_worker/mod.rs | 1024 | A pausable command larger than this is not held (counted): it gets no answer, the caller's timeout answers it, and a re-issue of the same scan fails the same way. Only `KV_OP_SCAN_VERSIONS` pauses; its frame fits while its two keys total at most 958 bytes. |
| Command-log answer room | Shape | `CLOG_OUT_MAX` | modules/app/kv_state_worker/mod.rs | 65536 | The largest answer room an op is applied with (a store-provider call's); a logged op replays with the room it first had, capped here. |
| Held answers | Capacity | `REPLY_STASH_BYTES` | modules/app/kv_state_worker/mod.rs | — | Derived as 3 × `SCRATCH_BUF_SIZE` (24 KiB): answers waiting for the batch's log sync, or for room on `responses`. A batch takes no further command once less than one `SCRATCH_BUF_SIZE` is left; the commands wait on their channel. |
| Events of one command | Shape | `EVENTS_OF_ONE_COMMAND` | modules/app/kv_state_worker/mod.rs | — | Derived as 2 × `JOURNAL_BYTES`: the most the events one command journals can take once framed. |
| Held change events | Capacity | `EVENTS_OUT_BYTES` | modules/app/kv_state_worker/mod.rs | — | Derived as `EVENTS_OF_ONE_COMMAND + JOURNAL_BYTES`: change events waiting for the log sync or for room on `mutations_out`. While less than one command's worth is free, no command that could journal is taken; an event is never dropped. |
| Imported host-log record | Shape | `IMPORT_RECORD_MAX` | modules/app/kv_state_worker/mod.rs | 3149824 | One record of a fluxor host `store.log` being imported (`kv_state_worker_store`): the largest object (3 MiB) and its key. A larger record stops the import and quarantines the store rather than skip it. |
| Held single-store write answers | Format bound | `LOCAL_ANSWERS` | modules/common/store_provider.rs | 1024 | The most single-store write answers (and request identities) the provider can index: each is a record made from the worker's heap as a caller's write waits on its log record, kept under `(caller, request bytes)` until collected, until that caller's next different write is taken, or for `IDLE_MS` (60 s) unasked. The heap, not this figure, is the working ceiling: spent, a new write is not taken (`IN_PROGRESS`, taken when asked again once one goes) — another caller's answer is never dropped — and a new caller's identity replaces the least recently asked (an identity let go costs one hash on its next ask). |
| Store read slots | Format bound | `SLOTS` | modules/common/store_provider.rs | 4096 | The most `GET`-opened read slots the provider can index (a slot's index is what the provider answers, below `SUB_BAND`). Each slot is made from the worker's heap as a read opens and reused once closed; spent heap refuses the open `NO_MEMORY`. |
| Subscription index band | Format bound | `SUB_BAND` | modules/common/store_provider.rs | — | Where subscription indices start in the index a kernel handle carries (`handle::INDEX_LIMIT / 2`, above every read slot): `SUB_BAND + ordinal`, the subscription's place among the registry's subscription pages, so a fence query or `CLOSE` names one thing. Subscriptions whose ordinal passes the index field are refused `NO_MEMORY`. |
| Workload subscription quota | Policy | `DEFAULT_SUB_QUOTA` | modules/common/store_provider.rs | — | Typed `u32`: 256 (`pi5`), 32 (`rp2350`), 4,096 (`server`) — a route-catalogue director holds one subscription per catalogue shard it serves (256 shards a tenant): one tenant's on `pi5`, sixteen tenants' on `server`. Subscriptions one workload owner may hold unless the `store_sub_quota` param says otherwise; the system owner (the node's own controllers) is not held to it. Past it SUBSCRIBE is `NO_MEMORY`, counted and reported to the kernel ledger against `store_subs`, after the owner's dead subscriptions are swept. |
| Store change log | Sized | `CHANGE_LOG_DEFAULT` | modules/common/store_provider.rs | — | Bytes of the key-only change log (`change_ring.rs`) subscriptions are rung from and `CHANGES` is served from, when the `store_change_log` param names none. Overrun evicts the oldest entries and raises the log's base: a read from before it walks the store's history (or is LOST on a store without one), never an empty answer. |
| CHANGES scan per call | Pacing | `LOG_SCAN_MAX` | modules/common/store_provider.rs | — | Typed `u32`, 4096. Change-log entries one `CHANGES` call scans; spent, the page ends with a continuation token and the caller asks again. |
| History visits per call | Pacing | `HIST_VISIT_MAX` | modules/common/store_provider.rs | — | Typed `u32`, 1024. Store versions one `CHANGES` call's history walk visits (a window from before the change log's base); spent, the page ends at a key boundary with a continuation. |
| History visits per step | Pacing | `WALK_STEP_BUDGET` | modules/common/store_provider.rs | — | Typed `u32`, 4096. Store versions all callers' history walks visit in one worker step. Spent, a read answers `RETRY` and its subscription is rung again next step, with first claim on that step's budget. |
| Pump matches per call | Pacing | `PUMP_MAX` | modules/common/store_provider.rs | — | Typed `u32`, 4096. Change-log entries one pump matches against the subscription registry; the rest wait for the next pump (after the next command, or the next step). |
| Gap rings per pump | Pacing | `GAP_RING_MAX` | modules/common/store_provider.rs | 512 | Subscribers a gap (an install, a log overrun) rings in one pump; a larger registry is rung across pumps from where the last stopped. |
| CHANGES token | Shape | `TOKEN_MAX` | modules/common/store_provider.rs | 320 | The longest `CHANGES` continuation token (fluxor's `namespace::changes::TOKEN_MAX`): a kind byte, revisions and a key cursor. A longer token is refused `INVALID`. |
| Registry pages | Format bound | `MAX_PAGES` | modules/common/store_registry.rs | 4096 | Pages the subscription registry can address: the page part of a registry id is 12 bits. Pages come from the worker's heap as subscriptions need them (sized at pack time by `heap_per_demand`); the heap binds long before this. |
| Registry index pages | Format bound | `MAX_INDEX_PAGES` | modules/common/store_registry.rs | 64 | Pages of the sorted prefix index (each `IDX_PER_PAGE` watch ids): 65,536 distinct watched prefixes. Past it SUBSCRIBE on a new prefix is `NO_MEMORY`. |
| Watched prefix | Shape | `PREFIX_MAX` | modules/common/store_registry.rs | 255 | The longest prefix a watch holds (the store's `KEY_MAX`). |
| Durable owner key | Shape | `OWNER_KEY_MAX` | modules/common/store_registry.rs | 32 | The owner name a durable subscription's registry record holds inline: `watch_cursor::OWNER_MAX`, mirrored (nothing asserts the two equal). SUBSCRIBE refuses `INVALID` any owner `watch_cursor::owner_ok` refuses, so a held owner always fits. |
| Durable cursor owner | Shape | `OWNER_MAX` | modules/common/watch_cursor.rs | 32 | The longest owner name a cursor key carries: 1..=32 bytes of printable ASCII (`0x21..=0x7E`) other than `/` (`owner_ok`). A durable SUBSCRIBE naming another is `INVALID`; no key is built for one. |
| Durable cursor key | Shape | `KEY_MAX` | modules/common/watch_cursor.rs | — | Derived: the reserved head `\x00lattice/watch-cursor/` (22 bytes), an owner, `/` and four hex digits of shard: 59 bytes (asserted), inside the store's 255-byte key. |
| Change-log checkpoints | Shape | `CHECKPOINTS` | modules/common/change_ring.rs | 512 | Seek points kept into the change log, one per `CHECK_EVERY` entries: a seek scans at most that many entries past the nearest. Older checkpoints are overwritten as the log moves on. |
| Key log per command | Capacity | `KEYLOG_BYTES` | modules/common/kv_store.rs | — | Bytes of keys one command may stage for the store provider's change log. A command whose keys overflow it (or that clears the keyspace, `FLUSH`) is a gap: every subscriber reads again and the log answers only from after it — never a silent loss. |
| Store key | Shape | `KEY_MAX` | modules/common/store_provider.rs | 255 | The longest key the `storage.object`/`storage.namespace` provider takes (a LIST entry and a cursor carry its length in a byte). A longer key is refused `INVALID` before the store is touched. |
| Store key reference | Shape | `KEY_REF_MAX` | modules/common/store_provider.rs | 64 | fluxor's `KEY_REF_MAX`, the longest `key_ref` a `PUT` may name. This store keeps none: a longer one is malformed (`INVALID`), a shorter one refused `UNKNOWN_OP`. |
| Store inline value | Shape | `INLINE_MAX` | modules/common/store_provider.rs | — | Derived: one chunk's data (`kv_chunks::DATA_MAX`). A value up to it is stored whole and a read slot holds it inline; a larger one is uploaded as chunks under a manifest and read back through the value cache. |
| Store fence buffer | Shape | `FENCE_WIRE_MAX` | modules/common/store_provider.rs | 62 | fluxor's `fence::WIRE_MAX_LEN` (asserted equal): a fence query's buffer holds any fence, and a one-shot op's fence trailer is `[fence_len u16]` and this. A shorter fence query is refused `INVALID`, never answered with a partial fence. |
| Store walk re-drives | Pacing | `REDRIVE_MAX` | modules/common/store_provider.rs | — | `1 << 20` re-drives of one paused store walk in a call. Spent, the read answers `RETRY` (nothing moved; the store keeps its place and the re-ask continues it). |
| Replica proposal body | Shape | `ENTRY_BODY_MAX` | modules/common/store_provider.rs | — | Derived: `kv_large::ENTRY_BODY_MAX`, the largest origin entry body a replicated write proposes (a chunk entry fills it). A larger body is never built: values past it go as chunks. |
| Replica writes held | Capacity | `PENDING_WRITES` | modules/common/store_provider.rs | 32 | Writes a replica holds for its callers at once: queued, uploading chunks, in the group's log, or decided and not yet collected. Only `WINDOW` of them are in the log undecided at once, because the origin record keeps outcomes for `origin::RING` (16) writes per origin and a write past what it keeps cannot be decided from it (it is refused); the rest wait queued for a seq. Past 32 a new write is not taken (`IN_PROGRESS`, taken when asked again once one is collected, or let go after `IDLE_MS` unasked); a held write is never dropped to make room. |
| Replica writes in the log | Capacity | `WINDOW` | modules/common/store_provider.rs | 8 | Writes a replica has offered to the group's log, undecided, at once; asserted no more than `origin::RING`, so every write in the log can be decided from the origin record. Past it a write waits queued for its seq (its caller answered `IN_PROGRESS`). It also keeps a replica within its share of what a leader takes uncommitted: a leader past that drops what it is relayed, and the window makes such a loss cost one offer again after `REOFFER_MS` (2 s). |
| Replica chunks in flight | Capacity | `CHUNK_WINDOW` | modules/common/store_provider.rs | 4 | A large value's chunks offered and not yet applied here, for the one upload a replica runs at a time (one whose write goes `REOFFER_MS` unasked gives it up to another waiting). Full, the upload cuts no more until one applies (its caller answered `IN_PROGRESS`); none applying for `REOFFER_MS`, they are offered again in upload order. The manifest is offered only once every chunk has applied. |
| Scope name | Shape | `SCOPE_NAME_MAX` | modules/common/store_provider.rs | 63 | The `scope` param's node name; longer, the scope is refused and the worker registers no contract (logged). |
| Scoped prefixes | Shape | `SCOPED_MAX` | modules/common/store_provider.rs | 512 | The `scoped` param's comma-separated prefixes; longer, the scope is refused as `SCOPE_NAME_MAX` is. |
| Scope key head | Shape | `SCOPE_HEAD_MAX` | modules/common/store_provider.rs | — | Derived: `/~node/` and `SCOPE_NAME_MAX`, the most a scope adds in front of a key. |
| Scoped argument | Shape | `SCOPED_ARG_MAX` | modules/common/store_provider.rs | 1024 | A key-bearing call's argument once its names are the store's; one that would not fit is refused `INVALID`. |
| Skipped origin entries named | Pacing | `ORIGIN_SKIP_LOG_MAX` | modules/app/kv_state_worker/mod.rs | 32 | Origin entries a replica skips as stale or out of order are logged by name up to this many; the rest are counted (`oskip=` on the store heartbeat), so a diverging replica says where without flooding the log. |
| Immutable runs | Capacity | `MAX_RUNS` | modules/common/disk_store.rs | 16 | Backpressures until compaction frees a run slot. |
| Manifest files | Capacity | `MAX_MANIFEST_FILES` | modules/common/disk_store.rs | 8 | Declared, not used: manifests are a fixed A/B slot pair, so no manifest generations accumulate. |
| Runs returned by listing | Capacity | `MAX_LISTED_RUNS` | modules/common/disk_store.rs | 1024 | A listing past it is not truncated: recovery deletes the listed runs neither manifest slot names (`SWEEP_BATCH` per pass) and lists again; with no orphan to delete, recovery fails as a storage fault. 4 KB of stack, once, at recovery. |
| Open run descriptors | Capacity | `SLOTS` | modules/common/fd_cache.rs | 5 | Evicts the least-recently-used descriptor; data remains on disk. This can dominate cold-read latency. |
| Filesystem store path | Shape | `PATH_MAX` | modules/common/fs_run_storage.rs | 145 | Bounds the internally encoded store/run path: a named store directory (`DIR_MAX`), `/`, and an 8.3 name. |
| Named store directory | Shape | `DIR_MAX` | modules/common/fs_run_storage.rs | 128 | A worker's `store_dir`; a longer one refuses construction. |
| Data-file write descriptors | Capacity | `DATA_SLOTS` | modules/common/fs_run_storage.rs | 2 | Runs and manifests written at once (a flush beside a paused merge); a third would take a slot whose file is fenced. |
| Write descriptors | Capacity | `WRITE_SLOTS` | modules/common/fs_run_storage.rs | — | Derived: `DATA_SLOTS` and one for the command log. |
| Command-log segments | Capacity | `SEGMENTS` | modules/common/command_log.rs | 64 | Segments held until a published flush covers them. With all held a write waits for a flush, which the log has been asking for since `FLUSH_SEGMENTS`. |
| Command-log flush request | Pacing | `FLUSH_SEGMENTS` | modules/common/command_log.rs | 4 | Segments held before the log asks the store to flush, bounding what a restart replays. |
| Command-log segment | Pacing | `SEGMENT_BYTES` | modules/common/command_log.rs | — | Typed `u64`, `16 << 20`: a segment past it is closed at the next record. |
| Command-log op body | Shape | `BODY_MAX` | modules/common/command_log.rs | 65536 | The largest body a channel frame carries; a longer op is refused. |
| Command-log payload | Shape | `PAYLOAD_MAX` | modules/common/command_log.rs | — | Derived: a record's fixed fields and `BODY_MAX`. |
| Command-log record | Shape | `STAGED_MAX` | modules/common/command_log.rs | — | Derived: a record head and `PAYLOAD_MAX`. |
| Command-log spare | Shape | `SPARE_BYTES` | modules/common/command_log.rs | — | Derived: a segment header and `STAGED_MAX`, the bytes the next segment holds before a record may need them. A device without room for it refuses writes (`KV_RESULT_QUOTA`) and serves reads. |
| Replica command | Shape | `MAX_COMMAND_BYTES` | modules/common/replica_facade.rs | 4096 | Declared, not enforced: the replicated command bound that applies is `wire::CONSENSUS_PROPOSAL_BODY_MAX` (2040), inside Clustor's 2048-byte WAL entry. |
| Replica response | Shape | `MAX_RESPONSE_BYTES` | modules/common/replica_facade.rs | 4096 | Declared, not enforced: the KV response bound that applies is `wire::KV_RESPONSE_BODY_MAX`. |
| Replica watch event | Shape | `MAX_WATCH_EVENT_BYTES` | modules/common/replica_facade.rs | 4096 | Declared, not enforced: the watch event bound that applies is `WATCH_EVENT_MAX`. |

The raw in-memory store is the fastest mode, small and non-durable. Behind
Clustor it gains ordering, replication and failover, and a snapshot only while
its whole state fits one 8164-byte body (beyond that the WAL alone recovers
it). A value past one data chunk (`kv_chunks::DATA_MAX`, 1969 bytes) is stored
as chunks under a manifest, so the 4096-byte bound is one stored record's, not
a value's, and in memory mode a large value spends records out of the 1024
`MAX_KEYS` alike. Disk mode removes the key-count ceiling, subject to
filesystem capacity and the finite memtable/run pipeline.

## Routing, placement, and transactions

| Limit | Kind | Symbol | Source | Value | Exhaustion behaviour |
|---|---|---|---|---:|---|
| Hash slots | Topology | `SLOT_COUNT` | modules/common/partition_map.rs | 1024 | Fixed mapping granularity, not a key-count limit. |
| Partition-map key bound | Shape | `MAX_KEY_BOUND_LEN` | modules/common/partition_map.rs | 256 | Rejects an unrepresentable range boundary. |
| Replicas in placement | Topology | `MAX_REPLICAS` | modules/common/partition_map.rs | 5 | Rejects a larger placement; also below Clustor's seven-node identifier envelope. |
| Ranges in a partition map | Topology | `MAX_RANGES` | modules/common/partition_map.rs | 64 | 64 (`pi5`), 16 (`rp2350`), 128 (`server`); a graph's modules share one profile, so every holder of a map agrees on the bound. Rejects an overfull map. Scale beyond it by composing partition groups/maps, not by adding replicas to one group. |
| Map-update rebinds per frame | Shape | `MAP_UPDATE_MAX_ENTRIES` | modules/common/partition_map.rs | 256 | Slot rebinds one `MSG_MAP_UPDATE` frame carries (3,076 bytes encoded, inside every module's 4 KiB scratch and the u16 envelope length). The encoder refuses a larger batch, so a wider remap goes as several frames (all 1024 slots is four); a frame claiming more, or none, is applied not at all — never partly. |
| Partition ports on one request router | Topology | `MAX_PARTITION_PORTS` | modules/app/kv_request_router/mod.rs | 2 | Map load refuses any binding of a partition at or above 2. With `partition_fanout` enabled, keyed traffic for partitions beyond 0 shares one tagged port and `partition_demux` fans it out, so the keyed-path ceiling becomes the demux's; targeted lifecycle operations still address the direct ports and keep this bound. |
| Request ingress ports | Topology | `INGRESS_PORTS` | modules/app/kv_request_router/mod.rs | 9 | The router's request ingresses — etcd, Redis, memcached stream and datagram, and the internal watch, SQL, lifecycle, job and data callers — one envelope inbox each. They take nine of the router's sixteen input ports and all sixteen are declared (`gateway_reject` is the last), so a further request ingress needs an input freed first: fluxor's per-module port cap, not this count, is what binds. |
| Local partitions behind one demux | Topology | `MAX_LOCAL_PARTITIONS` | modules/app/partition_demux/mod.rs | 8 | A `partitions` count above 8 refuses construction. A frame tagged at or above the configured partition count, or whose partition port has no room, is dropped and counted. |
| Concurrent routed requests | Capacity | `MAX_INFLIGHT` | modules/app/kv_request_router/mod.rs | 256 | A request arriving with the table full is refused retryably (`KV_RESULT_QUOTA`: Redis `BUSY`, a retryable SQL error), never dropped. |
| Commands waiting for a worker | Capacity | `KV_STASH_SLOTS` | modules/app/kv_request_router/mod.rs | 4 | A command the worker's channel has no room for waits, in order; while any waits no new pass of requests is taken, so backpressure reaches the anchors. Past it (a later ingress in the same pass, or a held request's replay) the op is refused `KV_RESULT_QUOTA` (busy), never dropped silently. |
| Working notices per renewal | Capacity | `TOLD_PER_NOTICE` | modules/app/kv_request_router/mod.rs | 32 | In-graph callers (SQL and data surface, on `compute_out`) told `MSG_KV_PENDING` when a worker reports `MSG_KV_WORKING`: more than wait on one store at once in any composition, each executor having one exchange in flight. Every direct op on that partition is renewed in the router regardless; a caller past the 32nd hears nothing from that notice, so its own wedge timer may answer it before the store does. A notice the channel has no room for is skipped the same way; the next (one a second while the store works) carries it. |
| Waiting command frame | Shape | `KV_STASH_FRAME` | modules/app/kv_request_router/mod.rs | — | Derived: the largest command the router builds and a partition tag. |
| Linearizable-read slots | Semantic | `LIN_READ_SLOTS` | modules/app/kv_request_router/mod.rs | 32 | Full, a further linearizable read stays on its ingress until a slot frees (a held one, in its connection's hold slot); it is never served unfenced. |
| Fenced command bytes | Shape | `LIN_READ_BUF` | modules/app/kv_request_router/mod.rs | — | Derived: the largest command the router takes and its partition tag, so every read the router serves can be fenced. |
| Held session-order requests | Capacity | `HOLD_SLOTS` | modules/app/kv_request_router/mod.rs | 48 | Requests parked behind their connection's in-flight fence or path change, replayed in order. Full (or a request over `HOLD_BUF`, 1088 bytes), the request is answered `KV_RESULT_LIN_BOUND` (the protocol's unavailability error), never reordered. |
| Intent helps | Capacity | `HELP_SLOTS` | modules/app/kv_request_router/mod.rs | 8 | Helps that move a reader past a transaction intent left by a dead coordinator. Full, the one waiting longest is given up for the new one; with none waiting the new one is not started. Either starts again at the blocked reader's retry. |
| Read-release payload | Shape | `READ_RELEASE_PAYLOAD_MAX` | modules/app/kv_request_router/mod.rs | 64 | The largest payload taken on `read_release_in` (a read grant, an internal reject or a write ack, all under 20 bytes); a longer envelope is discarded whole and counted. |
| Gateway response frame | Shape | `GATEWAY_RESPONSE_FRAME` | modules/app/kv_request_router/mod.rs | 256 | The largest envelope on `gateway_reject_in`, the gateway's own response frame; every reject it sends is taken whole. |
| Intent-help key | Shape | `HELP_KEY_MAX` | modules/app/kv_request_router/mod.rs | 256 | A blocking key longer than this is not helped; its intent resolves through its coordinator. |
| Encoded range-map parameter | Shape | `RANGE_MAP_PARAM_MAX` | modules/app/kv_request_router/mod.rs | 2048 | The decoded `range_map` init param (4096 hex characters); a larger one refuses module construction. Runtime map updates are bounded by `MAP_UPDATE_DRAIN_BUF` and dropped whole (counted) past it. |
| Tracked ranges for router metrics | Observability | `MAX_TRACKED_RANGES` | modules/app/kv_request_router/mod.rs | 8 | Additional ranges still route but lose per-range telemetry. The same eight slots (partition id modulo 8) hold each partition's applied index for the read fence, which is sound while partition ids stay below 8, as `partition_demux` enforces. |
| Hot-key telemetry slots | Observability | `HOT_KEY_SLOTS` | modules/app/kv_request_router/mod.rs | 4 | Evicts/aggregates observations; requests are unaffected. |
| Lifecycle ranges per operation | Shape | `MAX_LIFECYCLE_RANGES` | modules/common/range_lifecycle.rs | 2 | Bounds split/merge lifecycle payloads; a change over more ranges is not representable as one operation. |
| Nodes in a relocation survey | Topology | `MAX_NODES` | modules/common/placement.rs | 32 | Distinct leaseholder nodes beyond the table are left out of the load tally; an untallied node cannot be recommended as busiest or quietest. |
| Rebalancer range-map parameter | Shape | `RANGE_MAP_PARAM_MAX` | modules/app/rebalancer/mod.rs | 2048 | Rejects an oversized encoded map. |
| Ranges per rebalancer survey | Topology | `RB_MAX_RANGES` | modules/app/rebalancer/mod.rs | 16 | Ranges past it are neither counted nor advised on. |
| Committed map for a move | Shape | `MAP_FRAME_MAX` | modules/common/range_move.rs | 2048 | An encoded map above it is not taken. The map and the move's record are also committed in one command (`COMMAND_MAX`), so a split that would grow the map past about 1,900 bytes is refused before it starts. |
| Move command | Shape | `COMMAND_MAX` | modules/common/range_move.rs | 1990 | One consensus command less its heads. A copied page is cut to it; a record above it goes in parts. |
| Records per copied page | Pacing | `PAGE_RECORDS_MAX` | modules/common/span_move.rs | — | Typed `u16`, 64. The next page starts after the last record carried. |
| Records dropped per command | Pacing | `DROP_MAX` | modules/common/span_move.rs | — | Typed `u16`, 32. The answer says more remain and the command is sent again. |
| Spans a partition gave up or is taking | Topology | `GATE_ENTRIES_MAX` | modules/common/span_move.rs | 32 | Adjoining spans join. A move that would need one more is refused and the source keeps serving. |
| Span bound | Shape | `BOUND_MAX` | modules/common/span_move.rs | 256 | The map's own bound (`MAX_KEY_BOUND_LEN`); a longer one is refused. |
| Parts of one command | Shape | `PARTS_MAX` | modules/common/span_wire.rs | — | Typed `u8`, 8. Holds the largest record the store takes; a command of more parts is refused. |
| Part of one command | Shape | `PART_BYTES_MAX` | modules/common/span_wire.rs | 1900 | A command past one consensus command is cut into `KV_OP_PART`s of this many bytes. |
| Command sent in parts | Shape | `PART_OP_MAX` | modules/common/span_wire.rs | — | Derived: a page of one record of the longest key and value; a longer one is refused. |
| Moved record key | Shape | `KEY_MAX` | modules/common/span_wire.rs | 2584 | The store's own bound (`MAX_KEY_LEN`), identity included. |
| Moved record value | Shape | `VALUE_MAX` | modules/common/span_wire.rs | 4096 | The store's own bound (`MAX_VALUE_LEN`). |
| Copied page | Shape | `PAGE_MAX` | modules/common/range_move.rs | — | Derived: `COMMAND_MAX` less the page's own head; the next page starts after it. |
| Gate record | Shape | `GATE_TABLE_MAX` | modules/common/span_move.rs | 2048 | The stored form of the spans above; a gate that would outgrow it is refused and the source keeps serving. |
| Dial authority | Shape | `AUTHORITY_MAX` | modules/common/authority.rs | 64 | A longer `host[:port]` refuses construction of the connector; a name is never truncated into a different name. |
| Unresolved transactions per partition | Capacity | `TXN_FLOORS_MAX` | modules/common/kv_store.rs | 64 | Transactions with staged writes on one partition at once. A prepare past it stages nothing and is answered `KV_RESULT_QUOTA`; the coordinator asks again until its decision deadline. |
| Transaction participants | Topology | `MAX_PARTICIPANTS` | modules/common/txn.rs | 8 | Rejects a wider transaction. |
| Coordinator participants | Topology | `PARTICIPANTS` | modules/app/txn_coordinator/mod.rs | 2 | Participants the coordinator declares, or splits a submitted transaction into. The decision machine takes `MAX_PARTICIPANTS`, but the router's two `MAX_PARTITION_PORTS` are all a graph can address, and a third would name a partition with no port. A submitted `KV_OP_TXN` with more rows than this (or index entries beside its rows) reports `TXN_SUBMIT_UNSUPPORTED` and stages nothing: declined, never mis-split. |
| Transaction operand | Shape | `OPERAND_MAX` | modules/app/txn_coordinator/mod.rs | 64 | Rejects an oversized coordinator operand. |
| Keys a transaction record names | Shape | `TXN_KEYS_MAX` | modules/common/txn.rs | 512 | Bytes of them, each with a 2-byte length: all the keys the transaction stages, or the record names none and only its own coordinator can finish it. The coordinator's two `OPERAND_MAX` keys always fit. |
| Finished records awaiting deletion | Capacity | `SETTLE_MAX` | modules/app/txn_coordinator/mod.rs | 8 | With no room the next is left to the sweep, which deletes it once it is past its lifetime. |
| Transaction sweep page | Shape | `PAGE_MAX` | modules/common/txn_sweep.rs | 8192 | The longest answer a store gives, so a page always fits. |
| Transaction sweep page records | Pacing | `PAGE_RECORDS` | modules/common/txn_sweep.rs | — | Typed `u16`, 4. The walk goes on with the next page; it makes one request at a time. |
| Timestamp-allocation holds | Capacity | `HOLD_CAPACITY` | modules/app/timestamp_allocator/mod.rs | 32 | Requests held while an advance commits, in order; full, a request is refused `REJECT_QUEUE_FULL`. |

`TxnLimits::DEFAULT` in `modules/common/txn.rs` holds the transaction policy as
fields rather than constants: 1024 keys, 1 MiB total bytes, 128 read spans, 8
participants, `TXN_LIFETIME_MS` lifetime, 1 s heartbeat, 4096 intents per range, 8 retries,
and 4 priority pushes. It is what `bounds_check` applies, which the contract
tests exercise; no module applies it on a running graph, where the bounds that
hold are `MAX_PARTICIPANTS` (the record's own) and `PARTICIPANTS`.

## Watches, leases, retention, backup, and CDC

| Limit | Kind | Symbol | Source | Value | Exhaustion behaviour |
|---|---|---|---|---:|---|
| Watches | Capacity | `MAX_WATCHES` | modules/common/watch_hub.rs | 1024 | 1,024 (`pi5`), 64 (`rp2350`), 8,192 (`server`). A route-catalogue director watches one catalogue shard (a service id's leading byte under a tenant, 256 shards a tenant), so `pi5` holds four tenants' directors and `server` thirty-two. Each watch is a 392-byte `WatchRecord` and a 64-byte session slot in `watch_registry`: ~456 KiB, ~29 KiB and ~3.6 MiB of fixed state. Rejects watch registration. |
| Watch key | Shape | `WATCH_KEY_MAX` | modules/common/watch_hub.rs | 256 | Every profile: a 256-byte key is watched whole, held, exported and replayed uncut (`contract_key_profiles`). Rejects a watch whose key and range end together exceed it (`KeyTooLarge`); the etcd anchor refuses before it, at `WATCH_SPAN_MAX`. Narrower than the 2584-byte store key. |
| Replay plan key | Shape | `PLAN_KEY_MAX` | modules/common/watch_replay.rs | 256 | A backfill plan's key and range end each: `WATCH_KEY_MAX` (`contract_key_profiles` holds them equal). A plan carrying a longer one fails to parse, and the fanout counts it unserviceable (`replays_unserviceable`) without serving any span. |
| Replay scan body | Shape | `SCAN_BODY_MAX` | modules/common/watch_replay.rs | — | Derived: a `KV_OP_SCAN_VERSIONS` body over a plan's span at `PLAN_KEY_MAX` (the single-key end one byte longer), with its revisions, cursor and limit. |
| Leases | Capacity | `MAX_LEASES` | modules/app/lease_manager/mod.rs | 256 | One lease per session, held at its session slot; a session at the bound is refused by the session layer, and a second grant on a session that holds one is answered GONE (the etcd anchor answers ResourceExhausted). |
| Sessionless leases | Capacity | `SESSIONLESS_LEASES` | modules/app/lease_manager/mod.rs | 256 | Client-supplied leases granted without a session, kept apart from the session slots; a grant with every one taken is answered GONE, never dropped. |
| Lease table | Capacity | `LEASE_TABLE` | modules/app/lease_manager/mod.rs | — | Derived: `MAX_LEASES + SESSIONLESS_LEASES` (512), every lease the manager holds; its expiry queue is the same size, one deadline per lease, so it never fills. |
| TTL scheduling queue | Capacity | `QUEUE_CAP` | modules/app/ttl_scheduler/mod.rs | 1024 | Full, the queue keeps the soonest deadlines: the one expiring last is given up and counted (`overflowed`). A given-up KV deadline is owed a memory-store table sweep, run when the earliest and again when the latest given-up deadline passes, so each such record is reclaimed by then; reads never see an expired record either way, and the disk store reclaims through compaction. Lease deadlines here mirror `lease_manager`'s, which expires the lease itself. |
| Pending watch plans | Capacity | `MAX_PENDING_PLANS` | modules/app/watch_fanout/mod.rs | 16 | 16 (`pi5`), 4 (`rp2350`), 256 (`server`): replay plans queued behind the one in flight, each a reconnecting watch's backfill. Past it a plan is refused as COMPACTED at its lower bound (`watch_replay::plan_disposition`; so is every plan when no history provider is wired): the anchor cancels the client's stream with that revision and the client relists; counted (`replays_unserviceable`). A refused plan is never acked as replayed, so no watch runs on past a window it did not receive. |
| Drain catch-up read | Pacing | `MUTATION_CATCH_UP` | modules/app/watch_registry/mod.rs | 256 | Mutations a draining registry reads and matches ahead of its cut (`catch_up_mutations`): what one channel holds, so a waiting backlog is matched whole while a producer that never pauses cannot hold the drain off. |
| Watch matches per batch | Pacing | `MAX_MATCHES_PER_EVENT` | modules/app/watch_registry/mod.rs | 32 | Matching watches gathered per batch for one mutation (`watch_hub::match_event_from`, which resumes at the watch a full batch refused); every batch within `MAX_MATCH_BATCHES` is emitted, so a key many watches cover reaches each of them. A watch whose event the outbound channel has no room for pauses the fan-out at that watch, and the next step goes on from it; nothing is skipped or sent twice. |
| Watch match batches | Semantic | `MAX_MATCH_BATCHES` | modules/app/watch_registry/mod.rs | — | Typed `u32`, 64: batches one mutation is emitted to (2,048 matching watches, above `MAX_WATCHES` on `pi5` and `rp2350`, so only `server` can reach it). Past it every further matching watch is told to resync — a COMPACTED frame at the mutation's revision, its record ended, the client relists (counted: `resyncs`) — never passed over. |
| Replay window bytes | Capacity | `WINDOW_BYTES` | modules/app/watch_fanout/mod.rs | 65536 | 64 KiB (`pi5`), 16 KiB (`rp2350`), 1 MiB (`server`): one catalogue shard's records, so a shard's backfill is one window. A backfill larger than this cannot be sent in revision order: refused as compacted (the client relists), never sent out of order or cut. |
| Replay window frames | Capacity | `WINDOW_FRAMES` | modules/app/watch_fanout/mod.rs | 256 | 256 (`pi5`), 64 (`rp2350`), 4,096 (`server`): a shard's records and their manifests. As `WINDOW_BYTES`. |
| Replay replaced-version bytes | Capacity | `PREV_BYTES` | modules/app/watch_fanout/mod.rs | 65536 | 64 KiB (`pi5`), 16 KiB (`rp2350`), 1 MiB (`server`). The versions a backfill's events replaced that lie below its window; past it the backfill is refused as compacted (the client relists), never sent without its prev_kv. |
| Watch event | Shape | `WATCH_EVENT_MAX` | modules/common/wire.rs | 8704 | The largest MSG_WATCH_EVENT payload (a key, a 4 KiB value and the 4 KiB value it replaced, with metadata); every stage of the watch path holds one. |
| Replicated proposal body | Shape | `CONSENSUS_PROPOSAL_BODY_MAX` | modules/common/wire.rs | 2040 | One clustor log entry body less the gateway's correlation tag; a larger replicated write is refused as too large in each protocol's own words (etcd "request is too large", memcached "SERVER_ERROR object too large for cache"). |
| Channel frame payload | Shape | `FRAME_PAYLOAD_MAX` | modules/common/wire.rs | 8189 | One channel frame (the SDK's CHANNEL_BUFFER_SIZE, a cross-core slot) less the envelope header; a message past it crosses as MSG_PART parts. |
| Message part bytes | Shape | `PART_BYTES_MAX` | modules/common/wire.rs | — | Derived: one frame less a part's head; a logical message's size is its receiver's policy, not this. |
| Retention consumers | Capacity | `MAX_SOURCES` | modules/common/compaction_floor.rs | 4 | A floor or claim from a source id at or above it is ignored. |
| Retention key/partition groups | Capacity | `MAX_KPG` | modules/common/compaction_floor.rs | 32 | Refuses/holds floor advancement rather than compacting required history. |
| Retention claims | Capacity | `MAX_RETENTION_CLAIMS` | modules/common/db_ops.rs | 64 | A floor computation (`effective_floor`) given more claims refuses whole (`TooManyClaims`) and the floor does not advance. |
| Backup ranges | Topology | `MAX_BACKUP_RANGES` | modules/common/db_ops.rs | — | Derived as `range_lifecycle::MAX_RANGES` (64), so one manifest names every range of a map. |
| Successor cursors | Capacity | `MAX_SUCCESSOR_CURSORS` | modules/common/db_ops.rs | 2 | Rejects another concurrent successor scan. |
| Backup key | Shape | `KEY_MAX` | modules/app/backup_coordinator/mod.rs | 128 | Bounds the coordinator's own manifest and artifact keys. |
| Backup artifact | Shape | `ARTIFACT_MAX` | modules/common/backup_stream.rs | 1900 | The snapshot's records are cut into artifacts of this many bytes, within a record or not, so one PUT of an artifact fits a consensus command. |
| Restore command | Shape | `COMMAND_MAX` | modules/common/backup_stream.rs | 1990 | One consensus command less its heads. A record that does not fit one goes in parts (`KV_OP_PART`). |
| Backed-up key | Shape | `USER_KEY_MAX` | modules/common/backup_stream.rs | — | Derived: the store's longest key less its identity, so every key is carried. |
| Backed-up record | Shape | `RECORD_MAX` | modules/common/backup_stream.rs | — | Derived: the longest key and value the store holds, with their restore meta. |
| Backup stream buffer | Shape | `STREAM_MAX` | modules/common/backup_stream.rs | — | Derived: one artifact and one record; the next page is read once they are taken. |
| Unacknowledged CDC batches | Capacity | `UNACKED_CAP` | modules/common/cdc_feed.rs | 16 | The in-flight window of publish exchanges; backpressures the feed until the sink answers 200. |
| CDC publish request record | Shape | `PUBLISH_RECORD_MAX` | modules/common/cdc_feed.rs | — | The request HEAD, the ordering key and the worst-case envelope; fits one exchange record, so an event is never split. |
| CDC key | Shape | `KEY_MAX` | modules/common/cdc_feed.rs | 256 | An event whose key exceeds it cannot be published (its sink message key does not fit); the feed goes WEDGED at the event rather than skip it. |
| CDC wire key | Shape | `CDC_MAX_KEY_LEN` | modules/common/cdc_wire.rs | 2584 | Any key the store holds; encoder/decoder reject rather than truncate. |
| Chunk | Shape | `CHUNK_MAX` | modules/common/kv_chunks.rs | 1970 | Derived (a contract test holds it): the largest payload one replicated `KV_OP_PUT_CHUNK` carries — the 2040-byte proposal body less the entry tag, the 35-byte command head and the op's hash and length. Nothing that travels is larger. |
| Large values per request | Shape | `MAX_LARGE_PER_REQUEST` | modules/common/kv_large.rs | 64 | A TXN with more large values is refused before any chunk is sent; one document insert batch is at most `doc_exec::MAX_INSERT_DOCS` (64). |
| Chunk request | Shape | `CHUNK_REQUEST_MAX` | modules/common/kv_large.rs | — | Derived: a chunk behind its hash and length. |
| Large values per answer | Shape | `MAX_LARGE_PER_REPLY` | modules/common/kv_large.rs | 64 | Values one answer expands, each reserved at its place before it is fetched; a page holding more is cut (partial), any other answer is refused too large. |
| etcd Txn nesting | Semantic | `ETCD_TXN_DEPTH_MAX` | modules/common/types.rs | 4 | Txns nested below the outermost; the store and the large-value layer refuse deeper ones alike. |
| Chunk sweep budget | Shape | `SWEEP_BUDGET_MAX` | modules/common/kv_store.rs | 64 | Queue entries one replicated sweep takes, so one command's apply stays bounded; the proposer sweeps again while more are due. |
| Chunk sweep room | Capacity | `SWEEP_ROOM` | modules/common/kv_store.rs | — | Derived: `kv_chunks::FANOUT` (61). Records a chunk upload leaves free on a provider with a fixed record count (the memory store's `MAX_KEYS`), so a sweep always has room to take a node apart (an entry per child); an upload past it is refused before it writes, and goes through once the sweep has reclaimed superseded trees. A node the store has no room to take apart stays queued and the sweep reports only that work waits. |
| Data chunk | Shape | `DATA_MAX` | modules/common/kv_chunks.rs | — | Derived: `CHUNK_MAX` less the chunk's kind byte; a value within it is stored inline. |
| Replicated write body | Shape | `ENTRY_BODY_MAX` | modules/common/kv_chunks.rs | — | Derived as 2004 (`CONSENSUS_PROPOSAL_BODY_MAX` less the entry tag and the command head; a contract test holds it): one replicated write's command body — exactly a chunk upload. A request past it carries its largest values as chunks until it fits, counting what the rewrite adds (an MSET's per-pair marks); one that cannot fit is refused too large. |
| Chunk tree depth | Semantic | `MAX_DEPTH` | modules/common/kv_chunks.rs | 9 | Node levels any u64 total needs at 61-way fanout; a producer and a reader hold one node per level. Value size itself is each protocol's declared object policy, not this. |
| CDC wire value | Shape | `CDC_MAX_VALUE_LEN` | modules/common/cdc_wire.rs | 4096 | Encoder/decoder reject rather than truncate. |

## Native and protocol surfaces

| Limit | Kind | Symbol | Source | Value | Exhaustion behaviour |
|---|---|---|---|---:|---|
| Native frame payload | Shape | `DATA_FRAME_MAX_PAYLOAD` | modules/common/data_surface.rs | 8192 | Rejects an oversized frame. |
| Pushdown key | Shape | `MAX_PUSHDOWN_KEY_LEN` | modules/common/data_surface.rs | 64 | Rejects a longer key on pushdown paths. |
| Pushdown prefix | Shape | `MAX_PUSHDOWN_PREFIX_LEN` | modules/common/data_surface.rs | 32 | Rejects a longer prefix. |
| Pushdown prefixes | Shape | `MAX_PUSHDOWN_PREFIXES` | modules/common/data_surface.rs | 4 | Rejects a more complex request. |
| Pushdown aggregates | Shape | `MAX_PUSHDOWN_AGGREGATES` | modules/common/data_surface.rs | 4 | Rejects a more complex request. |
| Placement voters | Topology | `MAX_VOTERS` | modules/common/data_surface.rs | — | Typed value 5; must agree with `MAX_REPLICAS`. |
| Native server connections | Capacity | `MAX_CONNS` | modules/app/lattice_data_anchor/mod.rs | 16 | Drops/refuses excess accepts. |
| Native server requests | Capacity | `MAX_INFLIGHT` | modules/app/lattice_data_anchor/mod.rs | 128 | Rejects busy. |
| Native client requests | Capacity | `MAX_INFLIGHT` | modules/app/lattice_data_client/mod.rs | 128 | A request past it is answered `KV_RESULT_QUOTA` locally, never sent. |
| Redis connections | Capacity | `MAX_CONNS` | modules/app/redis_edge_anchor/mod.rs | 64 | Drops/refuses excess accepts. |
| Redis subscriptions per connection | Capacity | `MAX_SUBS` | modules/app/redis_edge_anchor/mod.rs | 16 | The subscription count the worker-less local acknowledgement reports (a graph with no pub/sub worker), saturating; no subscription is refused. |
| Redis reply depth per connection | Capacity | `RO_DEPTH` | modules/app/redis_edge_anchor/mod.rs | 256 | Replies owed in one connection's reorder ring. With no room for another (entries, or `RO_ARENA` bytes for the replies owed) the commands behind wait in `recv_buf`, unrun, until replies leave; a client whose pipeline then overruns `RECV_BUF_SIZE` is answered `-ERR receive buffer full` after the replies before it, and closed. |
| Redis gathered answers | Capacity | `GATHERS` | modules/app/redis_edge_anchor/mod.rs | 16 | Commands at once whose answer adds up several exchanges' counts: a PUBLISH (each pub/sub worker's receivers) and an EXISTS of several keys. With every one taken the command is refused before anything is sent: `-BUSY too many commands in flight, retry`. |
| Redis scans at once | Capacity | `SCAN_JOBS` | modules/app/redis_edge_anchor/mod.rs | 4 | `KEYS` and `SCAN … MATCH` commands in flight; one more answers `-BUSY too many scans in flight, retry`. |
| Redis match pattern | Shape | `PATTERN_MAX` | modules/app/redis_edge_anchor/mod.rs | 256 | A longer `KEYS`/`MATCH` pattern answers `-ERR pattern too long`. |
| Redis pub/sub control frame | Shape | `CTRL_MAX` | modules/app/redis_edge_anchor/mod.rs | — | Derived from `MAX_ARGS` names at their bound, so every SUBSCRIBE the parser admits fits; a longer name is refused before it. |
| Redis large-value expansions at once | Capacity | `RLG_SESSIONS` | modules/app/redis_edge_anchor/mod.rs | 4 | Answers holding a large value expanded through the large-value layer together (GET, MGET, GETSET). One that finds every session busy is parked in arrival order in `PARK_BYTES` (32 KiB) and takes the next free session; with the park full it answers `-BUSY large values backlogged, retry`. It also sizes the reorder arena (`RO_ARENA`). |
| Memcached stream connections | Capacity | `MAX_CONNS` | modules/app/memcached_stream_anchor/mod.rs | 64 | Drops/refuses excess accepts. |
| Memcached stream requests | Capacity | `MAX_INFLIGHT` | modules/app/memcached_stream_anchor/mod.rs | 256 | Keys of `get`s in flight over every connection. With none free the next key waits in its connection's `recv_buf`. |
| Memcached datagram requests | Capacity | `MAX_INFLIGHT` | modules/app/memcached_datagram_anchor/mod.rs | 512 | With every entry taken the oldest request is given up for the new one: its client timed out long before the others, and its late answer is dropped. |
| Memcached datagram reply slots | Capacity | `TX_SLOTS` | modules/app/memcached_datagram_anchor/mod.rs | 4 | Replies whose datagrams the provider channel could not take at once, parked and sent on in order over the next steps. With every slot parked, the rest of a reply is dropped (counted `reply_dropped`); the client times out and asks again (memcached UDP retransmits nothing). |
| Memcached datagram large reads | Capacity | `LG_SESSIONS` | modules/app/memcached_datagram_anchor/mod.rs | 4 | GETs answered by a manifest, their chunks fetched at once. A GET that finds every one busy answers `SERVER_ERROR too many large reads in flight`; asked again, it reads whole. |
| Memcached datagram read stall | Pacing | `LG_STALL_MS` | modules/app/memcached_datagram_anchor/mod.rs | — | Typed `u64`, 5 s. A large read with no answer in this long is abandoned unanswered: its client has long since timed out and asked again. |
| Memcached datagram reply | Shape | `REPLY_MAX` | modules/app/memcached_datagram_anchor/mod.rs | — | Derived as `LG_OUT + KEY_MAX + GET_ANSWER_OVERHEAD`: a `VALUE` block for a value at `kv_large::VALUE_MAX + 256` under the longest key, with `END` — at most 7 datagrams. A hit larger answers `SERVER_ERROR object too large for cache`, never a cut `VALUE`. |
| Memcached datagram key | Shape | `KEY_MAX` | modules/app/memcached_datagram_anchor/mod.rs | 256 | A longer key answers `CLIENT_ERROR bad command line format`. |
| Memcached datagram set body | Shape | `PUT_BODY_MAX` | modules/app/memcached_datagram_anchor/mod.rs | — | Derived as `RECV_BUF + 16`: the PUT built from one request datagram. A `set` value past one data chunk (`kv_chunks::DATA_MAX`) answers `SERVER_ERROR object too large for cache`: a request is one datagram, the chunk upload is TCP's. |
| Memcached UDP datagram | Shape | `UDP_DATAGRAM_MAX` | modules/common/memcached_codec.rs | 1400 | memcached's `UDP_MAX_PAYLOAD_SIZE`, frame header included: a reply is cut into datagrams of at most this, numbered `seq 0..total` under the request's id. |
| Memcached UDP datagram data | Shape | `UDP_DATA_MAX` | modules/common/memcached_codec.rs | — | Derived as `UDP_DATAGRAM_MAX - UDP_FRAME_HEADER`: reply bytes per datagram. |
| Memcached command tokens | Shape | `MAX_TOKENS` | modules/common/memcached_codec.rs | 8 | Tokens a command line is cut into; every command but `get`/`gets`, whose keys are walked one at a time without a bound on their number, has fewer. The tokens past it are not read. |
| Memcached key | Shape | `MEMCACHED_KEY_MAX` | modules/common/memcached_codec.rs | 250 | memcached's own bound; a longer key answers `CLIENT_ERROR bad command line format`. |
| Memcached relative exptime | Semantic | `EXPTIME_RELATIVE_MAX` | modules/common/memcached_codec.rs | — | Typed `i64`, 30 days in seconds, memcached's own rule: an `exptime` up to it counts from now, a larger one is a Unix time. |
| etcd connections | Capacity | `MAX_CONNS` | modules/app/etcd_edge_anchor/mod.rs | 64 | Drops/refuses excess accepts. |
| etcd streams per connection | Capacity | `MAX_STREAMS_PER_CONN` | modules/app/etcd_edge_anchor/mod.rs | 8 | Advertised as `SETTINGS_MAX_CONCURRENT_STREAMS`; one more is refused alone (RST_STREAM, REFUSED_STREAM: the client may retry it), the connection carries on. |
| etcd stream body | Shape | `STREAM_BODY_MAX` | modules/app/etcd_edge_anchor/mod.rs | — | Derived as `kv_large::VALUE_MAX + 512`: a Put of a value at the point protocols' bound under a 256-byte key. A larger request is refused as etcd refuses one ("request is too large"); the connection stays up. |
| etcd watches per stream | Capacity | `WATCHES_PER_STREAM` | modules/app/etcd_edge_anchor/mod.rs | 8 | Refuses another watch on the stream (created and canceled at once). |
| etcd watch sessions | Capacity | `WATCH_SESSIONS` | modules/app/etcd_edge_anchor/mod.rs | 64 | Watches the anchor fronts over every connection. One more is created and canceled at once, "etcdserver: too many requests". |
| etcd lease sessions | Capacity | `LEASE_SESSIONS` | modules/app/etcd_edge_anchor/mod.rs | 128 | Leases the anchor fronts. A LeaseGrant past it answers ResourceExhausted, "etcdserver: too many requests". |
| ended leases awaiting key deletion | Capacity | `LEASE_END_QUEUE` | modules/app/etcd_edge_anchor/mod.rs | 32 | Leases whose keys are being deleted, all at once, each retried until the deletion lands. Full, a LeaseRevoke is refused (ResourceExhausted) and further expiries (`MSG_LEASE_REVOKE`) wait on their channel. |
| etcd alarms held at once | Capacity | `ALARMS_MAX` | modules/app/etcd_edge_anchor/mod.rs | 4 | A further ACTIVATE is answered but not held. |
| etcd response message | Capacity | `RESP_OUT_MAX` | modules/app/etcd_edge_anchor/mod.rs | 16000 | One encoded gRPC response in one DATA frame; the store's answer (at most 8 KiB) always fits. |
| etcd auth tokens held | Capacity | `TOKENS_MAX` | modules/app/etcd_edge_anchor/mod.rs | 64 | A new token replaces the one nearest to lapsing. |
| etcd auth token length | Shape | `TOKEN_MAX` | modules/app/etcd_edge_anchor/mod.rs | 32 | A longer `token`/`authorization` value cannot be one of ours: the request is answered as an invalid token. |
| etcd auth change staged | Capacity | `AUTH_CHANGES_MAX` | modules/app/etcd_edge_anchor/mod.rs | 3072 | An auth change touching more records is refused (ResourceExhausted). |
| etcd users | Capacity | `USERS_MAX` | modules/common/etcd_auth.rs | 32 | UserAdd past it is refused (ResourceExhausted). |
| etcd roles | Capacity | `ROLES_MAX` | modules/common/etcd_auth.rs | 32 | RoleAdd past it is refused (ResourceExhausted). |
| etcd roles per user | Capacity | `USER_ROLES_MAX` | modules/common/etcd_auth.rs | 8 | UserGrantRole past it is refused (ResourceExhausted). |
| etcd permissions per role | Capacity | `PERMS_MAX` | modules/common/etcd_auth.rs | 8 | RoleGrantPermission past it is refused (ResourceExhausted). |
| etcd permission key | Shape | `PERM_KEY_MAX` | modules/common/etcd_auth.rs | 128 | A longer key or range end is refused (InvalidArgument). |
| etcd user/role name | Shape | `NAME_MAX` | modules/common/etcd_auth.rs | 64 | A longer name is refused. |
| KV reply / watch frame envelope (etcd anchor) | Capacity | `REPLY_BUF_SIZE` | modules/app/etcd_edge_anchor/mod.rs | 8832 | Carries the worker's largest answer (8192 bytes) behind the router's head and fence tail, or the largest watch frame (`WATCH_EVENT_MAX` behind its watch id). |
| KV reply envelope (router) | Capacity | `REPLY_BUF_SIZE` | modules/app/kv_request_router/mod.rs | 8320 | The answer path's buffer; commands stay bounded by `SCRATCH_BUF_SIZE`. |
| anchor-internal KV op body | Capacity | `BODY_MAX` | modules/app/etcd_edge_anchor/mod.rs | 4000 | An internal op (lease keys, a snapshot page, an auth change's Txn) whose body exceeds it is not sent; the request answers Unavailable. |
| watch-event journal bytes per command | Capacity | `JOURNAL_BYTES` | modules/common/kv_store.rs | 16384 | The command's events fall back to the command-derived form, without metadata or `prev_kv`. |
| etcd stored key | Shape | `STORE_KEY_MAX` | modules/app/etcd_edge_anchor/mod.rs | 2572 | Any key the store holds (its physical key less the identity; a contract test holds them together): copied whole, never clipped. |
| etcd large-value requests at once | Capacity | `LG_SESSIONS` | modules/app/etcd_edge_anchor/mod.rs | 8 | Requests carried through the large-value layer together (an upload, an expansion, a Txn that reads); one that finds all busy waits in its stream and is sent when one frees. |
| etcd watch event value | Shape | `WATCH_VALUE_MAX` | modules/app/etcd_edge_anchor/mod.rs | — | Derived: a large value (and the value it replaced) fetched for a watch event, two of them and a key fitting one encoded response; a larger one cancels the watch with the reason, never a clipped value. |
| Point-protocol value | Shape | `VALUE_MAX` | modules/common/kv_large.rs | 8192 | The largest value the redis, memcached and etcd edges (and the KV front) write and read back whole — the store keeps any value as chunks, so this is the point protocols' object policy, one bound for every edge. A larger write is refused before any chunk is sent (`ERR value too large`, `SERVER_ERROR object too large for cache`, etcd 3 "request is too large"); a larger stored value read through an edge is answered too large, never cut. |
| Redis reply rendering | Shape | `RENDER_MAX` | modules/app/redis_edge_anchor/mod.rs | — | Derived as twice the larger of `wire::KV_RESPONSE_BODY_MAX` and `RLG_OUT`, plus 64: RESP framing at most doubles a length-prefixed element, so a store answer at its bound (a page of keys, an expanded large value) renders whole, never cut mid-array. |
| etcd watch event values together | Shape | `WATCH_VALUES_MAX` | modules/app/etcd_edge_anchor/mod.rs | — | Derived as `RESP_OUT_MAX - STORE_KEY_MAX - 512`: an event's value and the value it replaced together, with a key, in one encoded response; an event past it cancels its watch with the reason, never a clipped value. |
| etcd net send | Pacing | `NET_CHUNK` | modules/app/etcd_edge_anchor/mod.rs | 4096 | Bytes one NET send carries: a frame the net channel can always take whole; a longer response goes out over several sends. |
| Memcached large-value sessions | Capacity | `LG_SESSIONS` | modules/app/memcached_stream_anchor/mod.rs | 4 | Large values read back at once. An answer that finds every session busy is parked and takes the next; with the park full it answers `SERVER_ERROR large values backlogged, retry`. |
| Memcached op body | Shape | `BODY_MAX` | modules/app/memcached_stream_anchor/mod.rs | — | Derived from `MEMCACHED_KEY_MAX` and `kv_large::VALUE_MAX`: a storage command at both bounds. |
| Memcached session answer | Shape | `LG_OUT` | modules/app/memcached_stream_anchor/mod.rs | — | Derived as `kv_large::VALUE_MAX + 256`: one expanded value at the bound. |
| Memcached reply rendering | Shape | `RENDER_MAX` | modules/app/memcached_stream_anchor/mod.rs | — | Derived as `LG_OUT + MEMCACHED_KEY_MAX + GET_ANSWER_OVERHEAD`: the longest `VALUE` block and its `END`. |
| Memcached pipeline depth | Capacity | `RING_DEPTH` | modules/app/memcached_stream_anchor/mod.rs | 64 | Commands one connection has in flight, one per key of a `get`. With no room the commands behind wait in `recv_buf`, unrun; a storage command's place is kept in order. |
| Memcached reply stall | Pacing | `STALL_MS` | modules/app/memcached_stream_anchor/mod.rs | — | 8,192 ms a connection's next reply may be awaited; past it the reply was lost and the connection is closed. |
| Memcached session stall | Pacing | `LG_STALL_MS` | modules/app/memcached_stream_anchor/mod.rs | — | Typed `u64`, 30 s. A session with no answer in this long is abandoned; its command answers `SERVER_ERROR`. |
| Replicated write deadline | Pacing | `CONSENSUS_TIMEOUT_MS` | modules/app/kv_request_router/mod.rs | — | Typed `u64`, 12 s. A replicated write with no answer from the gateway in this long is answered `KV_RESULT_OUTCOME_UNKNOWN` (it may still commit). Past clustor's longest answer — the no-leader hold, 8 s — so the caller hears clustor's "not appended" when it is. |
| Read-fence deadline | Pacing | `FENCE_TIMEOUT_MS` | modules/app/kv_request_router/mod.rs | — | Typed `u64`, 6.5 s. A linearizable read whose fence has no grant in this long is answered `KV_RESULT_LIN_BOUND` (ask again) and frees its slot. |
| Stuck data peer | Pacing | `PEER_STUCK_MS` | modules/app/lattice_data_anchor/mod.rs | — | Typed `u64`, 1 s. Router replies wait on their channel for a peer to make room for its next response; past this the peer is closed, so the others are served. |
| Transaction request deadline | Pacing | `ATTEMPT_TIMEOUT_MS` | modules/app/txn_coordinator/mod.rs | — | Typed `u64`, 15 s, past the router's longest deadline. A record or resolve unanswered this long is sent again; an unanswered prepare aborts its transaction. |
| Transaction decision deadline | Pacing | `DECISION_TIMEOUT_MS` | modules/app/txn_coordinator/mod.rs | — | Typed `u64`, 30 s. A transaction with no decision in this long aborts through its record; one whose decision is being written is never turned. |
| Transaction timestamp lease | Pacing | `LEASE_SIZE` | modules/app/txn_coordinator/mod.rs | — | Typed `u32`, 1024. Timestamps asked of `timestamp_allocator` at once; a transaction takes one, and the rest of a lease is dropped when the next comes. |
| Timestamp lease low water | Pacing | `LEASE_LOW` | modules/app/txn_coordinator/mod.rs | — | Typed `u64`, 64. The next lease is asked for with fewer timestamps left. |
| Timestamp lease retry | Pacing | `LEASE_RETRY_MS` | modules/app/txn_coordinator/mod.rs | — | Typed `u64`, 1 s between requests that went unanswered or were refused. |
| Transaction timestamp wait | Pacing | `LEASE_WAIT_MS` | modules/app/txn_coordinator/mod.rs | — | Typed `u64`, 5 s. A submitted transaction with no timestamp by then is refused (`TXN_SUBMIT_REFUSED`), having staged nothing; a declared one goes on waiting. |
| Timestamp-advance resend | Pacing | `ADVANCE_RESEND_MS` | modules/app/timestamp_allocator/mod.rs | — | Typed `u64`, 2 s. An advance uncommitted this long is proposed again, the same record; committing twice changes nothing. |
| Transaction lifetime | Pacing | `TXN_LIFETIME_MS` | modules/common/txn.rs | — | Typed `u64`, 60 s of the committed clock from opening the record. Undecided past it, anyone may have the transaction aborted through its home range's log; a commit ordered first stands, one ordered after is refused. Longer than the coordinator's own deadlines. |
| Transaction sweep | Pacing | `SWEEP_EVERY_MS` | modules/app/txn_coordinator/mod.rs | — | Typed `u64`, 10 s between passes over the transaction records, and from boot to the first. What a dead coordinator left is finished in the first pass after its `TXN_LIFETIME_MS`. |
| Transaction sweep, more to do | Pacing | `SWEEP_AGAIN_MS` | modules/app/txn_coordinator/mod.rs | — | Typed `u64`, 1 s to the next pass after one that deleted records, which may have stepped over others. |
| Intent-help patience | Pacing | `HELP_PATIENCE_MS` | modules/app/kv_request_router/mod.rs | — | Typed `u64`, 2 s. How long a help leaves an undecided transaction before asking its home for an abort. It only paces the asking: the home decides. |
| Retention hold name | Shape | `RETAIN_NAME_MAX` | modules/common/types.rs | 64 | A longer `KV_OP_RETAIN` name is refused `KV_RESULT_INTERNAL`, nothing held. |
| Retention holds swept per op | Capacity | `RETAIN_SWEEP` | modules/common/kv_store.rs | 4 | Lapsed hold records one `KV_OP_RETAIN` removes as it applies (a lapsed hold already holds nothing). |
| Lease keys revoked per op | Pacing | `REVOKE_KEYS_MAX` | modules/common/kv_store.rs | — | Typed `u64`, 240: the keys one `KV_OP_LEASE_REVOKE` deletes, so its writes fit the disk memtable; the answer says more remain and the proposer asks again. |
| Backup retention hold life | Pacing | `HOLD_TTL_MS` | modules/app/backup_coordinator/mod.rs | — | Typed `u64`, 60 s. The backup's hold lives this long on the store's clock unless renewed (every `HOLD_RENEW_MS`, a third of it, between pages): a coordinator that dies stops holding the store's history within it. |
| etcd watch key + range | Shape | `WATCH_KEY_MAX` | modules/app/etcd_edge_anchor/mod.rs | 256 | Mirrors `watch_hub::WATCH_KEY_MAX` (`contract_key_profiles` holds them equal); the anchor admits `WATCH_SPAN_MAX`, which it caps. |
| etcd watch span admitted | Shape | `WATCH_SPAN_MAX` | modules/app/etcd_edge_anchor/mod.rs | — | Derived: the smaller of `WATCH_KEY_MAX` and what the session's ingress hold (`session_anchor::HOLD_BYTES`, 320) takes behind its 3-byte envelope header and the 47-byte define head (270) — so 256 bytes of key and `range_end` together, the whole `WATCH_KEY_MAX`. A watch's define is forwarded the moment its session attaches and waits in that hold, so a longer span is refused (created and canceled), never watched cut and never answered created for a define the hold would drop. |
| PostgreSQL connections | Capacity | `MAX_CONNS` | modules/app/pg_edge_anchor/mod.rs | 16 | Drops/refuses excess accepts. |
| MySQL connections | Capacity | `MAX_CONNS` | modules/app/mysql_edge_anchor/mod.rs | 16 | Drops/refuses excess accepts. |
| MySQL result columns | Shape | `MAX_COLS` | modules/app/mysql_edge_anchor/mod.rs | 32 | Rejects a wider result. |
| Document connections | Capacity | `MAX_CONNS` | modules/app/doc_edge_anchor/mod.rs | 8 | Drops/refuses excess accepts. |
| Document collection/name | Shape | `NAME_MAX` | modules/app/doc_edge_anchor/mod.rs | 64 | Rejects longer names. |
| Mongo reply | Shape | `SEND_BUF` | modules/app/doc_edge_anchor/mod.rs | 24576 | The largest reply and a slot's unsent bytes; a slot that overflows is closed. |
| Mongo open cursors | Capacity | `MAX_CURSORS` | modules/app/doc_edge_anchor/mod.rs | 4 | Open getMore cursors, anchor-wide; a find whose result needs one when all are open is refused (`too many open cursors`), never answered short. |
| Mongo batch documents | Pacing | `BATCH_DOCS` | modules/app/doc_edge_anchor/mod.rs | 101 | The default batch; `getMore` continues. |
| BSON expansion of a tree | Semantic | `BSON_EXPANSION` | modules/app/doc_edge_anchor/mod.rs | 6 | Sizes the document budget a list asks for, so a batch always renders whole. |
| Document/BSON message | Shape | `MAX_BSON` | modules/common/doc_server_codec.rs | 4096 | Advertised in `hello` (`maxBsonObjectSize`; `maxMessageSizeBytes` is 64 more); an OP_MSG longer than it is a framing error and the connection is closed. |
| Wide-column connections | Capacity | `MAX_CONNS` | modules/app/wide_edge_anchor/mod.rs | 8 | Drops/refuses excess accepts. |
| Wide-column result rows | Shape | `MAX_RESULT_ROWS` | modules/app/wide_edge_anchor/mod.rs | 16 | Returns `result exceeds one batch`, never a truncated result; CQL paging state is not implemented, so a SELECT matching more is refused. |
| CQL columns | Shape | `CQL_MAX_COLS` | modules/common/cql_server_codec.rs | 16 | Rejects a wider CQL schema/result. |
| CQL name bytes | Shape | `CQL_NAME_MAX` | modules/common/cql_server_codec.rs | 48 | Rejects a longer CQL identifier. |
| CQL clustering columns | Shape | `CQL_MAX_CLUSTERING` | modules/common/cql_server_codec.rs | 4 | Rejects a wider clustering key at the protocol boundary. |
| Model/RESP connections | Capacity | `MAX_CONNS` | modules/app/model_edge_anchor/mod.rs | 8 | Drops/refuses excess accepts. |
| Search terms | Shape | `MAX_TERMS` | modules/app/model_edge_anchor/mod.rs | 32 | Rejects a more complex query. |
| Vector dimensions | Shape | `MAX_DIMS` | modules/app/model_edge_anchor/mod.rs | 64 | Rejects a wider vector. |
| Vector top-k | Shape | `MAX_K` | modules/app/model_edge_anchor/mod.rs | 16 | Rejects a larger result request. |
| Time-series downsample buckets | Shape | `MAX_DS_BUCKETS` | modules/app/model_edge_anchor/mod.rs | 64 | Rejects a larger result request. |
| Graph vertex id | Shape | `MAX_VERTEX_ID` | modules/app/model_edge_anchor/mod.rs | 32 | Rejects a longer vertex id (`ERR vertex id length`). |
| Graph path hops | Shape | `MAX_PATH_HOPS` | modules/app/model_edge_anchor/mod.rs | — | Typed `u8`, value 16. Rejects a `GRAPH.PATH` asking for a deeper search (`ERR maxhops exceeds bound`). |
| Feed value stall | Pacing | `FEED_STALL_MS` | modules/app/model_edge_anchor/mod.rs | — | Typed `u64`, value 10000. A large value in a `FEED.READ` reply that stops arriving for this long (ms): the connection is closed, and the client reads its cursor again. |
| Hash value, list element | Shape | `MAX_ELEMENT` | modules/app/model_edge_anchor/mod.rs | 512 | Rejects a longer one when it is written; reads return any that was taken. |
| Metrics connections | Capacity | `MAX_CONNS` | modules/app/prometheus_edge_anchor/mod.rs | 8 | Drops/refuses excess accepts. |
| Metrics series per query | Capacity | `MAX_SERIES_Q` | modules/app/prometheus_edge_anchor/mod.rs | 32 | Refuses the query whole (`too many series`, HTTP 422) rather than answer from a truncated series set. |
| Metrics query grid steps | Shape | `MAX_STEPS_Q` | modules/app/prometheus_edge_anchor/mod.rs | 128 | Rejects the query (`query grid too large`). |
| Metrics samples per series window | Capacity | `MAX_SAMPLES_Q` | modules/app/prometheus_edge_anchor/mod.rs | 2048 | Refuses the query (`window too dense`, HTTP 422) rather than fold a truncated window; narrow the range or coarsen the step. |
| Metrics query grid points | Shape | `MAX_POINTS` | modules/common/tsquery_core.rs | 1024 | Refuses the query by name (`TooManyPoints`); the anchor's step cap binds first. |
| Metrics label matchers | Shape | `MAX_MATCHERS` | modules/common/tsquery_core.rs | 16 | Refuses a query with more matchers by name. |
| Metrics grouping labels | Shape | `MAX_LABELS` | modules/common/tsquery_core.rs | 32 | Refuses a wider grouping by name. |
| Redis command arguments | Shape | `MAX_ARGS` | modules/common/redis_codec.rs | 32 | Rejects a command with more arguments. |

Connection limits are per anchor module instance, not process-wide promises.
Fluxor's connection table is target-wide (on Linux the `linux_net` built-in's
`max_conns`, default 128, settable 2..=65535; 65536 on the bare-metal aarch64
profile) and can bind before the sum of several anchors. Receive/send buffers
also impose protocol message limits: Redis 4096/4096, Memcached 8192/8192
(datagram: a 2048-byte request datagram, a reply up to `REPLY_MAX` over at most 7 datagrams), etcd 20489/32768 with a 4608-byte request body per
stream, PostgreSQL 8192/32768, MySQL 8192/32768, and the Prometheus HTTP
anchor 16384/20480 bytes.

## In-graph fronts

The exchange fronts over the store (`sql_front`, `kv_front`, `cdc_front`) and
the `exchange_cli` requester the examples put on them. A front's request and
answer bounds are its protocol client's (`pg_client`, `redis_client`), so an
application that swaps one for the other meets the same refusals.

| Limit | Kind | Symbol | Source | Value | Exhaustion behaviour |
|---|---|---|---|---:|---|
| SQL front statement | Shape | `QUERY_MAX` | modules/app/sql_front/mod.rs | 4096 | A longer body is refused 413 whole, as `pg_client` refuses one. |
| SQL front target | Shape | `TARGET_MAX` | modules/app/sql_front/mod.rs | 64 | A longer target is refused 413; any non-empty one 400. |
| SQL front requests held | Capacity | `SLOTS` | modules/app/sql_front/mod.rs | 4 | Requests collected or queued at once, besides the one being performed. Full with none still collecting, request records are left unread (the requester's backpressure); full while one is still collecting, a new request is answered 503. The answer queue (8) holds a refusal per slot, one read's record and the LINK pair. |
| SQL front statement envelope | Shape | `REQ_ENV_MAX` | modules/app/sql_front/mod.rs | — | Derived: the envelope header, `MSG_SQL_REQUEST`'s head and `QUERY_MAX`; every statement taken fits it. |
| SQL front executor answer | Shape | `RESP_ENV_MAX` | modules/app/sql_front/mod.rs | — | Derived: the executor's `RESP_BUF` (28672) behind the envelope header, the largest answer it writes; a larger envelope is discarded whole by the inbox and the statement answers 504 at its deadline. |
| SQL answer body | Shape | `ANSWER_MAX` | modules/common/sql_answer.rs | 8192 | `pg_client`'s result buffer: a result set past it is refused 502 whole, never cut to the rows that fit. |
| SQL answer cell | Shape | `CELL_MAX` | modules/common/sql_answer.rs | — | Derived: a text value at its type's bound, hex-encoded binary doubled; a cell that does not render answers 502. |
| KV front command | Shape | `COMMAND_MAX` | modules/common/kv_front_core.rs | 4096 | A longer body is refused 413, as `redis_client` refuses one. |
| KV front RESP command | Shape | `RESP_COMMAND_MAX` | modules/common/kv_front_core.rs | 8192 | A command whose RESP form is longer is refused 413. |
| KV front reply | Shape | `REPLY_MAX` | modules/common/kv_front_core.rs | 8192 | `redis_client`'s reply buffer: a longer reply is answered 502, never cut. |
| KV front operation body | Shape | `OP_BODY_MAX` | modules/common/kv_front_core.rs | — | Derived: `COMMAND_MAX` and the operation's fixed fields; a body that would not fit is the connector's `ERR` refusal (400). |
| KV front reply render | Shape | `REPLY_RENDER_MAX` | modules/common/kv_front_core.rs | — | Derived: twice `REPLY_MAX` and slack, room for any store answer framed as RESP before it is judged against `REPLY_MAX`. |
| KV front matching keys | Capacity | `KEYS_MAX` | modules/common/kv_front_core.rs | — | Derived as `REPLY_RENDER_MAX - 64`: the keys a `KEYS` or `SCAN … MATCH` keeps, framed. Past it the command answers 400 `ERR the keys do not fit one reply: use SCAN with MATCH`, never a cut list. |
| KV front target | Shape | `TARGET_MAX` | modules/app/kv_front/mod.rs | 64 | A longer target is refused 413; any non-empty one 400. |
| KV front requests held | Capacity | `SLOTS` | modules/app/kv_front/mod.rs | 4 | As the SQL front's: four collected or queued besides the one being performed; full, request records are left unread, or a request opening while one is still collecting is answered 503. |
| KV front marked request | Shape | `WORK_MAX` | modules/app/kv_front/mod.rs | — | Derived: `kv_large::mark_room(OP_BODY_MAX)`, the request as it goes out marked or rewritten, and each chunk exchange. |
| KV front expanded value | Shape | `EXPAND_MAX` | modules/app/kv_front/mod.rs | — | Derived: `REPLY_MAX`. A large value that expands past it is answered as the connector answers one (`ERR value too large`, 400), never cut. |
| KV front request envelope | Shape | `KV_ENV_MAX` | modules/app/kv_front/mod.rs | — | Derived: envelope header, `MSG_KV_REQUEST` head and `WORK_MAX`. |
| KV front answer envelope | Shape | `KV_IN_MAX` | modules/app/kv_front/mod.rs | — | Derived: one channel frame behind the envelope header; every router answer fits. |
| RESP nesting | Semantic | `RESP_DEPTH_MAX` | modules/common/resp_core.rs | 8 | An array reply nested deeper never frames complete: `kv_front`, holding the whole reply, answers it 502 at once; `redis_client` reads until its reply buffer fills, then answers 502. |
| CDC subscriptions | Capacity | `SUBS` | modules/common/cdc_subscribe.rs | 4 | A further subscription is refused 503 until one ends. |
| Catalogue record | Shape | `RECORD_MAX` | modules/common/route_catalogue.rs | 4096 | A route or endpoint record (a WHR1 envelope, header and digest included) at most: Lattice's value ceiling, so a record is never chunked. A larger one is refused structurally before the store sees it (`413` at the front); a record must also fit one routed put (`KV_BODY_MAX`). |
| Catalogue key | Shape | `KEY_MAX` | modules/common/route_catalogue.rs | — | Derived: the policy key, the longest catalogue key: 72 bytes of fixed-width components (asserted; the endpoint key is 69, a declaration's 60, a status's 65, a stream head's 61). Every catalogue key sits under its 37-byte service prefix, so one watch on that prefix — well inside `watch_hub::WATCH_KEY_MAX` with its range end — covers a service's catalogue. |
| Catalogue page entries | Pacing | `PAGE_LIMIT` | modules/common/route_catalogue.rs | — | Typed `u32`, 8: entries one `KV_OP_RANGE_META` page asks for (a seal's read-back, a snapshot page, a garbage-collection marker listing); a page of eight holds eight small records or one of the largest within the worker's answer. A page that stops says `more`, and the next goes on after its last key. |
| Catalogue routes | Capacity | `ROUTES_MAX` | modules/common/route_catalogue.rs | 16 | Routes one generation carries (a service's ports by listener family), each in its own directory `r/<r u8>/`; a route index past it is not a catalogue key, a publication declaring more is refused, and a sealed manifest counting more does not decode. |
| Catalogue delete batch | Pacing | `DELETE_BATCH` | modules/common/route_catalogue.rs | 32 | Keys one garbage-collection delete names (listed keys-only, a batch at a time); a larger generation goes in several batches, its staging marker deleted last, so an interrupted pass leaves a marker the next pass finds. |
| Catalogue changes window | Pacing | `CHANGES_LIMIT` | modules/common/route_catalogue.rs | 64 | Changes one `KV_OP_SCAN_VERSIONS` window of the front's `changes` call asks for, at least a delete batch so one revision of the catalogue's own writes always fits; a window the store does not answer whole, or whose changes do not fit the page, is halved until it does, and one revision past it is `413`. |
| Catalogue request body | Shape | `BODY_MAX` | modules/common/route_catalogue.rs | — | Derived: the machines' request buffer, a put of the largest record with its key (asserted to hold a full delete batch too); what is sent is bounded by `KV_BODY_MAX`. |
| Catalogue routed put | Shape | `KV_BODY_MAX` | modules/common/route_catalogue.rs | — | Derived as 4122: the router's 4,160-byte request ingress (`wire::KV_REQUEST_PAYLOAD_MAX`) less the 3-byte envelope and the 35-byte command head it re-heads a request with (the module shell asserts it against `wire.rs`). The router discards a larger request unanswered, so a put over it is refused before it is sent: an endpoint record over 4,034 bytes, a route record over 4,048 (`413` at the front). Asserted to hold a full delete batch. |
| Catalogue snapshot token | Shape | `TOKEN_MAX` | modules/common/route_catalogue.rs | — | Derived: the revision, the count, the digest chain and the last key (118 bytes at `KEY_MAX`); a malformed continuation, or one whose revision is not the `at` asked for, is refused (`400` at the front). |
| Garbage-collection markers | Capacity | `GC_MARKERS` | modules/common/route_catalogue.rs | 64 | Generations one pass reclaims at most: the marker listing stops once this many are doomed, and the rest wait for the next pass, which lists from the start, so none is skipped. |
| Catalogue front target | Shape | `TARGET_MAX` | modules/common/route_catalogue_front.rs | — | Derived: `/rc/`, two 32-digit hex identities and the verb (79 bytes); longer is `413`. |
| Catalogue front meta | Shape | `META_MAX` | modules/common/route_catalogue_front.rs | 512 | A request's meta at most; longer is `413`. |
| Publication item | Shape | `ITEM_MAX` | modules/common/route_catalogue_front.rs | — | Derived: the kind, the route, the 16-byte id and the largest envelope (4,114 bytes), the request-body credit granted per item; an inline HEAD item over it is `413`. |
| Catalogue front answer meta | Shape | `RESP_META` | modules/common/route_catalogue_front.rs | 512 | An answer's meta: asserted to hold the content type and a snapshot page's `revision`, `more` and a hex continuation at `TOKEN_MAX`, so no field is ever dropped. |
| Catalogue front page | Shape | `PAGE_MAX` | modules/common/route_catalogue_front.rs | — | Derived as 7659: an exchange record less its head and `RESP_META`, the snapshot page one answer carries (asserted to hold the largest record with its key and lengths, and an inline publication item). A page is also capped by the requester's response credit: one that fills stops after its last whole record and continues from it, never cut; a credit too small for one record is `413`. |
| Catalogue front store answer | Shape | `KV_IN_MAX` | modules/app/route_catalogue_front/mod.rs | — | Derived: one channel frame behind the envelope header; every router answer fits. |
| Catalogue front store request | Shape | `KV_OUT_MAX` | modules/app/route_catalogue_front/mod.rs | — | Derived: the envelope header, the `MSG_KV_REQUEST` head and `route_catalogue::KV_BODY_MAX`, the largest body the machines send. |
| CDC subscription prefix | Shape | `PREFIX_MAX` | modules/common/cdc_subscribe.rs | 256 | `cdc_pump`'s keyrange bound: a longer prefix makes the target past `TARGET_MAX`, refused 413. |
| CDC subscription target | Shape | `TARGET_MAX` | modules/common/cdc_subscribe.rs | — | Derived: `/cdc/` and `PREFIX_MAX` in hex (517 bytes); longer is refused 413. |
| CDC subscription meta | Shape | `META_MAX` | modules/common/cdc_subscribe.rs | 256 | A larger request meta is refused 413. |
| CDC subscription answer meta | Shape | `RESP_META_MAX` | modules/common/cdc_subscribe.rs | — | Derived: the `revision` field with a 20-digit value, the most an open subscription's HEAD carries. |
| CDC feed page request | Pacing | `PAGE_LIMIT` | modules/common/cdc_subscribe.rs | — | 16 changes per feed read (`cdc_pump`'s default); a window past one page is narrowed until it fits, a single revision past it walked page by page. |
| CDC staged page entries | Capacity | `PAGE_ENTRIES` | modules/common/cdc_subscribe.rs | 16 | The page limit: a page answering more is a failed read (retried, then `FAILED`). |
| CDC staged page | Shape | `PAGE_MAX` | modules/common/cdc_subscribe.rs | — | Derived: `KV_RESPONSE_BODY_MAX`, one whole answer body. |
| CDC owed records | Capacity | `OWED_MAX` | modules/common/cdc_subscribe.rs | — | Derived: a terminal per subscription and one refusal; request reading stops while it could not all be placed (backpressure), so none is dropped. |
| CDC feed read | Shape | `KV_FRAME_MAX` | modules/common/cdc_subscribe.rs | — | Derived: the envelope, the request head and two prefix-long span bounds with the window. |
| CDC read failures | Pacing | `WEDGE_BUDGET` | modules/common/cdc_subscribe.rs | — | 16 consecutive failed feed reads end the subscription: 502 before it opened, ABORT `FAILED` after. |
| CDC front answer envelope | Shape | `KV_IN_MAX` | modules/app/cdc_front/mod.rs | — | Derived: one channel frame behind the envelope header; every router answer fits. |
| CDC front records per step | Pacing | `RECORDS_PER_STEP` | modules/app/cdc_front/mod.rs | 16 | Records written per step; the rest go on the next step. |
| Exchange CLI target | Shape | `TARGET_MAX` | modules/app/exchange_cli/mod.rs | 128 | A longer `target` param refuses construction. |
| Exchange CLI headers | Shape | `HEADERS_MAX` | modules/app/exchange_cli/mod.rs | 256 | A longer `headers` param refuses construction. |
| Exchange CLI meta | Shape | `META_MAX` | modules/app/exchange_cli/mod.rs | — | Derived: `HEADERS_MAX`; every `name: value` line of the `headers` param costs at least its own bytes as a meta field. |
| Exchange CLI select | Shape | `SELECT_MAX` | modules/app/exchange_cli/mod.rs | 8 | A longer `select` param refuses construction. |
| Exchange CLI answer | Shape | `ANSWER_MAX` | modules/app/exchange_cli/mod.rs | 8192 | The response credit each request grants: a provider never sends more. |
| Exchange CLI line | Shape | `LINE_MAX` | modules/app/exchange_cli/mod.rs | — | Derived: a whole record in hex and its label; every line written fits. |
| Exchange CLI stdin request | Shape | `REQUEST_MAX` | modules/app/exchange_cli/mod.rs | — | Derived: `SELECT_MAX` + one whole exchange record; the longest framed stdin request reassembled. A longer one is skipped whole, answered `413 request too large` when it is this requester's, and the requests after it are still taken. |
| Exchange CLI stdin buffer | Capacity | `STREAM_MAX` | modules/app/exchange_cli/mod.rs | — | Derived: `REQUEST_MAX` and its 2-byte length; one request held while the rest of it arrives. |

## Relational and model execution

| Limit | Kind | Symbol | Source | Value | Exhaustion behaviour |
|---|---|---|---|---:|---|
| SQL text | Shape | `MAX_SQL_LEN` | modules/common/sql_core.rs | 4096 | Rejects larger statements. |
| Columns in SQL list | Shape | `MAX_LIST_COLS` | modules/common/sql_core.rs | 32 | Rejects wider statements. |
| Rows per INSERT | Shape | `MAX_INSERT_ROWS` | modules/common/sql_core.rs | 8 | Rejects a larger statement; batching is caller-managed. |
| Predicates | Shape | `MAX_PREDICATES` | modules/common/sql_core.rs | 4 | Rejects a more complex predicate. |
| IN values | Shape | `MAX_IN_VALUES` | modules/common/sql_core.rs | 16 | Rejects a longer list. |
| Schema columns | Shape | `MAX_COLUMNS` | modules/common/relational.rs | 64 | Rejects a wider schema. |
| Key columns | Shape | `MAX_KEY_COLUMNS` | modules/common/relational.rs | 8 | Rejects a wider key. |
| Text literal bytes | Shape | `MAX_TEXT_LEN` | modules/common/relational.rs | 120 | Rejects a larger literal. |
| Row bytes | Shape | `MAX_ROW_BYTES` | modules/common/relational.rs | 4096 | Rejects a larger row. |
| Foreign-key probes | Shape | `MAX_FK_PROBES` | modules/common/relational.rs | 2 | A write needing more referential probes is refused (`OutOfBounds`). |
| Sort rows | Capacity | `MAX_SORT_ROWS` | modules/app/relational_executor/mod.rs | 512 | Returns result-too-large; does not silently truncate. |
| Table indexes | Shape | `MAX_TABLE_INDEXES` | modules/app/relational_executor/mod.rs | 4 | `CREATE INDEX` refuses another one, as a write maintains every index it counts; a write to a table that has more is refused. |
| Executor queue depth | Capacity | `QUEUE_DEPTH` | modules/app/relational_executor/mod.rs | 4 | Returns busy. |
| SQL write page | Pacing | `WRITE_PAGE` | modules/app/relational_executor/mod.rs | — | Typed `u16`, value 32. Rows a DELETE, an UPDATE or a DROP reads at a time; they are written in as many transactions as they need. The statement goes on with the next page and is never refused for size. |
| SQL write page retries | Pacing | `MAX_PAGE_RETRIES` | modules/app/relational_executor/mod.rs | — | Typed `u8`, value 8. How often one statement reads a page again because another writer reached its rows first (past it the statement answers busy, with the rows of earlier pages written), and how often a SELECT starts over because the range map changed under its scan (past it the store's refusal is the answer). |
| SQL sessions with state | Capacity | `MAX_SESSIONS` | modules/app/relational_executor/mod.rs | 16 | Connection slots of one connector whose `autocommit` setting is held, as many as a connector has; `SET autocommit` on a slot past them is refused. |
| Aggregate items | Shape | `MAX_AGG_ITEMS` | modules/app/relational_executor/mod.rs | 8 | Rejects a wider aggregate. |
| Aggregate groups | Capacity | `MAX_GROUPS` | modules/app/relational_executor/mod.rs | 32 | Returns result-too-large. |
| Model id bytes | Shape | `MAX_MODEL_ID_LEN` | modules/common/models.rs | 48 | Rejects a longer identifier. |
| Document index value | Shape | `MAX_DOC_INDEX_VALUE_LEN` | modules/common/models.rs | 256 | Rejects a larger indexed value. |
| Wide-column clustering columns | Shape | `MAX_CLUSTERING_COLUMNS` | modules/common/models.rs | — | Derived from `MAX_KEY_COLUMNS` (8); rejects a wider clustering key. |
| Graph vertex id | Shape | `MAX_VERTEX_ID_LEN` | modules/common/models.rs | 32 | Rejects a longer id. |
| Synchronous graph indexes | Shape | `MAX_GRAPH_SYNC_INDEXES` | modules/common/models.rs | 4 | An edge write declaring more indexes is refused; nothing is deferred. |
| Search term bytes | Shape | `MAX_TERM_LEN` | modules/common/models.rs | 48 | Rejects a longer term. |
| Document tree depth | Shape | `MAX_DEPTH` | modules/common/doc_tree.rs | 32 | Rejects a document (or edit result) nesting deeper. |
| Document path segments | Shape | `MAX_PATH_SEGMENTS` | modules/common/doc_tree.rs | 32 | Rejects a longer path. |
| Document identifier value | Shape | `MAX_IDENTIFIER_LEN` | modules/common/doc_tree.rs | 48 | Rejects a longer identifier value (`MAX_MODEL_ID_LEN`). |
| Decimal literal | Shape | `MAX_DECIMAL_TEXT` | modules/common/doc_tree.rs | 64 | Rejects a longer decimal literal. |
| Decimal exponent | Shape | `MAX_DECIMAL_EXPONENT` | modules/common/doc_tree.rs | 9999 | Rejects a literal stating a larger exponent. |
| Collection name | Shape | `MAX_NAME_LEN` | modules/common/doc_catalog.rs | 64 | Rejects a longer name. |
| Paths per index | Shape | `MAX_INDEX_PATHS` | modules/common/doc_catalog.rs | 8 | Refuses the index. |
| Index entry values | Shape | `MAX_INDEX_VALUES` | modules/common/doc_ops.rs | 256 | A document whose values do not fit its entry is refused as not indexable (`models::MAX_DOC_INDEX_VALUE_LEN`). |
| Number key digits | Semantic | `MAX_KEY_DIGITS` | modules/common/doc_tree.rs | 64 | Longer exact expansions (binary64 only) are marked, not rounded: the key stays exact. |
| Field element spelling | Shape | `ELEMENT_TEXT` | modules/common/doc_render.rs | 1024 | One field-set element spelled for a dialect (a keyed element's key as JSON, a set element's value); past it the spelling answers Overflow. Kubernetes' longest key value is a 253-byte name. |
| Mongo dropIndexes names | Capacity | `DROP_NAMES` | modules/app/doc_edge_anchor/mod.rs | 16 | `*` drops at most this many per command. |
| Collection descriptor | Shape | `MAX_DESCRIPTOR_LEN` | modules/common/doc_catalog.rs | 2048 | Rejects a larger descriptor. |
| Document request | Shape | `DOC_REQUEST_MAX` | modules/common/doc_exec.rs | 8189 | One channel frame (8192, also a cross-core slot) less the envelope header: nothing larger crosses an edge. Refuses the request as malformed. |
| Document response | Shape | `DOC_RESPONSE_MAX` | modules/common/doc_exec.rs | 8189 | One frame, as a request. A list answers what fits and a continuation; one document past it answers too-large. |
| Writer (manager) name | Shape | `MAX_MANAGER_LEN` | modules/common/doc_exec.rs | 128 | Refuses the request as malformed. |
| Scope label | Shape | `MAX_SCOPE_LEN` | modules/common/doc_exec.rs | 64 | Refuses the request as malformed; an ownership entry holds it in a byte-length (Kubernetes subresources are short names). |
| Documents per insert | Shape | `MAX_INSERT_DOCS` | modules/common/doc_exec.rs | 64 | Refuses the request as malformed. |
| Filter nesting | Shape | `MAX_FILTER_DEPTH` | modules/common/doc_exec.rs | 16 | Refuses the filter as malformed. |
| Filter nodes | Shape | `MAX_FILTER_NODES` | modules/common/doc_exec.rs | 128 | Refuses the filter as malformed. |
| Mutations per update | Shape | `MAX_MUTATIONS` | modules/common/doc_exec.rs | 32 | Refuses the request as malformed. |
| Projection paths | Shape | `MAX_PROJECTION_PATHS` | modules/common/doc_exec.rs | 32 | Refuses the projection as malformed. |
| Continuation key | Shape | `MAX_CONTINUE_KEY` | modules/common/doc_exec.rs | 256 | The executor cannot mint a longer one (keys are shorter); a longer one is refused. |
| Document executor queue | Capacity | `QUEUE_DEPTH` | modules/app/document_executor/mod.rs | 4 | Answers busy. |
| Uploads in parts | Capacity | `UPLOADS_MAX` | modules/common/doc_upload.rs | 4 | Document requests put together at once, each in a buffer of `REQUEST_MAX` (the dialect: `JSON_MAX`). One more is answered busy and its parts are passed over. |
| Upload stall | Pacing | `UPLOAD_STALL_MS` | modules/common/doc_upload.rs | — | Typed `u64`, value 10000. An upload without a part for this long (ms) is answered timed out, and its buffer is free. |
| Document record | Shape | `MAX_RECORD` | modules/app/document_executor/mod.rs | — | Derived: what one answer carries whole (`RESPONSE_MAX` less framing and a stamped revision); a larger document answers too-large. A record over one data chunk is stored as a chunk tree. |
| Document request | Shape | `REQUEST_MAX` | modules/app/document_executor/mod.rs | — | Derived: one channel frame (`DOC_REQUEST_MAX`); in the big build (`document_executor_big`) `MAX_DOCUMENT` and 64 KiB of framing, arriving as `wire::MSG_PART` parts. A larger request answers too-large from its first part. |
| Document answer | Shape | `RESPONSE_MAX` | modules/app/document_executor/mod.rs | — | Derived as `REQUEST_MAX`, from `DOC_RESPONSE_MAX`; an answer past one frame leaves as parts. |
| Big-build document policy | Shape | `MAX_DOCUMENT` | modules/app/document_executor/mod.rs | 1572864 | The Kubernetes object bound (etcd's 1.5 MiB), decided for the big build; its buffers are one heap arena sized from it at load. |
| Document id value | Shape | `ID_VALUE_MAX` | modules/app/document_executor/mod.rs | — | Derived: an id value is at most its key (`MAX_DOCUMENT_ID_KEY`) plus 4 bytes of framing per component (each at least 3 key bytes) and an array head, so three times the key bound. |
| Document KV key | Shape | `KEY_MAX` | modules/app/document_executor/mod.rs | — | Derived as the keyspace prefix and `DOCUMENT_KEY_MAX_LEN` (the longer of a data key and an index entry key); a longer id or shard value is refused before a key is built. |
| Document edit buffer | Shape | `DOC_BUF` | modules/app/document_executor/mod.rs | 16384 | An edit whose result does not fit answers too-large. The big build's is `MAX_RECORD` and 64 KiB of slack. |
| Document scan page | Pacing | `SCAN_PAGE` | modules/app/document_executor/mod.rs | 16 | Lists, filtered updates and drops read further pages. |
| Watch candidates | Semantic | `WATCH_CANDIDATES` | modules/app/document_executor/mod.rs | 256 | A watch answers at most the changes of this many versions (whole revisions), and says more remain. |
| Watch scan page | Pacing | `WATCH_PAGE` | modules/app/document_executor/mod.rs | 64 | A watch pass reads further pages. |
| Document-wire sessions | Capacity | `MAX_CONNS` | modules/app/doc_wire_anchor/mod.rs | 8 | Refuses excess accepts. |
| Document-wire request frame | Shape | `RECV_BUF` | modules/app/doc_wire_anchor/mod.rs | — | Derived as one `DOC_REQUEST_MAX` frame and the net frame that completes it; the anchor stops reading the network while a session lacks room for one more. A longer request streams to the executor as parts. |
| Document-wire frame | Shape | `WIRE_FRAME_MAX` | modules/app/doc_wire_anchor/mod.rs | 16777216 | MongoDB's message bound: the largest frame the wire streams; the executor refuses what its build does not take. A longer length prefix closes the session. |
| JSON document message | Shape | `JSON_MAX` | modules/app/doc_json_dialect/mod.rs | — | Derived: one channel frame; in the big build (`doc_json_dialect_big`) `MAX_DOCUMENT` and 64 KiB of the rest of the message, crossing as `wire::MSG_PART` parts. A longer request answers too-large from its first part. |
| JSON dialect document policy | Shape | `MAX_DOCUMENT` | modules/app/doc_json_dialect/mod.rs | 1572864 | The big build's: the executor big twin's bound (the decided Kubernetes object bound). |
| JSON dialect schema | Shape | `DOC_SCHEMA_MAX` | modules/app/doc_json_dialect/mod.rs | 4096 | A longer `schema` param: every request is refused (invalid) rather than served by half a schema. |
| JSON dialect list keys | Shape | `PATCH_KEYS_MAX` | modules/app/doc_json_dialect/mod.rs | 1024 | A longer `patch_keys` param: refused as the schema is. |
| JSON dialect id paths | Shape | `ID_PATHS_MAX` | modules/app/doc_json_dialect/mod.rs | 1024 | The `id_paths` param: the default paths and the collections that read theirs elsewhere (Kubernetes' cluster-scoped kinds, by name alone). Longer: refused as the schema is. |
| JSON dialect revision path | Shape | `RV_PATH_MAX` | modules/app/doc_json_dialect/mod.rs | 64 | A longer `rv_path` param: refused as the schema is. |
| JSON dialect compound id | Shape | `MAX_ID_PATHS` | modules/app/doc_json_dialect/mod.rs | 4 | An id read from more paths: every write refused (invalid). |
| JSON dialect table columns | Shape | `TABLE_MAX` | modules/app/doc_json_dialect/mod.rs | 4096 | A longer `table` param: refused as the schema is. |
| JSON dialect continuation | Shape | `CONTINUE_MAX` | modules/app/doc_json_dialect/mod.rs | 1024 | A longer continuation (as the executor stated it) is refused as malformed. |
| JSON dialect followed watches | Capacity | `MAX_SESSIONS` | modules/app/doc_json_dialect/mod.rs | 16 | A further `J_FLAG_FOLLOW` is answered busy. |
| JSON dialect followed request | Shape | `SESSION_REQ_MAX` | modules/app/doc_json_dialect/mod.rs | 1024 | A longer followed watch request is answered too-large. |
| Document-wire answers queued | Capacity | `SEND_BUF` | modules/app/doc_wire_anchor/mod.rs | — | Derived as one `DOC_RESPONSE_MAX` frame; a client that does not read its answers is closed. |
| Document-wire net chunk | Pacing | `NET_CHUNK` | modules/app/doc_wire_anchor/mod.rs | — | Derived: what one channel frame holds beside the connection id (`wire::FRAME_PAYLOAD_MAX` − 2), the frame `net_out` declares as its `max_record`; answers leave in chunks of this size. |
| Lost compare-and-set retries | Semantic | `MAX_CAS_RETRIES` | modules/app/document_executor/mod.rs | 3 | Answers conflict; the client retries. |
| Followed watches | Capacity | `MAX_FOLLOWS` | modules/app/document_executor/mod.rs | 16 | A further `FLAG_FOLLOW` is answered busy; a pull watch still serves. |
| Followed watch request | Shape | `FOLLOW_REQ_MAX` | modules/app/document_executor/mod.rs | 1024 | A longer watch request cannot be followed: answered too-large. |
| KV request payload | Shape | `KV_REQUEST_PAYLOAD_MAX` | modules/common/wire.rs | 4160 | The router carries no larger request; an executor refuses a transaction past it (a document insert batch is one) as too-large. |

The SQL surface is a bounded relational subset, not SQLite: there is no SQLite
file/API compatibility, full grammar, arbitrary expressions, triggers, views,
PRAGMAs or cost-based planner, and a SELECT joins at most once (an inner
equi-join, its outer side buffered up to `MAX_JOIN_ROWS`). It suits a bounded
embedded relational/KV profile, such as one Loam composes around these
primitives, not a drop-in database.

## Identity and tenancy

| Limit | Kind | Symbol | Source | Value | Exhaustion behaviour |
|---|---|---|---|---:|---|
| Principals | Capacity | `MAX_PRINCIPALS` | modules/common/auth_table.rs | 64 | Rejects another principal. |
| Principal name bytes | Shape | `PRINCIPAL_NAME_MAX` | modules/common/auth_table.rs | 32 | Rejects a longer name. |
| Credential bytes | Shape | `CRED_MAX` | modules/common/auth_table.rs | 96 | Rejects a larger credential representation. |
| Tenant quota buckets | Capacity | `MAX_TENANTS` | modules/common/quota_bucket.rs | 64 | Tenants with requests still counting against their rate at once. One more is refused `KV_RESULT_QUOTA` (retryable) until another's have drained. Unused without the router's `tenant_rate`. |

These are per module instance. Multi-tenant scale needs sharding/composition;
raising them blindly increases fixed memory in every instance.

## Pacing bounds

These do not refuse a finite workload, but determine latency and throughput,
and are what performance tests measure: disk flush 32 records/step, disk compaction 32,
version scan 2 run blocks/step, watch replay 32, backup 24, CDC 16, index
backfill 16, range copy 16, SQL scan 64, SQL delete 32, and lease revoke 32. A pacing loop that cannot be rescheduled
is a correctness bug, not merely a performance issue.

## Test-only fault injection

Not a bound, and never set in a shipped graph: `kv_state_worker_store`'s
`fault_read_eagain_every: N` param (id 20, default 0 = off) makes one store
step in N busy — from that worker step to its next, every read the provider
is asked (`GET`, `HEAD`, `RANGE_GET`, `LIST`, `CHANGES`), by any module, answers `RETRY` with nothing moved: a board
store whose device is taken by a write, reproduced on Linux
(`store_provider::Fault`). `N = 1` is refused (every step busy). Enabled,
the worker logs `[kvw] FAULT INJECTION ON (test only)` at construction and
counts injected waits on its store heartbeat (`fault=`).
`fault_busy_reaches_store: 1` (id 21) moves a busy step from dispatch into
the store itself (every store op a read applies answers `KV_RESULT_INTERNAL`
with the backend busy, as the worker's store does while its device makes it
wait), so the provider's own read paths must answer `RETRY`.
`fault_log_hold_ms: N` (id 22, default 0 = off) keeps the log pending N
ms after every single-store write, so another caller's write lands
between a write and its re-ask.
`fault_slow_write_ms: M` (id 23, any state worker; default 0 = off) is a slow
device: one write command in `fault_slow_write_every` (id 24, default 1)
waits M ms at the head of the command channel before it is applied, so a
write slower than the router's in-flight deadline proves it is kept in
flight (the worker's `MSG_KV_WORKING`) rather than answered fail-closed.
`tools/ci/no_fault_injection.sh` fails CI if any tracked graph outside
`tests/` sets any of them.

## Composition and scaling consequences

- Single-node log mode avoids inter-node transport and consensus latency but
  retains Lattice shape/query limits. A full Clustor group adds replication and
  failover; it is not a capacity multiplier because every replica stores the
  same partition.
- Scale beyond three nodes by creating partition groups and distributing ranges
  among them. `MAX_REPLICAS=5` is the Lattice placement ceiling and Clustor
  permits seven node ids, but larger replica groups primarily add quorum cost.
  Horizontal capacity comes from more groups. The router's two partition ports
  (lifted for keyed traffic by `partition_fanout` and `partition_demux`, kept
  for lifecycle operations and transaction participants) and the 64-range map
  are the first explicit control-plane constraints.
- On the replicated write path each entry meets Clustor's 2048-byte WAL-entry
  body: a command is at most `wire::CONSENSUS_PROPOSAL_BODY_MAX` (2040), and a
  value past one data chunk travels as chunks of at most `kv_chunks::CHUNK_MAX`
  (1970) under a manifest, each one entry.
- Lattice's 8164-byte app-snapshot body binds: a memory store whose encoded
  state exceeds it refuses the snapshot (counted, logged once as
  `[kvw] snap body over budget`) and is recovered by WAL replay; a disk store
  answers with a marker, its runs being the snapshot.
- Fluxor gives a module 16 ports per direction (the port byte's 4-bit field)
  and target-wide resource tables. Module composition can multiply a
  per-instance table, but it consumes ports, modules, channels, memory, and
  target-wide sockets; those must be sized as one deployment envelope.
- No scan or result is unbounded. SQL sort/group buffers, wide-row pages,
  vector top-k, time-series buckets, protocol send buffers, and client page
  sizes each impose a first binder, and each refuses with result-too-large or
  pages with a cursor rather than truncate.

## Known gaps

1. Lifecycle operations and transaction participants address at most the
   router's two partition ports.
2. A memory store's snapshot is one 8164-byte body; a larger state relies on
   WAL replay.
3. Limit discovery, pagination and retry signalling differ per protocol:
   CQL has no paging state, Mongo cursors are four per anchor, and several
   anchors take narrower keys, results or connections than the core.
4. The metrics surface has no OpenTelemetry (OTLP) ingest and no retention or
   cardinality controls.

## Maintenance contract

The `fluxor ci` limit-register gate checks every machine-checked row's value
against its source and, with `limit_register_coverage = "fail"` in
`fluxor.toml`, fails on any ceiling-shaped constant in a register-named file
that is neither registered nor exempt: a name starting `MAX_` or ending in a
capacity word, or any constant sizing a fixed array of records. A bound in a
file the register does not name, and every truncation, eviction or fallback,
remain review obligations: each is a register change or a documented pacing
exemption.

## Module-internal bounds

These are the per-module buffers, capacities, and pacing budgets the
modules declare. They bound one module's own frames, tables, and
work-per-step rather than a deployment-visible guarantee, but the gate
checks them for the same reason: a ceiling in source and absent here is
a defect. A constant that is not a bare `usize` integer (a typed or
derived one) carries `—` and is reviewed for presence, not integer-
checked.

### Module frame, scratch, and shape bounds

| Limit | Kind | Symbol | Source | Value | Exhaustion behaviour |
|---|---|---|---|---:|---|
| Agg Key Max | Shape | `AGG_KEY_MAX` | modules/app/relational_executor/mod.rs | 48 | A GROUP BY value whose canonical encoding exceeds 48 bytes answers result-too-large. |
| Catalog Name Key Max | Shape | `CATALOG_NAME_KEY_MAX` | modules/common/relational.rs | — | Derived: a 5-byte head and a `MAX_NAME_LEN` name; every legal name's catalog key fits. |
| Cdc Envelope Max | Shape | `CDC_ENVELOPE_MAX` | modules/common/cdc_wire.rs | — | Per-module frame/scratch buffer; an over-budget frame is refused, never truncated. |
| Disk Batch Max | Shape | `DISK_BATCH_MAX` | modules/common/kv_store.rs | — | Per-module frame/scratch buffer; an over-budget frame is refused, never truncated. |
| Key Max | Shape | `KEY_MAX` | modules/app/model_edge_anchor/mod.rs | 512 | Rejects an input longer than this bound. |
| Key Max | Shape | `KEY_MAX` | modules/app/prometheus_edge_anchor/mod.rs | 512 | Rejects an input longer than this bound. |
| Key Max | Shape | `KEY_MAX` | modules/app/wide_edge_anchor/mod.rs | 512 | Rejects an input longer than this bound. |
| Max Cached Name | Shape | `MAX_CACHED_NAME` | modules/app/relational_executor/mod.rs | 64 | Longest table name the SELECT name cache holds; a longer name is looked up in the catalog each time, never refused. |
| Max Decimal Precision | Shape | `MAX_DECIMAL_PRECISION` | modules/common/relational.rs | — | Maximum NUMERIC/DECIMAL precision; a wider declaration is rejected. |
| Max Index Value Len | Shape | `MAX_INDEX_VALUE_LEN` | modules/common/db_ops.rs | 256 | Rejects an input longer than this bound. |
| Max Kv Key | Shape | `MAX_KV_KEY` | modules/app/relational_executor/mod.rs | — | Derived: the keyspace prefix and the wider of a primary-key composite and a catalog name key; the longest key the executor builds. |
| Max Name Len | Shape | `MAX_NAME_LEN` | modules/common/relational.rs | 64 | Rejects an input longer than this bound. |
| Max Ordered Value Len | Shape | `MAX_ORDERED_VALUE_LEN` | modules/common/relational.rs | — | Derived: the order-preserving encoding of the widest value (escaped text doubles); every legal value fits. |
| Max Plain Value Len | Shape | `MAX_PLAIN_VALUE_LEN` | modules/common/relational.rs | — | Rejects an input longer than this bound. |
| Max Primary Key Len | Shape | `MAX_PRIMARY_KEY_LEN` | modules/common/db_ops.rs | — | Rejects an input longer than this bound. |
| Max Probe Key Len | Shape | `MAX_PROBE_KEY_LEN` | modules/common/relational.rs | — | Rejects an input longer than this bound. |
| Max Record Len | Shape | `MAX_RECORD_LEN` | modules/common/disk_store.rs | — | Per-module frame/scratch buffer; an over-budget frame is refused, never truncated. |
| Max Split Key Len | Shape | `MAX_SPLIT_KEY_LEN` | modules/common/range_lifecycle.rs | — | Rejects an input longer than this bound. |
| Max Wire Version | Shape | `MAX_WIRE_VERSION` | modules/common/doc_server_codec.rs | — | The wire version advertised in `hello`; nothing is checked against it. |
| Password Max | Shape | `PASSWORD_MAX` | modules/app/mysql_edge_anchor/mod.rs | 64 | A longer `password` param refuses the anchor at construction (logged): a truncated secret would admit anyone knowing only its prefix. |
| Password Max | Shape | `PASSWORD_MAX` | modules/app/pg_edge_anchor/mod.rs | 64 | A longer `password` param refuses the anchor at construction (logged): a truncated secret would admit anyone knowing only its prefix. |
| Recv Buf Size | Shape | `RECV_BUF_SIZE` | modules/app/etcd_edge_anchor/mod.rs | 20489 | One maximal HTTP/2 frame (16384 + 9) and the next frame's start; a larger frame or an overflow is GOAWAY (PROTOCOL_ERROR) and close. |
| Recv Buf Size | Shape | `RECV_BUF_SIZE` | modules/app/lattice_data_anchor/mod.rs | — | Per-module frame/scratch buffer; an over-budget frame is refused, never truncated. |
| Recv Buf Size | Shape | `RECV_BUF_SIZE` | modules/app/lattice_data_client/mod.rs | — | Per-module frame/scratch buffer; an over-budget frame is refused, never truncated. |
| Recv Buf Size | Shape | `RECV_BUF_SIZE` | modules/app/memcached_stream_anchor/mod.rs | — | Derived as `kv_large::VALUE_MAX + 1024`: a storage command with a value at the bound arrives whole. A storage command declaring a larger value answers `SERVER_ERROR object too large for cache` and its data block is dropped as it arrives (the connection keeps answering); any other request that does not fit answers `SERVER_ERROR receive buffer full` and the connection is closed. |
| Recv Buf Size | Shape | `RECV_BUF_SIZE` | modules/app/redis_edge_anchor/mod.rs | — | Derived as `kv_large::VALUE_MAX + 1024`: a command with a value at the bound arrives whole. A command that does not fit it answers `-ERR receive buffer full` and the connection is closed. |
| Requirepass Max | Shape | `REQUIREPASS_MAX` | modules/app/redis_edge_anchor/mod.rs | 128 | A longer `requirepass` param refuses the anchor at construction (logged): a truncated secret would admit anyone knowing only its prefix. |
| Scratch Buf Size | Shape | `SCRATCH_BUF_SIZE` | modules/app/etcd_edge_anchor/mod.rs | — | Per-module frame/scratch buffer; an over-budget frame is refused, never truncated. |
| Scratch Buf Size | Shape | `SCRATCH_BUF_SIZE` | modules/app/kv_request_router/mod.rs | — | Derived as `wire::KV_REQUEST_PAYLOAD_MAX`: the largest request taken; a longer envelope is discarded whole by its ingress inbox (counted), unanswered. |
| Scratch Buf Size | Shape | `SCRATCH_BUF_SIZE` | modules/app/lattice_data_anchor/mod.rs | — | Per-module frame/scratch buffer; an over-budget frame is refused, never truncated. |
| Scratch Buf Size | Shape | `SCRATCH_BUF_SIZE` | modules/app/lattice_data_client/mod.rs | — | Per-module frame/scratch buffer; an over-budget frame is refused, never truncated. |
| Scratch Buf Size | Shape | `SCRATCH_BUF_SIZE` | modules/app/lease_manager/mod.rs | 4096 | Per-module frame/scratch buffer; an over-budget frame is refused, never truncated. |
| Scratch Buf Size | Shape | `SCRATCH_BUF_SIZE` | modules/app/memcached_stream_anchor/mod.rs | — | Per-module frame/scratch buffer; an over-budget frame is refused, never truncated. |
| Scratch Buf Size | Shape | `SCRATCH_BUF_SIZE` | modules/app/redis_edge_anchor/mod.rs | — | Per-module frame/scratch buffer; an over-budget frame is refused, never truncated. |
| Scratch Buf Size | Shape | `SCRATCH_BUF_SIZE` | modules/app/ttl_scheduler/mod.rs | 4096 | Per-module frame/scratch buffer; an over-budget frame is refused, never truncated. |
| Scratch Buf Size | Shape | `SCRATCH_BUF_SIZE` | modules/app/watch_fanout/mod.rs | 8832 | Per-module frame/scratch buffer; an over-budget frame is refused, never truncated. |
| Registry scratch | Shape | `SCRATCH_BUF_SIZE` | modules/app/watch_registry/mod.rs | 8832 | The registry's envelope buffer: a watch event behind its watch id; an over-budget frame is refused, never truncated. |
| Send Buf Size | Shape | `SEND_BUF_SIZE` | modules/app/etcd_edge_anchor/mod.rs | 32768 | A response that does not fit is answered gRPC RESOURCE_EXHAUSTED (8), never split. |
| Send Buf Size | Shape | `SEND_BUF_SIZE` | modules/app/lattice_data_anchor/mod.rs | — | Per-module frame/scratch buffer; an over-budget frame is refused, never truncated. |
| Send Buf Size | Shape | `SEND_BUF_SIZE` | modules/app/memcached_stream_anchor/mod.rs | 4096 | Bytes one NET send carries, a frame the net channel can always take whole; a longer reply leaves through it in pieces, in order, never cut. |
| Send Buf Size | Shape | `SEND_BUF_SIZE` | modules/app/redis_edge_anchor/mod.rs | 4096 | A reply waits in the reorder arena until it fits; one longer than it leaves through it in pieces, head first, never dropped. |
| Store Id Max | Shape | `STORE_ID_MAX` | modules/common/fs_run_storage.rs | — | Typed `u8`, 9: the highest `store_id` the Linux layout names (`kv1/`…`kv9/`); a higher one refuses construction. |
| Ts Request Size | Shape | `TS_REQUEST_SIZE` | modules/app/kv_state_worker/mod.rs | — | Commit timestamps one lease asks the allocator for (it may grant fewer), asked when fewer than `TS_LOW_WATER` remain. |
| Watch Export Max | Shape | `WATCH_EXPORT_MAX` | modules/common/watch_hub.rs | — | Per-module frame/scratch buffer; an over-budget frame is refused, never truncated. |
| Wide Schema Max | Shape | `WIDE_SCHEMA_MAX` | modules/common/cql_server_codec.rs | — | Per-module frame/scratch buffer; an over-budget frame is refused, never truncated. |

### Module capacities

| Limit | Kind | Symbol | Source | Value | Exhaustion behaviour |
|---|---|---|---|---:|---|
| Max Cols | Capacity | `MAX_COLS` | modules/app/pg_edge_anchor/mod.rs | 32 | Columns per row the Postgres codec encodes; a wider row is refused. |
| Max Edge Plan Entries | Capacity | `MAX_EDGE_PLAN_ENTRIES` | modules/common/models.rs | — | Derived: two adjacency entries and `MAX_GRAPH_SYNC_INDEXES` index entries; the refusal happens at that bound. |
| Max Groups | Capacity | `MAX_GROUPS` | modules/common/tsquery_core.rs | 128 | The contract ceiling consumers size against; the core does not check it (`TooManyGroups` is never returned), and the anchor's `MAX_SERIES_Q` binds first. |
| Max Join Rows | Capacity | `MAX_JOIN_ROWS` | modules/app/relational_executor/mod.rs | 128 | Rows materialised for a join side; a larger join is refused. |
| Max Series | Capacity | `MAX_SERIES` | modules/common/tsquery_core.rs | 256 | The contract ceiling consumers size against; the core does not check it (`TooManySeries` is never returned), and the anchor's `MAX_SERIES_Q` binds first. |
| Max Txn Slots | Capacity | `MAX_TXN_SLOTS` | modules/app/relational_executor/mod.rs | 2 | Concurrent coordinator transactions; a further BEGIN is refused. |
| Redis pub/sub sessions | Capacity | `PS_MAX` | modules/app/redis_edge_anchor/mod.rs | 64 | Pub/sub sessions the anchor fronts, one per subscribing connection (equal to `MAX_CONNS`); a SUBSCRIBE finding none free answers `-ERR no pub/sub session is free; try again later` and leaves the connection out of subscriber mode, and its next SUBSCRIBE tries again. |
| Router refusal body | Shape | `REJECT_BODY_MAX` | modules/app/kv_request_router/mod.rs | 4 | Longest body a router refusal carries (the cross-domain redirect's domain id); every other refusal is empty. |
| Scan Cursor Provider Max | Capacity | `SCAN_CURSOR_PROVIDER_MAX` | modules/common/partition_map.rs | — | Rejects work beyond this count. |
| SQL transaction body | Shape | `KV_BODY_MAX` | modules/common/kv_txn.rs | 4142 | What one KV request carries: a statement or an open transaction whose writes do not fit is refused when the row that overflows it arrives, and writes nothing. |
| SQL transaction writes | Shape | `REGION_MAX` | modules/common/kv_txn.rs | — | Derived: `KV_BODY_MAX` less the body's three counts. |

### Module pacing budgets

| Limit | Kind | Symbol | Source | Value | Exhaustion behaviour |
|---|---|---|---|---:|---|
| Disk Compact Step Cap | Pacing | `DISK_COMPACT_STEP_CAP` | modules/common/kv_store.rs | — | Compaction steps one cycle may take; past it the cycle fails closed as a provider bug. |
| Disk Fence Stall | Pacing | `DISK_FENCE_STALL_MS` | modules/app/kv_state_worker/mod.rs | — | Milliseconds (2 s) a disk fence (snapshot, install, compaction) may keep writes waiting before it is aborted and retried; writes are never starved. |
| Disk Hard Fault Budget | Pacing | `DISK_HARD_FAULT_BUDGET` | modules/app/kv_state_worker/mod.rs | — | Hard flush or compaction faults retried before the store quarantines; a recovery fault quarantines at once. |
| Max Per Sweep | Pacing | `MAX_PER_SWEEP` | modules/app/kv_request_router/mod.rs | 32 | Bounds work per step; a step that hits the bound wakes itself for the held remainder. |
| Page Limit | Pacing | `PAGE_LIMIT` | modules/app/backup_coordinator/mod.rs | — | Bounds work per step; a step that hits the bound wakes itself for the held remainder. |
| Page Limit | Pacing | `PAGE_LIMIT` | modules/app/rebalancer/mod.rs | — | Bounds work per step; a step that hits the bound wakes itself for the held remainder. |
| Per Tick Anchor Budget | Pacing | `PER_TICK_ANCHOR_BUDGET` | modules/app/etcd_edge_anchor/mod.rs | — | Bounds work per step; a step that hits the bound wakes itself for the held remainder. |
| Per Tick Budget | Pacing | `PER_TICK_BUDGET` | modules/app/lattice_data_client/mod.rs | — | Bounds work per step; a step that hits the bound wakes itself for the held remainder. |
| Per Tick Drain Budget | Pacing | `PER_TICK_DRAIN_BUDGET` | modules/app/kv_state_worker/mod.rs | — | Bounds work per step; a step that hits the bound wakes itself for the held remainder. |
| Per Tick Kv Budget | Pacing | `PER_TICK_KV_BUDGET` | modules/app/lattice_data_anchor/mod.rs | — | Bounds work per step; a step that hits the bound wakes itself for the held remainder. |
| Per Tick Kv Budget | Pacing | `PER_TICK_KV_BUDGET` | modules/app/memcached_stream_anchor/mod.rs | — | Bounds work per step; a step that hits the bound wakes itself for the held remainder. |
| Per Tick Kv Budget | Pacing | `PER_TICK_KV_BUDGET` | modules/app/redis_edge_anchor/mod.rs | — | Bounds work per step; a step that hits the bound wakes itself for the held remainder. |
| Per Tick Net Budget | Pacing | `PER_TICK_NET_BUDGET` | modules/app/lattice_data_anchor/mod.rs | — | Bounds work per step; a step that hits the bound wakes itself for the held remainder. |
| Per Tick Net Budget | Pacing | `PER_TICK_NET_BUDGET` | modules/app/memcached_stream_anchor/mod.rs | — | Bounds work per step; a step that hits the bound wakes itself for the held remainder. |
| Per Tick Net Budget | Pacing | `PER_TICK_NET_BUDGET` | modules/app/redis_edge_anchor/mod.rs | — | Bounds work per step; a step that hits the bound wakes itself for the held remainder. |
| Per Tick Router Budget | Pacing | `PER_TICK_ROUTER_BUDGET` | modules/app/kv_request_router/mod.rs | — | Bounds work per step; a step that hits the bound wakes itself for the held remainder. |
| Datagram drain rounds | Pacing | `BUDGET` | modules/app/memcached_datagram_anchor/mod.rs | — | Typed `u32`, 32 rounds per step, each taking at most one request datagram and one routed reply (`memcached_stream_anchor`'s shape); the rest wait on their channels for the next step. |
| Reap Budget | Pacing | `REAP_BUDGET` | modules/app/kv_state_worker/mod.rs | 64 | Bounds work per step; a step that hits the bound wakes itself for the held remainder. |
| Replay Page Limit | Pacing | `REPLAY_PAGE_LIMIT` | modules/app/watch_fanout/mod.rs | — | Bounds work per step; a step that hits the bound wakes itself for the held remainder. |
| Ro Stall | Pacing | `RO_STALL_MS` | modules/app/redis_edge_anchor/mod.rs | — | Milliseconds (8,192) a connection's reply-reorder head may wait un-ready (a lost reply) before the connection's pending replies are dropped and it is closed (fail closed). |
| Ttl Resume Budget | Pacing | `TTL_RESUME_BUDGET` | modules/app/kv_state_worker/mod.rs | 32 | Bounds work per step; a step that hits the bound wakes itself for the held remainder. |
| Wedge Budget | Pacing | `WEDGE_BUDGET` | modules/common/cdc_feed.rs | — | 16 failures in a row of the store's reads, or of the checkpoint's writes, 100 ms to 5 s apart, before the feed goes WEDGED (terminal; distinct from STALLED). A refusal that means "not now" is not counted. |
| Held read range ask | Pacing | `RANGE_ASK_MAX` | modules/common/held_read.rs | — | The most one `RANGE_GET` of a held whole-value read asks for; the read asks again for the rest, in the same step unless the store answers `RETRY` (then on a later one, same handle, same offset). |
| Held read key | Shape | `KEY_MAX` | modules/common/held_read.rs | 255 | The longest key a held read's `GET` names: `handle::STORAGE_KEY_MAX`. A longer key is refused `INVALID` before anything is asked. |

### Module topology bounds

| Limit | Kind | Symbol | Source | Value | Exhaustion behaviour |
|---|---|---|---|---:|---|
| Max Placement Replicas | Topology | `MAX_PLACEMENT_REPLICAS` | modules/common/data_surface.rs | — | Replicas a placement may name; bounded by MAX_REPLICAS. |

## Machine-checked block

The tables above carry the reasoning; prose is not parseable, so the same
ceilings are restated here in the form the `limit-register` gate reads:
`NAME | source path | right-hand side`. The right-hand side is compared
textually after whitespace normalisation, so a row records what the source
says rather than an evaluated number — `SCRATCH_BUF_SIZE - APP_SNAPSHOT_HDR`
stays as written. A `-` marks a derived or typed constant whose declaration
is required but whose value is reviewed rather than integer-checked.

Editing a constant means editing its row, and every name here also appears in
the prose above, so the readable tables and the checked list cannot diverge
into two registers.

```limit-register
MAX_KEYS | modules/common/kv_store.rs | 1024
MAX_DOCUMENT_ID_KEY | modules/common/models.rs | 1024
MAX_KEY_LEN | modules/common/kv_store.rs | 2584
MAX_COMMAND_KEY | modules/common/kv_store.rs | -
UNDO_BYTES | modules/common/kv_store.rs | 512 * 1024
MAX_VALUE_LEN | modules/common/kv_store.rs | 4096
SCRATCH_BUF_SIZE | modules/app/kv_state_worker/mod.rs | 8192
RESULT_BODY_MAX | modules/app/kv_state_worker/mod.rs | -
APPLIED_BODY_MAX | modules/app/kv_state_worker/mod.rs | -
KV_RESPONSE_BODY_MAX | modules/common/wire.rs | -
WATCH_PARK_MAX | modules/app/etcd_edge_anchor/mod.rs | 128
MAX_USER_KEY | modules/common/disk_store.rs | 2584
MAX_ENCODED_KEY | modules/common/disk_store.rs | -
MAX_VALUE_LEN | modules/common/disk_store.rs | -
MEMTABLE_MAX_ENTRIES | modules/common/disk_store.rs | 512
MEMTABLE_FLUSH_WATERMARK | modules/common/disk_store.rs | 384
BLOCK_CACHE_SLOTS | modules/common/disk_store.rs | 256
SPARSE_INDEX_ENTRIES | modules/common/disk_store.rs | 256
SCAN_STEP_BLOCKS | modules/common/disk_store.rs | 2
SCAN_STEP_RECORDS | modules/common/disk_store.rs | -
SKIP_STALE_VERSIONS | modules/common/disk_store.rs | 4
SCAN_PAGE_MAX | modules/common/disk_store.rs | 8192
VERSIONS_TRANSCODE_SLACK | modules/common/kv_store.rs | 6
HELD_FRAME_MAX | modules/app/kv_state_worker/mod.rs | 1024
CLOG_OUT_MAX | modules/app/kv_state_worker/mod.rs | 65536
REPLY_STASH_BYTES | modules/app/kv_state_worker/mod.rs | -
EVENTS_OF_ONE_COMMAND | modules/app/kv_state_worker/mod.rs | -
EVENTS_OUT_BYTES | modules/app/kv_state_worker/mod.rs | -
IMPORT_RECORD_MAX | modules/app/kv_state_worker/mod.rs | 3149824
LOCAL_ANSWERS | modules/common/store_provider.rs | 1024
SLOTS | modules/common/store_provider.rs | 4096
SUB_BAND | modules/common/store_provider.rs | crate::abi::registry::handle::INDEX_LIMIT / 2
DEFAULT_SUB_QUOTA | modules/common/store_provider.rs | 256 | pi5
DEFAULT_SUB_QUOTA | modules/common/store_provider.rs | 32 | rp2350
DEFAULT_SUB_QUOTA | modules/common/store_provider.rs | 4096 | server
CHANGE_LOG_DEFAULT | modules/common/store_provider.rs | 256 * 1024
LOG_SCAN_MAX | modules/common/store_provider.rs | 4096
HIST_VISIT_MAX | modules/common/store_provider.rs | 1024
WALK_STEP_BUDGET | modules/common/store_provider.rs | 4096
PUMP_MAX | modules/common/store_provider.rs | 4096
GAP_RING_MAX | modules/common/store_provider.rs | 512
TOKEN_MAX | modules/common/store_provider.rs | 320
MAX_PAGES | modules/common/store_registry.rs | 4096
MAX_INDEX_PAGES | modules/common/store_registry.rs | 64
PREFIX_MAX | modules/common/store_registry.rs | 255
OWNER_KEY_MAX | modules/common/store_registry.rs | 32
OWNER_MAX | modules/common/watch_cursor.rs | 32
KEY_MAX | modules/common/watch_cursor.rs | -
CHECKPOINTS | modules/common/change_ring.rs | 512
KEYLOG_BYTES | modules/common/kv_store.rs | 32 * 1024
KEY_MAX | modules/common/store_provider.rs | 255
INLINE_MAX | modules/common/store_provider.rs | -
FENCE_WIRE_MAX | modules/common/store_provider.rs | 62
REDRIVE_MAX | modules/common/store_provider.rs | -
ENTRY_BODY_MAX | modules/common/store_provider.rs | -
PENDING_WRITES | modules/common/store_provider.rs | 32
WINDOW | modules/common/store_provider.rs | 8
CHUNK_WINDOW | modules/common/store_provider.rs | 4
SCOPE_NAME_MAX | modules/common/store_provider.rs | 63
SCOPED_MAX | modules/common/store_provider.rs | 512
KEY_REF_MAX | modules/common/store_provider.rs | 64
SCOPE_HEAD_MAX | modules/common/store_provider.rs | -
SCOPED_ARG_MAX | modules/common/store_provider.rs | 1024
ORIGIN_SKIP_LOG_MAX | modules/app/kv_state_worker/mod.rs | 32
MAX_RUNS | modules/common/disk_store.rs | 16
MAX_MANIFEST_FILES | modules/common/disk_store.rs | 8
MAX_LISTED_RUNS | modules/common/disk_store.rs | 1024
SLOTS | modules/common/fd_cache.rs | 5
PATH_MAX | modules/common/fs_run_storage.rs | 145
DIR_MAX | modules/common/fs_run_storage.rs | 128
DATA_SLOTS | modules/common/fs_run_storage.rs | 2
WRITE_SLOTS | modules/common/fs_run_storage.rs | -
SEGMENTS | modules/common/command_log.rs | 64
FLUSH_SEGMENTS | modules/common/command_log.rs | 4
SEGMENT_BYTES | modules/common/command_log.rs | 16 << 20
BODY_MAX | modules/common/command_log.rs | 65536
PAYLOAD_MAX | modules/common/command_log.rs | -
STAGED_MAX | modules/common/command_log.rs | -
SPARE_BYTES | modules/common/command_log.rs | -
MAX_COMMAND_BYTES | modules/common/replica_facade.rs | 4096
MAX_RESPONSE_BYTES | modules/common/replica_facade.rs | 4096
MAX_WATCH_EVENT_BYTES | modules/common/replica_facade.rs | 4096
SLOT_COUNT | modules/common/partition_map.rs | 1024
MAX_KEY_BOUND_LEN | modules/common/partition_map.rs | 256
MAX_REPLICAS | modules/common/partition_map.rs | 5
MAX_RANGES | modules/common/partition_map.rs | 64 | pi5
MAX_RANGES | modules/common/partition_map.rs | 16 | rp2350
MAX_RANGES | modules/common/partition_map.rs | 128 | server
MAP_UPDATE_MAX_ENTRIES | modules/common/partition_map.rs | 256
MAX_PARTITION_PORTS | modules/app/kv_request_router/mod.rs | 2
INGRESS_PORTS | modules/app/kv_request_router/mod.rs | 9
MAX_LOCAL_PARTITIONS | modules/app/partition_demux/mod.rs | 8
MAX_INFLIGHT | modules/app/kv_request_router/mod.rs | 256
KV_STASH_SLOTS | modules/app/kv_request_router/mod.rs | 4
TOLD_PER_NOTICE | modules/app/kv_request_router/mod.rs | 32
KV_STASH_FRAME | modules/app/kv_request_router/mod.rs | -
LIN_READ_SLOTS | modules/app/kv_request_router/mod.rs | 32
LIN_READ_BUF | modules/app/kv_request_router/mod.rs | -
HOLD_SLOTS | modules/app/kv_request_router/mod.rs | 48
HELP_SLOTS | modules/app/kv_request_router/mod.rs | 8
READ_RELEASE_PAYLOAD_MAX | modules/app/kv_request_router/mod.rs | 64
GATEWAY_RESPONSE_FRAME | modules/app/kv_request_router/mod.rs | 256
HELP_KEY_MAX | modules/app/kv_request_router/mod.rs | 256
RANGE_MAP_PARAM_MAX | modules/app/kv_request_router/mod.rs | 2048
MAX_TRACKED_RANGES | modules/app/kv_request_router/mod.rs | 8
HOT_KEY_SLOTS | modules/app/kv_request_router/mod.rs | 4
MAX_LIFECYCLE_RANGES | modules/common/range_lifecycle.rs | 2
MAX_NODES | modules/common/placement.rs | 32
RANGE_MAP_PARAM_MAX | modules/app/rebalancer/mod.rs | 2048
RB_MAX_RANGES | modules/app/rebalancer/mod.rs | 16
MAP_FRAME_MAX | modules/common/range_move.rs | 2048
COMMAND_MAX | modules/common/range_move.rs | 1990
PAGE_RECORDS_MAX | modules/common/span_move.rs | 64
DROP_MAX | modules/common/span_move.rs | 32
GATE_ENTRIES_MAX | modules/common/span_move.rs | 32
BOUND_MAX | modules/common/span_move.rs | 256
PARTS_MAX | modules/common/span_wire.rs | 8
PART_BYTES_MAX | modules/common/span_wire.rs | 1900
PART_OP_MAX | modules/common/span_wire.rs | -
KEY_MAX | modules/common/span_wire.rs | 2584
VALUE_MAX | modules/common/span_wire.rs | 4096
PAGE_MAX | modules/common/range_move.rs | -
GATE_TABLE_MAX | modules/common/span_move.rs | 2048
TXN_FLOORS_MAX | modules/common/kv_store.rs | 64
AUTHORITY_MAX | modules/common/authority.rs | 64
MAX_PARTICIPANTS | modules/common/txn.rs | 8
PARTICIPANTS | modules/app/txn_coordinator/mod.rs | 2
OPERAND_MAX | modules/app/txn_coordinator/mod.rs | 64
TXN_KEYS_MAX | modules/common/txn.rs | 512
SETTLE_MAX | modules/app/txn_coordinator/mod.rs | 8
PAGE_MAX | modules/common/txn_sweep.rs | 8192
PAGE_RECORDS | modules/common/txn_sweep.rs | 4
HOLD_CAPACITY | modules/app/timestamp_allocator/mod.rs | 32
MAX_WATCHES | modules/common/watch_hub.rs | 1024 | pi5
MAX_WATCHES | modules/common/watch_hub.rs | 64 | rp2350
MAX_WATCHES | modules/common/watch_hub.rs | 8192 | server
WATCH_KEY_MAX | modules/common/watch_hub.rs | 256
PLAN_KEY_MAX | modules/common/watch_replay.rs | 256
SCAN_BODY_MAX | modules/common/watch_replay.rs | -
MAX_LEASES | modules/app/lease_manager/mod.rs | 256
SESSIONLESS_LEASES | modules/app/lease_manager/mod.rs | 256
LEASE_TABLE | modules/app/lease_manager/mod.rs | -
QUEUE_CAP | modules/app/ttl_scheduler/mod.rs | 1024
MAX_PENDING_PLANS | modules/app/watch_fanout/mod.rs | 16 | pi5
MAX_PENDING_PLANS | modules/app/watch_fanout/mod.rs | 4 | rp2350
MAX_PENDING_PLANS | modules/app/watch_fanout/mod.rs | 256 | server
MUTATION_CATCH_UP | modules/app/watch_registry/mod.rs | 256
MAX_MATCHES_PER_EVENT | modules/app/watch_registry/mod.rs | 32
MAX_MATCH_BATCHES | modules/app/watch_registry/mod.rs | -
WINDOW_BYTES | modules/app/watch_fanout/mod.rs | 65536 | pi5
WINDOW_BYTES | modules/app/watch_fanout/mod.rs | 16384 | rp2350
WINDOW_BYTES | modules/app/watch_fanout/mod.rs | 1048576 | server
PREV_BYTES | modules/app/watch_fanout/mod.rs | 65536 | pi5
PREV_BYTES | modules/app/watch_fanout/mod.rs | 16384 | rp2350
PREV_BYTES | modules/app/watch_fanout/mod.rs | 1048576 | server
WATCH_EVENT_MAX | modules/common/wire.rs | 8704
FRAME_PAYLOAD_MAX | modules/common/wire.rs | 8189
PART_BYTES_MAX | modules/common/wire.rs | -
CONSENSUS_PROPOSAL_BODY_MAX | modules/common/wire.rs | 2040
WINDOW_FRAMES | modules/app/watch_fanout/mod.rs | 256 | pi5
WINDOW_FRAMES | modules/app/watch_fanout/mod.rs | 64 | rp2350
WINDOW_FRAMES | modules/app/watch_fanout/mod.rs | 4096 | server
MAX_SOURCES | modules/common/compaction_floor.rs | 4
MAX_KPG | modules/common/compaction_floor.rs | 32
MAX_RETENTION_CLAIMS | modules/common/db_ops.rs | 64
MAX_BACKUP_RANGES | modules/common/db_ops.rs | -
MAX_SUCCESSOR_CURSORS | modules/common/db_ops.rs | 2
KEY_MAX | modules/app/backup_coordinator/mod.rs | 128
ARTIFACT_MAX | modules/common/backup_stream.rs | 1900
COMMAND_MAX | modules/common/backup_stream.rs | 1990
USER_KEY_MAX | modules/common/backup_stream.rs | -
RECORD_MAX | modules/common/backup_stream.rs | -
STREAM_MAX | modules/common/backup_stream.rs | -
UNACKED_CAP | modules/common/cdc_feed.rs | 16
PUBLISH_RECORD_MAX | modules/common/cdc_feed.rs | -
KEY_MAX | modules/common/cdc_feed.rs | 256
CDC_MAX_KEY_LEN | modules/common/cdc_wire.rs | 2584
CHUNK_MAX | modules/common/kv_chunks.rs | 1970
DATA_MAX | modules/common/kv_chunks.rs | -
ENTRY_BODY_MAX | modules/common/kv_chunks.rs | -
MAX_LARGE_PER_REQUEST | modules/common/kv_large.rs | 64
CHUNK_REQUEST_MAX | modules/common/kv_large.rs | -
MAX_LARGE_PER_REPLY | modules/common/kv_large.rs | 64
ETCD_TXN_DEPTH_MAX | modules/common/types.rs | 4
SWEEP_BUDGET_MAX | modules/common/kv_store.rs | 64
SWEEP_ROOM | modules/common/kv_store.rs | -
MAX_DEPTH | modules/common/kv_chunks.rs | 9
CDC_MAX_VALUE_LEN | modules/common/cdc_wire.rs | 4096
DATA_FRAME_MAX_PAYLOAD | modules/common/data_surface.rs | 8192
MAX_PUSHDOWN_KEY_LEN | modules/common/data_surface.rs | 64
MAX_PUSHDOWN_PREFIX_LEN | modules/common/data_surface.rs | 32
MAX_PUSHDOWN_PREFIXES | modules/common/data_surface.rs | 4
MAX_PUSHDOWN_AGGREGATES | modules/common/data_surface.rs | 4
MAX_VOTERS | modules/common/data_surface.rs | -
MAX_CONNS | modules/app/lattice_data_anchor/mod.rs | 16
MAX_INFLIGHT | modules/app/lattice_data_anchor/mod.rs | 128
MAX_INFLIGHT | modules/app/lattice_data_client/mod.rs | 128
MAX_CONNS | modules/app/redis_edge_anchor/mod.rs | 64
MAX_SUBS | modules/app/redis_edge_anchor/mod.rs | 16
RO_DEPTH | modules/app/redis_edge_anchor/mod.rs | 256
GATHERS | modules/app/redis_edge_anchor/mod.rs | 16
SCAN_JOBS | modules/app/redis_edge_anchor/mod.rs | 4
PATTERN_MAX | modules/app/redis_edge_anchor/mod.rs | 256
CTRL_MAX | modules/app/redis_edge_anchor/mod.rs | -
RLG_SESSIONS | modules/app/redis_edge_anchor/mod.rs | 4
MAX_CONNS | modules/app/memcached_stream_anchor/mod.rs | 64
MAX_INFLIGHT | modules/app/memcached_stream_anchor/mod.rs | 256
MAX_INFLIGHT | modules/app/memcached_datagram_anchor/mod.rs | 512
MAX_TOKENS | modules/common/memcached_codec.rs | 8
MEMCACHED_KEY_MAX | modules/common/memcached_codec.rs | 250
EXPTIME_RELATIVE_MAX | modules/common/memcached_codec.rs | -
MAX_CONNS | modules/app/etcd_edge_anchor/mod.rs | 64
MAX_STREAMS_PER_CONN | modules/app/etcd_edge_anchor/mod.rs | 8
STREAM_BODY_MAX | modules/app/etcd_edge_anchor/mod.rs | -
WATCHES_PER_STREAM | modules/app/etcd_edge_anchor/mod.rs | 8
WATCH_SESSIONS | modules/app/etcd_edge_anchor/mod.rs | 64
LEASE_SESSIONS | modules/app/etcd_edge_anchor/mod.rs | 128
LEASE_END_QUEUE | modules/app/etcd_edge_anchor/mod.rs | 32
ALARMS_MAX | modules/app/etcd_edge_anchor/mod.rs | 4
RESP_OUT_MAX | modules/app/etcd_edge_anchor/mod.rs | 16000
TOKENS_MAX | modules/app/etcd_edge_anchor/mod.rs | 64
TOKEN_MAX | modules/app/etcd_edge_anchor/mod.rs | 32
AUTH_CHANGES_MAX | modules/app/etcd_edge_anchor/mod.rs | 3072
USERS_MAX | modules/common/etcd_auth.rs | 32
ROLES_MAX | modules/common/etcd_auth.rs | 32
USER_ROLES_MAX | modules/common/etcd_auth.rs | 8
PERMS_MAX | modules/common/etcd_auth.rs | 8
PERM_KEY_MAX | modules/common/etcd_auth.rs | 128
NAME_MAX | modules/common/etcd_auth.rs | 64
REPLY_BUF_SIZE | modules/app/etcd_edge_anchor/mod.rs | 8832
REPLY_BUF_SIZE | modules/app/kv_request_router/mod.rs | 8320
BODY_MAX | modules/app/etcd_edge_anchor/mod.rs | 4000
JOURNAL_BYTES | modules/common/kv_store.rs | 16384
STORE_KEY_MAX | modules/app/etcd_edge_anchor/mod.rs | 2572
LG_SESSIONS | modules/app/etcd_edge_anchor/mod.rs | 8
WATCH_VALUE_MAX | modules/app/etcd_edge_anchor/mod.rs | -
WATCH_KEY_MAX | modules/app/etcd_edge_anchor/mod.rs | 256
WATCH_SPAN_MAX | modules/app/etcd_edge_anchor/mod.rs | -
MAX_CONNS | modules/app/pg_edge_anchor/mod.rs | 16
MAX_CONNS | modules/app/mysql_edge_anchor/mod.rs | 16
MAX_COLS | modules/app/mysql_edge_anchor/mod.rs | 32
MAX_CONNS | modules/app/doc_edge_anchor/mod.rs | 8
NAME_MAX | modules/app/doc_edge_anchor/mod.rs | 64
SEND_BUF | modules/app/doc_edge_anchor/mod.rs | 24576
MAX_CURSORS | modules/app/doc_edge_anchor/mod.rs | 4
BATCH_DOCS | modules/app/doc_edge_anchor/mod.rs | 101
BSON_EXPANSION | modules/app/doc_edge_anchor/mod.rs | 6
MAX_BSON | modules/common/doc_server_codec.rs | 4096
MAX_CONNS | modules/app/wide_edge_anchor/mod.rs | 8
MAX_RESULT_ROWS | modules/app/wide_edge_anchor/mod.rs | 16
CQL_MAX_COLS | modules/common/cql_server_codec.rs | 16
CQL_NAME_MAX | modules/common/cql_server_codec.rs | 48
CQL_MAX_CLUSTERING | modules/common/cql_server_codec.rs | 4
MAX_CONNS | modules/app/model_edge_anchor/mod.rs | 8
MAX_TERMS | modules/app/model_edge_anchor/mod.rs | 32
MAX_DIMS | modules/app/model_edge_anchor/mod.rs | 64
MAX_K | modules/app/model_edge_anchor/mod.rs | 16
MAX_DS_BUCKETS | modules/app/model_edge_anchor/mod.rs | 64
MAX_VERTEX_ID | modules/app/model_edge_anchor/mod.rs | 32
MAX_PATH_HOPS | modules/app/model_edge_anchor/mod.rs | -
FEED_STALL_MS | modules/app/model_edge_anchor/mod.rs | -
MAX_ELEMENT | modules/app/model_edge_anchor/mod.rs | 512
MAX_CONNS | modules/app/prometheus_edge_anchor/mod.rs | 8
MAX_SERIES_Q | modules/app/prometheus_edge_anchor/mod.rs | 32
MAX_STEPS_Q | modules/app/prometheus_edge_anchor/mod.rs | 128
MAX_SAMPLES_Q | modules/app/prometheus_edge_anchor/mod.rs | 2048
MAX_POINTS | modules/common/tsquery_core.rs | 1024
MAX_MATCHERS | modules/common/tsquery_core.rs | 16
MAX_LABELS | modules/common/tsquery_core.rs | 32
MAX_ARGS | modules/common/redis_codec.rs | 32
MAX_SQL_LEN | modules/common/sql_core.rs | 4096
MAX_LIST_COLS | modules/common/sql_core.rs | 32
MAX_INSERT_ROWS | modules/common/sql_core.rs | 8
MAX_PREDICATES | modules/common/sql_core.rs | 4
MAX_IN_VALUES | modules/common/sql_core.rs | 16
MAX_COLUMNS | modules/common/relational.rs | 64
MAX_KEY_COLUMNS | modules/common/relational.rs | 8
MAX_TEXT_LEN | modules/common/relational.rs | 120
MAX_ROW_BYTES | modules/common/relational.rs | 4096
MAX_FK_PROBES | modules/common/relational.rs | 2
MAX_SORT_ROWS | modules/app/relational_executor/mod.rs | 512
MAX_TABLE_INDEXES | modules/app/relational_executor/mod.rs | 4
QUEUE_DEPTH | modules/app/relational_executor/mod.rs | 4
WRITE_PAGE | modules/app/relational_executor/mod.rs | -
MAX_PAGE_RETRIES | modules/app/relational_executor/mod.rs | -
MAX_SESSIONS | modules/app/relational_executor/mod.rs | 16
MAX_AGG_ITEMS | modules/app/relational_executor/mod.rs | 8
MAX_GROUPS | modules/app/relational_executor/mod.rs | 32
MAX_MODEL_ID_LEN | modules/common/models.rs | 48
MAX_DOC_INDEX_VALUE_LEN | modules/common/models.rs | 256
MAX_CLUSTERING_COLUMNS | modules/common/models.rs | -
MAX_VERTEX_ID_LEN | modules/common/models.rs | 32
MAX_GRAPH_SYNC_INDEXES | modules/common/models.rs | 4
MAX_TERM_LEN | modules/common/models.rs | 48
MAX_PRINCIPALS | modules/common/auth_table.rs | 64
PRINCIPAL_NAME_MAX | modules/common/auth_table.rs | 32
CRED_MAX | modules/common/auth_table.rs | 96
MAX_TENANTS | modules/common/quota_bucket.rs | 64
AGG_KEY_MAX | modules/app/relational_executor/mod.rs | 48
CATALOG_NAME_KEY_MAX | modules/common/relational.rs | -
CDC_ENVELOPE_MAX | modules/common/cdc_wire.rs | -
DISK_BATCH_MAX | modules/common/kv_store.rs | -
KEY_MAX | modules/app/model_edge_anchor/mod.rs | 512
KEY_MAX | modules/app/prometheus_edge_anchor/mod.rs | 512
KEY_MAX | modules/app/wide_edge_anchor/mod.rs | 512
MAX_CACHED_NAME | modules/app/relational_executor/mod.rs | 64
MAX_DECIMAL_PRECISION | modules/common/relational.rs | -
MAX_INDEX_VALUE_LEN | modules/common/db_ops.rs | 256
MAX_KV_KEY | modules/app/relational_executor/mod.rs | -
MAX_NAME_LEN | modules/common/relational.rs | 64
MAX_ORDERED_VALUE_LEN | modules/common/relational.rs | -
MAX_PLAIN_VALUE_LEN | modules/common/relational.rs | -
MAX_PRIMARY_KEY_LEN | modules/common/db_ops.rs | -
MAX_PROBE_KEY_LEN | modules/common/relational.rs | -
MAX_RECORD_LEN | modules/common/disk_store.rs | -
MAX_SPLIT_KEY_LEN | modules/common/range_lifecycle.rs | -
MAX_WIRE_VERSION | modules/common/doc_server_codec.rs | -
PASSWORD_MAX | modules/app/mysql_edge_anchor/mod.rs | 64
PASSWORD_MAX | modules/app/pg_edge_anchor/mod.rs | 64
RECV_BUF_SIZE | modules/app/etcd_edge_anchor/mod.rs | 20489
RECV_BUF_SIZE | modules/app/lattice_data_anchor/mod.rs | -
RECV_BUF_SIZE | modules/app/lattice_data_client/mod.rs | -
RECV_BUF_SIZE | modules/app/memcached_stream_anchor/mod.rs | -
RECV_BUF_SIZE | modules/app/redis_edge_anchor/mod.rs | -
REQUIREPASS_MAX | modules/app/redis_edge_anchor/mod.rs | 128
SCRATCH_BUF_SIZE | modules/app/etcd_edge_anchor/mod.rs | -
SCRATCH_BUF_SIZE | modules/app/kv_request_router/mod.rs | -
SCRATCH_BUF_SIZE | modules/app/lattice_data_anchor/mod.rs | -
SCRATCH_BUF_SIZE | modules/app/lattice_data_client/mod.rs | -
SCRATCH_BUF_SIZE | modules/app/lease_manager/mod.rs | 4096
SCRATCH_BUF_SIZE | modules/app/memcached_stream_anchor/mod.rs | -
SCRATCH_BUF_SIZE | modules/app/redis_edge_anchor/mod.rs | -
SCRATCH_BUF_SIZE | modules/app/ttl_scheduler/mod.rs | 4096
SCRATCH_BUF_SIZE | modules/app/watch_fanout/mod.rs | 8832
SCRATCH_BUF_SIZE | modules/app/watch_registry/mod.rs | 8832
SEND_BUF_SIZE | modules/app/etcd_edge_anchor/mod.rs | 32768
SEND_BUF_SIZE | modules/app/lattice_data_anchor/mod.rs | -
SEND_BUF_SIZE | modules/app/memcached_stream_anchor/mod.rs | 4096
SEND_BUF_SIZE | modules/app/redis_edge_anchor/mod.rs | 4096
STORE_ID_MAX | modules/common/fs_run_storage.rs | -
TS_REQUEST_SIZE | modules/app/kv_state_worker/mod.rs | -
WATCH_EXPORT_MAX | modules/common/watch_hub.rs | -
WIDE_SCHEMA_MAX | modules/common/cql_server_codec.rs | -
MAX_COLS | modules/app/pg_edge_anchor/mod.rs | 32
MAX_EDGE_PLAN_ENTRIES | modules/common/models.rs | -
MAX_GROUPS | modules/common/tsquery_core.rs | 128
MAX_JOIN_ROWS | modules/app/relational_executor/mod.rs | 128
MAX_SERIES | modules/common/tsquery_core.rs | 256
MAX_TXN_SLOTS | modules/app/relational_executor/mod.rs | 2
PS_MAX | modules/app/redis_edge_anchor/mod.rs | 64
REJECT_BODY_MAX | modules/app/kv_request_router/mod.rs | 4
SCAN_CURSOR_PROVIDER_MAX | modules/common/partition_map.rs | -
KV_BODY_MAX | modules/common/kv_txn.rs | 4142
REGION_MAX | modules/common/kv_txn.rs | -
DISK_COMPACT_STEP_CAP | modules/common/kv_store.rs | -
DISK_FENCE_STALL_MS | modules/app/kv_state_worker/mod.rs | -
DISK_HARD_FAULT_BUDGET | modules/app/kv_state_worker/mod.rs | -
MAX_PER_SWEEP | modules/app/kv_request_router/mod.rs | 32
PAGE_LIMIT | modules/app/backup_coordinator/mod.rs | -
PAGE_LIMIT | modules/app/rebalancer/mod.rs | -
PER_TICK_ANCHOR_BUDGET | modules/app/etcd_edge_anchor/mod.rs | -
PER_TICK_BUDGET | modules/app/lattice_data_client/mod.rs | -
PER_TICK_DRAIN_BUDGET | modules/app/kv_state_worker/mod.rs | -
PER_TICK_KV_BUDGET | modules/app/lattice_data_anchor/mod.rs | -
PER_TICK_KV_BUDGET | modules/app/memcached_stream_anchor/mod.rs | -
PER_TICK_KV_BUDGET | modules/app/redis_edge_anchor/mod.rs | -
PER_TICK_NET_BUDGET | modules/app/lattice_data_anchor/mod.rs | -
PER_TICK_NET_BUDGET | modules/app/memcached_stream_anchor/mod.rs | -
PER_TICK_NET_BUDGET | modules/app/redis_edge_anchor/mod.rs | -
PER_TICK_ROUTER_BUDGET | modules/app/kv_request_router/mod.rs | -
BUDGET | modules/app/memcached_datagram_anchor/mod.rs | 32
REAP_BUDGET | modules/app/kv_state_worker/mod.rs | 64
REPLAY_PAGE_LIMIT | modules/app/watch_fanout/mod.rs | -
RO_STALL_MS | modules/app/redis_edge_anchor/mod.rs | -
TTL_RESUME_BUDGET | modules/app/kv_state_worker/mod.rs | 32
WEDGE_BUDGET | modules/common/cdc_feed.rs | -
MAX_PLACEMENT_REPLICAS | modules/common/data_surface.rs | -
MAX_DEPTH | modules/common/doc_tree.rs | 32
MAX_PATH_SEGMENTS | modules/common/doc_tree.rs | 32
MAX_IDENTIFIER_LEN | modules/common/doc_tree.rs | 48
MAX_DECIMAL_TEXT | modules/common/doc_tree.rs | 64
MAX_DECIMAL_EXPONENT | modules/common/doc_tree.rs | 9999
MAX_NAME_LEN | modules/common/doc_catalog.rs | 64
MAX_INDEX_PATHS | modules/common/doc_catalog.rs | 8
MAX_INDEX_VALUES | modules/common/doc_ops.rs | 256
MAX_KEY_DIGITS | modules/common/doc_tree.rs | 64
ELEMENT_TEXT | modules/common/doc_render.rs | 1024
DROP_NAMES | modules/app/doc_edge_anchor/mod.rs | 16
MAX_DESCRIPTOR_LEN | modules/common/doc_catalog.rs | 2048
DOC_REQUEST_MAX | modules/common/doc_exec.rs | 8189
DOC_RESPONSE_MAX | modules/common/doc_exec.rs | 8189
MAX_MANAGER_LEN | modules/common/doc_exec.rs | 128
MAX_SCOPE_LEN | modules/common/doc_exec.rs | 64
MAX_INSERT_DOCS | modules/common/doc_exec.rs | 64
MAX_FILTER_DEPTH | modules/common/doc_exec.rs | 16
MAX_FILTER_NODES | modules/common/doc_exec.rs | 128
MAX_MUTATIONS | modules/common/doc_exec.rs | 32
MAX_PROJECTION_PATHS | modules/common/doc_exec.rs | 32
MAX_CONTINUE_KEY | modules/common/doc_exec.rs | 256
QUEUE_DEPTH | modules/app/document_executor/mod.rs | 4
UPLOADS_MAX | modules/common/doc_upload.rs | 4
UPLOAD_STALL_MS | modules/common/doc_upload.rs | -
MAX_RECORD | modules/app/document_executor/mod.rs | -
REQUEST_MAX | modules/app/document_executor/mod.rs | -
RESPONSE_MAX | modules/app/document_executor/mod.rs | -
MAX_DOCUMENT | modules/app/document_executor/mod.rs | 1572864
ID_VALUE_MAX | modules/app/document_executor/mod.rs | -
DOC_BUF | modules/app/document_executor/mod.rs | 16384 | bounded
DOC_BUF | modules/app/document_executor/mod.rs | MAX_RECORD + 65536 | big
KEY_MAX | modules/app/document_executor/mod.rs | -
SCAN_PAGE | modules/app/document_executor/mod.rs | 16
MAX_CAS_RETRIES | modules/app/document_executor/mod.rs | 3
MAX_FOLLOWS | modules/app/document_executor/mod.rs | 16
FOLLOW_REQ_MAX | modules/app/document_executor/mod.rs | 1024
WATCH_CANDIDATES | modules/app/document_executor/mod.rs | 256
WATCH_PAGE | modules/app/document_executor/mod.rs | 64
MAX_CONNS | modules/app/doc_wire_anchor/mod.rs | 8
RECV_BUF | modules/app/doc_wire_anchor/mod.rs | -
WIRE_FRAME_MAX | modules/app/doc_wire_anchor/mod.rs | 16777216
JSON_MAX | modules/app/doc_json_dialect/mod.rs | -
MAX_DOCUMENT | modules/app/doc_json_dialect/mod.rs | 1572864
DOC_SCHEMA_MAX | modules/app/doc_json_dialect/mod.rs | 4096
PATCH_KEYS_MAX | modules/app/doc_json_dialect/mod.rs | 1024
ID_PATHS_MAX | modules/app/doc_json_dialect/mod.rs | 1024
RV_PATH_MAX | modules/app/doc_json_dialect/mod.rs | 64
MAX_ID_PATHS | modules/app/doc_json_dialect/mod.rs | 4
TABLE_MAX | modules/app/doc_json_dialect/mod.rs | 4096
CONTINUE_MAX | modules/app/doc_json_dialect/mod.rs | 1024
MAX_SESSIONS | modules/app/doc_json_dialect/mod.rs | 16
SESSION_REQ_MAX | modules/app/doc_json_dialect/mod.rs | 1024
SEND_BUF | modules/app/doc_wire_anchor/mod.rs | -
NET_CHUNK | modules/app/doc_wire_anchor/mod.rs | -
KV_REQUEST_PAYLOAD_MAX | modules/common/wire.rs | 4160
RANGE_ASK_MAX | modules/common/held_read.rs | -
KEY_MAX | modules/common/held_read.rs | 255
QUERY_MAX | modules/app/sql_front/mod.rs | 4096
TARGET_MAX | modules/app/sql_front/mod.rs | 64
SLOTS | modules/app/sql_front/mod.rs | 4
REQ_ENV_MAX | modules/app/sql_front/mod.rs | -
RESP_ENV_MAX | modules/app/sql_front/mod.rs | -
ANSWER_MAX | modules/common/sql_answer.rs | 8192
CELL_MAX | modules/common/sql_answer.rs | -
COMMAND_MAX | modules/common/kv_front_core.rs | 4096
RESP_COMMAND_MAX | modules/common/kv_front_core.rs | 8192
REPLY_MAX | modules/common/kv_front_core.rs | 8192
OP_BODY_MAX | modules/common/kv_front_core.rs | -
REPLY_RENDER_MAX | modules/common/kv_front_core.rs | -
KEYS_MAX | modules/common/kv_front_core.rs | -
TARGET_MAX | modules/app/kv_front/mod.rs | 64
SLOTS | modules/app/kv_front/mod.rs | 4
WORK_MAX | modules/app/kv_front/mod.rs | -
EXPAND_MAX | modules/app/kv_front/mod.rs | -
KV_ENV_MAX | modules/app/kv_front/mod.rs | -
KV_IN_MAX | modules/app/kv_front/mod.rs | -
RESP_DEPTH_MAX | modules/common/resp_core.rs | 8
SUBS | modules/common/cdc_subscribe.rs | 4
PREFIX_MAX | modules/common/cdc_subscribe.rs | 256
TARGET_MAX | modules/common/cdc_subscribe.rs | -
META_MAX | modules/common/cdc_subscribe.rs | 256
RESP_META_MAX | modules/common/cdc_subscribe.rs | -
PAGE_LIMIT | modules/common/cdc_subscribe.rs | 16
PAGE_ENTRIES | modules/common/cdc_subscribe.rs | 16
PAGE_MAX | modules/common/cdc_subscribe.rs | -
OWED_MAX | modules/common/cdc_subscribe.rs | -
KV_FRAME_MAX | modules/common/cdc_subscribe.rs | -
WEDGE_BUDGET | modules/common/cdc_subscribe.rs | 16
RECORD_MAX | modules/common/route_catalogue.rs | 4096
ROUTES_MAX | modules/common/route_catalogue.rs | 16
KEY_MAX | modules/common/route_catalogue.rs | -
PAGE_LIMIT | modules/common/route_catalogue.rs | -
DELETE_BATCH | modules/common/route_catalogue.rs | 32
CHANGES_LIMIT | modules/common/route_catalogue.rs | 64
BODY_MAX | modules/common/route_catalogue.rs | -
KV_BODY_MAX | modules/common/route_catalogue.rs | 4160 - 3 - 35
TOKEN_MAX | modules/common/route_catalogue.rs | -
GC_MARKERS | modules/common/route_catalogue.rs | 64
TARGET_MAX | modules/common/route_catalogue_front.rs | -
META_MAX | modules/common/route_catalogue_front.rs | 512
ITEM_MAX | modules/common/route_catalogue_front.rs | -
RESP_META | modules/common/route_catalogue_front.rs | 512
PAGE_MAX | modules/common/route_catalogue_front.rs | -
KV_IN_MAX | modules/app/route_catalogue_front/mod.rs | -
KV_OUT_MAX | modules/app/route_catalogue_front/mod.rs | -
KV_IN_MAX | modules/app/cdc_front/mod.rs | -
RECORDS_PER_STEP | modules/app/cdc_front/mod.rs | 16
TARGET_MAX | modules/app/exchange_cli/mod.rs | 128
HEADERS_MAX | modules/app/exchange_cli/mod.rs | 256
META_MAX | modules/app/exchange_cli/mod.rs | -
SELECT_MAX | modules/app/exchange_cli/mod.rs | 8
ANSWER_MAX | modules/app/exchange_cli/mod.rs | 8192
LINE_MAX | modules/app/exchange_cli/mod.rs | -
REQUEST_MAX | modules/app/exchange_cli/mod.rs | -
STREAM_MAX | modules/app/exchange_cli/mod.rs | -
VALUE_MAX | modules/common/kv_large.rs | 8192
RENDER_MAX | modules/app/redis_edge_anchor/mod.rs | -
WATCH_VALUES_MAX | modules/app/etcd_edge_anchor/mod.rs | -
NET_CHUNK | modules/app/etcd_edge_anchor/mod.rs | 4096
LG_SESSIONS | modules/app/memcached_stream_anchor/mod.rs | 4
BODY_MAX | modules/app/memcached_stream_anchor/mod.rs | -
LG_OUT | modules/app/memcached_stream_anchor/mod.rs | -
RENDER_MAX | modules/app/memcached_stream_anchor/mod.rs | -
RING_DEPTH | modules/app/memcached_stream_anchor/mod.rs | 64
STALL_MS | modules/app/memcached_stream_anchor/mod.rs | -
LG_STALL_MS | modules/app/memcached_stream_anchor/mod.rs | 30_000
CONSENSUS_TIMEOUT_MS | modules/app/kv_request_router/mod.rs | 12_000
FENCE_TIMEOUT_MS | modules/app/kv_request_router/mod.rs | 6_500
PEER_STUCK_MS | modules/app/lattice_data_anchor/mod.rs | 1_000
ATTEMPT_TIMEOUT_MS | modules/app/txn_coordinator/mod.rs | 15_000
DECISION_TIMEOUT_MS | modules/app/txn_coordinator/mod.rs | 30_000
LEASE_SIZE | modules/app/txn_coordinator/mod.rs | 1024
LEASE_LOW | modules/app/txn_coordinator/mod.rs | 64
LEASE_RETRY_MS | modules/app/txn_coordinator/mod.rs | 1_000
LEASE_WAIT_MS | modules/app/txn_coordinator/mod.rs | 5_000
ADVANCE_RESEND_MS | modules/app/timestamp_allocator/mod.rs | 2_000
TXN_LIFETIME_MS | modules/common/txn.rs | 60_000
SWEEP_EVERY_MS | modules/app/txn_coordinator/mod.rs | 10_000
SWEEP_AGAIN_MS | modules/app/txn_coordinator/mod.rs | 1_000
HELP_PATIENCE_MS | modules/app/kv_request_router/mod.rs | 2_000
RETAIN_NAME_MAX | modules/common/types.rs | 64
RETAIN_SWEEP | modules/common/kv_store.rs | 4
REVOKE_KEYS_MAX | modules/common/kv_store.rs | 240
HOLD_TTL_MS | modules/app/backup_coordinator/mod.rs | 60_000
TX_SLOTS | modules/app/memcached_datagram_anchor/mod.rs | 4
LG_SESSIONS | modules/app/memcached_datagram_anchor/mod.rs | 4
LG_STALL_MS | modules/app/memcached_datagram_anchor/mod.rs | 5_000
REPLY_MAX | modules/app/memcached_datagram_anchor/mod.rs | -
KEY_MAX | modules/app/memcached_datagram_anchor/mod.rs | 256
PUT_BODY_MAX | modules/app/memcached_datagram_anchor/mod.rs | -
UDP_DATAGRAM_MAX | modules/common/memcached_codec.rs | 1400
UDP_DATA_MAX | modules/common/memcached_codec.rs | -
```

## Exempt names

Constants whose names read like ceilings but are not bounds: the gate's
reverse scan skips them.

```limit-register-exempt
DIGEST_LEN | modules/common/route_catalogue.rs | a digest's width (32), a format, not a bound
ENVELOPE_MIN | modules/common/route_catalogue.rs | the smallest envelope (a header and a digest), a format floor, not a ceiling
FIELD_LIMIT | modules/common/doc_exec.rs | a request field tag (the list limit a caller states), not a bound
NUM_MAX | modules/common/doc_exec.rs | a mutation sub-operation (take the maximum), not a bound
P_WATCH_SIZE | modules/app/document_executor/mod.rs | a phase (the watch's sizing pass), not a bound
KVS_MORE_LIMIT | modules/common/types.rs | an answer's `more` code (matches lie past the request's limit), not a bound
PREV_WINDOW | modules/app/watch_fanout/mod.rs | a tag (a replayed event's prev_kv is the window frame `prev_ref` names, beside PREV_NONE and PREV_STORED), not a bound
INITIAL_WINDOW_SIZE | modules/app/etcd_edge_anchor/mod.rs | HTTP/2's identifier of a setting (0x4), not a bound
AGG_MAX | modules/app/relational_executor/mod.rs | the MAX aggregate function's tag, not a bound
CLAIM_SOURCE_COUNT | modules/common/db_ops.rs | the number of `ClaimSource` kinds (eight, sizing the per-source floor state); a byte naming no kind decodes as none, so nothing can exceed it — a count, not a bound
```
