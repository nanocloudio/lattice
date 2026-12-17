# Change data capture

Lattice's CDC is an egress pump: a module that reads committed
changes out of a running graph and delivers them, in order and with
acknowledged durability, to a sink of the operator's choosing. The
protocol logic lives in `modules/common/cdc_feed.rs` (the feed state
machine) and `modules/common/cdc_wire.rs` (the event envelope and
the sink message key); the module shell is `modules/app/cdc_pump/mod.rs`. One
pump instance serves one feed.

## Position in the graph

<p align="center">
  <img src="../diagrams/cdc-pump.svg"
       alt="cdc_pump reads change windows from the state worker through the request router, publishes each change to a sink, and takes its answer. Its checkpoint goes back through the router, only as far as the accepted prefix, and it holds a retention claim with compaction."
       width="920">
</p>

The pump is an ordinary KV client on a spare router anchor pair — it
has no privileged read path. It reads committed change windows with
versioned scans, backfills from a snapshot scan when it starts
behind, and stores its own cursor as ordinary KV records through the
same router, with a compare-and-swap generation pointer so a
restarted or superseded pump cannot corrupt the checkpoint. Each
checkpoint is a new generation record; the one before it is deleted once
the pointer has moved, so the store holds one per feed, and two for the
moment between.

A versioned scan walks the feed's key span in key order and filters by
revision, so its length is the span's, not the window's. The disk
store bounds that walk per step (`SCAN_STEP_BLOCKS` run blocks) and
holds its position, and the state worker re-drives the paused page one
slice per step. Other commands keep flowing between slices — except a
second versioned scan, which waits at the channel head (and queues the
commands behind it) until the held one answers. The memtable-resident
part of a walk is bounded per step too (`SCAN_STEP_RECORDS`), and a
window starting at or above the store's durable high-water mark is
answered from the memtable alone, without opening a run. A large table
therefore costs the pump page latency, never the worker its step
deadline.

## Events

Each change produces one little-endian `CdcEvent`:

<p align="center">
  <img src="../diagrams/cdc-event.svg"
       alt="The event's fields in order: format u16, kind u8, flags u8, feed_id u64, table_id u32, key_len u16, key, commit_ts u64, range_id u64, range_generation u32, revision u64, value_len u32, value."
       width="920">
</p>

`kind` is 1 put, 2 delete, 3 resolved, 4 backfill-complete,
5 topology. Event identity is `(feed_id, table_id, key, commit_ts)`;
the range and revision fields are diagnostics, not identity.
`resolved` watermark events carry a frontier timestamp and are
broadcast to every ordering unit: a consumer that has seen
`resolved(T)` has seen every change with `commit_ts ≤ T`.

`T` is the range's closed timestamp. Every answer of the store carries
one, as of the revision it answers for: no version at a later revision is,
or will be, stamped at or below it. A version window whose reader names its
upper bound carries the present one instead, so such a reader has every
change through it only once it has read up to now. The feed takes it from
the answer that opens a window and sends it once the whole window is
published and accepted. Two rules make it true:

- A range stamps each write above every one before it.
- A cross-range transaction's staged write has no timestamp yet. Its
  prepare fixes the lowest one the transaction may commit at, its floor,
  above all the range has given out, and records it through the log with
  the intent. The coordinator commits at the highest floor of its
  participants, and the range closes nothing at or above the lowest floor
  it still holds. The floors are the range's own record, so a replica, a
  restart and a snapshot hold the same ones. A moving span does not take
  intents along: its fence waits until they are resolved.

So `T` does not pass an unresolved transaction. An ordinary one is over in
moments. One whose coordinator died is aborted 60 s after it began (or
resolved as it had decided): by the sweep that every running
`txn_coordinator` makes, every 10 s, of the records of all ranges, or
because somebody asks, as a feed whose `T` has stood for 5 s does, every
5 s. The watermark can therefore stall for about a minute behind a dead
coordinator, and for as long as the partition that holds the transaction's
record is unavailable. Changes are delivered all the while.

Transaction records and staged writes are the store's own state. A feed, and
the snapshot it starts from, carry neither their writing nor their deletion,
only the rows a committed transaction wrote. A finished transaction's record
is deleted; its old versions are reclaimed as any key's are, when the
compaction floor passes them.

`T` follows the range, not the feed: it advances with any write to the
range, the feed's own checkpoints among them, though no change of the feed's
keys was published. It does not advance with time alone, so a range that
takes no write at all keeps its last `T`.

The promise outlives a move of the span. The source's last step answers a
timestamp above any it stamped or closed while it served the span, and the
step that opens the target takes it, through the target's log: every change
written there is stamped above it. A consumer that resumes past the source's
last `T` misses nothing. The records themselves arrive at the target as new
versions with their old timestamps, so a feed there delivers them again; one
at or below a `T` the consumer has seen is a repeat.

## The sink contract

The pump is a requester of fluxor's exchange contract
(`contracts/exchange.rs` in the fluxor SDK): `request_out` and
`response_in` wire to the `request_in` and `response_out` of any module
declaring the `stream.ordered_ack.sink` capability. Each event is one
`PUBLISH` exchange carried whole in its request HEAD:

| Part | Value |
|---|---|
| id | the event's correlation counter, `ExchangeId::from_u64` |
| flags | `BROADCAST` for resolved watermarks and the backfill-complete marker, else none |
| target | the ordering key `[table_id:u32 BE][key]` |
| headers, peer | empty |
| resp_credit | 0 |
| body | the `CdcEvent` envelope above, exactly |

The answer decides each event. 200 means durably accepted. A 5xx (or an
ABORT from the sink) is retried after a backoff of 100 ms doubling to
5 s, and nothing new is published while a retry is owed: the oldest goes
alone, and the rest follow once it is accepted. Any other
status is a refusal: counted, and never skipped. LINK DOWN makes every
open exchange unknowable; the pump publishes nothing more until LINK UP
and then issues each open one again, in order. It does not wait for a
LINK UP before its first publish, because LINK only reports a change.
At most 16 exchanges are open at once (`UNACKED_CAP`).

The pump advances its durable checkpoint only past the contiguous
prefix answered 200, so delivery is at-least-once end to end: a sink
outage stalls the feed, never loses it, and a refusal pins the
checkpoint before the refused event.

The in-repo reference sink is `modules/app/loopback_sink`. It validates,
counts and digests each publish and answers 200 in order, and its
`linkdown_every` param scripts link loss to exercise re-issue. MQTT,
Kafka and AMQP delivery are quantum's `mqtt_sink`, `kafka_sink` and
`amqp_sink`, wired the same way. `configs/bare-metal-pi5-cdc.yaml` uses
`mqtt_sink`.

## Subscriptions

The pump is the PUSH form of the feed. `cdc_front` serves the PULL form:
a requester's `GET /cdc/<prefix hex>` (optionally `after: <revision>`) is
answered `200` flagged `HOLD|MORE`, then one BODY per change, each the
envelope above exactly as the pump publishes it, never past the
requester's credit; a compacted `after` is 410, and the requester ends the
subscription with ABORT. The subscriber owns its position, so there is no
checkpoint; both forms read the same windows through the same router
surface. The surface is in [guides/fronts.md](../guides/fronts.md#cdc-subscriptions-cdc_front);
the protocol in `modules/common/cdc_subscribe.rs`.

## Reading the feed by pages

A RESP client reads the same changes itself, from `model_edge_anchor`:
`FEED.READ <prefix> <from> <to>` opens the window of revisions after `from`
through `to`, and `FEED.READ <prefix> CURSOR <token>` reads the page after
the one that gave the token. `to` 0, or past the present, is up to now, and
"now" is fixed when the window opens. Each answer is
`[cursor, frontier, [[revision, timestamp, kind, key, value]...], whole]`.

A window is walked in key order, so the last revision on a page says nothing
of what is left. The cursor therefore holds the window's two ends, how many
of its changes have been read, and its frontier, with a check over them and
the prefix: one that is damaged, or was given for another prefix, is refused,
and so is one ahead of what the store has applied. A client that follows the
cursors reads every change once. What is written meanwhile belongs to the
next window, which the last page's cursor opens.

`whole` is 1 on the page that ends its window and 0 before it. `frontier` is
the closed timestamp as the window was opened, the same on each of its pages.
Once a window that reaches to now is whole, the client has every change
through it, and not before. A window given an end in the past is whole at
that end, and the frontier then covers changes the client has yet to ask for.

A value too large for a page has one of its own and is sent as it is read
from its chunks, whole, however large it is. If it cannot be read to its
end, or stops arriving for ten seconds, the connection is closed, because
the reply has begun: the client reads the same cursor again.

A transaction that has been aborted can leave a staged write that holds the
frontier back. Opening a window asks the store to settle any in its way, so
a client that polls is not held up by one for longer than it takes to ask.

## Lifecycle and retention

The feed reports its state on a gauge: created, backfill, streaming,
stalled, needs-backfill, wedged, halted. Wedged is 16 failures in a row of
the store (a refusal that means "not now" is waited out and not counted),
100 ms to 5 s apart, or a change whose key is too long to publish; it ends
with a restart. While it runs it holds a
retention claim with `compaction_coordinator` (source `WATCH`,
refreshed with an expiry `retention_budget_ms` ahead, default 60 s) so
MVCC garbage collection cannot outrun an in-flight feed. An expired
claim does not release the floor: the coordinator keeps honouring the
last floor a source asked for (and, with `WATCH` among its
`required_sources`, stops advancing until the source is fresh again),
so a pump that stops for good holds compaction at the position it
last claimed until it runs again.
