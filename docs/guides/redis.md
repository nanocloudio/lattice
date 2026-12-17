# Redis surface

The `redis_edge_anchor` module serves a Redis-compatible RESP2
interface: any Redis client library connects and works within the
command set below. Sources: `modules/app/redis_edge_anchor/mod.rs`
(session, connection state) and `modules/common/redis_codec.rs`
(commands and replies).

## Protocol

The parser and every reply are RESP2. `HELLO` answers the handshake
(including `HELLO 3`) but neither direction switches framing: there
is no RESP3 push or typed reply support. Pipelining is supported and
per-connection response order is preserved.

`AUTH` is a single server password: the anchor's `requirepass` param
(empty means no auth required), compared in constant time. Until it is
given only `AUTH`, `HELLO`, `QUIT` and `RESET` run; anything else answers
`-NOAUTH Authentication required.`. `HELLO` without an `AUTH` clause keeps
the authentication the connection has. There are no ACL users. `SELECT` is
accepted and ignored — there are no
numbered databases.

## Command set

This is the complete set with a handler; anything else answers
`-ERR unknown command`. "Fenced" marks commands whose write goes
through Raft commit on a replicated graph; reads are served from
local applied state unless the graph sets `lin_reads: 1` (see the
[specification](../architecture/specification.md#read-and-write-semantics)).

| Group | Commands |
|---|---|
| Strings | `GET`, `SET` (`NX`/`XX`, `EX`/`PX`, `KEEPTTL`, `GET` option), `SETNX`, `GETSET`, `APPEND`, `STRLEN`, `MGET`, `MSET` |
| Counters | `INCR`, `INCRBY`, `DECR`, `DECRBY` |
| Keyspace | `DEL`/`UNLINK`, `EXISTS`, `KEYS`, `SCAN` (`MATCH`, `COUNT`), `FLUSHDB`/`FLUSHALL` |
| Time-series | `TS.ADD`, `TS.RANGE` |
| Transactions | none: `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` are refused |
| Pub/sub | `SUBSCRIBE`, `PSUBSCRIBE`, `UNSUBSCRIBE`, `PUNSUBSCRIBE`, `PUBLISH` |
| Connection | `PING`, `ECHO`, `QUIT`, `SELECT`, `AUTH`, `HELLO`, `RESET`, `CLIENT` (`ID`, `GETNAME`, `SETNAME`, `REPLY`), `COMMAND` |
| Operations | `LATTICE.RELOCATE`, `LATTICE.RELOCATING`, `LATTICE.RELOCATED` |

Notes:

- `UNLINK` behaves exactly like `DEL` (synchronous).
- `SET … GET` and `GETSET` answer nil when there was no previous value
  and an empty string when it was empty. `SET … NX GET` over a key that
  exists writes nothing and answers the value it holds; nil means the
  key was absent and is now set.
- `KEYS` walks the whole keyspace and answers every match in one reply;
  past about 16 KiB of them it is refused
  (`-ERR the keys do not fit one reply: use SCAN with MATCH`).
  `SCAN … MATCH` filters each page, so a page may be empty while its
  cursor is not 0. A pattern is at most 256 bytes.
- `FLUSHDB` and `FLUSHALL` are identical and flush the node's whole
  keyspace — including keys written through the other protocol
  anchors in the same graph.
- `MULTI`, `EXEC`, `DISCARD`, `WATCH` and `UNWATCH` answer
  `-ERR <command> is not supported: this server runs no Redis
  transactions`. Each command runs as it arrives; writes that must apply
  together go through the etcd `Txn` or a SQL transaction.
- Subscriptions are sessions held by a pub/sub worker. `PUBLISH`
  answers how many subscribers it reached on this graph, and a
  subscription survives its session moving from one worker to
  another. A channel or pattern name is at most 64 bytes, and a message
  with its channel must fit one 4 KiB frame
  (`-ERR message too large`); a message is delivered whole or refused.
- `LATTICE.RELOCATE [target]` moves every pub/sub session to worker
  `target` (default 1); it answers an error when a move is already
  in progress or the target is not wired. `LATTICE.RELOCATING`
  answers `1` while a move is under way, `0` otherwise, and
  `LATTICE.RELOCATED` answers `[moves completed, sessions moved,
  sessions that stayed]` for the last move. A placement change moves
  sessions the same way without a client asking.
- Multi-key commands (`MGET`, `MSET`, multi-key `DEL`) and `KEYS`,
  `SCAN`, `FLUSHDB` are accepted only when one range owns the whole
  keyspace; on a split keyspace they are refused (today as a generic
  `-ERR internal error`). `EXISTS` over several keys asks each key's own
  range. There is no hash-tag co-location scheme.

## Large values

A value over one chunk (1969 bytes) is stored as a chunk tree: `SET`,
`SETNX`, `GETSET` and `MSET` send its chunks ahead of the write, in the
connection's order (a chunk that did not land makes the write fail,
never half-land); `GET`, `MGET`, `GETSET` and `SET … GET` answer it
whole. `STRLEN` answers its length. `APPEND` and the counters do not
apply to a large value and say so.

A value is at most 8192 bytes (`-ERR value too large`), and a whole
command must fit the 9 KiB receive buffer (`-ERR receive buffer full`, and
the connection is closed). An `MGET` holding a large value answers up to
8 KiB in all; past it, it is refused `-ERR value too large`.

## Not implemented

No handler, answers `-ERR unknown command`:

- **Data structures** — hashes, lists, sets, sorted sets, streams:
  only the string type (plus `TS.*`) exists.
- **TTL commands** — `EXPIRE`/`PEXPIRE`/`TTL`/`PTTL`/`PERSIST`/
  `GETEX`/`SETEX`/…: `SET`'s `EX`/`PX`/`KEEPTTL` options are parsed,
  but there is no expiry-command surface.
- **Scripting** — `EVAL`, `EVALSHA`, `SCRIPT`, `FUNCTION`.
- **Server introspection** — `INFO`, `TIME`, `CONFIG`, `DBSIZE`,
  `TYPE`, `OBJECT`, `MEMORY`, `SLOWLOG`, `DEBUG`.
- **Pub/sub introspection** — `PUBSUB`.
- **Cluster and replication commands** — `CLUSTER`, `READONLY`,
  `REPLICAOF`, `PSYNC`, …: topology is the graph's, not the
  client's.

## Errors

Exact wire strings, from `modules/common/redis_codec.rs` and
`modules/app/redis_edge_anchor/mod.rs`:

| Condition | Reply |
|---|---|
| Routing epoch advanced | `-MOVED routing epoch advanced` |
| No authority for a fenced operation | `-CLUSTERDOWN no authority available for this operation` |
| Wrong value type | `-WRONGTYPE Operation against a key holding the wrong kind of value` |
| Quota refused | `-BUSY tenant quota exceeded` |
| A request or answer past what its path carries | `-ERR value too large` |
| A command that does not apply to a large value (`APPEND`, `INCR`, … over one) | `-ERR the command does not apply to a large value` |
| A replicated write the group did not take | `-CLUSTERDOWN no leader: the write was not applied` |
| A write whose leader failed before confirming it | `-CLUSTERDOWN outcome unknown: the leader failed mid-write, it may have applied` |
| The anchor's queues full (retry) | `-BUSY router backpressured`, `-BUSY pubsub worker backpressured`, `-BUSY too many commands in flight, retry`, `-BUSY too many scans in flight, retry`, `-BUSY large values backlogged, retry`, `-BUSY reply backlog full, retry` |
| Unknown command | `-ERR unknown command '<name>'` |

`-MOVED` and `-CLUSTERDOWN` reuse the closest standard client-retry
signals so an unmodified client re-resolves and retries; they are
not Redis Cluster redirection and carry no slot or address. Standard
clients treat `CLUSTERDOWN` as retryable; retry with backoff, since
the usual cause is a leader election in progress or a lost quorum.

## Configuration

The anchor is enabled by listing `redis_edge_anchor` in the graph
config with its `listen_port` (and optionally `requirepass`) params,
wired to a `kv_request_router` ingress pair. The
[run guide](running.md)'s graphs show the full wiring, validated
end to end with `redis-cli`.
