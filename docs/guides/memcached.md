# Memcached surface

The `memcached_stream_anchor` module serves the Memcached **ASCII
protocol** over TCP; `memcached_datagram_anchor` serves a single-key
subset over UDP. There is no binary protocol: no `0x80` request
magic, no opcodes, no quiet operations. Configure clients for
ASCII/text mode. Sources:
`modules/app/memcached_stream_anchor/mod.rs`,
`modules/app/memcached_datagram_anchor/mod.rs`,
`modules/common/memcached_codec.rs`.

## Command set (TCP)

This is the complete set with a handler; anything else — including
`touch`, `gat`, `gats`, `noop`, `verbosity` — answers `ERROR`, and
`cas` answers `SERVER_ERROR not yet supported` (its data block is
passed over). A storage command, `delete`, `incr`, `decr` or
`flush_all` ending in `noreply` is run and not answered.

| Group | Commands | Replies |
|---|---|---|
| Storage | `set`, `add`, `replace`, `append`, `prepend` | `STORED` / `NOT_STORED` |
| Retrieval | `get`, `gets` (multi-key) | `VALUE …` lines + `END` |
| Deletion | `delete` | `DELETED` / `NOT_FOUND` |
| Arithmetic | `incr`, `decr` | the new value / `NOT_FOUND` / `CLIENT_ERROR …` |
| Admin | `stats`, `flush_all`, `version`, `quit` | `STAT …` + `END`, `OK`, `VERSION 0.2.0`, close |

## Semantics and differences from stock memcached

- **Expiry** is the `exptime` field on storage commands, read as
  stock memcached reads it: 0 is never, up to 30 days counts from now,
  a larger value is a Unix timestamp, and a negative one or a time
  already past has expired. Expiry is applied on `set`, `add`, and
  `replace`; `append`/`prepend` leave the existing deadline untouched.
- **Flags** are parsed but not stored: `get` always renders the
  flags field as `0`. Clients that encode a serialisation format in
  flags (most language bindings do, for non-string values) will
  misdecode; store plain bytes.
- **CAS**: `gets` returns a real token — the key's `mod_revision`,
  a monotone unsigned 64-bit value — but no `cas` write consumes
  it. The token is informational only.
- **Arithmetic** is memcached's: unsigned 64-bit, `incr` wraps, `decr`
  stops at 0, and a missing key answers `NOT_FOUND` and is not
  created. A value that is not such a number (a negative one the Redis
  surface wrote, say) answers
  `CLIENT_ERROR cannot increment or decrement non-numeric value`. A
  `decr` that loses a digit stores the shorter number, without stock
  memcached's trailing space.
- **`append`/`prepend`** answer `NOT_STORED` for a missing key and do
  not create it. A value stored as chunks (over 1969 bytes) is not
  extended: `SERVER_ERROR object too large for cache`.
- **`flush_all`** flushes the node's whole keyspace, including keys
  written through the other protocol anchors in the same graph. A
  delay other than 0 answers `SERVER_ERROR delayed flush not
  supported`.
- **Pipelining**: replies leave in the order the commands were sent.
  A connection has 64 commands in flight, one per key of a `get`; the
  commands behind wait to run until replies leave.
- **No LRU eviction**: keys are removed only by `delete` or expiry,
  so `stats` carries no eviction fields.

## `stats`

`stats` answers exactly: `version` (`1.6.0-lattice`),
`pointer_size`, `curr_connections`, `total_connections`, `cmd_get`,
`cmd_set`, then `END`. The counters are also emitted on the
anchor's telemetry port (`cmd_get`, `cmd_set`,
`total_connections`).

## UDP

`memcached_datagram_anchor` implements the standard 8-byte UDP
frame header (`[request id][sequence][total][reserved]`, big-endian)
and serves single-key `get`, `set`, `delete` and `version`; any other
command gets the generic unknown-command reply, and multi-key `get` is
TCP-only. Its port is the `listen_port` param (11211 by default). UDP
exists in a deployment only when the datagram anchor module is in the
graph (`configs/single-minimal-memcache-udp.yaml` runs it beside the
TCP anchor on one `linux_net`).

A request is one datagram (`sequence 0`, `total 1`); anything else is
answered `ERROR`. A reply longer than one datagram is cut into
datagrams of at most 1400 bytes, header included (memcached's
`UDP_MAX_PAYLOAD_SIZE`), each under the request's id and numbered
`sequence 0..total`, every one but the last full. The client
reassembles them by sequence in any arrival order. A `get` answers any
value up to the point protocols' bound (`kv_large::VALUE_MAX`, 8192
bytes) whole — a value stored as chunks is fetched through a
large-read session first — as `VALUE … END`; a miss is `END`. Up to 4
large reads run at once; a fifth answers `SERVER_ERROR too many large
reads in flight` and reads whole when asked again.

Loss is memcached's: nothing is retransmitted. A reply the provider
channel cannot take at once is parked in one of 4 reply slots and sent
on over the next steps; past that its remaining datagrams are dropped,
and a client missing a datagram times out and asks again (under a new
request id).

A `set` carries its value inline in its one datagram: a value past one
data chunk (1969 bytes) answers `SERVER_ERROR object too large for
cache` — write it over TCP; it reads back over UDP.

## Errors

A command that was not served says so as `SERVER_ERROR`, never as a
miss, `NOT_STORED` or `NOT_FOUND`, which would say something about the
key. One that fails ends a multi-key `get` without its `END`.

| Condition | Reply |
|---|---|
| Routing epoch mismatch, no authority, store refused or timed out | `SERVER_ERROR not served, retry` |
| A replicated write the group did not take | `SERVER_ERROR no leader: not stored` |
| A write whose leader failed before confirming it: it may have been stored | `SERVER_ERROR outcome unknown: the leader failed mid-write` |
| The anchor cannot hand a write to the router (a `get` waits) | `SERVER_ERROR busy, retry` |
| Replies or large values waiting past their room | `SERVER_ERROR reply backlog full, retry`, `SERVER_ERROR large values backlogged, retry` |
| A value over 8192 bytes | `SERVER_ERROR object too large for cache` |
| A line that does not end within the receive buffer (the connection is closed) | `SERVER_ERROR receive buffer full` |
| Malformed line, or a key over 250 bytes | `CLIENT_ERROR bad command line format`; the connection is closed when a storage command's length does not read |
| A data block not ending in CRLF | `CLIENT_ERROR bad data chunk` |
| A delta that is not an unsigned 64-bit number | `CLIENT_ERROR invalid numeric delta argument` |
| Unknown command | `ERROR` |

## Configuration

The anchor is enabled by listing `memcached_stream_anchor` (and
optionally `memcached_datagram_anchor`) in the graph config with a
`listen_port`, wired to a `kv_request_router` ingress pair, exactly
as the [run guide](running.md)'s graphs wire the Redis anchor.
