# ADR-017: Backpressure

Status: accepted (2026-11-21). Solo decision, step 4 of the 21 Nov
architecture plan the user approved ("Do all of it as you recommended");
no independent review is claimed.
Amended by ADR-054 (24 Dec 2026): a node short of memory or disk
answers `busy` to new Flows whatever waits, and what may wait is sized by the
machine's memory.
Amended by ADR-055 (28 Dec 2026): a round ends at a number of bytes, and a shard
of a group waits while too much is proposed and not committed.
Amended by ADR-056 (28 Dec 2026): a node with hardly any memory left answers
`busy` to what only adds to it, too.
Amended by ADR-057 (28 Dec 2026): changes are `busy` while the log would take the next
snapshot's room on the disk, and a shard whose log failed refuses before it applies.
Amended by [ADR-060](060-every-member-of-a-group-counts.md) (29 Dec 2026): a leader is
`busy` for want of what most members have left, too.

## Context

Nothing in the node had a size limit. A connection's reader decoded and
dispatched every frame as soon as it arrived; each shard's request channel,
the group log's write queue, the completer's queue and each connection's
reply channel grew without bound. A client that pipelines faster than the
disk syncs, or one that never reads its replies, grew the node's memory and
every other client's latency until the process failed.

## Decision

Three limits, each a wait or a refusal before any work runs:

1. **The log's write queue.** `GroupLogLimits::max_queued_bytes` (64 MiB by
   default): an appender waits while the record bytes queued for the writer
   are at the limit, and continues when the writer takes them; a writer
   failure or close wakes it with the error. A slow disk then stalls the
   shard threads, so requests wait in the shard queues, where admission sees
   them, instead of in memory behind the log.
2. **Shard admission.** Each shard counts the items sent to it and not yet
   taken (a batch counts each item; the counter is raised before the send
   and lowered when a round takes the requests). A client request is refused
   with `ServiceError::Busy` when a shard it needs is at its class's limit
   (`Admission`, per shard: 16,384 items for requests that start Flows,
   65,536 for others). Every shard of a request is checked before any part
   is sent, so a refusal never leaves part of a batch done and is always
   safe to retry. Starting Flows is refused first, so the work that finishes
   Flows keeps draining the backlog. The node's own requests (snapshots,
   policy copies, schedules, sweeps, credit releases) and admin reads are
   never refused. The binary's `--max-new-backlog` and `--max-backlog` set
   the two limits.
3. **Per connection.** `ServerInfo::in_flight` (4,096 requests and 64 MiB of
   request bodies by default): a request holds permits for itself and its
   body until its reply is written; without permits the reader waits, so the
   client is held back by TCP flow control. A body over the byte limit waits
   until nothing else on the connection is in flight.

`Busy` is Elixir's busy reply: status 4 and a map with `code` `busy`,
`retryable` and `safe_to_retry` true and `retry_after_ms` 100. The Python
SDK already retries producer writes on it with its backoff policy.

## Consequences

Memory under overload is bounded by the limits: per shard, the backlog
limit's requests; for the log, one queue of `max_queued_bytes` plus the
batch the writer holds; per connection, its in-flight permits. Clients see
`busy` instead of growing latency, and creates are shed before claims and
completions. The counters cost one atomic add per request and one atomic
subtract per shard round.

A connection whose in-flight requests are all parked blocking claims reads
nothing more until one of them returns (at its `block_ms`); a client that
parks thousands of claims on one connection should use more connections.

Not decided here: limits from measured drain rates instead of fixed item
counts, and a node-wide memory budget.

## Amendment: what a batch's items share counts for each of them (23 Dec)

A batch (`FLOW.CREATE_MANY`, the `_MANY` changes, `FLOW.SPAWN_CHILDREN`)
names once the options its items share, and the node keeps them for each: a
16 MiB frame with 100,000 items could ask for more than a terabyte. A batch
whose shared options, times its items, pass 64 MiB is refused whole before
any is copied, `ERR batch expanded payload exceeds limit`. That is what one
connection may have in flight, so a batch that names them once may hold what
batches that repeat them could: 10,000 Flows that share a payload of 6 KiB,
or 100,000 that share 600 bytes of options.

## Amendment: Elixir's connection limits, and the node's share (4 Dec)

A comparison with Elixir's native listener found the node without its
connection limits. The node now keeps them, under Elixir's setting names
and defaults (`wf-node` `settings::connections`, `wf-api-tcp`
`session::budget`):

- **Idle timeout** (`FERRICSTORE_NATIVE_IDLE_TIMEOUT_MS`, 90 s): a
  connection with no request in flight that sends nothing for it is
  closed; one waiting on a request (a blocking claim) is not.
- **Send timeout** (`FERRICSTORE_NATIVE_SEND_TIMEOUT_MS`, 15 s): a write
  of replies the client does not take within it closes the connection.
- **Response limit** (`FERRICSTORE_NATIVE_MAX_RESPONSE_BYTES`, 64 MiB,
  the value the handshake announces): a larger reply is answered with a
  bad request, "ERR native response byte limit exceeded". Replies are no
  longer bounded by the 16 MiB request frame limit, which the handshake
  never said.
- **Outbound limits** (`FERRICSTORE_NATIVE_MAX_OUTBOUND_BYTES_PER_CONNECTION`,
  128 MiB; `FERRICSTORE_NATIVE_MAX_GLOBAL_OUTBOUND_BYTES`, 512 MiB): a reply
  that would pass a connection's or the node's bytes waiting to be written
  closes its connection, as Elixir's does.
  To avoid global atomic contention across thousands of connections, each
  connection may cache a per-connection local reserve of at most
  `min(64 KiB, floor(max / (2 * max(max_connections, 64))))` bytes from
  `node_outbound_bytes` (aligned to 1 KiB). Across all active connections,
  cached reserves can hold at most `max/2`, placing the effective global
  outbound ceiling for queued replies in `[max/2, max]` (while never
  exceeding `max`). When the computed chunk is below 1 KiB (small limits),
  connections use exact direct global accounting with no local reserve;
  cached reserves are returned immediately when a connection parks idle,
  on `close()`, and on `Drop`.
- **The node's inbound share** (`FERRICSTORE_NATIVE_MAX_GLOBAL_INBOUND_BUFFER_BYTES`,
  256 MiB): request bytes in flight across every connection. Past it a
  connection's reader waits, as past its own limit, where Elixir closed
  or answered busy: holding a reader back keeps this ADR's one answer to
  a client sending faster than the node drains.

The frame deadline and each connection's in-flight requests and bytes are
settings too (`FERRICSTORE_NATIVE_FRAME_ASSEMBLY_TIMEOUT_MS`,
`FERRICSTORE_NATIVE_MAX_INFLIGHT_PER_CONNECTION`,
`FERRICSTORE_NATIVE_MAX_QUEUED_REQUEST_BYTES_PER_CONNECTION`). Every limit
is a positive number. Elixir's lane, chunk, pipeline and session budgets
have no counterpart: the node serves no chunked frames or subscriptions,
and a connection's in-flight limits bound its lanes and pipelines.
