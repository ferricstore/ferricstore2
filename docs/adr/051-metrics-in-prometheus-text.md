# ADR-051: Metrics in Prometheus text

Status: accepted (2026-12-23). The user's "do 1 and 2", given in answer to a
list whose first entry was a metrics endpoint ("Prometheus and Grafana can
alert on a lagging follower, slow disk or a growing queue") and whose second
was a backup of clusters. Nothing is stored. Design and review are solo; no
independent review is claimed. The idea is note 3, part A, of the notes of
18 December. Amended by [ADR-060](060-every-member-of-a-group-counts.md) (29
Dec 2026): `resource="group"`, and what each member has left.

## Context

Nobody can alert on this node without writing a client that polls it. Source
observations, at `b3a51c7d`:

- The health port answers `/health/live` and `/health/ready`, by hand, one
  request a connection (`supervision/health.rs`). It has no sign-in. The
  Elixir server serves `GET /metrics` beside its own probes.
- Each shard publishes how many Flows wait and are leased, and its request
  queue's length, in atomics a claim reads (`shard/driver/summary.rs`).
- The log's writer counts its syncs and times nothing. Both kinds of node
  write through it: a group's entry log is a `GroupLog` too.
- OpenRaft publishes its term, positions and, on the leader, each member's
  matched index and last answered heartbeat.
- A change to a Flow adds one event to its history, through three functions
  (`state/events.rs`), from about fifteen places.
- A counter that several threads change costs a cache line's trip between
  cores each time. The claim path is measured to the instruction.

## Decision

1. **`GET /metrics` on the health port**, in Prometheus' text format 0.0.4.
   It is on when the health port is. No new dependency: the page is lines.
2. **No names in it.** Labels are shard numbers, member ids, HTTP statuses and
   words from fixed lists; never a Flow type, id, partition, attribute or user.
   So the page needs no sign-in beyond the probes', and its length depends on
   the number of shards and members alone. Counts by type stay with
   `FLOW.STATS`, which signs in. A later part may add them behind a setting.
3. **A counter has one writer.** What a shard counts, its own thread adds in
   its own state and publishes once a round, as it does its summary. What the
   log counts, the log's writer publishes. A counter several threads share is
   allowed only where the request is refused, a connection opens, or an HTTP
   request is answered.
4. **Flow changes are counted where history is.** The functions that add an
   event take a `Recording`: the history's cap and the shard's `Tally` as one
   value. So a place that adds an event counts it, or does not compile. What a
   refused batch had counted is taken back with the rest of it.
5. **A change is counted by the member that decides it.** A shard publishes
   what it counted in rounds it served; replay, at the start or on a follower,
   is not counted. So the sum over members is the group's, and a restart
   counts from zero, which Prometheus expects.
6. **Everything else is read when asked**: Raft's positions, the log's queue,
   connection slots, the backup's state and the files' sizes. The age of the
   oldest due Flow is asked of each shard; one that does not answer within a
   second is left out, and the rest of the page is still given.
7. **One page is made at a time**, on a blocking thread: a scraper that asks
   often waits, and never costs more than one walk of the data directory. One
   that has waited 10 s is answered 503.
8. **A node on its own whose log failed is not ready.** It refused every
   request, and `/health/ready` still said 200. `ferricstore_ready` says what
   the probe says, so writing its test showed it. It keeps running, as before:
   unlike a group's member it has nothing else to rebuild from.

### What it says

| Name | Kind | |
|---|---|---|
| `ferricstore_build_info{version}` | gauge | always 1 |
| `ferricstore_ready` | gauge | what `/health/ready` says |
| `process_start_time_seconds` | gauge | |
| `process_resident_memory_bytes` | gauge | on Linux |
| `ferricstore_flows_waiting{shard}` | gauge | Flows that wait for a worker, now or for their time |
| `ferricstore_flows_leased{shard}` | gauge | Flows a worker holds |
| `ferricstore_oldest_due_age_seconds{shard}` | gauge | how long the longest waiting due Flow has waited |
| `ferricstore_shard_backlog_items{shard}` | gauge | items sent to the shard and not taken yet |
| `ferricstore_flow_events_total{event}` | counter | changes this node decided, by the history's names, and `reclaimed` for a claim of an ended lease and `expired` for a removal at retention's end |
| `ferricstore_busy_refusals_total{work}` | counter | requests refused as busy, `new` or `other` |
| `ferricstore_log_sync_duration_seconds` | histogram | a write of the log and its sync |
| `ferricstore_log_written_bytes_total` | counter | |
| `ferricstore_log_queued_bytes` | gauge | |
| `ferricstore_log_failed` | gauge | 1 once the log refuses writes |
| `ferricstore_disk_bytes{store}` | gauge | file sizes by what they hold |
| `ferricstore_snapshot_timestamp_seconds` | gauge | when the newest snapshot was written |
| `ferricstore_group_*` | gauge | in a group: `leads`, `has_leader`, `votes`, `term`, `last_log_index`, `applied_index`, `snapshot_index`. `votes` is 0 on a voter that lost its data until it caught up ([ADR-019](019-cluster-setup.md)), since 2 Jan 2027; before, it was 1 and a group that lacked its vote counted three voters |
| `ferricstore_group_member_lag_entries{member}` | gauge | on the leader: entries the member does not hold yet |
| `ferricstore_group_member_silence_seconds{member}` | gauge | on the leader: since the member last answered; `+Inf` until it first did |
| `ferricstore_group_member_memory_level{member}` | gauge | on the leader: how far the member's memory has run down as it last said, 0 with room for new Flows to 5 ([ADR-060](060-every-member-of-a-group-counts.md), as the next) |
| `ferricstore_group_member_disk_level{member}` | gauge | on the leader: how far its disk has |
| `ferricstore_backup_timestamp_seconds` | gauge | the newest moment the backup holds |
| `ferricstore_backup_base_timestamp_seconds` | gauge | when its newest base was taken |
| `ferricstore_backup_failing` | gauge | 1 while the last try failed |
| `ferricstore_connections{listener}` | gauge | `native`, `http` |
| `ferricstore_connections_limit{listener}` | gauge | |
| `ferricstore_connections_accepted_total{listener}` | counter | |
| `ferricstore_http_requests_total{status}` | counter | |
| `ferricstore_short_of{resource}` | gauge | 1 while the node refuses new Flows for want of `memory` or `disk`, or, on the leader of a `group`, of what most members have left; a member that does not lead says it of its own ([ADR-054](054-a-node-stays-within-its-memory-and-disk.md), as the next three) |
| `ferricstore_memory_limit_bytes` | gauge | the memory the process may hold, when the node keeps to a limit |
| `ferricstore_full{resource}` | gauge | 1 while hardly any `memory` or `disk` is left and the node also refuses what only adds to it ([ADR-056](056-a-node-with-no-memory-left-takes-only-what-frees-it.md), [ADR-057](057-the-last-of-memory-and-disk-is-for-finishing-flows.md)) |
| `ferricstore_disk_free_bytes` | gauge | on the disk of the data directory |
| `ferricstore_disk_size_bytes` | gauge | |

A name, once released, is a contract: dashboards hold it.

## Rejected

- *A metrics library* (`prometheus`, `metrics`): a registry of shared atomics
  is what decision 3 avoids, and the text format is a page of rules.
- *Counting commands by name.* Every request would change a shared line, or
  each connection would need counters merged at its end. The events say what
  the commands did, whichever command did it.
- *Counting in the log's records.* A batch logs after-images, which do not say
  what changed.
- *The HTTP listener's port.* It is for clients and may face them; the health
  port is for whoever runs the node.
- *Time by type and state* (note 3, part B) and *trace context* (part C): each
  its own decision. B costs work on every change; C stores bytes in each Flow.

## New files and types

- `wf-node`: `metrics.rs` with `Sources` (what the page reads) and
  `metrics/text.rs` with `Page`, `Family` and `Seconds` (the format);
  `composition/measures.rs`, what a `QueueNode` tells it (`Measures`,
  `ShardMeasures`, and `Measured`, what they are read from);
  `BackupStanding` in `composition/backup.rs`; `shard/state/tally.rs` with
  `Tally` (what a shard counted and has not published), `Recording` (what an
  event is added with) and `Counted` (what was published).
- `wf-storage`: `log/group/timing.rs` with `Timing` (the histogram, one
  writer), `SyncTimes`, `LogReading` and `LogGauge`, what the log tells;
  `usage.rs` with `Disk`, what the node's files take, and
  `resident_memory`. Both read files, which only this package may.
- `wf-consensus`: `group/member/status.rs` with `Status` and `Other`.
- `wf-api-tcp`, `wf-api-http`: `gauge.rs` with `Gauge`, what a listener tells
  of its connections, and for HTTP of its answers; `Taking` and `Counts`, what
  the listeners count.
- `wf-node/tests/process/metrics.rs`, `queue_node/measures.rs`,
  `queue_node/replica_measures.rs`; `wf-storage/tests/group_log/gauge.rs`.

## Design review (solo)

- *Does counting change what a Flow stores?* No: `Tally` is beside the records
  and in no image, log record or snapshot.
- *Can the page stop the node?* It takes no lock a shard holds. It asks each
  shard for one number, as a read does. The log's queue lock is held for one
  load.
- *A scraper that never reads* holds one task and one page until the write
  fails; its page was made before, so it holds no turn.
- *A request larger than one read.* A probe is still answered at its first
  line. For the page the request is read to its blank line first, for two
  seconds at most and keeping none of it: closing a socket with unread bytes
  resets it, which cuts the page short.
- *A listener that waits already holds the slot of the next connection.* It is
  taken off what is open, or an idle node would show one connection a
  listener.
- *Waiting Flows on followers.* Every member holds them, so summing members
  counts them once each. The guide says to join with `ferricstore_group_leads`.

## Checked

On 23 Dec 2026, macOS (Apple M4 Max), Rust 1.99.0. Linux is the gate's.

- **Tests first** for the log's gauge, what a node measures, the page and the
  long request: each failed on the code before it (no `/metrics`; a connection
  reset by a request longer than one read; counts of 0). The listeners' gauges
  and the format's unit tests were written with their code, not before it.
- **What the tests caught.** A node on its own whose log failed refused every
  request while `/health/ready` said 200: decision 8.
- **Every way a Flow changes**, on a lone node and through a group's leader:
  the counts by event equal what `FLOW.HISTORY` holds, a refused batch counts
  nothing, followers and a restart count nothing.
- **Prometheus' own tools** (`promtool check metrics`, `check config` and
  `check rules`) take the pages of a leader and a follower of three processes
  and the examples in `deploy/README.md` as they are. With one member killed,
  the leader's page said 3.1 s of silence for it after 3 s.
- **What it costs.** A Flow created, claimed and completed over the native
  protocol took 16,624 instructions of the server before and 16,746 after
  (+0.7%, the mean of five alternating runs of 300,000 Flows, which differ by
  100 to 200 among themselves). CPU time was 2.6 ms for 1,000 Flows with either
  and throughput within the runs' own spread. A page of 16 shards took 0.8 ms.
