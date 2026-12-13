# ADR-024: The entry log keeps its newest entries in memory, the rest on disk

Status: accepted (2026-11-29). Solo decision after the user chose memory
as the next step ("k go"); no independent review is claimed.

## Context

A replicated member's entry log (ADR-018) kept every entry since its last
purge in memory for readers, beside the group log segments that hold the
same bytes durably. A member purges behind a snapshot, every 100k entries
by default, so between purges it held up to 100k entries: on the SDK queue
benchmark (three members), 492 MB of log at 800k Flows before the first
snapshot, and at 2.4M Flows RSS of 3.3 to 3.4 GB on every member against
about 2 GB for a node of its own with as many Flows. Nearly every read is
of the newest entries: applying committed entries and replicating to
followers that keep up. Older entries are read only for a follower that
fell behind, or replayed on open.

## Decision

- **A window.** The entry log keeps the bytes of its newest entries up to
  64 MiB (`WINDOW_BYTES`; `EntryLog::open_keeping` takes another) and
  drops the bytes of older ones once their batch is written; it keeps
  every entry's id and where it is.
- **Where an entry is.** The group log, when its owner asks
  (`GroupLog::track_positions`), keeps for each batch it writes the block
  its first record went to (segment and offset) and the record's index in
  it, until the owner takes it; recovery reports the same for every record
  it read. The entry log takes a batch's position when it drops the
  batch's bytes, and its own records (votes, marks, truncations, purges) at
  once; passing a batch drops the positions of the batches before it (a
  truncated suffix's), so none pile up.
- **Reading back.** An entry not in memory is read from its block
  (`GroupLog::read_block`: the header, then the block, checked by its
  CRC), the last block read kept for the next read, as a follower catching
  up reads a run of them. Truncations and purges work on ids as before.
- Opening reads every record, as before, then drops the bytes beyond the
  window at once.

## Consequences

Measured on a three-member group (4 SDK clients on the leader) against
004963b: at 800k Flows every member 0.9 GB instead of 1.3 to 1.38; at
2.4M Flows (three alternating pairs) leader RSS 3.40 to 2.03 GB, followers
3.32 to 2.11 GB, leader CPU level (11.4 ms per 1k Flows), followers 8.8
to 8.4. A follower that fell behind reads its missing entries from disk,
a block at a time. A first version took a batch's position with every
earlier one's: a leader saves its vote after its group's first entry, so
the vote's batch dropped that entry's position and the leader never let
any entry go (found measuring: the leader's memory did not fall;
`a_vote_saved_after_an_entry_leaves_the_entries_before_it_to_disk`).

## Amendment (2026-12-13): a failed cold read is an error

Found by the project reviewer at a36f4b7a (released 0.2.7): `EntryLog`
read an entry it had dropped from memory from its block, and when that
failed (an I/O error, a checksum mismatch, a segment cut short) it
stopped and answered the entries before it, as if the log ended there.
`LogStore` decoded whatever it got, so the state machine's apply stream
ended early and OpenRaft 0.10.1, which checks that the stream reached
the batch's last index only under `debug_assertions`, reported the batch
applied: a release build advanced past a committed entry it never took.

- **Reads fail.** `entries`, `entries_budgeted` and `entries_substituting`
  (and the `ConsensusLog` port) return `Result<Vec<Entry>, ReadFailed>`;
  `ReadFailed` holds the entries read before the failure and an error
  naming the entry. A plain short `Ok` is no failure and no longer stands
  for one: a range past the last entry or before the first kept one, a
  byte budget that ends a read before the entry that would fail (it is
  never read), and an own-node entry substituted from its head bytes
  (never read from disk) stay `Ok`. An entry a purge or truncation took
  while the read went on is gone, not unreadable, and ends the read
  short.
- **The log store.** `entries_stream` yields the entries before the
  failure and then the error; `try_get_log_entries` returns the error;
  `limited_get_log_entries`, which OpenRaft lets answer less than asked,
  returns the entries before the failure, or the error when there are
  none.
- **The bridge.** `Bridge::drain_entries` takes an entry only at the
  previous index plus one, the first at the applied position plus one
  (any first index while nothing was applied), so a stream that skips an
  entry or ended before its batch did stops the member with a storage
  error whatever OpenRaft checks.

No WAL, on-disk, snapshot or wire change. Solo decision on the
reviewer's finding; no independent review is claimed.

## Amendment: followers keep a smaller window (13 Dec, Wave 12D)

Solo decision, no independent review claimed. The design came from a
read-only analyst and critic pass over v0.2.7 (a36f4b7a).

**Policy.** A replicated member's log keeps a window by its role.
`QueueNodeConfig::leader_log_window` and `follower_log_window` set them,
both defaulting to `WINDOW_BYTES` (64 MiB; the follower's through one named
constant, `FOLLOWER_LOG_WINDOW` in `composition.rs`): no bench has measured
a smaller follower window, so the machinery ships with both windows equal,
and a node keeps the memory it kept before the two windows existed. A node
that is not replicated ignores both, and there is no command-line or
environment setting (a member's windows are fixed when its node is built). A
member opens at the follower window. When its blank entry commits and its
shards serve, the promotion grows the window to the leader's before the role
flips to leader, so no round it logs as leader is dropped first; a demotion
shrinks it to the follower's once the member no longer serves as leader (the
shards are told to go quiet, and the shrink does not wait for them). The leader window
is raised to the follower's when set below it, so a promotion never drops
bytes. A mutex orders the two changes, so a demotion still dropping bytes
never shrinks the log of a member promoted again meanwhile.
`EntryLog::set_window` stores the window and drops the bytes of the oldest
entries whose batch was written, 4,096 entries per hold of the log's lock (a
full 64 MiB window of small entries is hundreds of thousands, which in one
hold would stall the new leader's appends and every reader); growing is O(1)
and reads nothing back. Reads return the same entries whatever the window: a
randomized differential of appends, truncations, purges, window changes and
reopens against a model that knows no window checks it. Nothing on disk or
on the wire changes.

**Why it is safe for a follower that becomes leader.** Eviction drops bytes,
not entries: a segment is removed only past the oldest kept entry, so an
evicted entry stays readable until a purge. A member that evicted what it
applied and then leads brings a lagging member up from its log (cold reads,
a block at a time) or, behind its snapshot, with the snapshot; two node
tests (`replica_trim`) run both paths with a follower window of one byte,
and the consensus tests run OpenRaft's storage suite, a leader loss with a
restart and the seeded lossy runs with every entry evicted.

**Cost.** With a follower window below the leader's, a follower more than a
window behind its append tail applies cold: each block is a file open and a
read, its CRC and a decode, and the entry is copied again on decode. That
happens while a snapshot pauses the shards, on a GC or disk stall, or on the
slow third member of a saturated group. The cost is follower CPU, not
durability. A frame received from the leader (up to 16 MiB) stays alive
while any of its entries is in memory, so the saving is below 64 MiB minus
the window when frames are large; the window should not go below the typical
frame. An entry above the window (entries go up to 32 MiB) is applied cold
every time. Opening still reads every record and the member's recovery then
reads what lies beyond the window again, so the restart peak is unchanged.

**Measured.** The default stays at 64 MiB because no variant showed a gain
that stands out from the run-to-run spread. Interleaved release builds on
one quiet Mac (16 shards, three members in one process group, 0 errors),
differing only in `FOLLOWER_LOG_WINDOW` (a 64 MiB control that runs the new
code, 16, 8 and 2 MiB) and in a uniform arm (both windows 8 MiB). Physical
footprint is the figure: macOS `ps` RSS keeps pages the allocator freed.

| Scenario (runs) | Arm | Followers' footprint | Leader footprint | Throughput | CPU |
|---|---|---:|---:|---:|---:|
| `rep3_saturated_cc` (3) | base | 878 MB | 387 MB | | |
| | 64 (control) | 903 MB | | | |
| | 16 | 771 MB (-12%) | | | |
| | 8 | 843 MB (-4%) | | | |
| | 2 | 802 MB (-9%) | | | |
| | uniform 8 | 798 MB (-9%) | 294 MB (-24%) | | |
| `rep3_saturated_cc` (6) | 16 vs base | 847 -> 830 MB (-1.9%) | +5% | +2.3% | +7.5% |
| | 8 vs base | +2.3% | | -1.2% | +10% |
| `w12d_rep3_backlog`, 1M queued Flows (3) | 16 vs base | 1,971 -> 1,950 MB (-1.1%) | +3.0% | -2.3% | +2.3% |
| | uniform 8 vs base | 1,971 -> 1,890 MB (-4.1%) | 960 -> 942 MB (-1.9%) | -2.2% | -2.3% |

The 64 MiB control differs from base by +3% in the first set, which is the
spread of this measurement: CPU about 10%, throughput 8-15%, footprint
3-5%. Every follower-window result is inside it. The bound explains why:
the window caps what a member keeps, and even at 1M Flows each member's
group log is 141 MB (283 MB on the two followers), so a 16 MiB window can
free at most 48 MiB a follower, about 5% of the followers' footprint. The
record state, not the entry log, is what grows with the backlog.
`rep3_snapshot_under_load` showed no stall, throughput or p99 cost in any
arm. The uniform arm's leader saving (-24% in the first set, -1.9% in the
second) is not reproduced, and no bench exercises a failover or a lagging
member behind a small leader window, so it is not proposed. The role
hooks and the second window ship as machinery with equal windows; a change
of `FOLLOWER_LOG_WINDOW` needs a bench in which the log is far larger than
the window (a long lag or a slow member) and a failover with a lagging member.
