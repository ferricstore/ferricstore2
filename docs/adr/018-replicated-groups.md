# ADR-018: Replicated groups

Status: accepted (2026-11-21). Solo decision, step 5 of the 21 Nov
architecture plan the user approved ("Do all of it as you recommended");
no independent review is claimed. It follows the reviewed library decision
(`docs/library-decisions.md`: OpenRaft behind `wf-consensus`, no homegrown
Raft, subject to an adapter and fault-test gate). Phases land one at a time.
Amended by ADR-044 (20 Dec 2026): groups run OpenRaft 0.10.2, of the same
line, whose replication sends no entries read for a plan it dropped.
Amended by ADR-046 (20 Dec 2026): a node whose Raft core stopped by itself
stops too, with status 1.
Amended by ADR-054 (24 Dec 2026): a shard gives up its Flows before
it installs a snapshot's, and the entry log's window is sized by the machine.
Amended by ADR-055 (28 Dec 2026): a round larger than one entry is several.
Amended by [ADR-060](060-every-member-of-a-group-counts.md) (29 Dec 2026): a
member takes no entries its disk has no room for, and takes a snapshot early
when it is short of disk.
Amended by [ADR-064](064-a-temporary-login-renews-itself.md) (30 Dec 2026): a
member that does not lead passes the commands of temporary logins on.
Amended by [ADR-065](065-a-claim-that-finds-nothing-does-not-wait-for-the-disk.md)
(30 Dec 2026): a claim that took no Flow and changed nothing does not wait for
the disk or the group.

## Context

The node is one process: its group log, shards and cold files live on one
disk, and losing that machine loses the data and the service. Elixir runs
each shard as a Raft group with replicas on other nodes; the Python SDK's
topology client (`SHARDS`, lanes per range, status 5 `reroute`) and its
cluster failover test (three nodes, stop a range's leader, clients reroute,
KV, Flows and queries survive) expect that: per slot range, one leader node
that serves it, and a new leader with every acknowledged write after a
failure.

ADR-011 chose one group-committed log per node for throughput: one fsync
covers every shard's round (on macOS `F_FULLFSYNC` is device-wide, so a log
per shard costs a sync each). A Raft group per shard would give that up.

## Decision

**A replica set is one Raft group over one group log.** A group holds a set
of slots, all its shards and one log. Its members (three by default) each
keep a full copy: the leader's shard threads decide every request as today
and append the round's changes as one Raft entry; followers apply committed
entries through the replay path, so their shards are a hot copy and a new
leader serves at once.

**A cluster is one group** (27 Nov; this replaces "a node can be a member
of several groups"). Shards stay inside a node: one thread each owns its
records, so a node uses its cores without locks (ADR-011), but a shard is
not a unit of replication or placement. Elixir made each shard a Raft
group so leaders spread over nodes. Here that would need every node to
forward a shard's request to the node that leads it (Elixir's `:erpc`
forwarding), because queries over every shard, and parents and children in
different partitions, span shards; the one gain would be writes spread
over machines. One Rust leader serves about 25 times an Elixir node's
creates (ADR-011, one node, not replicated), so this waits until a
measured leader is the limit. Members share the shard count (an entry is
one shard's round), so it stays a setting rather than following each
machine's cores: since 10 Dec a node on its own defaults to a shard a CPU
(up to 16), and a member to 16 unless `--shards` sets it.

- **Consensus:** OpenRaft 0.10.1 (the released line; MIT or Apache-2.0;
  0.10.2 since ADR-044) in `wf-consensus`, its types private there.
  Storage adapters: the log store is the group log with each entry's log
  id (term, index) and vote kept durably, follower suffix truncation and
  purge before a snapshot (a purge removes the segments before its oldest
  kept entry, so opening replays from the highest purge: an older purge's
  mark can outlive the entries after it); the state machine is the group's
  shards.
- **Commit, not sync, releases replies.** The completer waits for the
  entry's commit (a majority holds it durably) instead of the local sync.
  The leader applied its own entries when it decided them, so applying a
  committed entry there only releases replies; followers decode and replay
  it. A leader that loses leadership drops its uncommitted in-memory state:
  its shards reload from its snapshot and committed log. A round without
  changes (reads only) waits for its shard's earlier rounds, as its
  answers may read their changes; since 10 Dec a round lost on a shard's
  lane loses the later rounds there too, so a read never answers with
  changes the group did not take. Before, a read in the round after a
  lost write answered with that write
  (`a_round_after_a_lost_round_on_its_lane_is_lost_too`).
- **A leader proposes while a quorum hears it** (27 Nov). OpenRaft refuses
  a leader's writes once no quorum acknowledged it within its lease
  (`election_timeout_max`), and the leader's shards applied a round before
  proposing it, so a refused round stopped the node as a lost one. A
  follower that pauses for a second (installing a snapshot, a stalled
  disk) while the other is down did that. The proposer now holds rounds,
  in order, until a quorum acknowledged the leader within half its lease,
  up to 30 s, or until it no longer leads; a client then waits for the
  quorum instead of the node stopping.
- **A member asks before it stands** (30 Nov). A member that heard no
  leader for its election timeout first asks the others whether they
  would vote for it (OpenRaft's pre-vote, which the peer protocol carried
  but the members left off), and stands only if a majority would. Before,
  it raised its term at once: a member cut off from the leader, or
  reopened before the leader's appends reached it, came back in a higher
  term, the leader stepped down at its first append to it, and the rounds
  the leader had in flight were refused, which stopped it as lost ones. A
  member that still hears the leader refuses, so a leader with a quorum
  keeps leading; a member cut off from it waits until it hears it again.
- **Rounds go to the group in batches it answers** (30 Nov). The rounds
  waiting go to the group as one batch, written whole in the term the
  leader offered it in or refused whole (OpenRaft's `write_many`), and
  the proposer waits for the group's answer (a request queued behind the
  batch) before the next. A leader's Raft core that stalled past the lease
  (a starved thread, a slow disk) took the next write before the quorum's
  acknowledgments queued behind it and refused it for the lease, though
  the leader led on: under stress that was every lost round, and a round
  sent after a refused one could still be written, so followers would
  apply it without the one before. A batch refused for the lease alone
  was not written, nor anything after it, so it is offered again once a
  quorum heard the leader, up to 30 s; any other refusal is a lost round
  as before.
- **Writes on the leader, reads on any member** (reads since 28 Nov).
  Writes go to the range's leader: a member that does not lead answers
  status 5 `reroute` (retryable, safe to retry), and the client refreshes
  `SHARDS`. A read-only command (queries, explain, query indexes, gets,
  history, info, policy gets, value reads, governance listings) is
  answered by any member: a follower asks the leader for its read index
  (the leader first confirms with a quorum that it still leads,
  OpenRaft's `ReadPolicy::ReadIndex`), waits until it applied through it,
  then reads its own shards, so it sees every write acknowledged before
  the read arrived; reads that arrive during one ask share the next.
  While a member knows no leader (an election under way, or the elected
  leader's first heartbeat not there yet), or the one it asks does not
  answer or no longer leads, it asks again, for up to 5 s, as a role
  change does (ADR-020; since 3 Dec, before which it refused at once). A
  member that gets no read index in that time, or that falls 5 s behind
  it, answers `reroute` as before, never a stale read. The SDKs send a query without a routing key to any
  member, as Elixir answers queries on any node. A leader's own reads ask
  too (since 10 Dec): it confirms with a quorum that it still leads before
  it answers, the same batched round a follower's ask costs. Before, it
  answered at once, so a leader cut off from the others answered reads
  without the writes the new leader they elected took
  (`a_leader_cut_off_from_the_others_answers_no_stale_read`).
- **Slot map.** The group holds every slot; `SHARDS` lists each shard's
  range with the group's current leader, and the leader's term is the
  route epoch, so a new leader is a new table.
- **Clocks.** Committed time stays the leader's wall clock, never earlier
  than the entry before it (`committed_now`), so a new leader whose clock
  is behind does not move time backwards for leases and due times.

## Phases

1. **Bridge and fault gate:** OpenRaft in `wf-consensus` with the group log
   as its log store, durable vote and log completions, truncation and purge;
   an in-process three-member cluster over a test network that drops, delays
   and partitions messages and crashes members, checking that committed
   entries survive and stay identical on every member.
2. **Node integration:** a replica set from configuration, a peer listener,
   commit-released replies, follower apply, `SHARDS` leaders and `reroute`.
   Landed 21 Nov (members configured as ADR-019 describes; the first
   `--member` flags are gone); the leader's shards
   propose rounds and reply at commit, followers replay committed rounds,
   `SHARDS` names the leader with the term as route epoch, and a lost round
   stops the process (status 75) for its supervisor to restart it.
3. **Snapshots:** log compaction at snapshots and snapshot install (shard
   images and cold files) for a member that fell behind or is new.
   Landed 21 Nov with one constraint: a leader's shards are ahead of the
   log (they apply a round when they decide it), so only followers take
   snapshots, at an exact applied position: the export requests reach every
   shard before any later replay. A snapshot holds each shard's portable
   image (finished Flows read back from cold files and inlined), the group
   keeps the newest on disk, sends it to a member the leader's log no
   longer reaches, and a restarted member starts from it. Members must
   share the shard count. Since 27 Nov a snapshot is never in memory whole
   (it was read, kept, sent and received as one byte vector, and sent in
   one frame of at most 256 MiB): it is a file in the member's snapshot
   store (`GroupSnapshots`: written as a stream, checked as it is read,
   finished, then adopted; one file sync when finished and one directory
   sync when adopted; a stopping member closes its store and its entry
   log, so work still waiting on the disk changes nothing more there: the
   store refuses finishing and adopting, and the log refuses every change,
   refuses at once a change still waiting on its sync (freeing the
   runtime thread a vote, truncation or purge holds; it was never
   reported durable) and its writer stops before its next write or
   segment removal). Each shard sends its image as blocks (its
   head, each record, its trailer; `image::blocks`) over a channel of 16
   blocks that the snapshot writer drains shard by shard, so a shard
   waits while the writer catches up; a transfer streams the file in
   frames of at most 1 MiB, a few chunks ahead of the connection, into the
   receiver's store; an install feeds each shard its blocks as they are
   read, the shard moving finished Flows to its cold files every 1,024
   records, and every shard takes its new state only once the whole file
   was read and its check held. An append whose entries do not fit one
   frame goes as several appends, each following the one before. The
   frame limit is a member setting (`max_frame_bytes`, 256 MiB by
   default). A leader trims its log too (26 Nov): once it applied
   `snapshot_every` entries past its newest snapshot, it asks the other
   members for a newer snapshot than its own, at most at its applied
   position (peer kind 7), keeps the first one offered as its own (saved,
   sent to members its log no longer reaches, and restored from at
   restart) and drops its log behind it as a follower does. A purge of
   the entry log never waits for the disk (2 Dec): `OpenRaft` purges on
   the member's core, and a purge that returned once durable held the
   core for its sync, which took up to 3.6 s under the stress run's load,
   so a leader purging behind its snapshot sent no heartbeat past its
   lease and a follower took over, losing the leader's rounds in flight.
   The purge is in order with every later change at once, and the
   segments behind it go on the entry log's notifier thread once it is
   durable. A test process records `OpenRaft`'s events to a file when
   asked (`WF_TEST_EVENTS`, see `docs/development.md`), each naming the
   member whose runtime thread emitted it. A member
   adopts one snapshot at a time and never one older than the snapshot it
   holds (1 Dec): a follower's build may end after the member installed a
   newer snapshot from the leader and purged its log behind it (`OpenRaft`
   then ignores the build), and adopting the build's older file removed
   the newer one, so the member could not restart (its machine restored
   behind its purged log). Before, only
   followers took snapshots, so a member that kept leading kept every
   entry on disk and in memory. A follower's snapshot holds committed
   entries only, which every member's log shares, so it stands for the
   leader's state at that position. Handing leadership to a follower
   whenever the log grew was the other way; it stops writes at every
   handover, where a fetch costs one snapshot's transfer per
   `snapshot_every` entries. A leader whose followers take no snapshots
   (or that leads alone) still keeps its whole log, so a cluster of one
   member is refused at start (ADR-019, 3 Dec). It asks over one kept
   connection per member, and a snapshot is saved on a blocking thread, so
   a save does not hold up the runtime that sends heartbeats; a stopping
   member waits (up to 10 s) for such work, so a stopped node writes
   nothing more to its directory.
4. **The SDK's three-node failover test** (several groups per node
   dropped, see the decision above). `tests/cluster/failover.py` runs the
   SDK's failover steps (less KV, which the node lacks) against three
   member processes: writes on the old route fail, sync and async clients
   reroute, acknowledged Flows and a query over them survive, and the
   stopped member rejoins. It needed reads on any member (above), and it
   found two older faults: a member whose promotion ended after another
   member took over stayed marked as leading (it now re-checks after the
   promotion, and the watcher demotes on every change while the member
   does not lead; since 26 Dec a demotion also ends a promotion that waits
   for its shards, so the member does not serve in between), and members started at once could share an epoch, so
   one skipped the other's rounds as its own (only rounds this member
   proposed in this process are skipped).
5. **A member that leads serves, however late its metrics say that it
   leads** (2 Jan 2027). A member's machine is promoted when it applies the
   first entry of its term, if the member leads then. `OpenRaft` publishes
   its metrics, which say so, once a round of its core; on a busy machine
   the core can win the election, hear that the entry is committed and have
   it applied within one round, and a lone voter can before the bridge has
   the metrics at all. The older metrics were taken for "does not lead", so
   the promotion was skipped and never tried again: a group with a leader
   that refused every request until the next election. The bridge now waits
   until the metrics say whether the member leads in that term. The core
   does not wait for the bridge in between, so the wait ends with its next
   round.
   The vote in the metrics lags further: it is the last one the disk saved,
   while the leader and the term are those the core is in. The proposer
   asked for a saved vote, so a leader that served before its own was saved
   called its first round lost, and a lost round stops the node. It asks for
   the leader and the term now. Under load, a lone voter did this in 17 of
   3,900 runs of the election tests.
   What is heard late can also be that a term is over. The bridge promotes the
   machine, and the watcher demotes it when the metrics say that the member no
   longer leads; they are two tasks. The watcher could look at the term, find it
   over, and demote only after the member had been elected again and the bridge
   had promoted the machine for the new term: again a leader that refused every
   request. The term and the machine now change together, under one lock
   (`machine/leading.rs`, `Leading`), and whoever has a machine follow names the
   term it means, so one that leads in a later term leads on. Found by review;
   `a_machine_told_late_that_a_term_is_over_leads_in_the_next` opens the gap.

## Consequences

A write's latency becomes a round trip to the nearest follower plus its
fsync, in parallel with the leader's own; throughput keeps group commit
because one entry carries a whole shard round. A cluster of three members
survives one member's loss with no acknowledged write lost.

Not decided here: membership changes of a running group. Roles of the
listed members, and changing them while the group runs: ADR-020.

## Alternatives considered for a leader's snapshots (3 Dec)

A leader keeps a follower's snapshot rather than taking its own, since its
shards are ahead of the log. Other designs, weighed after the stress run
of 3 Dec showed the chain taking seconds on a loaded macOS disk (the
review entry "Why a leader took over 30 s to trim its log under stress"):

- **A second state of committed rounds on the leader**, as Kafka's KRaft
  controller does: it decides on in-memory state that runs ahead of its
  log, rolls that back to the last committed offset when needed, and
  writes snapshots from images a loader builds of committed records only.
  Our followers are that committed state already; on the leader it would
  hold every Flow twice (a follower's snapshot was 1.25 GB at 2.4M Flows,
  ADR-022) and apply every round twice. KRaft's metadata is small.
- **The leader's shards stop at a barrier and image themselves** at the
  position the barrier gives, as a single node does (ADR-013), the
  snapshot kept once that position is committed: no follower needed, but
  every shard pauses at each snapshot (under 0.4 s per million live Flows
  by ADR-013's measurement) and holds its image in memory.
- **Shard state that can be captured without copying** (persistent maps,
  or versioned records exported while requests continue): pauses of about
  a barrier, at the cost of rewriting every shard structure and slower
  operations on each.

Kept: a follower's snapshot costs the leader no pause and no memory, the
parts it fetches are only those it lacks (ADR-023), and on Linux the chain
takes milliseconds once every 100,000 entries. Its gap, a leader with no
follower to snapshot, is closed by refusing a cluster of one (ADR-019).

## Amendment: an entry's bytes are shared, not copied (3 Dec)

A leader spent about 1.6 ms of CPU per 1k Flows in its group runtime
(profiled under the SDK queue benchmark: 11.4 ms in all, against 9.0 for
a node of its own), a third of it copying entries: a round's bytes were
copied to wrap them with the epoch, to encode the entry for the log, into
the log's kept copy and into its record; then, for each member, decoded
from the log into a new proposal and copied three times into the
request; and the leader's machine decoded each of its own entries only to
skip it.

A `Proposal` now holds its entry as the entry log keeps it (its kind, then
the epoch and the round's bytes) in one shared allocation (`Arc<[u8]>`),
written once when the round is proposed. Encoding an entry for the log
shares it, the log keeps the allocation it was given (the consensus log
port takes `Arc<[u8]>`), and decoding an entry the log returns shares it
again, for replication and the machine alike. A member's request is sized
first and each entry is copied into it once. A follower copies an entry
once out of the request it received. The bytes on the wire and in the
log's files are unchanged, so members on either side of the change work
together.

## Amendment: a request carries up to 4,096 entries and 16 MiB (3 Dec)

`OpenRaft` sends a member at most `max_payload_entries` entries a request
and waits for the answer before the next; its default is 300. Under the
SDK queue benchmark a leader wrote about 7,500 entries a second of about
7.5 KiB each (one a shard round), and a member's round trip (its append
and sync) under load let 300 entries through at about that rate: the
group committed no faster, and every client waited on it. A group of
three ran at about 100k Flows a second where one node of its own ran at
280k.

A request now carries up to 4,096 entries (`member::PAYLOAD_ENTRIES`),
and the log store ends a read for one at 16 MiB of entry bytes
(`log_store::REQUEST_BYTES`, the last entry crossing it, at least one),
through `OpenRaft`'s `limited_get_log_entries`, so a request of large
rounds stays bounded where 300 of them were not. An entry is still one round: a prototype that put each batch's rounds in one
entry gained no more, and would have changed what the snapshot cadence's entry
count means.

## Amendment: zero-copy follower replay, chunked hot export, and heartbeat suppression (12 Dec, Wave 10A)

- **Zero-copy follower proposals and borrowed hot-path replay.** `ReplicatedMachine::apply`
  now receives `CommittedProposal` slices referencing `Proposal::entry()` at
  offset 9 (`1 + EPOCH_BYTES`) with zero copying, mixed proposals stream
  directly into `ReplayItem::RawSlice` without intermediate owner vectors,
  whole single-shard proposals iterate via zero-alloc `sink::for_each_record`,
  and `ShardState::apply_raw_record` decodes the ten hot-path WAL tags
  (`CREATE`, `CLAIM`, `RECLAIM`, `COMPLETE`, `EXTEND_LEASE`, `TRANSITION`,
  `FAIL`, `RETRY`, `CANCEL`, `STEP_CONTINUE`) into borrowed slices (`BorrowedRecord`),
  avoiding 4–7 owned `Vec<u8>` allocations per record while falling back to
  `Logged::decode` on cold/stored tags.
- **Heartbeat suppression under sustained writes.** `OpenRaft` is configured
  with `heartbeat_min_interval: Some(100)` (`100 + 100 < election_timeout_min 500`),
  skipping redundant heartbeat RPCs while replication replies already prove
  liveness. (`broadcast_submitted_on_append` and eager multi-frame `stream_append`
  pipelining were benchmarked and intentionally rejected: both broke group-commit
  coalescing on followers and regressed 3-node throughput by 12–23%.)
- **Chunked hot-Flow snapshot export.** `ShardState::export_to` packs hot Flows
  as `[u32_be len][record]` frames into ~256 KiB `Exported::Framed` chunks
  instead of sending one `Exported::Block(Vec)` per Flow, producing bit-for-bit
  identical snapshot bytes while allowing all 16 shards to export in parallel
  without blocking on `BLOCKS_AHEAD = 16` after 16 Flows.

Interleaved A/B benchmark on a 3-node cluster (16 shards, macOS APFS, paired
runs vs `c22ad674`, together with the ADR-016/022/027 Wave 10A disk updates):
`rep3_saturated_cc` +14.6% (32.8k → 37.6k jobs/s, p50 36.4 → 26.5 ms, follower
CPU/job −33%), `rep3_push_pipeline` +12.8% (22.1k → 24.9k jobs/s),
`rep3_transition_many` +10.4% (23.9k → 26.4k trans/s, p99 38.6 → 29.3 ms),
`rep3_snapshot_under_load` +22.3% (8.2k → 10.0k jobs/s, p50 25.5 → 21.0 ms);
single-node `saturated_1000_cc` +49.8% (183.9k → 275.4k jobs/s, p50 16.8 → 10.8 ms).
