# ADR-013: Queue node lifecycle: reclaim, blocking claims, retention, snapshots

Status: accepted (2026-11-20). Amended by ADR-054 (24 Dec 2026): a node
short of disk takes a snapshot sooner, and a snapshot is taken and loaded in
pieces, not whole. Amended by ADR-056 (28 Dec 2026): its file is synced as it is
written.
Amended by ADR-057 (28 Dec 2026): one follows the last sooner while changes wait for
it. Amended by ADR-058 (28 Dec 2026): it holds a long history's lists once. Amended
by [ADR-059](059-a-change-logs-what-it-changed.md) (29 Dec 2026): a logged change
may say only what it changed.

## Context

ADR-011 step 3 put the queue (create, claim, complete) on shard threads behind
the group-committed log. Four gaps remained:

- The SDK sends `reclaim_expired = true` by default (`protocol_flow_codec.py`
  encodes `payload.get("reclaim_expired", True)`), and Elixir defaults it to
  true with `reclaim_ratio` 25. The node refused every such claim, so only
  clients that turn reclaim off could work.
- Blocking claims (`block_ms`) were refused.
- Completed Flows stayed in memory forever.
- Nothing wrote a snapshot, so `remove_before` never ran: the log grew forever
  and a restart replayed all of it.

Also found while designing blocking claims: a claim without a partition filter
is split over shards by their counts of indexed Flows, and a shard with a zero
share is not asked. A claim for one Flow therefore asked only the first shard
with indexed Flows, and returned nothing when that shard's Flows were scheduled
later even though another shard had a due Flow. A blocking claim would wait
forever on that.

## Decision

1. **Expired-lease reclaim follows Elixir's order.** Each shard indexes leased
   running Flows by lease deadline beside its due index. With reclaim on and a
   positive ratio, a shard claims its share as Elixir's router does: for one
   Flow, a due Flow first and an expired lease second; for more, expired
   leases up to `ceil(share * ratio / 100)` (at least 1), then due Flows, then
   expired leases for the rest. A claim for state `running` takes only expired
   leases. A ratio of 0 takes due Flows first and expired leases for the
   rest. The reducer's `Reclaim` operation decides each one (new lease, next
   fence, logical run state kept). Reclaims are logged with their own record
   tag so older logs still decode. A ratio outside 0 to 100 is refused with
   Elixir's error text.
2. **A claim asks again on shortfall.** The first round keeps the weighted
   split. When it returns fewer Flows than the limit, the node asks every
   shard that may still have some (not asked yet, or filled its share) for
   its count of claimable Flows now. That count is a read that waits for no
   sync. The node then splits the remainder by those counts and claims again,
   for at most four rounds. The same count reports the earliest future due time
   of matching Flows, including lease deadlines when reclaiming.

   Since 11 Dec a claim without a partition filter for more Flows than there
   are shards fills its batch from one shard at a time (`split_sticky`),
   starting from the shard its turn names and spilling to the next only past
   that shard's count, so a batch waits for one shard round instead of the
   slowest of all of them; follow-up rounds take the counted remainder the
   same way. Claims for at most one Flow per shard and claims with a
   partition filter keep the weighted split. `FLOW.COMPLETE_AND_CLAIM`
   starts from the shard its completions were on, so both halves share one
   shard round, except on every shard-count-th turn, which hops to the next
   shard in a cycle so a worker visits every shard and no shard's Flows wait
   behind a backlog on another. Which due Flows a batch takes changes; the
   priority peek, reclaim order and partition FIFO do not.
3. **Blocking claims park in a waiter thread.** `block_ms` of 0 waits until a
   Flow arrives, as in Elixir; above 4,294,967,295 is refused with Elixir's
   text. A blocking claim that finds nothing parks in
   `wf-node::supervision::waiters`. It is retried when a shard applies a create
   of its Flow type, or at the earliest future due time from step 2. At its
   deadline it replies with an empty list. Lost wake-ups are ruled out by a
   node-wide epoch: a shard increments it after a round that made Flows
   claimable, then checks whether anything is parked; a claim reads it before
   its attempt, and parking retries at once if it moved. A connection that
   closes cancels its parked claims, so the claims do not hold the connection
   task. Parked claims are capped at 65,536; one more is refused. Stopping the
   node fails parked claims as unavailable.
4. **Completed Flows are kept for a retention period, then removed.** The
   default is Elixir's terminal retention, 7 days (`--retention-ms`). Each
   shard removes expired terminal Flows at the start of a round, at most
   4,096 a round, and on an idle tick every 250 ms. It logs each removal as an
   `Expire` record listing the removed Flows, so replay removes the same Flows
   at the same log position. After removal the id can be created again.
   Terminal Flows get no other logged change, so the removal record is the
   only one replay needs.
5. **Snapshots let the log drop old segments.** A snapshot thread
   (`wf-node::supervision::snapshots`) starts a snapshot once the log has
   moved `snapshot_segments` segments (default 2, so 256 MiB) past the
   previous snapshot's base:
   1. `rotate()` returns segment N; every earlier append is in lower
      segments.
   2. Every shard is asked to capture. Between two requests, a shard encodes
      its records and logs `Marker { snapshot, shard }` in its own order. Its
      capture is then exactly its records logged before its marker.
   3. When every marker is durable, the thread decodes the whole snapshot
      again and restores every record through the domain, so an unreadable
      snapshot is never written. It then writes `snapshot-<k>` through
      `wf-storage::snapshot`: a temp file, the bytes, a SHA-256 trailer, a
      sync, a rename, and a directory sync.
   4. `remove_before(N)`, then older snapshot files are deleted.

   Opening the node loads the newest snapshot and routes its records to
   shards by partition, so the shard count may change. It then replays the
   log: a record whose owner (its shard under the snapshot's shard count) has
   not yet logged marker k is already in the snapshot and is skipped. Markers
   of other snapshots are ignored. A damaged newest snapshot, or a missing
   marker, refuses to open: the segments it covered may already be gone.
   `QueueNode::snapshot()` runs the same steps on demand.

   The data directory holds `log/` and `snapshots/`.

## Placement

| Part | Crate and module | Policy change |
|---|---|---|
| Reclaim, block and cancellation fields of the queue contract | `wf-application::commands::queue` | none |
| Shortfall rounds and blocking state machine | `wf-node::composition::claim` | none |
| Waiter thread, snapshot thread | `wf-node::supervision::{waiters, snapshots}` | covered by `wf-node::supervision` in `thread_owner_modules` |
| Snapshot encoding | `wf-node::supervision::shard::image` | none |
| Snapshot files | `wf-storage::snapshot` | added to `durable_sync_modules` |

## Consequences

- SDK workers with default options (reclaim on) work against the node.
- A snapshot briefly holds every shard's encoded records in memory, and a
  shard pauses while it encodes its own. Measured in the progress notes.
- Retained terminal Flows stay in memory until they expire. With the 7-day
  default, memory is bounded by throughput times 7 days. Spilling them to
  disk is not part of this ADR.
- Every expiry adds one log record per sweep; one record covers up to 4,096
  Flows.

## Progress

- Decision 1 done: expired-lease reclaim (ADR013-RECLAIM1).
- Decisions 2 and 3 done: shortfall rounds and blocking claims
  (ADR013-BLOCKING1). Parked claims are woken by creates whose type, state and
  priority match; a claim with a partition filter may wake for a create in
  another partition, try, and park again.
- Decision 4 done: retention of terminal Flows (ADR013-RETENTION1).
- Decision 5 done: snapshots (ADR013-SNAPSHOT1). Release build, M4 Max,
  16 shards, 1,000,000 created Flows: a snapshot took 330-390 ms end to end
  (126 MB, about 126 bytes per Flow, written and synced), and reopening the
  node from it took 0.66 s. Shards capture in parallel; each pauses only
  for its own encoding, a part of that time.
- SDK queue benchmark after all five decisions, alternating with the
  previous commit (7dc4c42) on the same busy machine (load average 8 to 10):
  one client, 100,000 Flows, five runs each: median 62,978 flows/s against
  58,182, CPU 9.9 against 9.8 ms per 1,000 Flows, RSS 185 against 162 MB
  (the removal index and leased index). Four clients, 400,000 Flows, two
  runs each: 238,674 and 233,543 against 234,955 and 236,162 flows/s, CPU
  8.8 against 8.0 ms per 1,000 Flows (shortfall rounds when clients race).
  This morning's 75,763 flows/s ran on a quieter machine and is not
  comparable.
- Stage 5 Wave 10B (zero-allocation direct arrival staging & O(n) coalescing):
  direct transitions, retries, and transitioning signals no longer call
  linear-scan `Arrival::merge_borrowed` on every live change. Instead,
  `ShardState` stages a 16-byte `Copy` `FreedEntry` (interned `type_id`,
  `state_id`, `part_id`, `priority`, and precomputed `Names::epoch_bucket`)
  and flips its bit in a round `BucketMask`. Dekker's `SeqCst` epoch bump
  still runs for every touched bucket, while `Arrival` materialization runs
  only when at least one touched bucket has a parked claim, coalescing
  entries (and `ArrivalCoalescer` in `waiters`) in O(n) via foldhash above
  8 distinct keys so rounds with hundreds of distinct named partitions avoid
  O(n²) scans.
- Wave 13: failed snapshots wait (14 Dec). The snapshot thread asked every
  250 ms, and a failed attempt rotates the log but moves the base, so the
  snapshot stays due: a fault that lasted left a log segment per attempt,
  and a full snapshot file per attempt when only the directory sync failed
  (ADR-021): up to 345,600 attempts a day. Each failure in a row now doubles
  the wait before the next try (250 ms, 500 ms, 1 s, ... up to 60 s: a
  snapshot is due by segments, not by time, so there is no cadence to cap it
  at; about a minute is the longest a node waits to notice the fault is
  gone, up to 1,440 attempts a day); a snapshot in place, taken by the
  thread or by `QueueNode::snapshot()`, starts the waits again, and
  `QueueNode::snapshot()` is not itself waited for. The wait bounds the
  rate, not the bytes: a fault that lasts still leaves a snapshot and a
  segment per attempt until one is taken.
- A wake is passed on (22 Dec). An arrival of N Flows wakes N waiters, which
  is enough only while each takes the Flow it was woken for. Two Flows arrive,
  one in partition `a` and an urgent one in `b`: the first wakes a claim of
  every partition, which takes the urgent one; the second wakes a claim of `b`
  alone, which finds it gone. The Flow in `a` then waited, beside parked claims
  that could take it, until another Flow arrived or their `block_ms` ran out;
  they even answered with no Flows (20 of 20 runs). The same happens with a
  waiter that names a priority. So a waiter is told the arrival that woke it
  (`waiters/woken.rs`), and a claim that ends without a Flow of that partition,
  state and priority passes the wake on to the next waiter. In full (23 Dec):
  - *Claims for the same work* pass nothing on once they took any Flow: whoever
    was woken for that one can take this one. A bucket whose claims may take
    different Flows, now or in the last 10 minutes, is `mixed`
    (`waiters/mixed.rs`), and only there does a claim compare what it took. A
    fleet whose waiters all want the same work gets no extra wakes. A Flow
    reclaimed from a lost worker may have woken nobody yet, so a claim that took
    only those wakes the next. Corrected on 2 Jan 2027, below.
  - *A claim that ends with nothing* passes its wake on: its time was up, it was
    cancelled, or its policy was removed before it looked. One that an error
    refused does not. That error, a full shard or a running limit with no place
    left, would refuse the next waiter too, and so on through all of them; the
    refused worker comes back by itself.
  - *A claim that waits for a credit* keeps its wake. When claims without its
    limit may wait too, they are told at once.
  - *A Flow that falls due later* wakes a waiter, which parks again until then
    and keeps the arrival. If it leaves before that, both go to the longest
    parked waiter that can take the Flow and would not look by then
    (`waiters/board/untold.rs`). A waiter keeps the soonest time it is told; the
    one that this displaces goes to the next. Corrected on 2 Jan 2027, below.
  - *A waiter woken beside another* (a listed auto bucket or a client's own
    clock) has nothing to pass on.

  A claimed Flow carries its priority, and whether it was reclaimed, inside the
  node for this; no reply shows either.
- A scheduled Flow is handed on to a claim that can take it (2 Jan 2027). The
  waiter that knows of it may leave before it falls due. What it knew was lost
  in two cases, and the Flow then waited beside a claim that could take it,
  until another arrived or the claim's `block_ms` ran out. Since 0.2.12.
  - *It went to a claim that only might take it.* One that lists automatic
    partitions is not told which of them the Flow is in. If it was in another,
    the claim looked when it fell due, found nothing and told nobody. Now the
    Flow goes to the first that is sure to be able to take it. Those before it
    that only might look then too, beside it, as they do when a Flow arrives.
  - *The search stopped after 256 waiters, or 64 that look sooner.* More than
    that may wait for other states of the same type. The search now ends only
    where it has to: a claim that parked after the one that leaves looked no
    earlier, so it knows of the same Flows (`Woken::before`).
  - *What it costs.* With 10,000 idle claims for the same work it looks at the
    first one only: 1.2 to 1.6 us for each Flow that falls due later, where it
    took up to 24 us. Beside 5,000 idle claims for other work, an arrival passes
    them all to find its waiter, and handing on passes them once more: 180 us in
    place of 90. After about 16,000 waiters the thread does its other work
    before it goes on.
- Who takes over a lost worker's Flow wakes the next claim (2 Jan 2027). Two
  workers are lost at about the same time. Shard 1 tells of its Flow first, and
  wakes a claim. By the time that looks, the lease on shard 2 has ended too, and
  it takes that Flow. Shard 2 has not told of it yet and never will: it has a new
  lease. The claim used to compare the two, found them alike, and kept its wake,
  so the Flow of shard 1 waited beside the other claims until more work came or
  their `block_ms` ran out. Since 0.2.12. Now a Flow taken over never counts as
  the one the claim was woken for (`Woken::left_by`). Nobody can tell whether it
  was, so each take-over wakes one more claim, which looks once and waits again.
- A claim asks a shard again that gave it nothing a moment too early (2 Jan
  2027). A claim looks as a Flow falls due, and its shard, a millisecond behind,
  gives nothing. The claim then asks every shard what it has: this one now has
  the Flow, and another has one as well. It tries the other, and somebody else
  is faster. It used to stop there, as the first shard had given nothing, and
  waited beside its Flow. The end of a lease could be missed the same way. Since
  0.2.12. Now what a shard says last is what counts (`claim/round.rs`, `told`).
- A claim told that no shard has work looks at the shards again before it waits
  (2 Jan 2027). A claim asks which shards hold work, then reads how many Flows
  arrived so far, and waits for the next arrival. A Flow that came in between was
  in neither, and the claim waited beside it until another came or its
  `block_ms` ran out. `complete_and_claim` had the widest gap: its completions
  are sent between the two. Since 0.2.1. Now a claim that was told of no shard
  asks once more after it read the count (`claim/round.rs`, `holders`). One that
  was told of a shard tries that one, and asks the others before it waits.
- How these four were found (2 Jan 2027). A test lets claims of every kind wait,
  has Flows arrive and workers be lost, and fails if a Flow is left beside a
  claim that can take it (`no_flow_waits_beside_a_claim_that_can_take_it`). It
  failed now and then on GitHub's machines. Of 76,800 cases, 6 left a Flow
  waiting. With the first fixed, 2 of 153,600 did. A build that writes down what
  each claim, shard and waiter does, with short leases and small random pauses,
  then showed the second and the third. In that build, without these two
  fixed, 2 of 1,344 cases of 300 rounds left a Flow; with all three, none of
  3,456 did. The fourth came from the review of these fixes, by reading. The same
  build then met it too, on GitHub's machines: once in 153,408 cases. With all
  four fixed it left none in 92,160, which alone would not prove the last one:
  tests of their own open each of the four gaps.
- A claim remembers what it was woken for until it waits again (2 Jan 2027).
  Among claims for the same work, one that takes another Flow than it was woken
  for tells nobody: whoever was woken for that Flow finds this one. So that
  claim may not forget it. It did in two cases, and the Flow waited beside the
  other claims until more work came or their `block_ms` ran out:
  - *Its client went away while it looked.* Claim 1 is woken for Flow A, and a
    slow machine holds it up. Meanwhile the lease of Flow B ends, which wakes
    claim 2, and claim 2 takes A. Claim 1 finds A gone. It would see B if it
    looked again, as more came since it looked. But its client is gone, so it
    ended there, and nobody knew of B. Now it wakes the next claim if more came
    since it looked (`Board::end_unseen`). It also hands on when the next
    scheduled Flow it knows of falls due, which is another Flow; at first it did
    only the one or the other (found by review).
  - *It looked again, and took over a Flow whose lease had just ended.* That one
    had woken nobody yet, so the next claim has to look (`Woken::left_by`). But
    the claim had forgotten that it was woken for anything.

  Since 0.2.12. A claim that waits has seen all there was, and forgets it then.
  The first is the one that failed on GitHub's machines: once in 124 runs of the
  whole test program, as they were measured for ADR-070. A build that holds
  claims up between two looks left a Flow in 9 of 1,200 cases of 50 rounds, each
  just like that one: claimed once, its lease over, its state `running`. With
  the fix it left none in 2,040. Both have tests of their own
  (`waiters/tests/again.rs`).
- What a claim that leaves hands on is bounded (2 Jan 2027). Flows that no waiter
  was found for yet are kept until the search goes on. When many claims leave at
  once, as a listener stops, that list could grow with each of them. With more
  than 1,024 on it, the claims that wait for those types look for themselves, in
  the order they came, and the list is emptied (`MAX_LEFT_UNTOLD`). Each looks
  once and waits again.
- What a claim that takes over costs the others (2 Jan 2027). Each Flow taken over
  from a lost worker passes its wake on. A claim that lists automatic partitions,
  or has a clock of its own, only might take what it is woken for, so the
  wake also goes to the next, and with K such claims M take-overs may cause up to
  K x M looks. Wakes for a claim that has not looked yet are one look, so a burst
  costs far less. Not limited further: it happens only as workers are lost.
- A waiting claim asks every shard when its next Flow falls due (23 Dec). It
  used to ask only the shards it had not claimed from. A claim of one Flow asks
  one shard first; if that shard had none now, but one scheduled in a second,
  the claim waited past it, until another Flow arrived or its `block_ms` ran
  out. A later look at fewer shards also forgot the times an earlier one had
  heard. Nodes with one shard, and claims of one partition, were never affected.
- A waiting claim hears of a lost worker (23 Dec). A claim that finds nothing is
  told when the next lease ends, so it takes over a Flow that ran when it looked.
  Of one claimed after that it knew nothing: a fleet of idle workers waited
  beside the Flow of a worker that died, until other work arrived or their
  `block_ms` ran out. Now the end of a lease is an arrival (`shard/state/lost.rs`),
  which wakes one waiter that reclaims, whatever state the Flow ran from.
  - *When.* A shard looks at most every 100 ms, and an idle one wakes every
    250 ms, so the Flow is taken over within about 350 ms of the end of its
    lease; 40 times on an idle macOS node it took 92 to 125 ms. A renewed lease
    has moved, and is not told of.
  - *What it costs.* One comparison a round while no lease has ended. One look
    tells of about 4,096 Flows of a type and priority; the rest come with the
    next. Nothing is stored: a shard that starts or takes over tells of every
    lease that has ended.
  - *Not covered.* A lease that a client's own clock ends in the past, behind
    the last look. Any claim that looks still takes it over.
