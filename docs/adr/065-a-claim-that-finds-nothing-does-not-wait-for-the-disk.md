# ADR-065: A claim that finds nothing does not wait for the disk

Status: accepted (2026-12-30). Found while looking into the time-outs of idle workers on a live
v0.2.7; every release since has it. The design is solo. The first version missed three cases
that its code review then found: the two limits of "at once" and the claim that fails a Flow, below.
Amends [ADR-018](018-replicated-groups.md) and the rule of the group log
([ADR-011](011-fast-runtime-shape.md)): a round without changes waits for its shard's earlier ones.

## Context

A shard answers a round once its changes are durable. A round that changed nothing waits for the
rounds before it, because its answers may show what they changed: a `FLOW.GET` must not tell of a
change that a crash then takes back.

A claim that took no Flow was held to the same rule. So an idle worker waited for the disk whenever
some other client had just changed something on a shard it asked. That goes unnoticed while a sync
takes a millisecond. It does once a sync takes seconds, as on a disk that other jobs keep busy.
Measured with the live app's SDK (Elixir, 0.16.0, which gives up after 5 s and closes the connection
after 10), its 14 idle workers, and a server on macOS whose syncs are held for 6.5 s. Failed claims:

| Changes by another client | v0.2.7 | before this decision | with it |
| --- | --- | --- | --- |
| none | 0 | 0 | 0 |
| 1 Flow created | 12 | 3 | 0 |
| 16 Flows created in 8 s | 28 | 26 | 0 |

This is not the whole story of the live time-outs. Of 19 bursts in four days, 3 came while something
was being written. In the other 16 the server had nothing to wait for (the first row), so what stood
still was the Docker machine or the way to it: in the three bursts in which the app also asked the
Postgres on that machine, Postgres took 4 to 7 s too. No change here helps against that.

One Flow is enough for several reasons at once: a claim that names 32 partitions asks nearly every
shard and waits for the slowest, and the answers of one lane go out in order, so the claims behind
it on the connection wait too, though their own shards were done.

## Decision

**A shard answers a claim that took no Flow and changed nothing without waiting for the disk.** This
holds for both forms of the claim, on a node of its own and in a group.

"There is nothing for you" promises nothing. Take what it may have been true because of: another
worker's claim, a completion, a cancel, none of them durable yet. If a crash takes that change back,
the Flow is due again, and whoever asks next is given it. The worker that was told "nothing" is no
worse off than if it had asked a moment earlier or later, and it asks again in any case. The same
happens today without any crash, when a lease ends.

"At once" has two limits:

- **Not before its round is published.** A shard publishes what it holds (which types are due, which
  are leased, when the next lease ends) after it applied the round, and then wakes the claims that
  wait. A claim that may wait looks at what is published as soon as it is told "nothing", and
  waits by it. So it is told after that, not while the round is still being applied: it would miss a
  lease that the same round gave, and not look again when that lease ends.
- **Not when changes were lost.** Once the node's log failed, or its group lost a round, the shard
  holds changes that no restart brings back, and refuses everything. "Nothing" may be true only
  because of such a change, so this claim is refused too, as before this decision.

What still waits, as before:

- A claim that took a Flow. The worker acts on it, so the claim must be durable first.
- A claim that took none but changed something: it fails the Flows it meets that ran longer than
  their `max_active_ms`, which also gives back the places they held.
- `FLOW.COMPLETE_AND_CLAIM`, also when it claims nothing: it tells that the Flow is completed.
- Every read.

A claim that may wait for work (`BLOCK`) starts to wait at once too, and no longer spends its time
on the disk's.

## Alternatives

- **Answer the other claims of a lane first.** The protocol promises that the answers of a lane come
  in order, and clients may count on it. An SDK can send claims that name no single shard on
  several lanes instead.
- **Give a read what is known to be durable.** A read of a Flow that did not change lately could be
  answered at once as well. That needs the round of each Flow's last change, kept for every Flow in
  memory. Not worth it for what was seen.
- **Longer time-outs in the client.** Good for the claims that do take a Flow, but an idle worker
  would still wait on a disk it has no use for.

## Consequences

- A slow disk no longer shows as idle workers that time out. It still shows, as it should, on
  everything that changes something, and in `/metrics` (the time of the log's syncs, ADR-051).
- A worker may be told "nothing" while the change that took the Flow is not durable yet. Nobody may
  take an empty claim as proof that a queue is done: that was never so, since a lease can end.
- Tests, each of which failed first: `a_claim_that_finds_nothing_does_not_wait_for_the_disk`; and
  against the version that answered while it applied the round,
  `a_claim_that_failed_a_flow_waits_for_the_disk`,
  `a_claim_that_finds_nothing_is_told_after_what_its_round_changed`,
  `a_member_that_lost_a_round_does_not_say_that_there_is_nothing` and
  `a_node_whose_log_failed_does_not_say_that_there_is_nothing`. All cover both forms of the claim.
