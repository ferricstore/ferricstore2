# ADR-055: A Flow and a round fit the log

Status: accepted (2026-12-28). Solo decision: fixes for faults found when the
user asked to go on with ferricstore2 only, after the question whether to check
it for the memory problems of the Elixir node. No stored form changes. Design and
review are solo; no independent review is claimed. Amends
[ADR-014](014-flow-command-surface.md) (two refusals),
[ADR-016](016-finished-flows-on-disk.md) and
[ADR-029](029-big-values-on-disk.md) (what goes to disk, and how much at once),
[ADR-017](017-backpressure.md) (where a round ends, what waits for a group) and
[ADR-018](018-replicated-groups.md) (a round is one entry or several). Amended by
[ADR-056](056-a-node-with-no-memory-left-takes-only-what-frees-it.md) (28 Dec
2026): values and signals are refused near the end of the memory, and what finds
no room on its way to disk is no longer forgotten. Amended by
[ADR-059](059-a-change-logs-what-it-changed.md) (29 Dec 2026): a change no longer
logs its Flow whole; the limit stays. Amended by
[ADR-069](069-an-old-value-goes-when-nothing-names-it.md) (31 Dec 2026): old
values that nothing names are freed.

## Context

ADR-054 bounds the new Flows a node takes. This is about what it did with the
ones it had. Measured on v0.2.15 on Linux, in containers with a memory limit:

- **A Flow could outgrow the log.** Most changes log their Flow whole: a signal
  writes the Flow's named values, signal keys, effects and children again. A
  record holds 32 MiB. A shard whose change does not fit has applied what the log
  does not have, so it stops, as it must: every request after it was `ERR flow
  store unavailable` until a restart. 558 named values of 60 KB on one Flow did
  that; so did a payload, a value and a result of 12 MB each, 1,000 children
  spawned with one value of 40 KB, and 100 forks of a Flow of 400 KB. In a group
  the leader stopped, the next one took the same request, and it went round: 18
  times in 40 s.
- **A finished Flow could keep a node from starting.** It goes to disk in one
  image, with every value it ever replaced. One Flow, its value of 1 MB written
  600 times and then finished: the kernel killed the node at 512 MB, and again at
  each of three starts.
- **A round was bounded by requests, not by bytes.** 256 requests of 32 KB are 8
  MiB for each shard, twice (applied, and encoded), and as much again in line
  behind them: a node with 512 MB was killed three times by named values that
  clients put 1,536 at once, and one with 2 GB took 1,457 MiB for 256 MiB of data.
- **In a group, a round of more than 32 MiB stopped the leader**: a round is one
  entry, and an entry is one record. Nothing bounded what the shards proposed
  before the group had committed it.

## Decision

1. **A Flow takes at most one record, less a 32nd that stays free**: 31 MiB. What
   would make it larger is refused, `ERR flow is too large`, before anything
   changes; the shard and the Flow go on. Counted are its payload, result and
   error, on disk or not, its named values, signal keys, effects, ledger and child
   groups. Not counted are its history and the values it replaced: a change logs
   only the new ones.
2. **Refused is what can grow a Flow**: a named value, a signal, an effect, a spawn,
   a rewind, a schedule's change, and a move with a payload, result or error of
   more than 4 KiB. **Never refused for its Flow's size** is what cannot: a claim,
   a renewal, a completion without a large result, a cancel, a finished child. A
   Flow at the limit still finishes; what these add fits in the part that is free.
   A child still running counts for what its end will add.
3. **What makes several Flows in one change** (`FLOW.SPAWN_CHILDREN`,
   `FLOW.FORK`) is refused as a whole when they do not fit one record together:
   `ERR flow command is too large`. What the ends of the children will add is the
   parent's alone and does not count here.
4. **What nobody can be told no for goes in parts.** Closing a parent cancels its
   children in one change; one too large for a record is several, and the parent's
   own comes last. A node that stops in between has cancelled some children of a
   parent still open, and the same command does the rest. Many children that end
   at once are recorded in their parent in as many changes as fit.
5. **A finished Flow with more than a record's worth of replaced values stays in
   memory without them**: as a running Flow does (ADR-016, phase D), it keeps
   where they are on disk. A Flow of 600 MB of old values takes some 60 KB.
6. **What is on its way to disk counts as one sum**: finished Flows, values and
   replaced values together, a sixteenth of the memory between the shards
   (ADR-054, decision 12). Before, each had its own count or none, and a restart
   handed over all it had read.
7. **A round ends when its changes take a shard's part of what may wait for the
   log**: that part is half of the log's queue divided by the shards, 256 KiB to 8
   MiB. It takes one request at least. The rest of what was received is the next
   round, in order. What waits for a shard is bounded as before (ADR-017).
8. **In a group, a round larger than one entry is several**, in order, on the
   shard's lane. The answers wait for the last one; if one is lost, those after it
   on the lane are too, as before. **What is proposed and not committed is
   bounded** by the size of the log's queue for all shards together. A shard waits
   at that point, for at most 10 s, before it takes more requests.
9. **When an append fails, the node's log says why.** It said nothing.

## How a size is told

`bound` adds the lengths of what a Flow has to fixed sums for what the format
adds; it reads no value and allocates nothing. It is never below what the record
takes, and a test holds it to that over Flows filled with everything they can
have. Below the limit, that is the whole check. Past it, the Flow is written out
once to see. So a Flow far from the limit pays for a walk over its names, and one
near it for one more encoding of what it is about to encode anyway.

The paths that change a Flow in place and log only the change (ADR-011, ADR-015)
have no check: they serve Flows without values, effects or children of their own,
whose three values fit two frames of a request.

## What it does not cover

- **One batch over many large Flows** still logs each of them whole in one round:
  a claim of 100 Flows with 10 MB of values each. The round is larger than its
  part by what one request does.
- **Installing or handing over a Flow with gigabytes of replaced values** reads
  them all.
- **How many old values a Flow keeps** has no limit but what its events name
  ([ADR-069](069-an-old-value-goes-when-nothing-names-it.md)): 100,000 events
  unless it is told to keep fewer.
- **A batch that is all or nothing can be cut** between two parts if it is larger
  than an append, which takes shared values of tens of MB copied into its Flows.
- **The size of each change.** A Flow with 30 MB of named values logs 30 MB for a
  signal of a few bytes. The cure is a change that names the values the log has
  already. That is a new logged form, and so a format level (ADR-047): its own
  decision.
- **Memory near its end** (ADR-054): signals, values and results are still
  taken whatever is short.

## Consequences

- **What worked until the shard stopped is now refused earlier**, at 31 MiB rather
  than 32. A Flow that is larger already, from before, finishes, and takes nothing
  that would make it larger.
- **A spawn may be refused that was taken before**: one whose parent would not
  hold the ends of all its children. It could not have finished.
- **A finished Flow with very many old values holds some memory** until its
  retention ends.
- **An older node reads what this one writes, and the other way round.** Parts are
  records and entries as they always were.

## Alternatives

- **A larger record.** It moves the point, and a record is read and held whole
  wherever it goes.
- **Take the change back when the log refuses it.** The shard would need to undo
  every kind of change, and only for a Flow that then takes no other.
- **Limit the number of named values or signals.** A Flow of 10,000 small ones is
  fine, and one of three large ones is not.
- **Count the bytes on each change.** A count kept beside the Flow would have to be
  right on every path; it is needed only when a Flow might be large, and then it
  can be told from the Flow.
- **Refuse a value for a full log queue.** The queue empties in milliseconds. A
  shard that waits keeps its clients' order; `busy` begins where the requests in
  line are too many, as before.
- **Leave replaced values out of a finished Flow's image** for every Flow. Its
  image is all there is of it, and its cold file is found by it; two places per
  Flow cost the many small ones more than this saves the few large.

## New files and types

- `wf-node/supervision/shard/state/size.rs`: the checks, on `ShardState`;
  `size/bound.rs`: what a Flow takes, from lengths.
- `wf-node/supervision/shard/command/parts.rs`: `split_groups`, `part_ends`,
  `framed_parts`: a round's records in parts.
- `wf-node/supervision/shard/sink/backlog.rs`: `Backlog`, what is proposed and not
  committed, and `Proposed`, one proposal's part of it; `sink/group.rs`, moved out
  of `sink.rs`: the group's side of a sink, with `Pending::Parts`.
- `Cold::room` and `Cold::sending` (`state/cold/answer.rs`) in place of a count
  each in `placed.rs` and `settle.rs`.

## Design review (solo)

- *Can a check refuse what fitted before?* Between 31 and 32 MiB, yes. Below, only
  what `bound` and then the encoding say is too large.
- *Can replay refuse?* No: the checks run on a live shard only. A follower applies
  what the leader let in, whatever its own setting is.
- *Is a spawn refused that could finish?* The first form of this change did: it
  counted the children's ends in the record of the spawn, and refused 60,000
  children with names of 64 bytes, which v0.2.15 took and finished. Found by
  running both; now the two are apart, and a test holds it.
- *Is a refused command without effect?* The checks come before the shard's first
  change. `FLOW.FORK` and the all-or-nothing create take back what they made, as
  they did for a refused item.
- *Does the order hold?* A round's leftover requests go before any received later,
  and the shard takes no new ones until there are none. Parts of a round go to the
  log, or the lane, in order, by one thread.
- *Can the group's wait block for good?* A proposal's part is given back when its
  outcome is known or when its callback is dropped. A member that lost its group
  fails its proposals; past 10 s the shard goes on whatever happened, so a stop is
  late by that at most.
- *Can the bound be passed?* By one round a shard: it is looked at before a round,
  not in it.
- *Cold values in flight.* What is handed over counts until its answer is read,
  also when the answer is that it failed. What found no room is noted and goes
  with a later round.
- *What a request pays:* a comparison for each, and for a change that writes its
  Flow whole a walk over the lengths of its names.

## Checked

On 28 Dec 2026: macOS (Apple M4 Max) and Linux in Docker on the same machine, Rust
1.99.0, v0.2.15 as released against this change. The gate runs the tests again on
both.

| What was done | v0.2.15 | Now |
|---|---|---|
| One Flow, its value of 1 MB written 600 times, then finished; 512 MB | killed, and at each of three starts | lives, holds 53 MiB; killed by hand it starts with 63 |
| 1,536 named values of 32 KB at once, for 15 s; 2 GB | killed at 1,984 MiB | peak 1,097 MiB, 272 MiB of values |
| The same, 512 MB | killed 3 times | killed once, with 184 MiB of values: nothing refuses these (ADR-054) |
| The same to a group of three, 2 GB each | the leader stopped after 27 MiB | 192 MiB in 20 s, no error, leader's peak 805 MiB |
| 100 forks of a Flow of 400 KB | shard gone | refused, the shard goes on |
| 1,000 children with one value of 40 KB | shard gone | refused, the shard goes on |
| A payload, a value and a result of 12 MB each | shard gone | the result is refused, the shard goes on |
| 60,000 children with names of 64 bytes | done in 4.8 s | done in 4.7 s |

- **What it costs.** 300,000 Flows created, claimed and completed by the Python SDK,
  four alternating runs on a machine with other work: CPU for 1,000 of them 4.9 to
  5.1 ms before (one run 7.1) and 4.8 to 5.2 after.
- **Tests first**, each seen to fail on the code before it: values, signals, effects
  and results past the limit ("ERR flow store unavailable"), children and forks
  together (the same), a closed parent with too many children (the same), a finished
  Flow with replaced values ("finishing wrote 3006673 bytes"), a group's large round
  (the leader stopped), and a spawn near the limit that this change first refused.
- **Not tests first:** the checks of `bound` against the record, of the parts, of
  where a round ends and of the backlog. The first of these found that a change of
  several events was counted with the names of one.
