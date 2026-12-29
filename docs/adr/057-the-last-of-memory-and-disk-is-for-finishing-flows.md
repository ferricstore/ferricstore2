# ADR-057: The last of memory and disk is for finishing Flows

Status: accepted (2026-12-28). The user's "What can still go wrong? to fix it
maybe?", asked of the list under "what it does not cover" in
[ADR-056](056-a-node-with-no-memory-left-takes-only-what-frees-it.md), and answered
with the three faults below and that they would be fixed. Decisions 3 and 7 refuse
for a while what ADR-054 and ADR-056 said is never refused. Design and review are
solo; no independent review is claimed. Amends
[ADR-054](054-a-node-stays-within-its-memory-and-disk.md) (decisions 7, 8, 9, 10
and 14), ADR-056 (decisions 2, 3 and 9, and "what it does not cover"),
[ADR-017](017-backpressure.md) (another reason to be busy),
[ADR-013](013-queue-node-lifecycle.md) (when a snapshot is taken) and the page of
[ADR-051](051-metrics-in-prometheus-text.md). The stored form that this work
changed as well is in [ADR-058](058-a-history-writes-a-list-once.md). Amended by
[ADR-059](059-a-change-logs-what-it-changed.md) (29 Dec 2026): a Flow is no longer
logged whole. Amended by [ADR-060](060-every-member-of-a-group-counts.md) (29 Dec
2026): a group no longer goes by its leader alone.

## Context

ADR-056 left three ways to fill a node. Each was reproduced on `87621fa8`, on Linux
in Docker:

- **A nearly full disk stopped the node.** New Flows stop there and nothing else
  did, so values, signals and moves took the rest. A sync then failed, and the log
  with it, for good, as it must (ADR-017): the shard refuses all until a restart, and
  the restart has no room either.
- **Moves, effects and approvals without end filled the memory.** 8 KB with each
  move ended a node of 256 MB 8 times of 8.
- **Rewinds and schedules made Flows** on a node that took no new ones.

Looking for these showed four more:

- **The log took the room of the snapshot that would let it go.** A change logs its
  Flow whole (ADR-055), history and all. An effect of 400 B on a Flow of 100 KB
  writes 100 KB. The disk went from "short" to full between two looks. The snapshot
  that frees it then had no room, and the disk stayed at 97 to 100%.
- **Bytes on their way were not counted.** The log's queue, a group's backlog and
  the cold files' queue hold bytes the disk still says are free: tens of MiB.
- **A shard whose log had failed took requests in**, applied and then refused them.
  What they brought stayed in its memory.
- **What was small to memory was large to the node**: ADR-058.

## Decision

1. **Five levels in place of two, for memory and for disk alike.** Each is reached
   with less left than the one before, and left again a little later than it was
   reached.

   | Level | Memory left, 256 MB | 4 GB | Disk left, past what finishing takes |
   |---|---|---|---|
   | short | 30% | 12% | 512 MiB, or 30% of a small disk |
   | full | 20% | 6% | half of that |
   | slow | 18% | 5.4% | a quarter |
   | spent | 16% | 4.8% | an eighth |
   | end | 14% | 4.2% | a sixteenth |

2. **What each refuses**, with those before it:
   - *Short*: what starts Flows. `FLOW.REWIND`, `FLOW.SCHEDULE.FIRE` and
     `FLOW.SCHEDULE.FIRE_DUE` now count as that. The node's own poll of due
     schedules waits as well: they fire late and none is lost.
   - *Full*: what only adds, now on a full disk too.
   - *Slow*: what a Flow may **need** before it ends, when it is large.
   - *Spent*: the same when it is small.
   - *End*: nothing more, but decision 4 is stricter.

   A need is a signal that moves its Flow, an effect, an approval asked for, a part
   of a budget, children, and a move or step with values or a payload. It is large
   from 1 KiB of what it brings: an id, a receipt or a decision takes less, and
   every Flow of a node may wait for one.
3. **"Refused" there means: but for one at a time.** Each look at the memory or the
   disk, every 20 ms, lets one small and one large need go ahead. So a node of Flows
   that all wait for a signal still finishes some 50 a second, and one that is
   flooded takes no more than that. When both resources are short a need waits for
   both.
4. **Near the end one goes ahead only while nothing grows.** At *spent* this holds
   for large needs, at *end* for small ones too. The node notes what is used when it
   gets there. While no more is used than noted, one need goes ahead per look. More
   is noted anew once in 10 s. Past half of what is left at *end* none does.

   None at all was the first form, and it was wrong. A node whose every Flow waits
   for a signal gives nothing back until one is taken. One that reached *end* finished
   0 of 25,901 orders.
5. **What finishes Flows is taken at every level**: claims, renewals, completions,
   retries, failures, cancels, releases, and moves that bring nothing. A retry with a
   value is too, as a Flow has only so many. Only decision 7 stops these.
6. **Bytes on their way count as used**: what the log's queue, a group's backlog and
   the cold writer hold. They are read before the free space is. What gets there
   between the two counts twice until the next look, and never not at all.
7. **The log leaves the next snapshot its room.** While the disk is short and a
   snapshot would free much, the log may take what is free but for that snapshot, the
   bytes on their way and a sixteenth of the spare room. The shards count what they
   give the log. Once that is used up, **every client request that may change something
   is `busy` until the snapshot is written**, claims and completions too. Reads go on,
   and so does the node's own work. A snapshot is then taken as soon as the last one
   has rested as long as it took.

   It does not hold where nothing would end the wait: on a node that takes no
   snapshots of its own, and while the last snapshot failed.
8. **A shard whose log failed refuses client requests before it applies them.**
9. **It says so.** The log has a line for each kind when it is first refused, with
   the numbers, and one when it is taken again. `ferricstore_full{resource}` takes the
   place of `ferricstore_memory_full`, which was in no release.

## What it does not cover

- **One request may still be larger than what is left.** ADR-017 bounds what waits
  and ADR-055 what a round takes. On a machine of 256 MB, 30 MiB is little.
- **A group goes by its leader**, for both resources. A member's own disk can fill:
  its log is kept by entries (`--keep-logs`) and its snapshots by entries too
  (`--snapshot-every`).
- **A Flow is still logged whole**, so a Flow of 100 KB that gets 1,000 small effects
  writes 100 MB. Decision 7 makes that slow on a full disk and not fatal. Logging what
  changed alone is a form of its own, and not decided.
- **macOS** does not say what a process holds. Only the disk is watched there.
- **Another process on the same disk** can take what the node keeps free.

## Consequences

- **A completion can be `busy` for want of disk**, for as long as a snapshot takes to
  write. Before, the node lost the shard there. Every SDK sends it again. A worker whose
  lease ends meanwhile finds its Flow with another, as after any lost lease.
- **A Flow that waits for a signal may wait longer** on a node that is almost full.
  ADR-056 said such a signal is always taken; it no longer is.
- **A schedule fires late** on a node short of either.
- **A dashboard on `ferricstore_memory_full`** has to change. It was on main for a day.

## Alternatives

- **Refuse needs for good at the end.** See decision 4: the node never gets out.
- **Let needs through only for Flows that are about to end.** The node cannot tell: a
  signal says where the Flow goes and not that it ends there.
- **A quota for each Flow.** It bounds one Flow and not a million.
- **A share of the room for each client.** Clients are connections, and one program
  has many.
- **More room at each level.** It holds more back on every machine to be safe on the
  smallest, and one need at a time works with what there is.
- **Take claims and completions while the log has no room for them.** The snapshot then
  fails, and with it every later one. That is the fault this began with.
- **A log that is cut without a snapshot.** Its records are the only copy of what they
  say.
- **Reserve the snapshot's room with a file of that size.** It takes the room from the
  log at all times, and a disk that says it has room can still be without.

## New files and types

- `wf-node/supervision/pressure/levels.rs`: `Level` with five values, `Step`, and
  `Levels::{last, left_at, until_next}`; `reserve` for decision 7.
- `wf-node/supervision/pressure/one.rs`: `Ones`, which may go ahead, and `Still`,
  whether anything grows.
- `wf-node/supervision/pressure/room.rs`: `LogRoom`.
- `wf-node/composition/admission/class.rs`: `Class`, from `admission.rs`, with `Needs`
  and `Children`, large or not.
- `wf-storage`: `ColdStore::waiting_bytes`, and the log's queue in `log/group/timing.rs`.

## Design review (solo)

- *Can a node stay full for good?* A need goes ahead while nothing grows, so a node
  whose Flows end once they get it gives back more than it takes. A node past `last`
  takes none; it is there only when what it had taken before grew by half of what was
  left. Then completions and the end of retention free it, or a higher limit. Measured:
  15 nodes filled with orders that wait and with moves without end, none stuck.
- *Can the wait of decision 7 be for ever?* Only if no snapshot comes. It is lifted
  when one fails and when the node takes none. A thread that hangs in a write to a dead
  disk leaves it on, and there the log could not write either.
- *Can it lose anything?* Every refusal comes before anything is decided or logged.
- *Does a refused claim leave a lease?* No; it is refused whole.
- *What does a request pay?* The one relaxed load ADR-054 added, and for a change
  another when its round begins. The kinds are told from the parsed command only once
  something is short.
- *Do replays or followers refuse?* No. Only a client's request is held to it, on the
  member that decides.
- *Is it fair?* No. The one that goes ahead is the first to ask after a look. A client
  that waits as the SDKs do gets its turn as others do.

## Checked

On 28 Dec 2026: Linux in Docker on macOS (Apple M4 Max), Rust 1.99.0, against
`87621fa8`. The gate runs the tests again on Linux and macOS.

- **Moves without end and orders that wait**, 256 MB, six clients. Moves of 300 B: ended
  by the system 6 times of 9 with the levels alone, 0 of 15 with this and ADR-058. Of
  1.5 KB: 0 of 6. Of 8 KB: 0 of 6, against 8 of 8 before. In each run every order that
  waited was then paid, claimed and completed. The process held 228 MiB at most.
- **Rounds of eight such nodes at once**: 0 of 24 ended.
- **A full disk**: a file system of 900 MB and one of 400, filled by nine and eight kinds
  of request in turn. No shard was lost, and no node ended. With effects of 400 B on
  Flows of 100 KB, which had stayed at 97 to 100% before, 37,858 went through and the
  disk fell to 5% afterwards.
- **How long claims wait for the disk**, asked every 5 ms during four such floods of 50 s:
  0.1 to 0.2 s at a time in the middle, 0.63 s at most. With effects on large Flows and
  900 MB that came so often that claims were `busy` about half of the time; in the other
  three for 2 to 18% of it. The disk was in memory (`tmpfs`): a slower one takes as long
  as it needs to write the snapshot.
- **What it costs**: CPU for 1,000 new Flows 14.4 ms, 17.5 on `87621fa8` and 15.6 on
  v0.2.15, the means of four, side by side. No slower; other work shared the machine, so
  it does not say faster.
- **A wrong guess on the way.** Why a node was still ended was first put down to the
  levels coming too late, then to the log's queue filling while old segments were
  deleted. A build that wrote down what it held showed the queue empty, and the memory
  taken while one shard wrote its part of a snapshot: ADR-058. The levels stay where the
  first guess put them, for margin.
- **Tests first**, each seen to fail on the code before it: that a due schedule waits; that
  the log's room stops changes and lets reads go on, that it does not while the last
  snapshot failed; that bytes on their way to the cold files and in a shard's backlog
  count; that a shard with a failed log applies nothing; that one need goes ahead at the
  end while nothing grows (`[0, 10]` went ahead where `[10, 10]` should have).
- **Not tests first**: the arithmetic of the levels, how a request is told large, the
  log's lines, the metric.
