# ADR-054: A node stays within its memory and its disk

Status: accepted (2026-12-24). The user's "Yes build", given in answer to a
question that named the three parts: snapshots that do not need several times
the memory of the Flows, and new Flows refused as busy near the memory limit
and on a nearly full disk, "on by default". Nothing new is stored. Design and
review are solo; no independent review is claimed. Amends
[ADR-013](013-queue-node-lifecycle.md) (how a snapshot is taken and loaded,
and when), [ADR-016](016-finished-flows-on-disk.md) and
[ADR-029](029-big-values-on-disk.md) (when values go to disk),
[ADR-017](017-backpressure.md) (a second reason to be busy),
[ADR-018](018-replicated-groups.md) and
[ADR-022](022-replicated-snapshot-parts.md) (installing a snapshot),
[ADR-021](021-snapshot-stub-files.md) (handing stubs over),
[ADR-025](025-records-in-memory-apart.md) and
[ADR-026](026-finished-flow-indexes-in-fewer-bytes.md) (the tables and the
order index), and adds names to the page of
[ADR-051](051-metrics-in-prometheus-text.md). Amended by
[ADR-056](056-a-node-with-no-memory-left-takes-only-what-frees-it.md) (28 Dec
2026): with hardly any memory left, values, plain signals and new schedules are
refused too (decision 7); memory and disk have a thread each
(decision 11); freed memory goes back after 100 ms (decision 6).
Amended by [ADR-057](057-the-last-of-memory-and-disk-is-for-finishing-flows.md) (28
Dec 2026): five levels, for the disk too; rewinds and schedules start no Flows while
either is short (decision 7); what is on its way to the disk counts as used (decision
9); the log leaves the next snapshot its room, and all changes wait for it when there
is no more (decisions 9 and 10). Amended by
[ADR-060](060-every-member-of-a-group-counts.md) (29 Dec 2026): each member of a
group looks after its own disk, and most of them decide what clients are refused.

## Context

The Elixir node refuses new Flows at 88% of its memory and at 82% of its disk.
This one had limits on what waits (ADR-017) and none on what it keeps.
Measured on `a2412c77` and on v0.2.12, in a container with a memory limit,
clients creating Flows nobody claims:

- **512 MB, 16 KiB payloads:** never `busy`. The kernel killed the node six
  times, and in the end it did not come back: opening what it had written
  needed more memory than writing it had.
- **4 GB:** 689 MiB of payloads took 2,157 MiB, and 2,541 to open again.
- **A full disk** (1.5 GB): the log failed for good, as it must once a sync
  does, and the Flows there could not finish either.

So refusing alone would not do. A node that stops at 88% still dies when the
next snapshot, or its next start, takes twice what it holds. Where it went:

| What | Took |
|---|---|
| A snapshot | every shard's image whole, all at once, then the file's body from them |
| Loading one | the file whole, then every image decoded |
| Opening a log | each 128 MiB segment whole; a group's member, every record |
| Replay | every finished Flow and big value of the log, until its end |
| Installing a snapshot | a second set of Flows beside the first |
| The tables of a shard | twice to three times theirs, each time they doubled |
| Stubs of finished Flows | a snapshot's new ones encoded in one chunk an hour, and a list of them |
| Its order index after a restart | chunks half full, as keys in order split each full one |
| Memory it had freed | kept by the allocator until some thread took a page |

## Decision

### Its own work takes little beside what it keeps

1. **What is large goes by in pieces.** A log is read 1 MiB at a time and a
   block is decoded before the next is read. A shard hands its image over in
   blocks of 1 MiB; a snapshot's file is read item by item. New stubs go to
   their stub files in chunks of 768 KiB at most. **No format changes:** a
   v0.2.12 node reads what this one writes, and the other way round.
2. **A snapshot is gathered in memory only as far as there is room**: half of
   what is left to the level where new Flows are refused. What is past it waits
   in a file without a name in the snapshot directory, gone however the process
   ends. When the images do not fit, the shards capture in turns.
3. **Replay, a load and an install keep a running node's pace.** Finished Flows
   and big values go to disk every 4 MiB, and every 16 MiB, or less on a small
   machine, the disk is waited for. **Cold files the snapshot does not name go
   before replay**, which writes what is in them again, not after it. Which those
   are is known once the snapshot is read; until then big values stay in memory
   when no more than the log's part of the disk (decision 9) is free.
4. **An install gives up the shard's Flows before it loads others.** One that
   breaks off leaves the shard empty, and it then refuses every request; the
   member's core stops on the failure and the node with it, as before
   (ADR-046).
5. **Tables grow a little at a time.** A shard's slots come in blocks of 4,096;
   the map of its stubs is 16 maps, whose sizes are set so that they double one
   after another.
6. **Freed memory goes back while the node is idle.** The allocator gives a page
   back a second after it is free, but only when a thread next takes or returns
   one. The guard's thread asks for a block and returns it, untouched, with each
   look.

### New Flows are refused before either is full

7. **What is refused** is a request that starts Flows of its own: create, create
   many, start and claim, run steps, and the queue's create. The answer is
   `busy`, which every SDK retries. Never refused, for they are how a node gets
   room: claims, completions, retries, signals, renewals, removals. Nor is
   `spawn_children`: a running Flow may wait for its children, and what it
   holds would never come free. Applying what a group decided is not a request.
8. **Memory.** The limit is the least of the control groups' limits from the
   process's up and the machine's memory, or `FERRICSTORE_MAX_MEMORY`. New Flows
   stop at 88% of it, as in Elixir's node, but never with less than 160 MiB left
   (30% on a machine under 533 MiB): what requests under way take does not
   shrink with the machine. They start again 4% lower. What counts is the
   process's resident memory, what the kernel would kill it for.
9. **Disk.** What stays free is what the node must still write to finish the
   Flows it has: the next snapshot, the values on disk that Flows in memory
   have (each is written again in its Flow's own image, ADR-029), and 512 MiB of
   log, at most 30% of the disk, until a snapshot lets the log go. The next
   snapshot holds what the last one did and the log did since, and no more than
   there is in memory; what it has no room for in memory is on the disk twice.
   `FERRICSTORE_MIN_FREE_DISK` sets a number of bytes instead.
10. **A node short of disk takes a snapshot sooner** when one frees much more than
    it takes: the last one and the log hold Flows that have finished, and cold
    files nobody is in wait for the next one. At most a fifth of its time goes
    to these.
11. **A thread looks the more often the closer it is**: memory every 1 to 250 ms,
    the disk every 20 ms to 1 s, as if 4 GiB a second could be taken. A request
    reads one atomic, once.
12. **What waits is sized by the machine.** Requests in memory and records that
    wait for the log get a sixteenth of the limit each, replies a quarter, big
    values on their way to disk a sixteenth between the shards, and none more
    than before. Big values do not wait in memory (`value_disk_after`) while it
    is short.
13. **On by default, and off with `0`.** Both settings read Elixir's grammar:
    bytes, `auto` or empty, and zero or less for none.
14. **It says so.** The log has one line when new Flows are first refused, with the
    numbers, and one when they have been taken for 10 s. The page of ADR-051
    gains `ferricstore_short_of{resource}` (`memory`, `disk`),
    `ferricstore_memory_limit_bytes`, `ferricstore_disk_free_bytes` and
    `ferricstore_disk_size_bytes`.

## What it does not cover

- **A group goes by its leader.** Each member looks at its own machine, and only
  the leader is asked to start Flows. A follower with less memory or disk is
  filled all the same. Give members of a group the same machine.
- **A member's snapshots come by entries** (`FERRICSTORE_SNAPSHOT_EVERY`), not
  sooner on a full disk.
- **Requests that finish Flows can still fill it**: results, signals and values
  are written whatever is short. The room kept is for the Flows there are, not
  for a result of any size.
- **Finished Flows stay until their retention ends.** A disk full of them has
  room again only then. New Flows wait that long.
- **macOS does not say what a process holds** without unsafe code. The memory
  guard is off there, with a warning if the setting asks for it; the disk's
  works, by the size of the last snapshot and the log.
- **HTTP request bodies** are bounded by the number of requests, not by a share of
  the memory.
- **Other processes in the same container** count for the kernel and not here.

## Consequences

- **A node that ran past these levels refuses new Flows after the upgrade.** That
  is the point, but it is new: raise the limit, or set `0`.
- **A disk holds less waiting work than it has bytes**, about half: 518 MiB of
  payloads on 1.5 GB. The other half is what finishing them takes.
- **Going back to v0.2.12 works and needs its memory.** What this node opened in
  3.4 GB, that one needed 7.1 GB for.
- **A snapshot of a node short of memory writes its images twice.** The disk is
  asked for more so that memory is not.
- A captured shard waits for its blocks to be taken. Requests waited no longer
  for it (below).

## Alternatives

- **Refuse at a share of the memory and change nothing else**, as Elixir's node
  does: a node at 88% was killed by its next snapshot, or did not start again.
- **Count bytes instead of asking the kernel.** Each table, index and buffer would
  need its count on every change, on the path measured to the instruction, and
  the count would leave out what the allocator keeps.
- **Free 18% of the disk**, Elixir's share: on a large disk it wastes most of what
  it keeps, and on a small one it was too little. The first rule built here
  kept twice the last snapshot. A node that filled 878 MiB in 5 s had a small
  last snapshot; it stopped at 426 MiB free, and the next one filled the disk.
- **Move waiting Flows to disk.** It would raise what a node holds, not bound it,
  and a claim would read them back. Its own decision, if ever.
- **Refuse everything when full.** Then nothing would finish and the node would
  stay full.
- **Close connections or drop replies.** A client cannot tell a lost request from
  a done one; `busy` says nothing was done.

## New files and types

- `wf-node/supervision/pressure.rs`: `Pressure`, what the node is short of, for
  every thread to see; `Guard`, `KeepFree` and `Resource`; `Watch`, the thread.
  `pressure/levels.rs`: `Levels` (where new Flows stop and start again) and
  `Owed` (what the node must still write). `pressure/watcher.rs`: `Watcher`, one
  look at a time. `settings/capacity.rs`: `Machine`, what the settings go by,
  and `Shares` (decision 12).
- `wf-storage/usage/memory.rs`: `Resident` and `memory_limit`; `usage/space.rs`:
  `Space`; `cold/values.rs`, the bytes of values Flows in memory have in the cold
  files, and of files nobody is in. New dependency: `rustix` 1.1.6 (`fs`,
  `param`), for the disk's free space and the size of a page, already in the
  tree under other crates.
- `wf-storage/log/group/recovery/segment.rs`: `Segment`, one read a piece at a
  time. `snapshot/files/gathered.rs`: `Gathered`, images on their way to a file;
  `body.rs`: `Body`, a snapshot read in pieces; `writing.rs`: `Writing`, one
  written in pieces.
- `wf-node/composition/snapshot/capture.rs` (shards to file) and `load.rs` (file
  to shards), with `Room`, whether big values may go to disk meanwhile; `Last` in `schedule.rs`, when the last one was in place.
- `wf-node/supervision/shard`: `handle/capture.rs`; `image/cut.rs` with `Cut` and
  `Blocks`, an image written in blocks; `image/read.rs` with `Items`, one read
  item by item; `state/install.rs`, moved out of `export.rs`; `state/cold/pace.rs`
  with `Pace` and `Due` (decision 3); `state/cold/answer.rs`, moved out of
  `settle.rs`; `state/cold/listed/hand.rs` with `Mark`, by which a stub says which
  capture handed it over, in place of a list; `state/records/spread.rs` with
  `Spread` and `records/slab/blocks.rs` with `Blocks` (decision 5).

## Design review (solo)

- *Can the guard lose or corrupt anything?* It refuses before anything is decided
  or logged, as a full backlog does. No stored form changes.
- *Can it lock a node up?* What makes room is never refused. On a disk short of
  room the log and the last snapshot are what a finished Flow is still in, and
  only a snapshot removes them: decision 10 is there because a drained node was
  still full.
- *Two copies of the stub marks.* A capture's stubs carry its number. If its
  snapshot is not written, they are found by it and handed over again; one of a
  written snapshot is never. After 254 captures the numbers start again, once
  every older mark has been made one.
- *A snapshot without a room limit* (the guard off, or macOS) gathers in memory
  as before, but once and not twice.
- *Is a half-loaded shard ever served?* A load happens before the threads start.
  An install empties the shard first and marks it; until one succeeds it answers
  no request, reads included.
- *Are the files that go before replay used by nothing?* The snapshot is whole
  when they go: its check passed, and it names every file it needs. The log holds
  what was decided since, and replay reads a finished Flow only from a file the
  snapshot names or from one it wrote itself. The same files went after replay
  before; if replay fails, the log has what they had.
- *A wrong reading.* One that fails changes nothing, and the next is a moment
  later. A limit that is not there reads as none.
- *What a request pays:* one relaxed load of an atomic that changes a few times a
  second at the most.

## Checked

On 24 Dec 2026: macOS (Apple M4 Max) and Linux in Docker on the same machine,
Rust 1.99.0. The gate runs both again.

- **The mark set beforehand: a node with 512 MB, the test above.** It takes 16,000
  Flows of 16 KiB, is `busy`, peaks at 377 MiB, starts again within 350, has
  every acknowledged Flow, finishes all of them and takes new ones.
- **Other sizes**, each filled until `busy`, killed, opened, checked and, where
  Flows waited, drained. None was killed by the kernel and nothing was missing:

  | Memory | Flows | Peak | Opening |
  |---|---|---|---|
  | 256 MB | 6,464 of 16 KiB, waiting | 221 MiB | 182 MiB |
  | 256 MB | 5,880 of 100 KB, waiting | 207 | 91 |
  | 512 MB | 857 of 1 MB, waiting | 392 | 95 |
  | 512 MB | 449,000 of 100 B, waiting | 395 | 350 |
  | 512 MB, 16 shards | 12,544 of 16 KiB, waiting | 404 | 340 |
  | 512 MB, 16 shards | 9,150 of 100 KB, waiting | 458 | 277 |
  | 512 MB, 16 shards | 404,400 finished | 365 | 283 |
  | 1 GB, 16 shards | 2,198,600 finished | 885 | 725 |
  | 2 GB, 8 shards | 6,373,600 finished | 1,803 | 1,757 |
  | 4 GB, 8 shards | 13,322,800 finished | 3,624 | 3,413 |

- **Small disks** (the node with memory to spare), filled until `busy`, killed,
  opened and drained. Every Flow was there and finished, and new ones were taken
  after:

  | Disk | Flows | Least free, in MiB |
  |---|---|---|
  | 500 MB | 10,944 of 16 KiB | 151 |
  | 900 MB | 2,930 of 100 KB | 223 |
  | 1.5 GB | 33,216 of 16 KiB | 433 |
  | 1.5 GB | 394 of 1 MB | 447 |

  Of 2 million Flows of 100 B on 1.5 GB, the 735,000 there was time for finished.
  v0.2.12 finished 10,209 of 56,896 of 16 KiB on that disk before its log failed.
  Before cold files went ahead of replay, the 900 MB disk had nothing left for a
  moment while the node opened.
- **With room, nothing is refused.** 1.3 GiB of payloads in 6 GB, and 1.5 million
  small Flows in 4 GB.
- **To v0.2.12 and back.** The same directory opened by v0.2.12, this node, v0.2.12
  and this node again, killed each time with snapshots, stubs and values on disk
  from both: nothing missing.
- **What it costs.** CPU for a Flow created, claimed and completed: 2.4 ms for
  1,000 before and after (four alternating runs); 300,000 Flows a second with
  either. While snapshots of up to 1.8 million Flows were taken, the slowest
  thousandth of requests waited 44 to 72 ms, against 72 to 103 before.
- **Tests first**, each seen to fail on the code before it: replay, load and
  install ("60000000 bytes were in memory"), the shard that answered after a
  broken install, a segment read whole, the images' room, the readings, the
  watcher, the settings, the page, `FLOW.CREATE` when short, the slots ("16384
  slots for 8193 Flows"), the stub map, the stub chunks ("a piece of 4500008
  bytes"), the order index ("202 chunks" where 106 do), the cold writer's copy,
  memory given back on Linux, the disk's rule as it now is, and the cold files
  that go before replay ("it took room till then").
- **Not tests first:** the arithmetic of `Levels::memory`, capturing in turns, the
  marks in place of lists, big values that do not wait while memory is short.
  What failed before those was a node killed in the runs above.
