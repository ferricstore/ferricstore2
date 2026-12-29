# ADR-056: A node with no memory left takes only what frees it

Status: accepted (2026-12-28). The user's "yes", given in answer to a question
that named the fault (a node near its memory limit refused new Flows and still
took signals, named values and effects, and the system ended it), the cure
(`busy` to those too, only when memory is almost used up, never to claims and
completions), its price (a Flow that waits for a signal may wait longer) and that
it changes decision 7 of
[ADR-054](054-a-node-stays-within-its-memory-and-disk.md). Two of the things it
named are taken all the same, effects and the signals that move a Flow, and one it
did not name is refused, a new schedule: decisions 2 and 3 say why. No stored form
changes. Design and review are solo; no independent review is claimed. Amends
ADR-054 (decisions 6, 7, 11 and 14, and "what it does not cover"),
[ADR-055](055-a-flow-and-a-round-fit-the-log.md) (the same),
[ADR-017](017-backpressure.md) (a third reason to be busy),
[ADR-013](013-queue-node-lifecycle.md),
[ADR-021](021-snapshot-stub-files.md),
[ADR-022](022-replicated-snapshot-parts.md) and
[ADR-049](049-backup-and-restore-of-a-node.md) (when what they write is synced),
[ADR-015](015-hot-path-costs.md) (a setting of the allocator), and adds a name to
the page of [ADR-051](051-metrics-in-prometheus-text.md).
Amended by [ADR-057](057-the-last-of-memory-and-disk-is-for-finishing-flows.md) (28
Dec 2026): what a Flow may need before it ends goes ahead one at a time once even less
is left (decision 3), the disk has the same levels (decision 2), and
`ferricstore_full` takes the place of `ferricstore_memory_full` (decision 9). Amended
by [ADR-060](060-every-member-of-a-group-counts.md) (29 Dec 2026): in a group the
memory most members have left counts.

## Context

ADR-054 stops new Flows at 88% of the memory. What is left is for the requests
under way and for finishing the Flows there are. Nothing kept clients from using
it up with requests that finish nothing. Measured on `e894570f` on Linux, a
container of 256 MB, six clients for 15 s, 8 KB each:

| Clients send | The system ended the node |
|---|---|
| signals with a value, that move nothing | 7 times |
| named values | 9 times |
| shared values | 35 times |
| approvals with a reason | until the container ended |
| schedules with a payload | peak 239 MiB of 256 |

Four more things ended a node that did refuse, or kept it from getting room:

- **What it writes in the background was not on the disk yet.** A snapshot was
  written whole and then synced. Until then the system keeps it in memory, counts
  it against the container, and cannot take it back. The node goes by what the
  process holds, which leaves it out. Of four nodes the system ended with the new
  level in place, three were ended while the thread that takes snapshots wrote,
  with up to 56 MiB unwritten.
- **Freed memory counted for a second more.** mimalloc keeps what is free for 1 s.
  A node full of Flows that finished them as fast as it could was ended in 6 of 21
  runs, and v0.2.15 in 1 of 3.
- **One thread looked at the memory and at the disk.** A disk under load takes
  seconds to say how full it is, and memory fills in a tenth of one.
- **Finished Flows were forgotten.** ADR-055 bounds what is on its way to disk; a
  Flow that found no room waits in a list. The list was dropped, Flows and all,
  when it had grown past 4,096. In a test 5,156 of 6,000 finished Flows stayed in
  memory until a restart. This was in no release.

## Decision

1. **A second level, _full_.** With half of what the first level keeps still free,
   or 128 MiB where that is more, but on a small machine never more than 67% of
   what the first level keeps, the node is full. It is so until it holds 2% of the
   limit less.

   | Memory | New Flows stop at | Full at | Left then |
   |---|---|---|---|
   | 256 MB | 179 MiB | 205 | 51 |
   | 512 MB | 358 | 409 | 103 |
   | 1 GB | 864 | 917 | 107 |
   | 2 GB | 1,802 | 1,920 | 128 |
   | 100 GB | 88 GiB | 94 GiB | 6 GiB |

2. **A full node answers `busy` to what only adds to its memory:**
   `FLOW.VALUE.PUT`, named or shared, a `FLOW.SIGNAL` that moves no Flow, and
   `FLOW.SCHEDULE.CREATE`, which was found with the others by measuring.
3. **What a Flow may need before it can end is taken, whatever is left.** Refused,
   it would keep every Flow that needs it, what these hold would never come free,
   and the node would be full for good. That is claims, completions, retries,
   renewals, moves and `FLOW.SPAWN_CHILDREN` as before, and
   - **a signal that moves its Flow** (`TRANSITION_TO`), with its values;
   - **an effect.** A worker writes down that it will charge the card before it does,
     and may not go on without. The first form of this change refused it. A node of
     256 MB, full, whose orders each needed one, then finished none of 28,429;
   - **an approval**, asked for and decided;
   - what removes: a cancelled Flow, a deleted schedule.

   A named value may be such a need too. It is refused because it is what fills a
   node, and because a worker has another way: the command that ends or moves the
   Flow takes values of its own.
4. **The refusal is the first level's**: before anything is decided or logged,
   with the same code and the same wait, so every SDK sends it again.
5. **Memory and disk have a thread each**, `wf-memory` and `wf-disk`. Between the
   two levels memory is looked at every 20 ms at the latest, and sooner the nearer
   the second one is.
6. **What is written in the background is synced as it is written**: after every
   64th part of the memory limit, 4 MiB at the least. That is a snapshot, its images
   past the room in memory, its stub files, a group's snapshot and its parts, and a
   backup's files and log. The images are read back and gone, so they need not reach
   the disk: as many of them may wait as have room in memory, which is half of what
   is there (ADR-054, decision 2). A node without a limit syncs at the end, as before.
7. **Freed memory goes back after 100 ms** on a node that keeps to a memory limit.
   mimalloc takes this from its environment (`MIMALLOC_PURGE_DELAY`), once, before
   `main`. So the binary **starts itself again, once, in place**, with that set:
   the same process, arguments and open files, before it opened, printed or started
   anything. A value the user set stays. When it cannot start again, it goes on and
   its log says so.
8. **What found no room on its way to disk waits in a queue**, taken from the front
   while there is room; the memory of the queue is given back once it is empty.
9. **It says so.** The log has a line of its own when these are first refused and
   when they have been taken again for 10 s. The page gains
   `ferricstore_memory_full`.

## What it does not cover

- **Flows moved back and forth, each time with a new value.** Every move is taken,
  so a client that only moves Flows, by signals or by its worker, and never ends
  one can still fill the memory: 8 KB with each move ended a node of 256 MB 8 times
  in 15 s. Bounding it means refusing what may be a Flow's way to its end.
- **Effects and approvals without end.** A worker that reserves one effect after
  another, or a program that asks 8 KB questions as fast as it can, can fill the
  memory, as before.
- **Rewinds and the times of a schedule** still make Flows when memory is short.
- **The disk has one level.** Values and signals are taken on a nearly full disk;
  the room kept there is not only for them (ADR-054, decision 9).
- **A group goes by its leader**, as for the first level.
- **What is unwritten of the log** is not counted either, nor bounded by decision
  6: it is synced with every round, and a round is bounded (ADR-055).
- **macOS** does not say what a process holds. None of this runs there but
  decision 8.

## Consequences

- **A Flow that waits for a plain signal, or a worker that stores a value, may wait
  while the node is full.** They wait in the SDK, which sends again. Before, the node
  was ended under them, and started again with the same memory in use.
- **A program that does not retry `busy`** sees it from commands that never gave it
  for want of room. They did for a full backlog (ADR-017).
- **A snapshot is synced in several steps**, by a thread of its own. On a node with
  much memory it is one, or few.
- **On Linux the process runs `exec` once at its start.** Its number, its parent and
  its open files stay. It takes a few milliseconds. `FERRICSTORE_MAX_MEMORY=0` or a
  `MIMALLOC_PURGE_DELAY` of one's own avoids it.

## Alternatives

- **Refuse everything that takes memory, claims too.** Then nothing finishes and the
  node stays full (ADR-054).
- **Refuse every signal and every effect**, as the question had it: decision 3.
- **One level, sooner.** It would refuse new Flows on a node with room for them, and
  leave what fills the rest as it is.
- **Count the unwritten bytes and refuse for them.** They come after the request was
  taken, from a thread the request does not know of. Bounding them where they are
  written needs no number at all, and the disk sets the pace.
- **Ask the control group what counts** (`memory.stat`) in place of the process. It
  counts the unwritten bytes and other processes in the container. But it is where the
  system mounts it, or not at all, costs more to read, and by the time it shows a
  snapshot's bytes they are there.
- **Free memory at once** (a delay of 0, or 10 ms). The slowest of 100 turns took 26 to
  48 ms in place of 9.
- **Set the allocator's delay from the code.** Its function is C, and calling it is
  `unsafe`, which this workspace forbids. A build of our own of mimalloc with another
  default would be a fork to keep.
- **Set it where the node is started** (the image, the unit file, the SDKs' launchers).
  Each is one more place, and a node started by hand would have the fault.
- **Move values to disk sooner.** Those above 64 KiB are there already (ADR-029). For
  small ones the place on disk takes about as much as the value.

## New files and types

- `wf-node/supervision/pressure/watcher.rs`: `Memory` and `Disk` in place of
  `Watcher`, and `Told`, what the log knows; `Watch` has a thread for each.
  `Levels::full`, `Pressure::full`.
- `wf-node/composition/admission.rs`: `Class::Adds`, beside new work and the rest.
- `wf-node/supervision/allocator.rs`: `give_back_soon` (decision 7).
- `wf-storage/unsynced.rs`: `Unsynced`, how much a writer may leave for the disk and
  how much it has (decision 6); `with_unsynced` on what writes: `SnapshotFiles`,
  `StubFiles`, `GroupSnapshots`, `BackupDirectory`.

## Design review (solo)

- *Can a full node stay full for good?* Decision 3 is there because the first
  form of this change could. Measured with a node whose every Flow waits for a
  signal and needs an effect to end, and whose memory values had filled: every
  signal and effect was taken and every Flow ended. A worker that puts a named value
  and cannot do without still waits; if every Flow needs one, `FERRICSTORE_MAX_MEMORY`
  or the container's limit has to go up.
- *Can it lose anything?* A refusal comes before the decision, as before. No stored
  form changes, and a v0.2.15 node reads what this one writes.
- *Does a sync in the middle make half a snapshot look whole?* No. A snapshot is a
  temporary file until it is synced whole and renamed, and so are a part and a
  backup's file. Stub files and the backup's log are longer than what names them
  until that is written, and are cut to it, as after a crash.
- *Does a shard wait for the disk now?* While its image is taken, a shard hands over
  blocks as they are written. The first form of this change synced those past the
  room in memory at a 64th of the limit. On a node of 4 GB that wrote 200 MB more to
  the disk for a snapshot of 655, while shards waited. Now a node with room syncs
  them as little as before; the measured waits are below.
- *Can the start loop?* It starts again only when the setting is not there, and sets
  it. *What if the binary was replaced in between?* It is started by the name the
  system knows it under; that is some milliseconds after it was read from there.
- *Is a stopped disk still noticed?* By its own thread, as before. A stop of the node
  waits for that thread, as it did for the one there was.
- *What a request pays:* the same one relaxed load; the kinds of `Class::Adds` look at
  a second bit of it.

## Checked

On 28 Dec 2026: macOS (Apple M4 Max) and Linux in Docker on the same machine, Rust
1.99.0. The gate runs the tests again on both. A container of 256 MB, six clients
with 32 requests of 8 KB each on the way, 15 to 20 s:

| Clients send | Ended by the system, `e894570f` | Now | Most the process held |
|---|---|---|---|
| signals with a value | 7 times | 0 | 226 MiB |
| named values | 9 | 0 | 224 |
| shared values | 35 | 0 | 209 |
| schedules | 0, 239 MiB held | 0 | 207 |
| effects | 0, 241 MiB held | 0 | 180 |
| approvals of 8 KB | until the container ended | 10 times: taken (decision 3) | |
| signals that move a Flow back and forth | 8 | 3: taken (decision 3) | |

- **Full, and then paid.** Orders wait for their payment until the node takes no more;
  values are put until those are refused too; then each order gets its signal, is
  claimed, reserves an effect and is completed.
  256 MB: 28,645 and 27,656 orders, all of them ended, no signal or effect refused, a
  new Flow taken 0.1 s later. 512 MB: 68,142 orders without the effect, the same.
  Killed by hand while full, and opened again: the same.
- **How often it still happens.** Rounds of eight such nodes at once, four of them
  flooded and four filled and emptied: 1 node of 160 was ended, with 18 MiB of log in
  the write and 46 MiB taken in the 0.1 s before. Before decision 6 it was 4 of 44.
- **What is not on the disk yet**: 55 MiB at most before decision 6 and 31 after.
- **Emptied as fast as it goes**, 24,000 Flows in 0.6 s: 6 of 21 runs ended with 1 s
  until freed memory goes back, 0 of 51 with 100 ms, and 0 of 24 with the whole
  change.
- **A flood of large ones**, 245 MB of shared values on the way at once: the process
  held at most 205 MiB of 256 MB, 432 of 512, 931 of 1 GB. 1,536 values of 32 KB at
  once, which ended a node of 512 MB once after ADR-055: 0 times, 369 MiB held.
- **A group of three**, 512 MB each, named values without end: none was ended, the
  leader held at most 470 MiB, 107,255 requests were `busy` and none failed otherwise.
- **What it costs**, v0.2.15 against this, CPU for 1,000 requests: 13.5 to 14.0 ms
  against 13.5 to 13.7 with values of 256 B, 13.7 to 18.0 against 14.0 to 16.0 with
  4 KB. The most memory held falls from 103 MiB to 78, which is decision 7.
- **What a snapshot costs those who wait**, 160,000 Flows of 4 KB on a node of 4 GB:
  99 of 100 requests took at most 60 ms against 62 to 72, 999 of 1,000 at most 187
  against 329 to 382. Other work shared the disk, so this says no slower, not faster.
- **Tests first**, each seen to fail on the code before it: that a full node refuses
  what only adds and takes the rest, an effect and an approval among them; that memory
  is looked at while the disk does not answer; that a finished Flow without room waits
  and is not forgotten; that each writer syncs as it writes, and the images only past
  their room; that the node gives back soon what it freed.
- **Not tests first:** the arithmetic of `Levels::full` and of the unsynced part, the
  log's lines, the metric.
