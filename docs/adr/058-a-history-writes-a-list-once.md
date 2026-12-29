# ADR-058: A history writes a list once

Status: accepted (2026-12-28). Part of the answer to "What can still go wrong? to
fix it maybe?" ([ADR-057](057-the-last-of-memory-and-disk-is-for-finishing-flows.md)):
it is why a node near its memory limit was still ended. **It changes a stored form**,
as format level 3. Design and review are solo; no independent review is claimed.
Amends [ADR-014](014-flow-command-surface.md) (how a history is held),
[ADR-016](016-finished-flows-on-disk.md) (the image in a cold file),
[ADR-013](013-queue-node-lifecycle.md) and
[ADR-022](022-replicated-snapshot-parts.md) (the image in a snapshot and in a group's
parts), and adds a level to
[ADR-047](047-a-format-level-for-rolling-upgrades.md). Amended by
[ADR-059](059-a-change-logs-what-it-changed.md) (29 Dec 2026): the log no longer is as
it was, and a history's list is made once for many events.

## Context

Each event of a Flow's history says what the Flow carried then: the names of its
values with their references, its attributes and the metadata of its states. A Flow of
60 values that gets 200 signals said the same 60 names 200 times.

- **In memory** every renewed lease of a Flow with ten values took 786 bytes, and with
  a hundred 8,192. A worker that renews a lease every few seconds for a day fills a
  machine with that, and no limit of ADR-056 stops a renewal.
- **In a snapshot** the same. One Flow with 60 values of a byte and 200 signals took
  2.2 MB of it.

The first form of this change shared the lists in memory alone, and made it worse.
The Flows of a node of 220 MiB, whose lists now took next to nothing, were written out
in full: a snapshot of 1,060 MB. While it was written, one Flow's history at a time was
unpacked whole, tens of MiB for one that had moved a thousand times. That ended nodes
of 256 MB which kept to every level: 6 of 9.

## Decision

1. **A history holds its newest list whole and, with each event, the way back** to the
   list of the one before. For the same list the way back is empty. For another it says
   how many bytes at each end stay and what was between them. So a value set again
   costs its own bytes and not the list's.

   Backwards, since histories lose their oldest events first (ADR-014): those go
   without a look at the rest. Reading a history goes from its newest event to its
   oldest, once, however many are asked for.
2. **A file holds it in the same form**: a snapshot, a cold file, and the parts a group
   sends. A Flow is written as it is held, and unpacked only when read.
3. **That is format level 3.** A snapshot marks such a history with the flag 2 where a
   plain one has 1, and names the level in its head. A cold image has a start of the
   last event that no plain one can have. Either is refused by a release before the
   level, and neither is misread.
4. **Only where it is worth it**: when the list, times the events after the first,
   passes 1,024 bytes. A Flow with one value and three events keeps the plain form. So
   a node whose Flows carry little can go back to the release before.
5. **A group writes it once every member reads it**, after `CLUSTER.UPGRADE FINALIZE`
   (ADR-047). Until then it writes the plain form, and each member can go back. A node
   on its own writes it at once.
6. **The log is as it was.** It holds changes, each with its one event.

## What it does not cover

- **A group that never sends `FINALIZE`** has the large snapshots of before, and
  unpacks a history to write it.
- **A client that asks for a history** gets each event with its own list, as before. A
  thousand events of a Flow with a hundred values are 8 MB. ADR-055 bounds the reply.
- **Other extras of an event** (reasons, errors, who acted) are not shared. They are
  short, and differ.

## Consequences

- **A node on its own that wrote such a history cannot go back to v0.2.15.** Once its
  snapshot has one, the older release logs "the snapshot has format level 3 and this
  release reads up to 2: run a newer release", does not start, and leaves the data as it
  was. Before the first such snapshot it can go back, since the log holds everything in
  the plain form.
- **Reading an old history costs a little more** than a copy did, and reading it from
  disk a check of every way back.

## Alternatives

- **Share in memory alone.** See the context: it ended nodes.
- **Give each distinct list a number and keep them in a table.** Of a Flow that gets a
  new value with each move every list is another, so it saves nothing there; and the
  table needs its own count of who uses what.
- **The oldest list whole and the way forward.** Dropping the oldest event then means
  building the next list each time. A history that is full drops one with each change.
- **Compress the file.** A dependency, and CPU for every Flow of every snapshot; the
  memory that unpacking takes stays.
- **Write the new form always.** Then no node could go back after its first snapshot,
  though most write nothing that needs it.
- **Unpack in pieces while writing**, with the plain form kept. It cures the peak and
  leaves a snapshot five times the size of the memory, and the time and disk it takes.

## New files and types

- `wf-consensus/group/level.rs`: `LISTS`, 3; `NEWEST` is 3.
- `wf-node/supervision/shard/state/events/shared.rs`: a list, its way back, `Parts`.
- `.../events/equal.rs`: whether two histories are the same, however held.
- `.../events/stored.rs`: `Shared`, the form in a file, checked whole before it is used.
- `.../state/cold/form.rs`: the image in a cold file, both forms.
- `.../shard/image.rs`: the flag `SHARES`, `Carried`.

## Design review (solo)

- *Can a broken file be read as something else?* Reading checks the count, where the
  newest event begins, and that each way back fits the list it leads from and to,
  before any list is built. A cut file fails there, and is refused as one was before.
- *Can a member of the last release get the new form?* Not before `FINALIZE`, which
  asks every member. A part is made by the member that sends it, at the level the group
  has. A cold image is written into a part as it is; one of level 3 is only ever
  written by a member that had the level.
- *Two forms in one node?* Yes, for as long as the retention of old cold files. Each
  image says which it is.
- *Is a history read the same?* Tests give both forms the same random changes and
  compare every event, count and order, with the cap that drops the oldest.
- *Can a list be lost with the event that held it?* Only the newest event's is whole,
  and it is never dropped before the others.

## Checked

On 28 Dec 2026: macOS (Apple M4 Max) and Linux in Docker on it, Rust 1.99.0. The gate
runs the tests again on both.

- **Memory for a renewed lease** of a Flow with 0, 10 and 100 values: 157, 0 and 164
  bytes, measured over 1,000 renewals, against 210, 786 and 8,192.
- **One Flow of 60 values and 200 signals**: under 100 KB in a snapshot and in a cold
  file, against 2,247,558 and 2,254,671 bytes.
- **A snapshot of a node of 256 MB** full of Flows that move back and forth: 131 to 141
  MB against 1,060. Nodes ended while they wrote it: 0 of 15 against 6 of 9.
- **What it costs**: no more CPU for a new Flow (ADR-057).
- **Upgrades from v0.2.15**, macOS, under load, 350 to 2,200 Flows a run. Of these 5 to
  28 get 42 values in 14 signals, and their whole history is compared:
  - a node on its own, stopped, and killed: every Flow the same;
  - a group of three, one member after another, followers or the leader first, members
    killed while the releases were mixed, and one that had lost its data: nothing
    acknowledged was lost, and the members agree;
  - all members upgraded and then all back to v0.2.15 with no `FINALIZE`, twice: the same;
  - `FINALIZE` under load, twice: the level went from 2 to 3, every Flow was the same
    after, and v0.2.15 refused the data with the message above;
  - a node on its own that had taken a snapshot:

  | Written by | Opened by | |
  |---|---|---|
  | v0.2.15, 168 long histories | this | 2,688 of 2,688 Flows the same |
  | this, 186 long histories | v0.2.15 | refused, the level named in the log; this opens it again, 2,982 of 2,982 |
  | this, no long history | v0.2.15 | 3,531 of 3,531 the same |

  - the same in containers on Linux, with every answer held to a model (ADR-045, ADR-047):
    `scripts/histories-containers.sh` now starts from v0.2.15 and not 0.2.10. 28,351
    operations on 3,676 Flows while members were replaced, one went back and one was
    emptied, then `FINALIZE` to level 3, and v0.2.15 stopped on that data twice.

  A first round of the runs on macOS told nothing: a mistake in the script made no long
  Flows. It showed when the new release's snapshot named no level. The script now fails
  a run with fewer than five.
- **Tests first**, seen to fail on the code before: the bytes a history takes in memory
  (four tests), and the size of one in a snapshot and in a cold file.
- **Not tests first**: the form of the file (`events/tests/stored.rs`), and that a group
  below the level writes the plain one (`export/lists.rs`). The latter was seen to fail
  with the level left out.
