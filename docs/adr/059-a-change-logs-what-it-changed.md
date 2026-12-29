# ADR-059: A change logs what it changed

Status: accepted (2026-12-29). The user's "Every change writes the whole Flow to the
log, so very large Flows with many small changes are slow on a full disk. fix and make
it performant is sem important", of what
[ADR-057](057-the-last-of-memory-and-disk-is-for-finishing-flows.md) and
[ADR-055](055-a-flow-and-a-round-fit-the-log.md) left undecided. **It changes the log's
form**, as part of format level 3, which no release has yet. Design and review are solo;
no independent review is claimed. Amends ADR-055 (what a change takes of a record),
ADR-057 ("a Flow is still logged whole"),
[ADR-058](058-a-history-writes-a-list-once.md) (decision 6, "the log is as it was"),
[ADR-029](029-big-values-on-disk.md) (which changes name a value
they left) and [ADR-014](014-flow-command-surface.md) (how a Flow's maps are held).

## Context

A change logs its Flow as it is afterwards. That is simple to replay, and it costs what
the Flow holds and not what the change does. Measured at `be0b8b24`, one request each, on
a Flow that has:

| | Log | CPU |
|---|---|---|
| 5,000 values, and gets a signal | 1,466,313 B | 1,617 µs |
| 900 effects, and one is confirmed | 530,016 B | 1,070 µs |
| up to 900 effects, and gets another | 249,446 B | 508 µs |
| up to 3,000 signal keys, and gets another | 170,902 B | 121 µs |
| values of 100 KB together, and one of 20 B is set | 104,522 B | 29 µs |

In a group each of those bytes also goes to every other member, and to its disk.

The log's bytes were a third of it at most. The rest was work that grew with the Flow too:
the maps copied before the change and again for the log, the size counted by going
through every entry (ADR-055), and the list of all values written as JSON for the
history, twice. So a log with less in it and the same work around it would have been
smaller and hardly faster.

## Decision

1. **A change says what of the Flow is not as it was.** The Flow's record and its short
   fields are written as before. Of the maps that may hold many (named values, signal
   keys, attached references, child groups, effects) it writes the entries that are
   others, new or gone. Of the ledger, how many of the oldest events went and those added.
   Of a child group in which children ended, those children.
2. **It is worked out from the Flow before and after**, not told by each command. A command
   cannot forget to say something, and a new one needs nothing of its own.
3. **It says from what it leaves**: the version before, and eight bytes that tell the maps
   from those with more, fewer or longer entries. A member that has the Flow otherwise
   refuses the record, as it refuses one that is damaged. It never applies a change to
   something else.
4. **What the change left is named and not written again**: a payload, result or error
   the Flow had already. ADR-029 has the form, and every release since 0.2.0 reads it.
   This part needs no level.
5. **The rest is format level 3** ([ADR-047](047-a-format-level-for-rolling-upgrades.md)),
   and only for a Flow whose maps take 1,024 bytes or more. A node on its own writes it at
   once, a new group too, and an upgraded group after `CLUSTER.UPGRADE FINALIZE`. A node on
   its own whose Flows carry little can still go back.
6. **Copies of a map share what they have in common.** A map is pages of up to 64
   entries. A copy is one pointer. A change copies one page and the list of the pages, some 200
   pointers for a map of 10,000. Two
   copies are compared by the pages they do not share. Each map knows how many bytes it
   holds, so a Flow's size is a few additions.
7. **The list of a Flow's values is written once while the values stay as they are.** A
   shard keeps the last eight it made, 1 MiB of them at the most. The log does not carry
   it either: a member makes it from the Flow.

## What it does not cover

- **What is made of the whole Flow**: a snapshot, a cold file, the parts a group sends,
  a history with every event. They are as in ADR-058.
- **A list of 5,000 values that changes with each change** is written anew for each, some
  220 µs. It stays out of the log.
- **A Flow is still held to one record** (ADR-055). A snapshot part and a cold image hold
  it whole.
- **A group that never sends `FINALIZE`** logs its Flows whole, but for decision 4.

## Consequences

- **A node on its own that changed a Flow which carries 1,024 bytes or more in its maps
  cannot go back to v0.2.15**, from the first such change on and not from the first
  snapshot (ADR-058). The older release refuses to start and names the level. It leaves the
  data as it was.
- **A disk fills more slowly**, and a member that was down catches up from less log.
- **Replay needs the change before it.** It always did: a log is read in order, from a
  snapshot on.

## Alternatives

- **Log the command.** Then every member and every replay decides again, and a release that
  decides otherwise makes other data. Commands and their results are not the same everywhere
  a clock or a limit is involved.
- **Each command says what it changed.** Less to compare, and some forty places that can be
  wrong. The comparison costs next to nothing with shared pages.
- **Compress the record.** Less log and more CPU, which is what was short.
- **A hash of all a Flow holds in place of the eight bytes.** It goes through all of it at
  each change, which is what this is to end. Records are checked against damage already
  (CRC); the mark is there against a fault in the order of things.
- **A persistent tree (HAMT, B-tree crate).** A new dependency, and pages of 64 are enough:
  with 50,000 signal keys a signal costs what it does with 3,000, within a third.
- **A level of its own.** Level 3 is in no release. Two in one release mean one more
  `FINALIZE` for nothing.

## New files and types

- `wf-application/commands/flow/pages.rs` and `pages/`: `Pages`, `Seen`, `Weigh`.
- `.../flow/effect/store/ledger.rs`: `Ledger`, with `changes`.
- `.../flow/children/group/{changes,counts}.rs`: `ended_since`; how many children of a
  group are where, kept and not counted.
- `.../flow/history/carried.rs`: `LastLists`.
- `wf-node/supervision/shard/image/change.rs` and `change/governance.rs`: the form.
- `.../shard/state/changed.rs`: `Was`, and when a change is told.
- `.../shard/state/events/shared/way.rs`: from ADR-058, comparing 64 bytes at once.

## Design review (solo)

- *Can a change be left out?* It compares all fields, before and after. What was before is
  what the same write replaced, moved out of the Flow and not remembered. A change made in
  place keeps a copy of the fields first. A test makes random changes with sixteen commands
  through two shards, one of which only reads the other's log, and compares them whole.
- *What if a member's Flow is not as the change left from?* The record is refused and the
  shard stops, as with a damaged one (ADR-013). That is loud and loses nothing: the group
  has the data. To go on would hide it.
- *Can the mark miss a difference?* Yes: an entry whose bytes changed and whose length did
  not. The version is compared first, and it counts every change. The mark is a second look.
- *Can a member of the last release get this form?* Only after `FINALIZE`, which asks every
  member. The level is in the log before the first change that uses it.
- *Does what is shared leak from one Flow to another?* No. Pages are never changed while
  someone else holds them.
- *Memory?* An entry of a key and a value of 20 bytes takes 120 to 124 bytes where the tree it
  was in took 140 to 143, counted at the allocator for maps of 100 to 20,000. With one entry it is
  272 against 592, with ten 139 against 102. A copy that is kept keeps its pages; none is, past the
  change.

## Checked

On 29 Dec 2026: macOS (Apple M4 Max) and Linux in Docker on it, Rust 1.99.0. The gate runs the
tests again on both.

- **What one change costs**, against `be0b8b24` side by side: instructions and CPU of the node, and
  bytes of its log. macOS, a disk in memory, one connection, 32 requests on their way. Other work ran
  on the machine, so the instructions say more than the time.

  | A Flow with | gets | Before | | | Now | | |
  |---|---|---|---|---|---|---|---|
  | up to 3,000 signal keys | a signal | 1,079 k | 121 µs | 170,902 B | 57 k | 10 µs | 369 B |
  | up to 900 effects | an effect | 8,008 k | 508 µs | 249,446 B | 77 k | 15 µs | 556 B |
  | 900 effects | one confirmed | 17,525 k | 1,070 µs | 530,016 B | 104 k | 11 µs | 561 B |
  | 100 KB of values | a value of 20 B | 338 k | 29 µs | 104,522 B | 54 k | 6 µs | 368 B |
  | 100 KB of values | a signal that sets one | 887 k | 75 µs | 104,530 B | 72 k | 8 µs | 377 B |
  | 100 KB of values | a step to the next state | 565 k | 75 µs | 104,404 B | 324 k | 54 µs | 407 B |
  | 5,000 values | a signal | 25,386 k | 1,617 µs | 1,466,313 B | 456 k | 38 µs | 368 B |
  | 5,000 values | a signal that sets one | 32,191 k | 1,879 µs | 1,435,330 B | 4,776 k | 252 µs | 394 B |
  | 1,000 references | a signal | 28,206 k | 1,137 µs | 168,568 B | 93 k | 11 µs | 368 B |
  | 2,000 children | the end of one | 118 k | 12 µs | 7,039 B | 56 k | 7 µs | 158 B |
  | a payload of 50 KB | a move | 102 k | 11 µs | 4,415 B | 82 k | 7 µs | 306 B |
  | 100 KB of values | its lease renewed | 105 k | 10 µs | 62 B | 83 k | 8 µs | 62 B |
  | a payload of 200 B, one attribute | a move | 47.0 k | 5.6 µs | 330 B | 44.8 k | 5.6 µs | 310 B |
  | (a new Flow, 200 B) | | 34.6 k | 4.8 µs | 251 B | 34.6 k | 4.8 µs | 251 B |

  With 5,000 effects already there another costs 113 k, with 50,000 signal keys another 104 k. Before,
  the second could not be measured: the disk could not follow and the node was `busy`.
- **A small disk**, 900 MB, on Linux: six clients reserve effects on 48 Flows of a hundred values each,
  for 50 s, and another asks for a claim every 5 ms, for 40 s of them. ADR-057 left this slow:

  | | Values of 1 KB | | Values of 8 KB, twice | |
  |---|---|---|---|---|
  | | `be0b8b24` | this | `be0b8b24` | this |
  | effects taken | 76,916 | 834,829 | 61,194 and 61,239 | 785,747 and 790,295 |
  | claims were `busy` for | 15.6 s | never | 25.5 s and 23.4 s | never |
  | the longest at a time | 0.37 s | | 0.40 s | |

- **The way back**, a node on its own, stopped and killed: with Flows that carry little, v0.2.15 opened
  1,719 of 1,719 and 1,476 of 1,476 the same. With some that carry much it refused, "the group writes
  format level 3 and this release reads up to 2: run a newer release", and this opened the data again,
  1,254 of 1,254 and 1,324 of 1,324 the same.
- **Upgrades from v0.2.15 under load**, with members killed while releases were mixed: a node on its own;
  a group, followers or the leader first; one that had lost its data; all upgraded and all back with no
  `FINALIZE`; and `FINALIZE` under load. 1,695 to 3,408 Flows a run, 0 wrong. On Linux with every answer
  held to a model: 22,438 operations on 2,695 Flows, one member replaced after another and one emptied.
- **Tests first**, seen to fail on the code before: the bytes in the log for one more signal key (104,421),
  a value of twenty (104,569), a move (40,325), an effect (155,066) and the end of a child (55,095); that a
  list is made once for events that carry the same; the bytes a Flow of many keys is said to take.
- **Not tests first**: the form (`changed/tests.rs`), two shards that follow each other through random
  commands (`changed/tests/random.rs`), the pages against a plain map, the comparison by 64 bytes, and
  that the faster JSON writer writes the same text.
