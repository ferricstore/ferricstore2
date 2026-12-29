# ADR-060: Every member of a group counts

Status: accepted (2026-12-29). The user's "In a group, only the leader's disk and memory
are watched, so another member's disk can still fill up … fix", of what
[ADR-057](057-the-last-of-memory-and-disk-is-for-finishing-flows.md) did not cover. Design
and review are solo; no independent review is claimed. Amends ADR-057 ("a group goes by its
leader", and decision 7), [ADR-054](054-a-node-stays-within-its-memory-and-disk.md) and
[ADR-056](056-a-node-with-no-memory-left-takes-only-what-frees-it.md) (who looks),
[ADR-018](018-replicated-groups.md) (when a follower takes a snapshot, what a log keeps, one
more question between members), [ADR-034](034-leader-hands-on-before-it-stops.md) (another
reason to hand leadership on),
[ADR-046](046-a-member-that-led-writes-its-flows-again-and-a-stopped-core-stops-its-node.md) (how seldom that happens) and the page of
[ADR-051](051-metrics-in-prometheus-text.md).

## Context

A group refused clients by what its leader had left. Members are often not alike: one has
other data on its disk, or a smaller one. A follower whose disk was full could not write its
log, and a log that cannot be written ends its node for good, as it must (ADR-046). It
started again, found no room and ended again. Measured with v0.2.15, on Linux: a group of
three with 2.9, 2.9 and 0.7 GB free, which clients flooded with signals, ended 83, 82 and 33
times in a minute and a half. The follower had no room left within 8 s. The other two then
filled as well, and never got up again. The three never held the same data again.

A full member is not a reason to stop a group. Raft needs a majority. A full member only has
to wait instead of dying, and the group has to know when too many wait.

## Decision

1. **Every member looks at its own memory and disk**, whoever leads, and says in its log
   that it is short.
2. **A member takes only entries its disk has room for**, beside its next snapshot. It
   answers the others that it has no room, and the leader asks again. So its log never fails
   for want of disk. It catches up once there is room, without a restart. Of each entry it
   counts 80 bytes more than the entry holds, for what the log writes around it.
3. **It still says where its log stands.** Entries it has no room for are checked against the
   log it has, as always. A member far behind so gets a snapshot, which may be all it has room
   for, and not refusals for ever.
4. **The leader asks each member what it has left**: five times a second, and fifty times
   while one is short.
5. **A group has as much left as the member with the least of its best majority.** Of three,
   that is the second best. Clients are refused by that as they are by the leader's own disk
   and memory (ADR-057), at the same five levels. So one full member of three costs nothing,
   and two cost what a full leader costs. A member that said nothing for 2 s is none of that
   majority: the others have to hold what is written. When too few are left to be one, nothing
   is refused for it. What clients send then waits for a member to come back, as before
   (ADR-018): that they are gone says nothing of their room.
6. **A leader gives its log no more than most members' logs have room for.** So what it takes
   is committed. It would wait with it otherwise, and clients with it.
7. **A leader whose own disk stays short for 10 s hands leadership on** to a member that is
   short of nothing and holds all that is committed. One that is behind could not lead before it
   caught up, and the group would wait for it. The leader takes no more changes first, and what it
   took is committed first, as in ADR-020. When nobody is better off it leads on. When it is
   elected again itself, all of this begins anew.
8. **A member short of disk takes its snapshot early**, and then drops all its log the group can
   do without. A follower does so by itself. A leader takes a follower's snapshot (ADR-018), so
   it says that it needs one, and one is made. While clients wait for that, half of the time
   goes into snapshots at the most, and a fifth otherwise.
9. **Snapshots take turns.** A member's own and one it is sent may each fit, and the two not. A
   snapshot that finds no room ends its node. So a member starts its own only while none comes
   in, and takes another's only if it fits beside what is being written.
10. **A member that is sent a snapshot moves the values its running Flows replaced to disk as
    they arrive**, as it does big values and finished Flows (ADR-016, ADR-054). They stayed in
    memory until each Flow changed again: a member that caught up held three times the memory of
    the others, and more than its limit.
11. **The metrics page says it of all**: `resource="group"` in `ferricstore_short_of` and
    `ferricstore_full`, and for each member `ferricstore_group_member_memory_level` and
    `ferricstore_group_member_disk_level`, 0 to 5.

## What it does not cover

- **A member too small for the data** waits until it has room. The group goes on without it,
  and so with one member less to lose. An alert on its level says so.
- **A group most of whose members are full** refuses changes until someone frees disk, or
  Flows end. Nothing else would be safe.
- **Memory never moves leadership.** Every member holds every Flow, so another has as little
  as a rule, and leading costs some memory more.
- **Members of v0.2.15 in a mixed group** do not know the question. They count as having
  room, and end when their disk is full, as before.
- **A learner** is looked after as any member is, and has no say in what is refused.

## Consequences

- **A group takes changes while a member is full**, where it did before only until that
  member ended.
- **A follower's log and `ferricstore_short_of` say so too.** A dashboard that took that metric
  for "clients are refused" has to look at the one that leads.
- **One small question more between members**: 5 to 50 a second for each, some 100 bytes.
- **The peer protocol has kind 12.** A member of an older release answers it with an error, and
  nothing else changes. It needs no format level: nothing of it is stored.

## Alternatives

- **The one with the least decides.** One full disk of three stops the group. A group is there
  so that one member can fail.
- **A member that is full leaves the group.** Then somebody has to add it again, and a full disk
  that lasts a minute costs a transfer of all data.
- **A full member acknowledges and drops the entry.** That is how acknowledged data is lost.
- **Each member says what it has left with each acknowledgment.** OpenRaft's answers have no
  place for it, and an idle or a silent member would say nothing.
- **Hand leadership on at once.** A snapshot frees the disk in a second or two as a rule. A group
  that changes its leader for that is `busy` longer.
- **Reserve the room for both snapshots always.** It holds back twice the data on every member for
  something that happens when one was down.

## New files and types

- `wf-ports/consensus/reserves.rs`: `Reserves`, `Left`, `Common`, `Ample`.
- `wf-consensus/group/supplies.rs`: `Supplies`, `Need`; `supplies/writing.rs`: `Writing`, `Turn`.
- `wf-consensus/group/member/asking.rs`, `member/config.rs`; `peer/server/newest.rs`.
- `wf-node/supervision/pressure/member.rs`: `Member`; `pressure/snapshots.rs`: `SnapshotRoom`.
- `wf-consensus/tests/simulation/space.rs`: a simulated disk that fills;
  `scenarios/full_disks.rs`.

## Design review (solo)

- *Can acknowledged data be lost?* A member says it holds an entry only once it is on its disk. One
  without room says it does not. Nothing here changes who may be elected; the runs for it found that
  someone could be who must not, which is [ADR-061](061-a-member-that-lost-its-data-does-not-stand.md).
- *Can a group stop for good?* The levels leave room for what finishes Flows, on most members now and
  not on the leader alone. Below that somebody has to free disk, as on one node.
- *Can a full member never come back?* It needs room for one snapshot. It gets that when its own log
  goes, or when somebody frees disk. It is asked all the time, so nobody has to start it again.
- *Is what the leader hears old?* By 20 ms while anybody is short, and by an answer's way. Each answer
  is taken as of what the leader had given its log when it asked, less what was not committed. So what
  was on its way meanwhile counts as used.
- *What does a write pay?* The leader what it paid (one load). A follower one addition for each append.

## Checked

On 29 Dec 2026: macOS (Apple M4 Max) and Linux in Docker on it, Rust 1.99.0. The gate runs the
tests again on both.

- **Groups of three on small disks**, 3 GB each, in part filled beforehand; 18 to 30 s of six
  clients, then the room is given back and they go on. Eight runs of the final build: no member
  ended, and in each run all three held the same at the end.

  | Free on the three, GB | Clients send | |
  |---|---|---|
  | 2.9, 2.9, 0.7 | signals of 8 KB, three runs | the third stopped at its limit and caught up; 93,000 taken |
  | 2.9, 0.7, 2.9 | effects | nothing refused, 418,000 taken |
  | 0.7 (leads), 2.9, 2.9 | new Flows, and signals | the one with 0.7 handed leadership on 11 to 12 s after the start, once, in 0.2 s |
  | 0.7 (leads), 0.7, 2.9 | new Flows, and effects on large Flows | the same after 13 to 16 s; new Flows refused at the limit of the two, and taken again when it was given back; 610,000 effects taken |

- **One member of v0.2.15 with two of this release** went on the same way. Two of v0.2.15 filled their
  disks and ended, as that release does; the third stayed up.
- **Memory of a member that caught up from a snapshot**: 277 to 305 MiB, against 970 to 1,003 before
  decision 10, with a limit of 953. The two others held 227 to 301.
- **The simulation** ([ADR-041](041-deterministic-simulation-of-groups.md)) has disks that fill up now:
  a scenario of random faults on such disks, and five staged ones. 7,000 seeds of it, and as many of
  each of the other three, none broken (the last 2,000 with everything here).
- **What the checks found in this work itself**, each fixed with a test that failed before:
  - two snapshots at once, each of which fitted (seed 1203; decision 9);
  - entries counted without what the log writes around them (seeds 1393, 1426 and four more);
  - a member that refused entries before it looked where they belong, and so never got a snapshot
    (decision 3);
  - silence taken for a full disk: a leader that lost both followers refused what it used to hold until
    one was back (decision 5);
  - leadership handed to a member that had room and was 16,000 entries behind. The leader was elected
    again itself, served for 60 ms, handed on once more without waiting for what came in between, and in
    one run of 16 its node ended for a round that was lost (decision 7).
- **Tests first**, each seen to fail on the code before it: the three looks at a member's disk whoever
  leads, a snapshot half written and one more beside it, a shard at the end of its own log's room, a full
  leader that led on, bytes not committed that counted twice, the metrics, and the five above.
- **Not tests first**: the arithmetic of a majority, the question and its bytes on the wire, when a log is
  let go, how the target of a hand-over is ranked by room, the lines in the log.
