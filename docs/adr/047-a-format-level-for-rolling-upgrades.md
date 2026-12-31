# ADR-047: A group writes new formats only once every member reads them

Status: accepted (2026-12-22). The user's "k lets do it", given in answer to
"should the version gate, then release, be next?", which said that both add
stored data. Design and review are solo; no independent review is claimed.
Built in steps, each recorded here with its tests before it reaches main.
Amended by ADR-058 (28 Dec 2026): format level 3 is a history whose lists are there
once. Amended by [ADR-059](059-a-change-logs-what-it-changed.md) (29 Dec 2026):
format level 3 is also a logged change that says only what it changed.
Amended by [ADR-062](062-temporary-logins.md) (30 Dec 2026): format level 4 is a temporary login,
and a user with a rule on `acl|issue`.
Amended by [ADR-068](068-finished-flows-are-kept-in-s3.md) (31 Dec 2026): format level 5 is the record of
a pack of the archive, and a policy that names a class of it.
Amended by [ADR-069](069-an-old-value-goes-when-nothing-names-it.md) (31 Dec 2026): format level 6 is the
record of the old values that a leader freed.

## Context

Source observations, at `a6c895f1`:

- A log record starts with its kind, 1 to 28 (`supervision/shard/command.rs`).
  A member that meets a kind it does not know fails the apply: "a committed
  round does not decode" (`composition/replica/machine.rs`). Its Raft core
  stops, and since ADR-046 so does its node, with status 1.
- A node writes every kind it knows as soon as it runs. Nothing in a group
  tells what the other members read.
- A group's snapshot starts with its shard count, a `u16`. An installing
  member refuses a count other than its own (`machine/transfer.rs`), and a
  node has at least one shard (`NodeError::InvalidShards`).
- A peer request of an unknown kind is answered `Failed` ("malformed peer
  message"), and its connection stays in step (`peer/server.rs`). So a
  member can be asked a question its release does not know.
- `Status` (kind 6) cannot carry more: its decoder refuses an answer with
  bytes left over (`Reader::done`), so changing it in place holds back a
  member that lost its data (ADR-042, Versions).
- Shard 0 already decides node-wide state for a group: a policy is logged as
  one record, and the other shards take it once that is durable
  (`state/policy.rs`).
- 0.2.9 writes what 0.2.8 writes; its release notes allow a rolling upgrade.

## Decision

1. **A format level**, a `u16`, names every form a member must read to stay
   in its group: record kinds, the group snapshot's form and peer requests.
   Level 1 is what 0.2.8 to 0.2.10 write. A release declares the newest level
   it reads; it reads every level below it.
2. **The active level is replicated.** A group starts at level 1. A `LEVEL`
   record (kind 29, the level) raises it, decided by shard 0 as a policy is.
   The node takes the level when that round is durable, so every form of a
   level comes after its record in the log. It never goes down.
3. **A snapshot carries it.** At level 1 a group's snapshot is as before.
   Above it, the snapshot starts with a zero count, the level, then the count:
   a release without the gate reads a count of zero and refuses it whole.
4. **Members are asked**, by a new request (kind 11), for the newest level
   they read. A `Failed` answer means level 1. A member that does not answer
   is unknown, never level 1 and never ready.
5. **An operator raises it.** `CLUSTER.UPGRADE STATUS` names the active level
   and each member's newest. `CLUSTER.UPGRADE FINALIZE` raises it to the
   newest level a listed member reads, replicas included, and refuses, naming
   the members, while one reads less or does not answer.
6. **A command whose record needs a higher level is refused** before anything
   is decided, with a text that names `CLUSTER.UPGRADE FINALIZE`.
7. **A node without a group has no gate**: no other member reads its log, so
   it writes its newest forms, as today. Its snapshot names the newest level
   it stored, once that is past the first, so an older release refuses the
   data when it starts.
8. **Every form has a level.** The record kinds sit in one table with the
   level that introduced each, and a test fails for a kind it does not name.

### Why the release that adds the gate can itself be rolled out

Nothing new is written at level 1, and the new question is one old members
refuse without harm. The idea note of 18 Dec said this release needed every
member stopped; that holds only for a gate that writes its level at once.

## Consequences

- Before `FINALIZE` a group may go back to the older release, one member at a
  time. After it, an older release stops on the `LEVEL` record or refuses the
  snapshot. The documentation must say so.
- A member set back to an older release between its answer and the `LEVEL`
  record stops as above. It fails closed; no other member is harmed.
- The level is read once where a command that needs it is decided. No record
  written today gains a check.
- Forgetting `FINALIZE` leaves new commands refused, with the text of
  decision 6, and harms nothing else.

## Alternatives

- **Raising it by itself once every member can**: it ends the time in which
  an operator may go back, without asking them.
- **A longer `Status` answer**: see the context.
- **The level as a Flow type policy with a reserved name**: older members
  would take it as a policy, so nothing would stop them reading on.
- **A level per kind of form**: more states to test, for no upgrade that one
  number does not allow.

## Steps

1. The question (decision 4): wire form, answer, and what a refusal means.
2. The record, the node's active level and the snapshot (1 to 3, 7, 8).
3. `CLUSTER.UPGRADE` (5, 6), its access rule and documentation.
4. Mixed releases in containers: members of the last release upgraded one at
   a time under load, then raised, then an old binary refused.

### Decided for step 3

- **`CLUSTER.UPGRADE` needs the permission `CLUSTER.PROMOTE` does**, and adds
  no name to the access categories. A kept user is its expanded list of
  commands (`authorization/user.rs`). One kept as `+@all -@admin` before the
  upgrade does not deny a name added since, so it would be let in; and a user
  kept with the new name is refused whole by an older member ("Unknown
  command"), which then stops on the record. Every command added later has the
  same trap: it is checked by a name the last release knows, or its name is a
  form with a level.
- **It is sent as text** (`COMMAND_EXEC`), with no opcode of its own.
- **`FINALIZE` on a member that does not lead is refused**, naming the leader.
- **The first leader of a new group raises it by itself.** A new group has no
  older release to go back to, so it owes no `FINALIZE`. The member that
  formed the group in this run of its process raises it once it leads, trying
  for a minute; a member that found its group there never does. If it does not
  lead, or stops first, the group stays at level 1 until `FINALIZE`. This is
  the server's start (`main.rs`), not the node's opening.
- **Decision 6 is built with the first command that needs it**: none does yet.

### Decided after a review

On 22 Dec 2026, solo, at `c67310b1`, before any release has either feature.

- **An older member holds `FINALIZE` back as a silent one does.** It raised
  the group to the newest level every member read, so with one member of the
  last release left it raised nothing and answered `1`. A script that looks
  for an error alone would have taken the upgrade for done. `next` in `STATUS`
  is nil for as long as `FINALIZE` is refused. A new group with an older
  member is refused too, and tries again as while one is silent.
- **The refusal names members as `STATUS` does** (`ferricstore2-3`, not "member
  3"). So the service answers the ids that hold the raise back, and the
  gateway, which knows the names, words the refusal.
- **A single node's snapshot says its level.** Rule 7 let an older release
  start on data it could not read in full: a finished Flow is in a cold file,
  which no start reads, and with the log cut behind a snapshot nothing else
  showed that the Flow had a later form. 0.2.10 started, took writes, and
  answered `ERR flow store unavailable` for that Flow. Snapshot version 19 is
  version 18 with the level after the version. A node writes it from the first
  later form on, for good; until then its snapshots are as before, and it can
  go back. The shard notes the level where it stores a whole Flow, live or
  replayed, so no record is added to the log. Writing the level always was
  rejected: a node that never used a new command could not go back.

## New files and types

- `wf-consensus`: `Request::Level`, `Response::Level` (`group/wire.rs`),
  `peer::ask::level`, `group/level.rs` with `OLDEST`, `NEWEST` and `Reads`
  (what a member answered: a level, or none), and `member/levels.rs` with
  `Member::levels`, which asks every member at once.
- `wf-node`, step 2: `command/kind.rs` (every record kind and, for the test,
  the level that brought it) and `Logged::Level`; `shard/level.rs` with
  `Active` (the level the shards share) and `Level` (it and the one shard 0
  decided); `state/level.rs`; `Request::Raise`; `composition/upgrade.rs` with
  `Levels`, `QueueNode::format_levels` and `QueueNode::finalize_upgrade`.
- `wf-application`, step 3: `queue/route.rs` gains `FormatLevels`, in place
  of the node's `Levels`; `QueueService::format_levels` and
  `finalize_upgrade`; `gateway/cluster/upgrade.rs` runs `CLUSTER.UPGRADE`.
- `wf-consensus`, step 3: `Member::formed`, whether this member formed its
  group in this run, once it knows, in `member/membership.rs`, which also
  takes `role`, `voters` and `change` from `member.rs` (line limit).
- `wf-node`, step 3: `QueueNode::raise_new_group` in `composition/upgrade.rs`,
  and the process test `tests/process/upgrade.rs`.
- Tests, step 4: `tests/histories/upgrade.rs`, and `Kind::Upgraded` in
  `tests/histories/group.rs`; `scripts/histories-containers.sh` downloads
  the last release's Linux node, its SHA-256 pinned.
- After the review: `HeldBack` in `queue/route.rs`, and `FormatLevels::target`
  in place of `common`; `composition/snapshot/form.rs` (the snapshot body's
  form, moved out of `snapshot.rs` for its line limit) and its tests;
  `Level::stored` and `Captured::level`;
  `tests/queue_node/flow_release/snapshots.rs`.

## Design review (solo)

- *Safety*: the level rises only when every listed member said it reads it,
  and silence is not consent. Lost leadership loses the round, not the rule:
  the level is taken from the durable record alone.
- *Liveness*: a member down for good blocks `FINALIZE` until it is back. The
  group runs on at its level meanwhile.
- *Scope*: workflow-only; no dependency; the stored state is the record and
  the snapshot's first bytes, both approved above.

## Checked

### Step 1: the question

On 22 Dec 2026, macOS (Apple M4 Max), Rust 1.99.0. Linux results are those
of the CI gate, recorded with the next step.

- **Test first.** With the wire form in place and nobody asked,
  `each_member_says_the_newest_level_it_reads` failed: every member unknown.
  With the question asked it passes, 40 times of 40 in 1.5 s: this release's
  newest, 7 from a member that says 7, the oldest from one that refuses, and
  unknown from an address nothing listens at. The fake members serve each
  connection in a task of its own: one at a time, a link kept open for votes
  would have held the question up.
- The wire tests cover the new kind both ways.
- `wf-consensus`: 101 tests passed, 22 skipped. Clippy and the architecture
  checks pass.

### Step 2: the record, the level and the snapshot

On 22 Dec 2026, on the same machine. This release reads level 2, which is
the `LEVEL` record and the snapshot that carries a level.

- **Tests first.** With the record, the raise and its replay in place, and a
  snapshot written and read as before, three tests failed:
  - a snapshot taken at level 2 began `[0, 4]` (its shard count), not the
    zero, the level and the count;
  - a snapshot of level 3 was refused as "the snapshot does not match this
    node's shards", with no word of its level. That is also what a release
    from before the gate says of any snapshot past level 1;
  - a group of three, raised, its log cut behind snapshots and every member
    started again, was back at level 1.
- **Why shard 0 tells the level.** A member that takes a snapshot drops the
  log that raised the level. A level read from the node, not from shard 0 as
  it reaches the export, may lag behind the changes the snapshot covers, and
  the raise would then be in neither. The export asks shard 0 in the order of
  its changes.
- With the snapshot carrying it, all pass; the group's test in 0.9 s. It also
  holds a raise back while a member is down, by its number, and refuses one
  asked of a member that does not lead.
- **Kinds.** A test names the level of each of the 256 kinds: 1 for those
  0.2.8 to 0.2.10 write, 2 for `LEVEL`, none for the withdrawn 13 to 15.
- `wf-node` and `wf-consensus`: 1,287 tests passed, none failed, 30 skipped
  (195 s). Clippy and the architecture checks pass. They refused a macro that
  first declared the kinds; the table is plain constants since, and the
  tests of records and levels passed again on it (29).

### Step 3: `CLUSTER.UPGRADE`

On 22 Dec 2026, on the same machine.

- **Tests first.** With the types and an empty raise in place, seven tests
  failed: five of the gateway ("command CLUSTER.UPGRADE is not supported"),
  and two of a new group, in the node and through three binaries, which
  stayed at level 1 for as long as they waited (20 s and 30 s).
- They hold: `STATUS` with each member's name and level, nil for a silent one
  and then no next level; `FINALIZE` on the leader, and the leader's name in
  the refusal of another; the permission of `CLUSTER.PROMOTE`; a new group
  raised without being asked, and a group started again that never is.
- `wf-node`, `wf-consensus`, `wf-application`, `wf-api-tcp` and
  `wf-api-http`: 1,916 tests passed, none failed, 30 skipped. Clippy and the
  architecture checks pass.

### Step 4: mixed releases

On 22 Dec 2026, containers on the macOS host's Docker (arm64). The tests were
written after the code they check: they are evidence, not test-driven.

- A run of the histories (ADR-045) whose members start as 0.2.9's release
  binary. Under load: the first member is replaced by this release, goes back
  to 0.2.9 and is replaced again; the second is replaced; the third, still
  0.2.9, is emptied and takes what it lost from a leader of this release; it
  is replaced; the group is raised; a member is killed and one is emptied.
  Members to replace are stopped with `SIGTERM`, as an operator stops them.
- 0.2.9 started on a raised group's data stops with status 1, both when the
  level is still in its log ("the group's consensus core stopped") and when
  its snapshot carries it ("the snapshot does not match this node's shards").
  This release then starts on the same data and keeps up.
- Four seeds, 22,897 to 24,596 operations each: no rule of the checker
  broken, no member stopped but the refused ones, and every member read every
  Flow alike at the end. The second refusal was added after the first seed.
- `scripts/histories-containers.sh` runs it, so CI does on Linux (x64).

### The whole

On 22 Dec 2026, at `af44f05d`.

- macOS (Apple M4 Max): 3,835 workspace tests passed, 31 skipped; the
  simulation, benches, doc tests, Clippy and the architecture checks pass, and
  so does `scripts/histories-containers.sh` in full.
- CI, `scripts/check.sh` on Ubuntu 24.04 (x64) and macOS 15 (arm64), and the
  container histories on Ubuntu: passed (run 51095326639).
- The replica tests under load, four copies of four rounds beside the same of
  `e0d9d8e8`: 3 failures against 2, every one a wait that ran out on the
  loaded machine.

### After the review

On 22 Dec 2026, macOS (Apple M4 Max), Rust 1.99.0.

- **Tests first.** With the new types in place and the old rule kept, three
  gateway tests failed: the level a group can be raised to, `next` in
  `STATUS`, and `FINALIZE` with an older member, which "answered Int(2)". With
  the snapshot as it was, a node that had stored a release wrote version 18.
  All pass since.
- **Between releases, with 0.2.10's published macOS binary**: a released Flow
  that finished, in a cold file and behind a snapshot, now stops 0.2.10 at its
  start ("a snapshot does not decode"), and this release reads the Flow as
  before afterwards. A node that never released goes back to 0.2.10 from
  behind a snapshot and forward again, its Flow and history the same. With one
  0.2.10 member left, `FINALIZE` names `ferricstore2-1`.
- **The leader killed around the raise** (at `c67310b1`, twelve times, under
  load, from 0.2.10): each of the eleven raises answered was active under the
  next leader; an emptied member joined; 0.2.10 stopped on the raised data.
- The histories' upgrade starts from 0.2.10 now, and checks that `FINALIZE` is
  refused by name before the last member is replaced.
- The checks of the whole change, on Linux and macOS, are under "After the
  review" in ADR-048.
