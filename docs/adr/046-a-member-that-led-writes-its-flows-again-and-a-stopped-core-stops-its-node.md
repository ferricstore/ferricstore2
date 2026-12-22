# ADR-046: A member that led writes its finished Flows again, and a node whose Raft core stopped stops

Status: accepted (2026-12-20). Solo decision under the user's "yes lets do
it" (ADR-045, histories of real groups): it fixes the two faults that
ADR-045's step 2 found in a run in containers. It amends ADR-022 (which
parts an export names) and ADR-018 (what stops a member's node). No
independent review is claimed. Amended on 22 Dec 2026, at the end: a core
that panicked stops its node too.

## Context

Source observations, from `crates/wf-node/src` and `crates/wf-consensus/src`
at `79fb2f18`, and from the run's logs:

- **The run.** ADR-045 step 2's script run, seed 1992019667, 30 seconds of
  faults in containers, failed: "m3 did not answer its last reads within
  120s". m3 led term 2 from 14:26:49; it was paused 18.5 seconds into the
  run and cut off from its peers from 20.7 to 23.3 seconds, and lost the
  lead. At 14:27:12 its Raft core stopped: "RaftCore::main error: when
  Write Snapshot(None): core::io::error::Error: a snapshot part an earlier
  snapshot wrote is gone". The node then logged "failed to send RaftMsg to
  RaftCore" 5,136 times and never exited. Its parts directory held parts
  10 to 20 only.
- **Fault A: a shard named parts its member had dropped while it led.**
  - A shard remembers the parts its exports wrote (`Listed::parts`) and
    names them again in its next export (`Exported::Reuse`, ADR-022).
  - A member that leads takes no capture of its own: it keeps its copy of
    a follower's snapshot (`Bridge::capture`, `Source::Offered`, ADR-023),
    which names the follower's parts and none of its own. Adopting it
    removes every other snapshot file, and the store then deletes each part
    that no kept file names and no sink or reader holds
    (`GroupSnapshots::adopt_now`, `collect`).
  - `ShardState::lead()` stopped counting new finished Flows but kept
    `parts`. Once the member followed again, its next export named parts
    the store had deleted; `Sink::reuse` answered false and `write_item`
    failed the capture.
  - ADR-022 meant that failure to be passing: "A part an earlier snapshot
    wrote that is gone when named again fails the capture, and the machine
    then writes every finished Flow again in its next one". The capture
    dropped uncommitted does send `ForgetParts`, but there is no next one,
    by fault B.
- **Fault B: a Raft core that stopped left its node serving.** `OpenRaft`
  0.10.2 takes any error of a snapshot build as fatal: its core stops for
  good (`Fatal::StorageError`), and its metrics say so (`running_state`).
  Nothing in the node looked: it stayed `ready()` while it knew a leader,
  answered none of its last reads as done in two minutes, and never
  stopped. ADR-018's fail-stop covers a lost round only (`poisoned`, status
  75).
- **Where a member adopts a snapshot no export of its own wrote.** Only in
  a build of an offered snapshot, which a member makes when its machine
  refuses a capture: while it serves as leader (`Replicas::snapshot`
  refuses while `role.serves()`), or while it holds a round it decided in
  this start and has not applied (`settled`, ADR-041), which only serving
  hands on. An install replaces every shard with a fresh one, which holds
  no parts. Builds come only from the member's snapshot loop
  (`SnapshotPolicy::Never`, `member/snapshots.rs`), one at a time:
  `OpenRaft` queues no build while one runs (`RaftCore::trigger_snapshot`,
  `IOState::building_snapshot`).
- **The orders around a role change.** `promote` sets `role.lead()` only
  once every shard answered `Live`, and `demote` sets `role.follow()`
  before it sends `Quiet`. So every shard took `Live` before its member can
  adopt an offered snapshot. But an export can still reach a shard that
  took `Live`: one built while a promotion is under way (shard 0's answer
  sends `Live` from its own thread while `OpenRaft`'s state machine task
  captures), or while a demotion is (between `role.follow()` and `Quiet`).
  Such an export may name parts an offered snapshot's adoption removed
  earlier in the lead, and a later adoption may remove the parts it writes.

## Decision

1. **A shard that led writes every finished Flow again** (fault A).
   `Listed`'s `leading` flag becomes `Lead`: `Follows`, `Leads`, or `Led`
   (it follows again and has not exported since it led). `lead()` sets
   `Leads`; `follow()` turns `Leads` into `Led`. An export
   (`export_stubs`) forgets the shard's parts first (`forget_parts`: it
   names no part written before, writes every finished Flow to new parts,
   and drops `gone` and `pruned_below`) while the shard leads, and at its
   first export as `Led`, after which it follows (`Follows`). Whatever order
   an export and a role change take, no export names a part from before an
   offered snapshot's adoption.
2. **A node whose Raft core stopped stops** (fault B).
   `Member::failed()` (`wf-consensus`, `member/watch.rs`) says why the
   member's Raft core stopped by itself, from its metrics' running state;
   `QueueNode::failed()` passes it on, and a node is not `ready()` once it
   is set. The binary's wait for a stop takes why the node stopped by itself
   (`lifeline::stopped`: `Stop::Lost`, and the new `Stop::Failed`), checked
   every 200 ms as before. On `Failed` the binary exits with status 1:
   "the group's consensus core stopped (<why>); restart the node". This is
   the fail-stop `docs/architecture.md` asks for: "Storage
   failure/corruption is a replica failure … fail-stop or retry under the
   Raft storage contract".
3. **Status 1, not 75.** A lost round's stop is by design (fail-stop), and
   75 tells a supervisor to restart a node with nothing wrong. A core that
   stopped is a fault to look into, as any other failure; starting the
   node again recovers it (it restores its newest snapshot, whose parts the
   store keeps, and replays its log). A service manager that restarts on
   failure restarts both. The histories (ADR-045) restart a member that
   stopped with 75 and fail on any other status, so a run now names such a
   stop at once instead of waiting two minutes for reads.
4. **Tests.** `transfer/tests/led.rs`: a shard that led while its member
   adopted a snapshot naming none of its parts, then followed, exports
   (and the export installs whole); and the same with an export reaching it
   while it still led. `member/tests/stopped.rs`: a member whose snapshot
   build failed says why. `tests/queue_node/replica/stopped.rs`: a follower
   whose snapshot store's directory went (a file in its place) says why and
   is not ready. `tests/histories/stops_tests.rs`: that follower, a process
   in a group of three, exits with status 1 and says why.

## Alternatives

- **Forgetting the parts when a leader adopts an offered snapshot**, by a
  call from the consensus bridge into the machine (`ReplicatedMachine`):
  the exact event, but a port change, and a pass over every shard's table
  on the leader at each adoption, on its request path. Decision 1 costs a
  field set per lead and the one pass, at a follower's export.
- **Forgetting them when the shard follows** (in `follow()`): an export
  that reaches a shard still leading would still name parts an adoption
  removed, so it needs decision 1's rule for `Leads` too, and adds a pass
  over the table to every demotion, on the shard thread.
- **Forgetting them on `lead()` alone**: the parts an export writes while
  the shard leads (above) would be named after it follows, though a later
  adoption may have removed them.
- **A build that failed returns the snapshot held**, as a build does when
  a round was handed on while the machine wrote: the core would run on,
  but a storage fault would go unseen, and the next capture would fail the
  same way after a part deleted outside; the node's restart recovers it.
- **Restarting the Raft core in the node**: `OpenRaft` has no restart of a
  stopped core, and a new one over the same stores means rebuilding the
  member while the node serves; the node's supervisor already restarts it.
- **Status 75**: the histories would restart such a member quietly, and
  the fault ADR-045 is there to find would go unseen.

## Consequences

- A member that led writes its finished Flows to new parts at its first
  snapshot after it follows, which the leader then fetches once (ADR-023),
  instead of stopping its core. The parts the leader's adopted copy holds
  are the follower's (each finished block names its cold location on the
  member that wrote it, ADR-022), so they cannot stand for its own.
- ADR-022's failed capture on a part gone still stands for a cause this
  does not foresee (a part deleted outside, a disk fault); the next capture
  is now the restarted node's, as decision 2 stops the node.
- Three unit tests of ADR-022's fallback (`pruned_below`) exported on a
  shard that still led and expected it to name part 7. Under decision 1
  that export writes every finished Flow again, as it must: the leader may
  have adopted a snapshot without part 7. The fallback also covers a
  follower's own export pruning, so they test it there
  (`export/gone/fallback.rs`), and a new test states decision 1 for a
  shard: it writes every finished Flow again while it leads and at its
  first export following, and the export after that names what that one
  wrote.
- No stored state, wire format or setting changes; members on either side
  of this change run together, each deciding its own exports.

## New files and types

Reviewed here, as AGENTS.md asks of a solo change.

| File | Types and items | Owns |
| --- | --- | --- |
| `supervision/shard/state/cold/listed.rs` (not new) | `Lead` (replaces `leading`) | whether a shard leads, or led since its last export |
| `supervision/shard/state/cold/parts.rs` (not new) | `export_stubs` | forgetting the parts per `Lead` |
| `wf-consensus` `group/member/watch.rs` (not new) | `Member::failed` | why the member's Raft core stopped |
| `composition/replica.rs` (not new) | `QueueNode::failed`, `QueueNode::ready` | the node's view of it |
| `supervision/lifeline.rs` (not new) | `Stop::Failed`, `stopped(itself, requests)` | why the node stops by itself |
| `main.rs` (not new) | `FAILED` | status 1 and its message |
| `composition/replica/machine/transfer/tests/led.rs` | 2 tests | fault A on a node's shards and store |
| `supervision/shard/state/export/gone/fallback.rs` | 7 tests (6 moved from `gone.rs`, 3 of them rebased) | when an export writes everything again |
| `wf-consensus` `group/member/tests/stopped.rs` | `Failing`, 1 test | fault B on a member |
| `tests/queue_node/replica/stopped.rs` | 1 test | fault B on a node |
| `tests/histories/stops_tests.rs`, `group.rs` (not new) | 1 test; `Group::exited`, `Group::files` | fault B on a process |

The paths without a crate are in `wf-node`. Each new file is a child module
of the tests beside it, as AGENTS.md asks; `transfer/tests.rs` shares its
helpers with `led.rs`, and `gone.rs` with `fallback.rs`.

## Design review (solo)

Done by the implementer; no independent review is claimed.

- *Safety*: an export now names a part only when no snapshot but the
  member's own exports was adopted since the part was written; otherwise
  it writes the part's finished Flows again. A snapshot holds every
  finished Flow either way. Decision 2 changes no data: it stops a member
  that takes no part in its group.
- *Liveness*: a member whose core stopped is restarted by its supervisor
  instead of holding its place in the group as a member that never
  answers; its group keeps a quorum without it, as without any one member.
- *A node's request path*: `lead()` sets a field. The pass that forgets
  the parts runs at a follower's export, on its shard thread, beside the
  pass over the table that a first export after a lead already made
  (ADR-022). Decision 2 reads `OpenRaft`'s metrics every 200 ms, and on
  each readiness probe.
- *Scope*: workflow-only; no new dependency, setting or stored state.

## Checked

On macOS (Apple M4 Max), Rust 1.99.0, 20 Dec 2026. Linux results are those
of the CI gate.

Tests first:

- **Fault A.** Both tests of `led.rs` failed before the change, with the
  run's message: "snapshot 3 was not written: a snapshot part an earlier
  snapshot wrote is gone", and "snapshot 4 …" for the export that reached
  a shard while it led (1.06 s). A first version that forgot the parts at
  the first export after a lead, whichever it was, passed the first and
  failed the second the same way (1.13 s). With decision 1 both pass, and
  so do the two tests beside them (1.88 s).
- **Fault B, on a member.** With `failed()` answering `None`, the test
  failed: "the member did not say its core stopped" (10.07 s). It passes
  in 0.09 s.
- **Fault B, on a node.** With `QueueNode::failed()` passing it on and
  `ready()` as it was, the test failed: "a member whose core stopped is
  not ready: when Write Snapshot(None): core::io::error::Error: group
  snapshot: Not a directory (os error 20)" (0.67 s). It passes in 0.69 s.
- **Fault B, on a process.** Before the binary waited for it, the test
  failed after 60 s: "m2 still runs". m2's log showed its core stopped as
  in the run ("RaftCore::main error: when Write Snapshot(None): … Not a
  directory (os error 20)"), then 607 lines of "failed to send RaftMsg to
  RaftCore". It passes in 5.48 s.
- **The fallback's tests.** Under decision 1, the three that exported on a
  shard that still led failed (they named nothing where they expected
  parts 7 and 8); rebased as above, the 22 export tests pass.

Then:

- **The whole check** (`bash scripts/check.sh`): exit 0 in 10 min 32 s;
  3,903 tests passed, none failed, 26 ignored; Verus verified 22, with no
  errors. It ran before the last edits, which changed comments and this
  record only; `cargo fmt --check` and clippy ran again after them.
- **The stress pair** (`stress-replica.sh`, 8 copies of 10 rounds each,
  this change and `79fb2f18` at once): 217 deadlines missed under load on
  this change and 213 on main, in the same tests (the parts tests' 86
  against 95). Two other failures on this change are vote tests of
  `wf-consensus`, which reach nothing it changed: "no vote once every
  member had answered" (`tests/group/peer.rs:379`), which 19 earlier runs
  show 29 times, and `answers_votes_within(…, 5 s)` (`peer.rs:551`), which
  5 earlier runs show 7 times, this morning's among them.
- **In containers**, with ADR-045's script, which built the node for Linux
  with this change: the cut's test and a run of 30 seconds passed (seed
  1667336768: 10,496 operations on 2,045 Flows; 8 faults, 2 killed, 1
  paused, 1 wiped, 4 cut off; 3 stops after a lost round). The seed whose
  run failed, 1992019667, drew the same faults again (1 killed, 2 paused,
  5 cut off) and passed: 11,046 operations on 2,147 Flows, 3 stops after a
  lost round. Three runs of 120 seconds from it passed, in 423 seconds in
  all: 1992019667, 39,286 operations on 7,057 Flows, 28 faults (5 killed,
  5 paused, 2 wiped, 16 cut off), 9 stops; 1992019668, 36,565 on 6,371, 32
  faults (6, 8, 4 and 14), 11 stops; 1992019669, 33,897 on 6,401, 30
  faults (2, 12, 7 and 9), 6 stops. A run's timing is not the failed
  run's, so whether a member that led exported in these runs is not known;
  the tests above make that case.
- **Clippy and format**, after the last edits: clean (`cargo clippy` with
  `-D warnings`, 15 s; `cargo fmt --check`).
- **The gate's first run** (50646008287) failed on Linux in a test this
  change does not reach: `upkeep/tests/stubs.rs`,
  `an_idle_tick_releases_the_cold_files_the_expired_stubs_were_read_from`,
  "the reader still holds 1 deleted files". A race in the test, since 14
  Dec: the cold queue's thread answers a settle before it seals a past
  hour's writer (`cold/queue/round.rs`), and the store deletes a file with
  no stub left only once it is sealed, so stubs that expire first leave
  the file on disk until the seal, which may come after the test's one
  idle tick. With a 200 ms sleep before the seal (not kept), the test
  failed the same way (0.22 s). It now waits for the deletion before the
  tick: it passes with the sleep (0.24 s) and without it, and still fails
  without the tick's release (0.01 s), the fix it was written for. The 288
  unit tests of `wf-node` pass.

## Amendment, 22 Dec 2026: a core that panicked

A solo decision within the user's "continue?" (ADR-045, step 10), as it
completes decision 2; no independent review is claimed.

- **What was missing.** `OpenRaft` 0.10.2 reports why its core stopped only
  when the core returns. A core that panics unwinds past that report, so
  its metrics keep the last state it was in (`raft_core.rs`; its own
  watchers say so: "it panicked without a report"). `Member::failed()` read
  that state alone, so the node of a panicked core served on, took no part
  in its group and never stopped: fault B again.
- **How it was seen.** To test whether ADR-045's power cuts find a node that
  answers before it syncs, one was built that syncs one round in sixteen
  (not in the repository). Its member 3 lost appends it had acknowledged and
  its core panicked on the leader's next ones
  (`log_state_reader.rs:37`, `assertion failed: Some(log_id.to_ref()) <=
  self.committed().to_ref()`). The node was still up when the run ended, more
  than two minutes later, logging a failure for every message of its peers;
  another member was wiped meanwhile, so the group had no leader for the
  rest of the run. No run of the real node has panicked so.
- **Decision.** `failed()` also takes metrics that ended as the end of the
  core: `Fatal::Panicked`, when they ended without a reason. The core alone
  holds their sender. The rest is decision 2's: the node is not ready, and
  the binary exits with status 1, "the group's consensus core stopped
  (panicked); restart the node".
- **Alternatives.** *Aborting the process on any panic*
  (`panic = "abort"`): one line, but also for a panic a connection's task
  can hold, and for every test. *Joining the core's task*
  (`Raft::shutdown`): it asks the core to stop first.
- **Design review (solo).** `failed()` now clones the metrics' receiver, as
  it did, and asks it once more whether it changed, without waiting; it runs
  five times a second and at each readiness probe. A report that arrives
  while it looks is read before the end is taken for a panic. No stored
  state, wire format or setting changes.
- **Checked.** Test first: `a_member_whose_core_panicked_says_so`, a member
  whose log unwinds through its core, failed with "the member did not say
  its core stopped" (10.04 s) and passes with the change, with the 13 other
  tests of `group::member` (1.58 s).
- **On a process.** In another run of that broken node with the change (seed
  104,039) a member's core panicked the same way: its log ends with "the
  group's consensus core stopped (panicked); restart the node", it exited
  with status 1, which fails a history as it should, and started again it
  followed the leader 1.1 s after the panic.
- **The stress run** of the replica tests (`stress-replica.sh`, 4 copies of
  5 rounds, on a machine busy with other work): 700 test runs, 2 failed.
  One is the wait for a trimmed log that runs out under load, as in many
  earlier runs. The other had not been seen: "the follower's snapshot file
  … holds 200 of the 200 finished Flows again" (`replica_parts.rs`). It is a
  race in the test, which took it that the cold files are written by a
  follower's third snapshot: with a sleep of 8 s before their sync (not
  kept) it failed the same way. It now takes snapshots until the files are
  written, and looks at the one after; it passes with the sleep (21.9 s) and
  without.
