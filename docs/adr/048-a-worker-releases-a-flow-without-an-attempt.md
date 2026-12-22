# ADR-048: A worker releases a Flow without spending an attempt

Status: accepted (2026-12-22). The user's "k lets do it", given in answer to
"should the version gate, then release, be next?", which said that both add
stored data. Design and review are solo; no independent review is claimed.

## Context

A worker that must stop (a spot machine's notice, a deploy that drains, a
worker holding the wrong model) has no good way to give its Flows back.
Source observations, at `af44f05d`:

- `FLOW.RETRY` adds an attempt and backs off
  (`wf-domain/src/workflow/retry_transition.rs`), so a preempted worker
  spends the Flow's retry budget on something that was not the Flow's fault.
- Waiting for the lease to run out costs what is left of the lease.
- `FLOW.TRANSITION` from `running` to the state the Flow ran from hands it
  back at once with no attempt. But nothing bounds it, its history looks like
  a step of the workflow, and the fence stays, so a late transition without a
  lease token still passes until the next claim.
- A command that takes the full path logs the Flow's after-image, a `Put`
  (`state/mutate.rs`). A release needs no log record kind of its own.
- An image ends with the payload reference, an optional binary whose first
  byte is 0 or 1 (`image/meta.rs`). A history event's kind is a byte; 0 to 16
  are taken (`state/events.rs`). A release that does not know a value of
  either refuses the whole record, and its node stops (ADR-046).
- `policy::normalize` ignores a key it does not know, so an older member
  would drop a new policy key without a word.

## Decision

1. **`FLOW.RELEASE`**, for the lease's holder (lease token and fence, as a
   completion): the Flow goes back to the state it ran from, its lease
   cleared, due now or at `run_at_ms`. Attempts and error stay. **The fence
   rises by one**, so nothing the old holder still sends is accepted.
   `FLOW.RELEASE_MANY` does it for a batch, as `FLOW.RETRY_MANY` does.
2. **An optional `reason`**, 1 to 64 bytes, is kept in the history event.
3. **The history event is `released`.** The record's own witness of its latest
   event is `transitioned`, as a rewind's is its state's: no domain event kind
   is added.
4. **Releases are counted on the Flow since it last moved on.** A transition,
   a step, a signal that moves it, spawned children, a rewind and a retry
   that ran out and has a state to go to (`exhausted_to`) set the count back to
   zero; a claim, a retry in place, an extension and a passive signal do not.
   A retry that ends the Flow keeps it, to be read. A long loop that is
   preempted now and then never uses it up; a Flow that stops every worker at
   the same state does.
5. **`max_releases`**, a type-level policy key from 0 to 1,000,000, bounds the
   count; 100 when the policy names none. **A release past it is applied as a
   retry** under the Flow's retry policy, its error naming the limit. It adds
   an attempt, backs off unless `run_at_ms` is given, and can end in
   `exhausted_to`. The fence rises as for any release. The reply is `OK`
   either way.
6. **A release sent again is answered `OK`** and changes nothing, while the
   release, or the retry it was applied as, is the Flow's latest event.
7. **`FLOW.GET` shows `releases`** when it is above zero, and
   `FLOW.POLICY.GET` shows `max_releases` when the policy sets it.
8. **Its forms belong to format level 2** (ADR-047), which no release has
   written yet. `FLOW.RELEASE`, `FLOW.RELEASE_MANY` and a policy that sets
   `max_releases` are refused at level 1, naming `CLUSTER.UPGRADE FINALIZE`.
9. **Access**: the two commands need the permissions of `FLOW.RETRY` and
   `FLOW.RETRY_MANY`, for the reason ADR-047 gives under step 3. Their key
   rules are those commands' too. The rule moves from the gateway to
   `CompiledUser::allows` (`authorization/compiled.rs`): the native port asks
   there by a typed command's own name and never passes the gateway.
10. **A reclaim is not counted.** It is a claim, whose compact record would
    have to grow; `max_active_ms` bounds a Flow that kills its workers
    without a word.

11. **The histories of real groups (ADR-045) send releases.** A worker acts on
   its lease with one of eleven draws, six of them a completion, one a
   release. After half the releases done it completes the Flow too, which must
   be refused. The checker takes a release to leave its Flow waiting at the
   fence above the lease's, a fence no claim gives. So a Flow never runs at
   it, a later claim gives a higher one, and the old lease changes nothing
   once the release is done. A run with no release done fails.

### Forms

- Image: the last field's first byte is 0 (no payload reference) or 1 (one),
  as before, when the Flow counts no release; 2 or 3 say the same and are
  followed by the count, a `u64`, after the reference if there is one. A Flow
  that counts none is written byte for byte as before.
- History: event kind 17 is `released`.
- Policy: `max_releases` in the stored map.

A node without a group writes level 2 from its start, so once it has stored a
release, an older release refuses its data: the log record, or the level its
snapshots name from then on. That is ADR-047's rule 7. A policy that names
`max_releases` does not make it refuse: 0.2.10 starts, reads the policy
without the limit, which it has no use for, and leaves it out of its next
snapshot.

## Consequences

- A Flow that counts releases takes the full path for its next move, which
  logs an after-image; that move sets the count back. No other command does
  anything it did not do before, save one comparison on the direct paths.
- A credit of a governed limit is given back as by any way out of `running`:
  `put` queues it.
- Push delivery may hand a released Flow to the same worker. A worker ends
  its subscription before it releases.

## Alternatives

- **The SDKs send the transition**: no limit, no trace, and the fence stays.
- **A counter for the Flow's life**: a loop of a thousand steps would run
  out of releases without fault.
- **A count kept with the state it was counted in**: no reset is needed, but
  a Flow that loops between two states never gets its budget back.
- **An `Operation::Release` and `EventKind::Released` in the domain**: a dozen
  matches in crates that never see one, and a second numbering for the kinds.
- **Refusing a release past the limit**: the worker is stopping, so the Flow
  would wait for its lease.

## New files and types

- `wf-domain`: `workflow/release.rs` with `Release` and `release`.
- `wf-application`: `Change::Release`; `FlowMeta::releases`;
  `HistoryKind::Released`; `FlowPolicy::max_releases` and
  `DEFAULT_MAX_RELEASES`; opcodes `0x0261` and `0x0262`.
- `wf-node`: `state/mutate/release.rs` with `Decided` (what a mutation does to
  a record) and `ShardState::decide_mutation`; `ShardState::require_level` in
  `state/level.rs`; `image/meta/tests.rs`.
- To keep files within their limit: `commands/flow/release.rs` (what a release
  takes), `commands/flow/policy/flags.rs` (`PolicyFlags`, moved).
- After the review: `workflow::fenced_off` in `wf-domain`; and
  `queue_node/flow_release/limit.rs`, the cases of the limit, moved and added.
- Tests: `wf-domain/tests/release.rs`; `queue_node/flow_release.rs`;
  `queue_node/replica/release.rs`; `histories/release_tests.rs`; and cases beside the existing ones for the
  text forms, the policy, the image and access.

## Design review (solo)

- *Fencing*: the raised fence is above every token given out. The next claim
  raises it again, so a claim's fence stays unique.
- *A lost reply*: the worker sends the release again. The Flow has no lease,
  its latest event is the release, and its fence is one above the sender's:
  answered `OK`. Once it is claimed again the same send is a stale lease,
  which tells the worker the truth: the Flow is no longer its own.
- *The limit's reply*: a release past the limit is known again as any other,
  by the fence above its own and the reason its event gives.
- *Replay*: the limit and the level are read when the release is decided. The
  after-image carries the outcome, so a later policy or level changes nothing.
- *Direct paths*: they log compact records that do not carry the count. They
  fall back when it is above zero, so replay never has to guess.

### Review of 22 Dec, solo, at `c67310b1`

- **The count outlived the state it was counted in.** A retry that ran out and
  moved the Flow to `exhausted_to` kept it. After 100 releases in `work`, the
  first one in `backup` was past the limit: an attempt, and with no retries
  there the Flow failed for good. The count now starts again (decision 4).
- **A release past the limit left the fence.** So what the old holder still
  sent was not all refused: a cancel, which needs no lease, passed at the old
  fence. A release sent again after the limit was raised was called stale
  though it had been done. Both follow decision 1 now. The first design left
  the fence so that the retry's own duplicate rule would answer.
- **The fault runs never came near the limit of 100.** Odd seeds now allow no
  release, so each is past the limit, and the checker holds it to the same
  rules (decision 11).
- *Kept as they are*: 100 as the default, which a deploy does not come near,
  while the documentation says to raise it for Flows that stay in one state
  for days on machines that come and go; and reclaims, which stay uncounted
  (decision 10).

## Checked

On 22 Dec 2026, macOS (Apple M4 Max), Rust 1.99.0.

- **Tests first.** The three domain tests failed on a stub; the node's tests
  on the unknown command; the cases for the text form, the policy, the image,
  the level and access before the shard knew a release. All pass since. Added
  after the code, so evidence only: a waiting claim woken by a release.
- **What they caught**: a user from an earlier release was refused
  `FLOW.RELEASE` on the native port, which does not ask the gateway
  (decision 9).
- **The checker.** With a release taken for a transition, four of its eight
  new tests failed: the fence it leaves, the claim that gives that fence, the
  completion after it, and the history that breaks no rule.
- **Under faults.** Three runs of three processes with kills, pauses and
  wipes (seeds 101, 202, 303): 148 releases done. Two in containers with cuts,
  shifted clocks and lost power as well (seeds 1402856263 and 1402856264): 233
  done. No rule broken.
- **In a rolling upgrade** from 0.2.9 (seed 1716470150): 353 releases refused
  as an unknown command while 0.2.9 led, 111 done once the group was raised.
  No rule broken, and 0.2.9 refused the raised data as before.
- `scripts/histories-containers.sh` keeps one build volume for every checkout.
  Cargo tells a change by a file's time, so the first run here built the node
  from another checkout's crates, and failed. It now builds the workspace's
  crates anew when the checkout changes.
- 3,863 workspace tests passed, 31 skipped; the simulation, benches, doc
  tests, Clippy and the architecture checks pass.
- The replica tests under load, four copies of four rounds beside the same of
  `af44f05d`: 1 failure against 4, every one a wait that ran out on the
  loaded machine.

### After the review

On 22 Dec 2026, macOS (Apple M4 Max), Rust 1.99.0; the containers are Linux
on the same machine.

- **Tests first.** The test of the count after `exhausted_to` and the test of
  the fence past the limit failed on the old code, and pass since. On the old
  binary a worker that had released past the limit could still cancel the
  Flow at its old fence, and its release sent again was called stale; the new
  one refuses the first and answers `OK` to the second.
- **What the tests caught in the fix**: with the record's fence raised alone, a
  node did not open again, as a record's latest event must carry its fence.
  `workflow::fenced_off` raises both.
- **Under faults, past the limit.** Seed 1001 breaks the checker's rules on
  the old code. On the new, seeds 1001 to 1003 with processes pass, and seed
  2001 in containers: 153 releases done past the limit. In its upgrade from
  0.2.10, 52 were done once the group was raised. No rule broken.
- **A random model** of claims, releases, retries, moves and restarts agrees
  with the node, on single nodes (seeds 31 to 34 and 51 to 54) and on groups
  (41, 42, 61 and 62); in the second half of them 128 retries ran out. It was
  written for the review and is not kept.
- At `6a6f7cae`, 3,872 workspace tests passed on macOS, 31 skipped, and the
  replica tests under load, four copies of four rounds, had no failure. On
  GitHub's runners `scripts/check.sh` passed on Ubuntu 24.04 and on macOS 15,
  each on its own.
