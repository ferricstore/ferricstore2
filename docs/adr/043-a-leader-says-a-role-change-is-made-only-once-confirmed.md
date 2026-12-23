# ADR-043: A leader says a role change is already made only once a quorum confirmed it leads

Status: accepted (2026-12-20). Solo decision under the user's "yes lets
work on this" (the simulation plan of ADR-041): it fixes the fault that
ADR-041's long runs found in production code after step 5, as ADR-042
fixed the one step 4 found. It amends ADR-020. No independent review is
claimed.

## Context

Source observations, from `crates/wf-consensus/src` at `7817bc84`:

- A role change asked of a member that sees itself leading runs there
  (`roles::asked`, which asks the leader otherwise); so does one a member
  asks of the leader (peer kind 9, `peer/server.rs`). `roles::change`
  answers `OK` at once, from the membership the leader's Raft metrics show,
  when the member already holds the role (a voter asked to be a voter, a
  replica asked to be a replica) or is not in the membership and is asked
  to be a replica; it refuses to demote the last voter from the same
  metrics. Only a change that edits the membership goes through Raft.
- `OpenRaft` 0.10.1 keeps a leader that no longer reaches a quorum
  leading until it hears a newer vote: nothing steps it down, and
  `quorum_loss_probe_interval` (off in the group's settings) only makes it
  go quiet. So a leader cut off from its group still sees itself leading,
  in the membership it last knew, while another member leads a newer term
  and may change the membership.
- A read confirms leadership before it answers: `ReadPolicy::ReadIndex`
  (ADR-018), which has the leader hear from a quorum after the read
  arrived, then waits until it applied the log up to its commit point at
  that time (`Raft::ensure_linearizable`). With no quorum, it fails within
  the leader lease (`QuorumNotEnough`; the lease is `election_timeout_max`).
- The fault (ADR-041, step 5, seed 2915 of the simulation). m1 led term 1
  and was cut off; m4 led term 3, in whose membership m3 was a replica.
  Asked to make m3 a voter, m1, which still saw itself leading and m3 a
  voter in the membership it knew, answered `OK` without asking anyone.
  The scenario's role swap then demoted m2, which left two voters, m1 and
  m4; m4's disk was then wiped, and the two could elect no leader again:
  the members that missed the last writes never caught up.

## Decision

1. **An answer a leader gives from its membership, changing nothing, comes
   only once it holds.** Before it says that a member already holds the
   role, or that a replica it has not added yet needs no demotion, or
   refuses to demote the last voter, the leader confirms that it still
   leads as a read does (`ensure_linearizable(ReadIndex)`), then looks at
   its membership again. It answers if that membership is committed (the
   effective one is the committed one) and gives the same answer.
2. **A leader that no quorum confirms refuses for now**: `ERR the group's
   leader cannot reach a quorum; try again`. A member that asked for the
   change, itself or the leader it knows, counts that refusal as it counts
   `the group's leader changed`: it asks again for up to five seconds, then
   passes it on.
3. **A membership still being committed, or one that changed while the
   leader confirmed, is looked at again** every 50 ms for up to five
   seconds, as a change refused for now is (ADR-020), then refused with
   `ERR the group's membership is changing; try again`.
4. **A change that edits the membership is unchanged**: Raft commits it,
   which a cut-off leader cannot do; the client gives up on its answer
   (ADR-041, step 4) and the change commits once the network heals, or is
   discarded. (Amended by ADR-053: a leader that hears from too few voters
   refuses the change instead of appending it.)

### Why this is enough

Once `ensure_linearizable` returns, this member led when a quorum heard it
after the change was asked, and its log holds every entry committed before
then; it has applied up to its commit point of that time, so the committed
membership its metrics show is at least as new as every membership
committed before the change was asked. If that membership is also the last
one in its log, no newer membership was committed when the quorum heard
it: a newer one would follow it in this leader's log, since a leader holds
every committed entry. So the answer was true at a moment between the ask
and the answer, which is what a linearizable answer needs. A membership
committed after that moment comes after the answer, as a change asked
after it would.

A leader of one voter confirms itself at once (its quorum is itself), and
no other member can lead its group: the replicas never stand.

## Consequences

- A change that changes nothing costs a quorum round trip (a heartbeat
  round, as a read's), where it answered at once. It is an operator's
  command, not a request on the write or read path; nothing there changes.
- A leader cut off answers such a change with a refusal to try again,
  after about five seconds of asking (each confirmation waits up to its
  lease), where it answered `OK` at once.
- **Versions.** The refusal text is new. A member of the older version
  that asked a leader of this one passes it on as a refusal, where it
  would ask again: the client sees `try again`. A member of this version
  that asks a leader of the older one gets the older answer, the fault
  included, until that leader is upgraded.

## Alternatives

- **Step down a leader that loses its quorum** (check-quorum): `OpenRaft`
  0.10.1 has no such setting, and a leader would still lead for its lease
  after losing the quorum, so its answers would still need confirming.
- **A leader lease instead of a quorum round trip** (`LeaseRead`): it
  rests on clocks advancing alike; the group's reads use `ReadIndex`
  (ADR-018), and so does this, for a command that is rare.
- **Confirm before every change, edits included**: a cut-off leader would
  then refuse an edit instead of appending one it cannot commit. Raft's
  commit already confirms an edit, and this would change what ADR-041
  found and documented (a client gives up on such a change); not needed
  for the fault.
- **Answer from the committed membership only, without confirming**: a
  cut-off leader's committed membership is as stale as its effective one.

## New files and types

Reviewed here, as AGENTS.md asks of a solo change.

| File | Types and items | Owns |
| --- | --- | --- |
| `group/roles.rs` (not new) | `Needed`, `needed` (what a membership says of a change), `confirmed`, `NO_QUORUM`, `for_now`; `change` answers through `confirmed` | a role change's answer |
| `group/roles/leading.rs` | `keep`, `owed`, `handed` and their timers, moved unchanged from `roles.rs`, which this change would take past its 400 lines | what a member owes its group while it leads (ADR-020, ADR-034) |
| `group/member.rs` (not new) | `Member::voters`: the voter sets of the membership as the member knows it | nothing; read by the simulation's wipe guard (ADR-041, step 6) |
| `tests/simulation/scenarios/reads_and_roles.rs` (not new) | `a_leader_cut_off_answers_no_role_change_from_a_membership_changed_since` | the fault, staged |

## Design review (solo)

Done by the implementer; no independent review is claimed.

- *Safety*: above. The confirmation is the one a read uses (ADR-018), and
  the answer is checked against the membership after it, so a membership
  that changed while the leader waited is looked at again, not answered
  from. The last voter's refusal is confirmed too: from a stale membership
  it would refuse for good a change the group can make.
- *Liveness*: a leader that cannot confirm refuses for now within its
  lease, and the member asking asks again of the leader it then knows;
  the asking still ends after five seconds and an ask of another member
  after ten, as before.
- *Scope*: no stored state, no wire format and no setting changes; the
  refusal is a reply text, as every refusal is. `Member::voters` only
  reads metrics.
- *A node's request path*: unchanged; a role change is an operator's
  command.

## Checked

On 20 Dec 2026. macOS: Apple M4 Max (16 cores), Rust 1.99.0. Linux results
are those of the CI gate.

Tests first:

- The staged test failed on `7817bc84`: m1, cut off at 3,008 ms, answered
  `Some(Ok(()))` at 4,117 ms to making m4 a replica, in the same
  millisecond in which m3, leading term 2, had made m4 a voter.

With the fix:

- The staged test passes: m1 refused at 9,458 ms, 5.3 s after the ask,
  with `ERR the group's leader cannot reach a quorum; try again`, and once
  the network healed every check holds.
- `replica_roles` (`wf-node`, 5 tests), whose changes that change
  nothing are now confirmed (a group of one voter confirms itself at once),
  pass.
- The simulation (`bash scripts/simulate.sh`: 25 passed, the long run
  ignored), seeded clippy, and the long run of ADR-041, step 6.
- `bash scripts/check.sh`: exit 0 in 8 min 34 s, 3,874 tests passed,
  Verus 22 verified, `Infrastructure checks passed`.
