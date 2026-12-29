# ADR-042: A member that lost its data takes entries only from a leader as new as every vote

Status: accepted (2026-12-20). Solo decision under the user's "yes lets
work on this" (the simulation plan of ADR-041): it fixes the fault that
ADR-041's long runs found in production code (step 4), as step 2 fixed the
one it found. It amends ADR-019. No independent review is claimed. Amended
by [ADR-061](061-a-member-that-lost-its-data-does-not-stand.md) (29 Dec
2026): it does not stand for election meanwhile either.

## Context

Source observations, from `crates/wf-consensus/src` at `c615ed0f`:

- ADR-019 keeps a member that may have lost its data (its log lacks the
  mark that it votes) from voting until it caught up. The peer server
  refuses votes, pre-votes and leadership transfers while the ballot does
  not vote (`peer/server.rs`, `handle`), and answers appends and snapshot
  installs whatever the ballot says.
- A member's acknowledgment counts toward a commit as its vote counts
  toward an election. What keeps a member from acknowledging a leader older
  than one it voted for is that vote: `OpenRaft` refuses an append whose
  vote is older than the one the member holds. A member that lost its log
  lost its vote with it, so it took any leader's entries, an old term's
  included.
- The group's leader ids are `OpenRaft`'s `leader_id_adv` (`group.rs`), a
  term and a member, ordered by both: a term may have more than one leader,
  one after another (ADR-041, step 4). The ballot compared terms, and the
  answer to `Status` (peer kind 6) carried the member's last log index, the
  term it knew and whether it joins as a voter (ADR-020), not its vote.
- The fault (ADR-041, step 4, seeds 1859 and 2991 of the simulation). In
  1859, m1 led term 2 and was cut off; m3 was elected in term 3 with m2's
  vote; m2's disk was wiped; the network healed and m3 crashed. m1, which
  never heard of term 3, replicated to m2, which took term 2's entries,
  and with m2's acknowledgments m1 committed writes 146 to 161 and told
  its client so. m3's log wins the next election against m1's, and a
  leader's log replaces a follower's where they differ, so in a release
  build the group loses those sixteen acknowledged writes. In the
  simulation's debug build `OpenRaft`'s assertion that an entry at or below
  the commit point is the one committed fails first
  (`raft_state/log_state_reader.rs:25`).

## Decision

1. **Until it votes, a member that may have lost its data takes no
   entries before every other member answered, and then only from a leader
   at least as new as every vote they hold.** While it asks (`Asking`) it
   refuses every append, heartbeats included, and every snapshot. Once
   every other member answered `Status`, it holds the newest vote any answer
   carried (`CatchingUp { newest }`) and takes appends and snapshots only
   from a leader whose leader id is at least that new, compared as
   `leader_id_adv` compares them (term, then member). A member that votes
   takes what its Raft takes, as before.
2. **`Status` answers the member's vote** (`wire::Leader`: its term and
   member, 16 bytes) where it answered the term (8 bytes). The join task
   keeps the newest (`Settled::Lost { newest }`). The answers need not come
   together, as before: a member's vote only grows.
3. **The ballot waits for a commit point a leader at least as new as
   `newest` set in its own term**, where it waited for one set by a leader
   at or above the highest term heard. The point it keeps is the first one
   the newest leader it took entries from set, as before with terms, and it
   keeps none while it asks, since it takes nothing then.
4. **A refusal is a failure** (`member catching up: not from this
   leader`), which the leader's link counts as an unreachable member, as it
   does a refused vote. A refused snapshot's bytes are read past
   (`frame::skip`, bounded by the frame limit) and nothing is stored.

### Why this is enough

Raft keeps a leader older than another from committing because the members
that elected the newer one hold votes at least as new, and refuse the older
leader's entries. This member's lost vote may have been one of those. Every
leader that was elected was elected by a majority; with at least two voters
(ADR-019 refuses a cluster of one), that majority has a member other than
this one, which holds a vote at least as new as that leader, since a vote
only grows; the leader's own vote is at least that new too. Every other
member answers, so `newest` is at least as new as every leader elected
before this member lost its data, and as the candidate its lost vote went
to (that candidate voted for itself first). A leader at least as new as
`newest` is older than none of them, so this member's acknowledgment cannot
help it commit where the lost vote would have refused it. Once this member
took a leader's entries, `OpenRaft` holds that leader's vote for it and
refuses older leaders itself; the ballot goes on checking until the member
votes. A group whose only voter lost its data (one voter and replicas,
ADR-020) lost the one log Raft counts, as before: replicas do not count.

The vote a member answers may be a candidate's that never won. `newest` is
then newer than the leader that leads, if that leader is older than the
candidate, and the member takes nothing from it. The member that holds the
newer vote refuses that leader's entries too, and `OpenRaft` makes a leader
step down when an answer carries a newer vote, so an election follows and
the member catches up from its winner. If that member went down after it
answered, a leader older than `newest` may keep a majority without the two
(in a group of five or more); this member then waits for the next leader,
or for that member, whose answer makes the leader step down. It never
takes an older one.

## Consequences

- ADR-019's "a group with one member down and another that lost its data
  has no majority until one of them is back" now holds. Before, the old
  leader of a term could commit with that member's acknowledgments.
- A member that lost its data catches up only from a leader as new as
  every vote, and takes nothing until every other member answered, so with
  a member down it takes nothing at all until that member is back (it
  already could not vote then).
- **Versions.** `Status`'s answer changed in place, as ADR-020 changed it.
  A member refuses an answer of the other version (its decoder runs short
  of the bytes, or finds bytes left over), and asks again every half
  second. So a member that lost its data while the members run two
  versions waits until they run the same one. Members that kept their data
  never ask, so a rolling upgrade is not held back.
- **Cost.** Appends to a member go through one lock and one comparison of
  the ballot, as they did (`hear` became `take`), and an install through
  one more. Nothing on a node's request path changes.

## Alternatives

- **`leader_id_std`** (one leader a term), with the ballot still comparing
  terms: it changes the log ids every member stores, a decision for the
  user, and alone it would not stop the ballot answering appends.
- **Taking nothing until the member votes**: it could then never catch up,
  since catching up is taking a leader's entries.
- **Committed votes only** for `newest`: the vote this member lost may
  have gone to a candidate not yet a leader, which only its own uncommitted
  vote records.
- **The leader the answers name**: leadership may move between answers;
  ordering votes covers it, and needs no answer to name a leader.
- **This member's own vote**: after a wipe it holds none.

## New files and types

Reviewed here, as AGENTS.md asks of a solo change.

| File | Types and items | Owns |
| --- | --- | --- |
| `group/wire.rs` (not new) | `Leader` and `Leader::of`; `Held::vote` replaces `Held::term` | a leader id on the peer wire |
| `group/ballot.rs` (not new) | `Standing::CatchingUp { newest }`; `Ballot::admits`, `Ballot::take` (replaces `hear`), `admitted`; the point is kept by leader id | which leaders a member that lost its data takes |
| `group/join.rs` (not new) | `Settled::Lost { newest }` | the newest vote heard |
| `group/peer/server.rs` (not new) | `NOT_TAKING`; refusals of appends and installs | the refusals |
| `group/peer/tests/lost.rs` | one test | the server's refusals |
| `crates/wf-proofs/src/ballot.rs` (not new) | leader ids as pairs; `at_least`, `newer`, `admitted`; `Call::CatchUp` and `Call::Take`; `Ballot::admits` and `Ballot::take`; the proof `a_member_that_does_not_vote_takes_only_a_leader_as_new_as_every_vote` | the ballot twin (ADR-040) |
| `tests/simulation/scenarios/lost_data.rs` | two tests | the fault, staged and in seeds 1859 and 2991 |
| `crates/wf-node/tests/queue_node/replica/lost.rs` | three tests, moved from `replica.rs` | a node's members that lost their data (`replica::lost::*`; `replica.rs` was at its 600 lines) |

Two tests held the old rule and now hold the new one:

- `group/ballot/tests.rs`: a commit point heard before every member
  answered counted; now the member takes nothing then
  (`a_member_takes_nothing_before_every_member_answered`).
- `tests/group/peer.rs`,
  `a_member_that_lost_its_log_settles_from_answers_given_at_different_times`:
  the member caught up from the leader while the other follower was
  down, and voted once that follower answered with the leader stopped.
  Now it takes none of the leader's entries and gives no vote while the
  other follower is down, and catches up and votes once it answered. (The
  old run cannot pass now: with the leader stopped and nothing taken, no
  majority remains, as ADR-019 says.)

And one test stopped a member before the wiped one could ask it:
`replica::lost::a_follower_that_lost_its_data_catches_up_under_the_same_leader`
(`wf-node`) stopped the other follower right after the wiped one started,
then committed through the wiped one; it failed with the fix (`Error:
Timeout`), the wiped follower never having heard from the other. It now
stops the other follower once the wiped one knows the leader, which it
learns only from an append it took; what it asserts is unchanged.

## Design review (solo)

Done by the implementer; no independent review is claimed.

- *Safety*: above. The twin's new proof says what the server relies on: a
  member that does not vote takes no leader while it asks, only one at
  least as new as `newest` while it catches up, and a refusal changes
  nothing.
- *Liveness*: a member that lost its data now takes entries, as it
  already voted, only once every other member answered, and then only from
  a leader at least as new as every vote; both come once those members run
  and the group can elect. While a member is down, one that lost its data
  takes nothing, where it took entries before (and could not vote either).
  No stored state is added.
- *Heartbeats*: refused while the member asks, so a leader sees it
  unreachable. A failure is not a newer vote, so the leader does not step
  down for it.
- *Snapshots*: checked against the vote the install request carries,
  before anything is read into the store.
- *A node's request path*: unchanged (Consequences).
- *Wire*: one answer changed shape; the decoder still refuses any answer
  that does not end where it should, so a member of another version is
  never misread.

## Checked

On 20 Dec 2026. macOS: Apple M4 Max (16 cores), Rust 1.99.0. Linux results
are those of the CI gate.

Tests first:

- Seed 1859's test failed on the fault before the fix: `OpenRaft`'s
  `log_state_reader.rs:25` assertion, and the machines parted.
- The ballot, join, wire and peer tests, and the twin, did not build
  before the new rule: 32 errors (`Leader`, `admits`, `take`,
  `Held::vote`, `Settled::Lost { newest }`, `CatchingUp { newest }`).
- The peer test, rewritten for the new rule, failed against step 4's
  production code: `took entries before every member answered`, `left:
  Some(7)`. Its old form fails against the new code: `members did not
  apply 21`.
- The staged test, run against step 4's production code (`c615ed0f`):
  `m1 committed write 2`, the cut-off leader of term 1 committing with the
  wiped m2's acknowledgment after m3 had led term 2; and seed 1859's test
  failed again on the assertion.

Then, with the fix:

- The ballot, join, wire and peer unit tests: 31 passed. The comparison of
  the ballot with its twin runs every run of four calls over 22 calls.
- Verus: `22 verified, 0 errors` (20 before; the new proof, and the run
  proofs over the new calls).
- `bash scripts/simulate.sh`: 21 passed, 1 ignored (the long run).
- A long run of seeds 1000 to 2999 (ADR-041, step 5): no run failed the
  assertion of the fault; 16 broke otherwise, as ADR-041 tells.
