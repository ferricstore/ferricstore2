# ADR-053: A role change is made only while the voters it leaves can vote

Status: accepted (2026-12-24). Solo decision under the user's "ofcourse fix
all" (faults found on the way are fixed): it fixes one that the long runs for
ADR-052 found on `main` (seed 29321). It amends ADR-020 and decision 4 of
ADR-043. No independent review is claimed.

## Context

Source observations, from `crates/wf-consensus/src` at `38e7f076` (v0.2.12):

- `roles::change` gives a change that edits the membership to Raft at once. The
  only one it refuses is the demotion of the last voter.
- A membership takes effect in the log it is appended to, before it is
  committed. From then on a majority of its voters commits every entry, the
  change itself first, and elects every leader.
- So **demoting one of three voters while another is down stops the group.** The
  leader and the voter that is down are the two left, and both must take every
  entry. The group took writes with two of three a moment before. The change
  never answers, no write commits until the voter is back, and the change cannot
  be taken back meanwhile, since that is a change too. Promoting a replica that
  is down, while a voter is down, does the same.
- **It can stop the group for good.** A voter that lost its data gives no vote
  before it caught up (ADR-019). Seed 29321: such a voter and the leader were the
  two left, and the leader stopped before that voter had heard from it. The
  leader came back, but nobody could be elected: that voter needs a leader to
  catch up from, and the leader needs its vote.
- A leader cut off appends such a change too, and keeps it in its log until it
  hears from the others (ADR-041, step 4).

## Decision

1. **Before the leader appends a change, it asks each voter there would be after
   it whether it may vote now.** Unless a majority says so, it refuses for now.
   This holds for promotions and demotions. The leader counts itself: it voted
   for itself.
2. **The question is the pre-vote probe** (peer kind `3`). It changes nothing at
   the member that gets it, whatever the answer. A member that may not vote
   refuses it, as it refuses a vote; any vote answer, granted or not, says that
   the member votes. So there is no new message, and members of every release
   answer it.
3. **The leader looks at its membership once more after the answers.** Asking a
   member that is cut off takes a second, and another change may be made in it.
   Two demotions, each fine alone, then stopped the group together. The metrics
   show a change from its append on, and Raft refuses a second one until the first
   is committed, so what the metrics show then is what the change is made on.
4. **It asks again every 50 ms for up to five seconds**, as for every change
   refused for now (ADR-020). Then it answers `ERR too few of the voters this
   leaves may vote now; down or catching up: 3; try again once they are back`.
   A voter that is catching up often has done so by then, and the change is made.
5. **A member that no longer leads asks nobody** and says that the leader
   changed, which the member that asked takes as before.

## What it does not cover

A voter may stop, or lose its data, right after it said that it votes. A group
of two has no room for that, whoever made it so. Demoting down to two voters
stays possible, since an operator may want it.

## Consequences

- A demotion or promotion that would have stopped the group is refused, with the
  members named. The way out stays open: the voter that is down can itself be
  demoted, since the voters left then all vote.
- A leader cut off refuses such a change after about five seconds. ADR-043,
  decision 4, had the client wait for it. A client still gives up on a change
  that the leader appended before it was cut off.
- A change costs one round trip to each voter more. It is an operator's command;
  nothing on the path of a request changes.
- **Versions.** The leader decides, so a group is covered once its leader runs
  this release. No wire format, stored state or setting changes.

## Alternatives

- **Go by what the leader knows of its replication.** It holds how far each
  member acknowledged, but not when: for a voter that is down, or that has lost
  its data since, it still shows the old position.
- **A field for it in the status answer** (peer kind `6`): members of older
  releases refuse an answer that is longer than they know.
- **Ask from the member where the change was asked:** it may know an older
  membership than the leader, and may be cut off from voters the leader reaches.

## New files and types

Reviewed here, as AGENTS.md asks of a solo change.

| File | Types and items | Owns |
| --- | --- | --- |
| `group/roles/voting.rs` | `Reach`, `carried`, `says` | whether the voters a change leaves can carry the group |
| `group/roles.rs` (not new) | `Needed::Edit` names the voters it leaves; `change` asks `carried` first | a role change's answer |
| `group/peer/ask.rs` (not new) | `votes` | the probe |
| `group/peer/server.rs` (not new) | `Answering` holds the peers and the transport | what a member answers its peers with |
| `tests/simulation/scenarios/voters.rs` | five staged scenarios | the faults, staged |

## Design review (solo)

Done by the implementer; no independent review is claimed.

- *Safety*: a change that is made is made as before, by Raft. This only refuses
  some, so it can lose no entry.
- *Can it refuse a change the group could make?* Only one whose voters left are
  reached by less than a majority, or may not vote yet. The first could not
  commit. The second could, but would depend on the leader alone until the voter
  caught up, which is the fault.
- *Liveness*: each round of questions ends within a second and the asking after
  five, within the ten that a member waits for its leader.
- *A pre-vote's side effects*: read in `OpenRaft` 0.10.2,
  `Engine::handle_pre_vote_req`: it stores nothing and moves no timer. The answer
  goes to `carried`, not to the leader's Raft.

## Checked

On 24 Dec 2026, macOS (Apple M4 Max), Rust 1.99.0. Linux is the gate's.

- **Tests first.** On the code before, a demotion with a voter down and a
  promotion with a voter and the replica down were unanswered after 30 s, and the
  next write too. Seed 29321's history, staged, ended without a leader:
  "acknowledged write 1 was lost", since no member could apply it. With the
  questions but without decision 3, the two demotions half a second apart stopped
  the group.
- All five pass with it, as do the other 30 scenarios. One staged a leader cut
  off before the change was asked; it now cuts the leader off right after the
  append.
- **Long run**: 45,000 histories (seeds 20000 to 35000, three scenarios), none
  broke; before, seed 29321 did.
- The consensus crate's tests, the node's 82 tests of groups and roles over TCP,
  and the 22 with real processes pass.
