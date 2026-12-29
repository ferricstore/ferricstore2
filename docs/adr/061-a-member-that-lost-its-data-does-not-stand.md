# ADR-061: A member that may have lost its data does not stand for election

Status: accepted (2026-12-29). Found while the simulation tried disks that fill up
([ADR-060](060-every-member-of-a-group-counts.md)), and fixed with it: it loses acknowledged
writes, and v0.2.15 has it. Design and review are solo; no independent review is claimed.
Amends [ADR-019](019-cluster-setup.md) (what such a member may do meanwhile) and
[ADR-042](042-a-member-that-lost-its-data-takes-only-new-leaders.md) (what it may not).

## Context

A member whose disk was lost, or that was started on an empty one, votes for nobody until it
holds again what it may have held before (ADR-019, ADR-042). It could still be a candidate
itself: "it may stand for election meanwhile, since each voter checks a candidate's log against
its own".

One voter does not check: the candidate. It counts its own vote. In a group of three one more
is a majority, and that one may be behind too:

1. A leads. A and B hold a write, which is so committed and acknowledged. C is behind.
2. B's disk is lost. B starts again and gets a snapshot from A, but not yet what came after it.
3. A stops.
4. B's log goes further than C's. B stands for election, C votes for it, and B leads.
5. The write is on A's disk alone. When A is back, B's log replaces it there.

It needs all of this: a lost disk, a leader that stops before that member has everything again,
and a third member that is behind both. Each is rare. A member that catches up slowly makes it
less so, and a member with a full disk is slow.

The simulation found it with seed 1426 of the disks that fill up: writes 140 to 143, acknowledged,
were gone. The random faults without full disks (ADR-041) had not shown it in thousands of seeds.

## Decision

**A member stands for election only once it may vote.** Both are its vote: for another, or for
itself. Until then its timer starts no election (`enable_elect` of OpenRaft). Once it caught up it
stands like any other, without a restart.

A leader may still hand leadership to such a member (ADR-020, ADR-034). It does so only once every
entry is committed and that member has them all, as OpenRaft checks.

## Consequences

- **A group with one member that lost its data and has not caught up, and another that is down, has
  no leader** until one of them is back. ADR-019 says so of votes; it now holds.
- **A new group forms as before**: the first member forms it, and every member of it may vote at
  once.
- Nothing is stored and no message changes, so releases may be mixed. A member of an older release
  still does it.

## Alternatives

- **Let voters refuse it.** They do not know that it lost its data, and C in the example has no
  reason to refuse.
- **Let it stand and not count its own vote.** OpenRaft has no such vote, and with three members it
  comes to the same.
- **Take it out of the group until it caught up.** A change of the membership needs a majority too,
  and this has to hold when there is hardly one.

## Design review (solo)

- *Is there another way to lead?* A pre-vote comes from the same timer. A hand-over is covered
  above. The member that forms a group has no data to lose.
- *Can it stay out for good?* It stands from when it may vote, and ADR-042 says when that is. The
  same task does both, so neither comes without the other.
- *Do the proofs of ADR-040 still hold?* They prove whose entries such a member may take. They say
  nothing of candidates, and nothing in them changed.

## Checked

On 29 Dec 2026, macOS (Apple M4 Max), Rust 1.99.0:

- **On v0.2.15's own source**, with the staged test below added and nothing else changed: the member
  that had lost its data led in 199 of 199 runs, and OpenRaft's own checks failed for the parted
  logs (they are in debug builds alone; a release build goes on, without the writes).
- **Tests first**: the staged test
  (`a_member_that_lost_its_data_does_not_lead_before_it_caught_up`) failed with "[2] lead", and seed
  1426 with the lost writes. Both pass now. A first form of the staged test failed for another
  reason: the member had everything back by then. It now checks that it has not.
- **Long runs**: 7,000 seeds of each of the four scenarios of full disks and lost data, 28,000 runs. None
  lost a write and none stopped for good.
