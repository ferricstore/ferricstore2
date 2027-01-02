# ADR-034: A leader told to stop hands leadership on first

Status: accepted (2026-12-05). Solo decision. The user asked how this
node's Raft compares with other products; I named leadership transfer on
a clean stop as the one gap, and the user said "Yes let's go". No
independent review is claimed. Amended by
[ADR-060](060-every-member-of-a-group-counts.md) (29 Dec 2026): a leader
whose disk stays short hands leadership on as one that stops does.
Amended on 2 Jan 2027: a leader counts the rounds that are on their way to the
log, where it used to wait 200 ms for them (decision 2.2 and the measurements).

## Context

When a group's leader was stopped (ADR-033's `SIGTERM`, a rolling
restart), the other members took no writes until their election timeout
passed (500–1,000 ms) and an election ended. Measured on this machine,
three members over loopback, five runs: from dropping the leader to the
first write a new leader took, 1.53–1.84 s.

Products that run Raft for a living hand leadership on before a planned
stop:

- etcd transfers leadership when its server stops.
- `CockroachDB`'s drain moves leases and Raft leadership away.
- Redpanda's maintenance mode, `YugabyteDB`'s leader stepdown, `MongoDB`'s
  `stepDown` on shutdown, and Kafka `KRaft`'s resign do the same.

Elixir `FerricStore` does not; its `prep_stop` stops WARaft.

A first build measured something else. `OpenRaft`'s `transfer_leader` needs
the network's `transfer_leader` RPC, and this node's `Link` had never
implemented it. `OpenRaft`'s default answers "transfer_leader not
implemented". So a leader asked to hand on fell back to stepping down after
an election timeout, and the hand-over took 1.7–2.0 s, longer than the
plain stop. The hand-off ADR-020 gives a leader demoted to replica used the
same call, so it had been falling back the same way since it was built.

## Decision

- **The member network carries `transfer_leader`** (wire kind `10`,
  `wire::transfer`). The request carries:
  - the leader's vote;
  - the member to take over;
  - the last log id that member must hold.

  The answer is taken, or the vote or log the target saw instead. `Link`
  sends it; the member's server hands it to `Raft::handle_transfer_leader`.
  A member that may have lost its log refuses it, as it refuses votes
  (ADR-019): taking over needs its own vote.
- **`QueueNode::hand_over(wait)`**, called by the binary on a stop signal
  before it drains its clients (ADR-033):
  1. Its shards decide no more client requests and go quiet, as on a
     demotion; their clients are rerouted (status 5) to the new leader.
     A new role state, `STOPPING`, keeps a later promotion from making
     them serve again, in case this member is elected once more before
     it stops.
  2. The group member (`Member::hand_over`) marks itself stopping.
     `roles::keep`, the task that already hands a demoted leader's
     leadership on, then looks every 20 ms. Once every shard answered that it
     decides nothing more, and every round they decided is committed and applied
     (ADR-020), it hands leadership to the most up-to-date other voter.
  3. It returns the new leader once another member leads, or `None` after
     `wait` (the shutdown grace). A follower returns its leader at once,
     and a lone node returns `None`.
- **No round is refused.** The shards stop deciding before the hand-off,
  and the hand-off waits until all appended entries are committed. A
  refused round would be a lost one and would stop the node (ADR-018).

Measured after (the same five runs): leadership moved in 280–292 ms, and
the new leader took its first write 289–301 ms after the stop began,
against 1.53–1.84 s before, about 5 times sooner. Most of that was a guard of
200 ms with nothing appended, which stood for "no round is on its way". Since
2 Jan 2027 the rounds are counted: over six runs leadership moved in 70–156 ms,
and the new leader took its first write after 90–169 ms.

## Alternatives

- **Hand on at once.** A round decided just
  before the stop could then reach the log after the hand-off, be
  refused, and stop the node with a lost round.
- **Wait until nothing was appended for a while** (200 ms, until 2 Jan 2027).
  Too long as a rule, and too short on a busy machine, where a round was held
  back for longer and lost (ADR-020).
- **Elixir's way, no hand-off.** Every rolling restart would then pay an
  election per leader.

## Consequences

- A rolling restart moves each leader in 0.1 to 0.2 s, without an
  election timeout. Clients see `reroute` meanwhile, which the SDKs
  follow.
- A replica-demoted leader (ADR-020) now hands on with the same RPC: about
  one round trip after its last round, rather than an election timeout.
- A stopping member whose target does not take over keeps asking every
  500 ms until the grace ends. `OpenRaft` itself steps it down after an
  election timeout.
