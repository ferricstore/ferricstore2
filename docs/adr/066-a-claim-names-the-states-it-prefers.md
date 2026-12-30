# ADR-066: A claim names the states it prefers

Status: accepted (2026-12-30). The user's "do all of those", said of preferred states, the
worker heartbeat and the archive of finished Flows. Amends
[ADR-050](050-a-claim-names-partitions-it-prefers.md), which left this for later. Nothing new is
stored. Design and review are solo; the user has another agent review the code before it is merged.

## Context

A state is a step of a workflow, and the steps of one type may need different things: `render` a
model on the GPU, `letter` a font and a CPU. A worker that serves several steps and has one of them warm wants
that step first and the others when it runs out. By ADR-050 it can say so of partitions only.
Making a partition per step is no way out: a Flow keeps its partition for life and passes through all the
steps.

What the code gives, at `b450afa0`:

- **A shard's queues are by type, state and priority.** So all Flows of a queue rank alike by state,
  and the oldest of a state are found without passing over those of others. Partitions needed an
  index for that (ADR-050, decision 6); states do not.
- The order of ADR-050 is a number per Flow, its rank, inside a window. It does not matter to the
  shard, the router or the windows what the rank was made of.
- An expired lease is in the queue of `running`, whatever state its Flow was claimed from. The `states`
  of a claim are not asked of it: a claim of `render` that reclaims takes over a lost `letter` too.
- A parked claim is found by the partitions it prefers, for named partitions only. An arrival tells
  its state always.

## Decision

1. **`prefer_states`** on `FLOW.CLAIM_DUE`: up to 16 states, best first, each one that the claim takes from. One it
   does not take from is refused by name, as with partitions. `running` is refused too: no due
   Flow is in it. An empty list prefers nothing.
2. **All else is as for partitions**: priority comes first, `prefer_window_ms` bounds being passed over, a
   FIFO lane gives its head only. There is one window for both lists.
3. **With both lists, the partition decides first and the state second.** Within a window come the
   Flows of the first preferred partition, by state, then those of the second, and so on; last
   those of no preferred partition, by state. A partition stands for what is slow to change, a loaded
   model or a warm cache. A worker for which the step matters more sends `prefer_states` alone.
4. **The two lists' lengths multiplied may come to 64**, as may those of `states` and `partition_keys`.
   It bounds what a claim is ranked by, and what a parked one is kept under.
5. **Expired leases are not ranked by state**, as `states` does not choose among them. They are by partition,
   as before.
6. **An arrival wakes first the waiter that ranks it best**: by partition, then by state, then the one that
   waited longest. That holds for a Flow of an auto partition too, by its state.
7. **On the wire.** Map key `prefer_states`; in the text form `PREFER_STATES n s1 .. sn`. In the
   compact body bit 6 of the partition-mode byte says that a counted list of states follows, after the window and
   after the preferred partitions if there are any. The window is sent once, when bit 6 or bit 7 is
   set. A node of an earlier release refuses all three. The handshake's capabilities carry
   `claim_state_preference: true`.

`FLOW.RECLAIM` takes only expired leases, so it takes no `prefer_states`.

## Rejected

- *The state first, then the partition.* See decision 3. Letting the claim choose is one more option for a
  case nobody has yet.
- *One list of pairs, best first.* It says more, as "this step of this model before that step of
  that one", and needs one entry per pair. Two lists say it for every pair at once.
- *Ranking expired leases by the state they were claimed from.* The leases are not kept by it, so a shard
  would walk all that ended, after a lost fleet all of them. It would also be the only place where a state
  is asked of a lease.
- *Preferring by an attribute* (`model=A`). Claims cannot choose by attributes at all today.

## Review (solo, before the code)

- **Are the first `limit` Flows still among those looked at?** Of each queue a shard takes the first `limit` of
  each preferred partition, and the first `limit` of all. Every Flow of a queue has one state, so of those of
  one partition the older goes first, as before. A Flow of no preferred partition behind `limit` others of
  its queue has that many ahead of it: each is as old or older, and its partition ranks no worse.
- **And after the cap per rank**, which keeps a shard's answer to a count small? Two Flows of
  one rank are in due order in any windows, so the one after the first `limit` of its rank is never among the
  first `limit`.
- **Is the order the same over shards?** Ranks are places in the request's lists. Every shard gets the
  same request, and a shard that does not know a state has no Flow in it.
- **Can a Flow wait forever?** The window is of due times alone, as before.
- **Is a waiter woken twice?** One that prefers both is kept under the partition, the state and the pair. It is
  looked at only in its best place for the arrival, and leaves all of them when it is woken.
- **What does a parked claim cost?** One entry per preferred partition, one per state and one per pair: 84 at the most
  by decision 4 (16 and 4).
- **What does an arrival look at?** Those that prefer its partition, and those that prefer its state and may take
  from its partition. The lines of a state are kept by what their waiters take from, as the queues of all waiters are.
  The first code had one line for each state: with a worker per tenant that prefers the same step, an arrival
  looked at the workers of all tenants. The review of the code found it.
- **What does a large claim hold?** What a shard answers when it is asked what it has: up to `limit` Flows of each rank, 16
  bytes each. There are 85 ranks at the most (17 x 5), where partitions alone gave 17. So a claim of 10,000
  Flows with both lists full holds up to 14 MB for each shard while it is decided, if that many are due, and 3 MB before.
- **Who pays?** A claim without the fields pays nothing new: the check whether it prefers anything is
  there already.
- **A group of two releases.** Claims are decided on the leader from the client's request. The preference is
  not logged and not sent between members.

## Checked

On 30 and 31 Dec 2026, macOS (Apple M4 Max), Rust 1.99.0.

**Tests that failed before the code was there**, 22 of them:

- the option as a map and as text: order, repeats, an empty list, what is refused and by which name,
  the 64 pairs (7);
- the wire: the typed claim, its fast reader against the general one, the compact body, the claims
  inside other commands, refusals, the capability (5);
- a shard: the states first, the partition before the state, no Flow passed over for one a window
  younger, a peek that keeps the first of each rank, and random claims against the sort of all
  Flows (5);
- parked claims: best state first, the partition before the state, one that prefers both woken once,
  one that does not take the state passed over (4);
- a node of several shards against one queue that holds everything (1).

Two tests of what does not change passed beforehand: priority comes before the state, and expired
leases go by partition alone.

**The review of the code** found the shared line of a state (above); its test looked at 52 waiters where 2 could
take the Flow, and passes now. It also asked for the cases of too many pairs, of a body that ends before its states, and of the
claims that take one state only, all of which were right already.

**After it**: all tests of the workspace, 4,607, and the documentation's examples. Among them is a run of 33 s
in which claims park, prefer and give up while Flows arrive, and no Flow is left beside a claim
that could take it.

**A claim that prefers nothing costs what it did**: 34.8 thousand instructions of the server for each Flow created, claimed and
completed, before and after (200,000 Flows, 4 clients, 3 runs each, built alike).

## New files

- `wf-api-tcp`: `request/typed_fast_claim/prefer.rs`, the preference in the fast reader of a typed
  claim, moved out of a file at its limit.
- Tests: `wf-application` `flow/claim/prefer/tests/states.rs`; `wf-node`
  `claim/select/preferring/tests/{states,peek}.rs` and `waiters/tests/preferring/states.rs`.
