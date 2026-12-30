# ADR-050: A claim names the partitions it prefers

Status: accepted (2026-12-22). The user's "yes start", given in answer to
"should I start on preferred partitions with those choices?": partitions first
and states later, priority before preference, and nothing waits for ever.
Nothing new is stored. Design and review are solo; no independent review is
claimed. The idea and its open questions are in
`docs/notes/preferred-partitions.md`. Amended by
[ADR-066](066-a-claim-names-the-states-it-prefers.md) (states too).

## Context

A GPU worker wants work for the model it has loaded, an LLM worker the
partitions whose prompts it has cached, and either wants other work once that
runs out. Today that takes two requests, and a worker that waits on every
partition gets whatever came first. Source observations, at `5af11d17`:

- A claim's partitions are a filter. A shard takes by priority, due time (or
  lease deadline) and creation order (`state/claim/select.rs`); the order the
  caller wrote partitions in plays no part.
- A partition is on one shard. A claim of every partition is over all of them,
  and with mixed priorities the router counts first and goes to the shards
  that hold the highest (`composition/claim.rs`).
- The due index is by type, state and priority. A partition is a filter over a
  walk of it. **That walk costs about 4 ns per queued Flow passed over**, on
  the shard's thread, on every claim: with 100,000 Flows of other partitions
  ahead, a claim of one partition spends 0.39 ms finding nothing, against 9 µs
  with none (release build, Apple M4 Max). A bulk load of one model ahead of
  another is what a preference is for.
- A claim is decided before the log, which holds a claim of a named Flow. A
  preference changes which Flow is named, not what is stored.
- A waiting claim is woken in the order claims parked. When a job for model B
  arrives, the worker with model A that has waited longest takes it, while one
  with B loaded stays idle.
- The compact claim body is shared by `FLOW.CLAIM_DUE`,
  `FLOW.COMPLETE_AND_CLAIM` and `FLOW.PUSH.SUBSCRIBE`; the last two have no
  other form. A partition-mode byte above 2 is refused as invalid.

## Decision

1. **`prefer_partitions`** on `FLOW.CLAIM_DUE` and `FLOW.RECLAIM`: up to 16
   partitions, best first, each inside the claim's scope. One outside it is
   refused by name: a worker that lists its model and forgets
   `partition_key` `ANY` would otherwise never learn why it gets nothing. An
   empty list prefers nothing: a worker with no model loaded yet sends one.
2. **Priority comes first.** Preference orders Flows of one priority.
3. **A window bounds being passed over**: `prefer_window_ms`, 60,000 when not
   given. Within a priority, let `d0` be when the oldest Flow in scope fell
   due. Flows due in `[d0, d0 + window)` go first: those of the first preferred
   partition, then the second, and so on, then the rest; oldest first in each.
   Then the next window. So **a Flow is never passed over for one that fell due
   a window or more after it**, and a backlog is worked in batches per model.
4. **The same holds for expired leases**, by lease deadline, in the passes
   that reclaim them: a lost fleet leaves leases of every model.
5. **FIFO keeps its rule.** A lane gives its head only; preference chooses
   between lanes.
6. **Each shard keeps an index of the partitions claims prefer**: due times by
   type and partition, for the pairs a claim has named. The first claim that
   names one walks the type's queues once to build it; every later change to
   those queues keeps it. A node whose claims prefer nothing pays one branch
   per queue change. Idle upkeep drops a pair no claim has named for ten
   minutes.
7. **Over several shards the claim counts first**, as with mixed priorities. A
   shard answers with the due times of the Flows it could give, by preference.
   The router orders all of them by decision 3 with one `d0` for the node, asks
   each shard for its number of the first ones, and tells it `d0`, so the
   shard takes just those. A claim that one shard can answer goes straight
   there.
8. **An arrival wakes a waiter that prefers its partition first**, the one that
   ranks it best and then the one that waited longest; without one, the order
   is as today. Subscriptions get the same.
9. **On the wire.** Map keys `prefer_partitions` and `prefer_window_ms`; in the
   text form `PREFER_PARTITIONS n p1 .. pn` and `PREFER_WINDOW_MS ms`. In the
   compact body, bit 7 of the partition-mode byte says that after the
   partitions come an i64 window (negative for the default) and a counted list.
   An older node refuses all three. The handshake's capabilities carry
   `claim_preference: true`, so an SDK can tell before it asks.

## Rejected

- *A Flow due longer than X is taken first*, as the note sketched and as I
  first proposed. Under a backlog everything is older than X, so the
  preference would switch off exactly when a worker needs it.
- *Windows at fixed times* (due time divided by the window). They need no `d0`
  across shards, but a job due just before a boundary would send a warm worker
  to another model right after it.
- *Finding preferred work by walking the queue.* Each claim would pay for the
  whole backlog of the other models (Context).
- *Using the catalog*, which has a set per type, state and partition: it is
  ordered by when a Flow last changed, not by when it is due.
- *A due index per partition for all Flows.* Every node would pay its memory
  and its upkeep on each create, claim and completion for a feature few use.
- *Preference before priority.* An urgent Flow would wait for a worker that
  likes its partition. A worker that wants this can claim by `priority`.
- *`prefer_states`*: a state is a step of the workflow. A partition per model
  is the natural key. It can be added later.
- *Waiting a little for preferred work before taking other work.* A worker can
  do that itself: a claim of its partitions with a short `block_ms`, then one
  that prefers them.

## Review (solo, before the code)

- **Is the order the same on a shard and across shards?** With one `d0` it is
  one total order: priority, window number, rank, due time, then shard and
  creation order. A shard's part of the first N of it is the first of the
  shard's own order, so asking for a number is asking for those Flows. Two
  claims at once may see the same Flows; the second then gets its shard's
  next best, as claims always race.
- **Can a shard's answer grow without bound?** It lists at most `limit` Flows of
  each preferred partition and the first `limit` of all, for each state asked
  for. Any other Flow has `limit` better ones ahead of it.
- **Does the bound hold with a shard's own `d0`**, when one shard answers
  alone? Yes: any start not after its oldest Flow gives windows of the same
  length, and Flows of one window are less than a window apart.
- **Can the index disagree with the queues?** It is changed where the queues'
  counters are, and holds a due time and a creation number only; the Flow is
  found through the queue, so moving slots leaves it alone. A
  number of a partition given back and used again is right too: the index is
  by number, as the Flows are. A test compares it with a rebuild.
- **What if the index lacks a preferred partition?** Then its Flows count as
  the rest: they lose their preference, never their turn.
- **Does a scope still hold?** Preferred partitions outside the scope are
  refused at the request, and left out again where the shard ranks them.
- **Rights.** The scope is what is checked, and preference is inside it.
- **Who pays?** A claim without the fields pays a check for them. That is
  measured below.
- **A waiter woken for one Flow may take another**, more often now. Without a
  remedy the first Flow would wait beside parked claims. That was already so
  with mixed scopes and is fixed apart (ADR-013, "a wake is passed on").

## New files and types

- `Preference` (`commands/queue/prefer.rs`): the partitions, the window and,
  between the router and the shards, `from_ms`, the node's `d0`.
  `flow/claim/prefer.rs` reads and checks it; `Preferred` is its wire form.
- `Preferred` (`shard/state/preferred.rs`): the index of decision 6.
- `Ranking` (`state/claim/select/preferring.rs`): a shard's answer of decision 7;
  `composition/claim/prefer.rs` splits a claim by them.
- `Preferring` (`waiters/preferring.rs`): the parked claims that prefer
  something, by partition name, then rank, then how long they waited.

## Known limits

- A Flow that falls due by itself (scheduled, or backed off) wakes the claims
  whose timer it set, not first the one that prefers it.
- An arrival in an auto partition does not say which of the 256, so a waiter
  that prefers one is not woken first for it. It still takes it first when it
  claims.
- A claim that prefers partitions of several shards counts first: one more trip
  to the shards than the same claim without, as with mixed priorities.
- A claim goes round at most four times, so one whose Flows are of more than
  four kinds (priorities, due or expired) may return fewer than its limit.
- A claim of listed partitions still walks past the Flows of others, as before
  this ADR.
- The first claim that names a partition walks its type's queues once: 0.8 ms
  with 100,000 Flows queued.

## Checked

On 23 Dec 2026, macOS (Apple M4 Max), Rust 1.99.0. Linux is the gate's.

- **Tests first**, for the parser, the wire, the shard, the router and the order
  of wakes. The option test of the compact claim turned out to compare nothing,
  as it asked for a reply without the run state it reads; it now does.
- **Against a model.** A shard's choice (40 seeds) and a node's (1, 3, 4 and 8
  shards; plain, packed, and with completions) equal what sorting all Flows by
  decision 3 gives. That caught a partition named twice counted twice in a
  shard, which only a program that embeds the node could ask for.
- **The index** equals a rebuild after each step of the shard's differential
  test, which now prefers partitions at random.
- **No Flow waits beside a claim that can take it**: 2,400 rounds, on one shard
  and on four, without a running limit, with one never reached and with one of
  two. Claims with random scopes, priorities and preferences park, or claims
  that differ only in what they prefer; Flows arrive together, due now or in a
  moment; workers are lost with theirs, and one goes away as its work arrives.
  Each claim answers once, so nothing that comes later covers up a lost wake.
  9,600 more rounds with other seeds passed too. This found the gaps that
  ADR-013 lists under 23 Dec, some of them older than this feature.
- **What it costs.** Claims without the fields, 400,000 Flows by four clients,
  11 runs before and 21 after: 2.4 to 2.6 ms of the server's CPU per 1,000 Flows
  both times, and 270,000 to 314,000 Flows a second before against 274,000 to
  320,000 after, but for two runs of about 86,000. Those met a pause of the whole
  machine: 394 more runs, the two builds in turn, showed one every few minutes,
  in either build, and clients stood still before they had connected. One Flow
  claimed on a shard, at the median, with other partitions' Flows due before it:

  | Queued before it | Any partition | Only its partition | Prefers its partition |
  |---|---|---|---|
  | 0 | 0.7 us | 0.5 us | 0.7 us |
  | 10,000 | 0.3 us | 49 us | 0.8 us |
  | 100,000 | 0.3 us | 555 us | 0.8 us |
