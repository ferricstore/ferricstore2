# Preferred partitions and states on a claim

Status: preferred partitions approved on 22 Dec 2026 ("yes start"); ADR-050
decides them, and its bound on being passed over replaces the one sketched
here. Preferred states followed on 30 Dec 2026 (ADR-066), and on 31 Dec the worker
heartbeat, which says which partitions to prefer (ADR-067). This is the note as it was written on
19 Dec 2026, against v0.2.8 (main `c52c2c6b`).

## What it is

A claim that says what the worker would rather have, in order, and takes
anything else in its scope when none of that is due. One request, and a
waiting claim wakes for either.

The user's request, in short: ordered `prefer_partitions` and
`prefer_states` on `workflow.claim_due`, checked in the caller's order
first, with a fallback to any partition in the same request; with
`block_ms`, wake on a preferred or a fallback arrival.

The uses:

- A GPU worker keeps taking work for the model it has loaded, and swaps
  models only when that work runs out.
- An LLM worker keeps taking the partitions whose prompt cache it has warm.

## What exists today

- **A claim names one type and a scope.** `states` (any state but `running`
  when empty), and for partitions one of three: a list, the auto partitions
  only, or every partition (`ClaimFlows`,
  `crates/wf-application/src/commands/queue.rs`, lines 58 to 97).
- **Lists are filters, not an order.** On a shard, every queue that matches
  is merged: higher priority first, then due time (or lease deadline for a
  reclaim), then creation order
  (`crates/wf-node/src/supervision/shard/state/claim/select.rs`, lines 233
  to 289). The order in which the caller wrote states or partitions plays
  no part.
- **Across shards the node's router runs the claim.** It splits the limit
  by indexed counts, for at most four rounds, and when priorities are mixed
  it counts first and goes to the shards with the highest priority
  (`crates/wf-node/src/composition/claim.rs`).
- **A waiting claim parks with its scope** (any, auto, or listed
  partitions) and starts a new attempt when a Flow in scope arrives
  (`crates/wf-node/src/supervision/waiters/model.rs`).
- **Where partitions live.** A named partition hashes to one of 1,024 slots
  and so to one shard. A Flow created without one gets one of 256 auto
  buckets (`crates/wf-application/src/routing.rs`). The states of one
  partition are on one shard; two partitions may be on two.
- **Elixir honours no caller order either.** `partition_key` and
  `partition_keys` exclude each other (`claim_due_api.ex`, lines 1061 to
  1079), and listed keys are grouped by shard and taken from a rotating
  start shard (`router/part_07.ex`, lines 294 to 308).
- **So today a worker needs two requests:** a claim on its list that does
  not wait, then a waiting claim on every partition. While it waits on
  every partition it takes whatever arrives first, preferred or not.
- Push subscriptions carry the same claim body (ADR-037), so whatever a
  claim learns, a subscription learns too.
- Claims are decided before the log: the log holds a claim of a named Flow
  (`Operation::Claim`, `crates/wf-domain/src/workflow/command.rs`). A
  preference changes which Flow is named, not what is stored.

## Design sketch

**Two optional fields on a claim:** `prefer_partitions` and `prefer_states`,
each an ordered list with a small cap (16, say). The scope stays what it is
today: `states`, and listed, auto or every partition. A preferred entry
outside the scope is an error.

**Meaning.** The Flows in scope fall into ranks: those matching the first
preferred entry, then the second, and so on, then everything else. The
claim takes from the best rank that has due Flows, up to `limit`, and fills
what is left from the next ranks. Inside a rank the order is today's.

**Preference and priority.** Two rules are possible, and the claim should
say which:

- priority first, preference inside one priority. Urgent work is never
  held back, but a worker swaps models for one urgent Flow.
- preference first. The worker stays warm; urgent work for another model
  waits for a worker that prefers it, or for the bound below.

**A bound on being passed over.** A Flow nobody prefers could wait for as
long as preferred work keeps coming. `prefer_max_skip_ms` on the claim: a
Flow in scope that has been due for longer than that is taken as if it were
preferred first.

**On one shard.** The merge gets one more sort key, the rank of the queue,
only when a list is present. A claim without the fields takes today's path
unchanged.

**Across shards.** `prefer_partitions` names the shards to ask first; the
router asks them, then the rest for what is left of the limit. This reuses
the count-then-claim rounds that mixed priorities already use.
`prefer_states` alone has no such shortcut: every shard in scope counts by
rank first.

**Waiting.** The parked claim keeps the whole scope, so an arrival of
either kind wakes it, and the new attempt ranks again. No new waiter state.
A later option, `prefer_wait_ms`: with nothing preferred due, wait that
long for preferred work before taking other work. A GPU worker would rather
wait 200 ms than load another model.

**On the wire.** The general claim takes two more keys. The compact claim
body (tag `0x91`) has a fixed layout with a shape byte; the lists need a
new shape bit and a trailing section, so old clients are untouched.

## Pros

- One request instead of two, and the waiting claim no longer forgets the
  preference.
- Warm models and warm prompt caches without a scheduler outside the store.
- No stored-format change: the log still records a claim of a named Flow.
- It reuses what is there: the per-shard merge, the router's rounds, the
  waiters' scopes.
- Subscriptions get it through the shared claim body.
- It is a preference. Leases and fences still decide who owns a Flow.

## Cons and risks

- The claim path is the most tuned code in the node. A claim without the
  fields must cost nothing more, and that needs an A/B measurement.
- Preference across shards costs a count round before the claim round.
- Starvation of work nobody prefers, unless the bound is on by default.
- It meets every other ordering rule: priority, fairness across types,
  FIFO lanes, the reclaim ratio and governed limits. Each pairing needs a
  stated rule and a test.
- `prefer_states` is an odd fit. A state is a step of the workflow; putting
  the model in the state name multiplies states. A partition per model, or
  per cache bucket, is the natural key.
- Two workers that prefer the same partition race, as claims always do. The
  loser falls back.
- Five SDKs and both codecs.

## Open decisions

- Priority first or preference first as the default.
- Whether the starvation bound is on by default, and its value.
- `prefer_states` now, later, or not at all. An alternative is preference
  by an indexed attribute (`model=A`), which claims cannot select on today.
- Caps on the lists.
- Whether `prefer_wait_ms` belongs in the first version.

## Size

Medium. The per-shard rank is small; the router phase, the compact codec,
the SDKs and the measurements make it medium.
