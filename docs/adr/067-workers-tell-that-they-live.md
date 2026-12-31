# ADR-067: Workers tell that they live, and learn which partitions to prefer

Status: accepted (2026-12-31). The user's "do all of those", said of preferred states, the
worker heartbeat and the archive of finished Flows. Builds on
[ADR-050](050-a-claim-names-partitions-it-prefers.md). Nothing is stored and no format changes.
Design and review are solo; the user has another agent review the code before it is merged.

## Context

A worker keeps a model loaded or a cache warm for some partitions. By ADR-050 it says on each
claim which partitions it would rather take from. What it cannot know is which ones to say: that depends on who else
is there. With a fixed split, a worker that goes leaves its partitions cold, and one that comes
gets none. So each fleet needs a coordinator beside the node, to do what the node could:
it leads all claims, so every worker talks to it anyway.

What the code gives, at `41bb48f9`:

- **The node knows no workers.** A claim's `worker` is kept in the lease of what it took and nowhere else.
- **No keys that expire.** General key-value storage is out of scope, so workers cannot keep a list
  of themselves here, as they could in a store that has them.
- **A preference is only that.** Whoever prefers wrongly still gets work, and leases and fences decide who
  owns a Flow. So an assignment may be late or wrong for a while and cost warmth, never correctness.
- A claim prefers up to 16 partitions.

## Decision

1. **`FLOW.WORKER_HEARTBEAT pool worker ttl_ms partition_keys`.** A worker says that it lives for the next `ttl_ms`
   (1 s to 10 min; 30 s when it does not say) and which partitions it could take from, up to 1,024. It sends
   it again well before the time is up: at a third of it. The answer:

   | Field | |
   |---|---|
   | `assigned_partitions` | Those of its `partition_keys` that are its own now, in its order |
   | `workers` | How many live in the pool |
   | `epoch` | A number that grows whenever a worker comes, goes, or names other partitions |
   | `settling` | Whether the node may not have heard of all of them yet (decision 5) |

2. **A partition goes to one of the live workers that named it: the one whose name with the partition's
   hashes highest** (rendezvous hashing). When a worker goes, only its own
   partitions move, each to the next in line. When one comes, it takes its share and nothing else moves. The
   hash is written down here and pinned by tests, as every member of a group must give the same answer:
   FNV-1a of each name, 64 bits; `mix(worker + mix(partition))`, with the finalizer of SplitMix64;
   the greater name on a tie.
3. **The workers name the partitions; the pool declares nothing.** There is no number of buckets to agree on. A
   worker that cannot serve a partition does not name it and is not given it. While a fleet moves from one list to another, each
   partition goes to a worker that knows it. And the answer is always a part of what was asked, so
   it fits the claim's own `partition_keys`, and tells nobody a name.
4. **The list of workers is in the memory of the member that leads.** Nothing is logged. A
   heartbeat is refused by a member that does not lead, as a claim is, and the client goes to the one that does.
5. **After a start or a change of leader the list is empty, and the node says so with `settling`**: until it
   has led for the longest `ttl_ms` it heard in the pool, or 30 s while the pool is empty. By then every worker of before has come
   back or is gone. Only one that said a longer time than all who came back may still come later, and is a new worker then.
   Meanwhile a worker keeps the partitions it had; one that had none takes those of the answer. The assignment depends on nothing but the names, so when all are
   back each has what it had before.
6. **`FLOW.WORKER_LEAVE pool worker`**, for a clean stop: its partitions move at once and not when its time is up. It
   answers `OK` also when the worker is not there.
7. **A closed connection does not end a worker.** A break of a second would move its
   partitions away and back, and over HTTP a connection says nothing about a worker.
8. **`FLOW.WORKERS pool`** lists who lives: name, how long it still has, and how many partitions are its own. Up to
   `limit` of them by name, 100 when it is not said and 1,000 at most, with the count of all. It is how an operator sees who gets what.
9. **Rights.** A pool is a key, as a partition is: a user limited to `tenant-a:*` names its pools so. The
   partitions of a heartbeat are keys too. The first two commands need the right to run `FLOW.CLAIM_DUE`, the
   third that of `FLOW.INFO`; they have no names of their own in the rules, so no older member meets a rule it does not know (ADR-047).
   A temporary login of some types may send the first two: a worker tells of itself and acts on no Flow. It may not list,
   as it may not run `FLOW.INFO`. Keys divide pools between tenants; types do not, as a pool has none.
10. **Bounds**: 16,384 workers and 262,144 named partitions, all pools together. Past them a new worker is refused
    and those that live go on. A worker whose time is up makes room.
11. **On the wire**: opcodes `0x0263`, `0x0264` and `0x0265`; text forms
    `FLOW.WORKER_HEARTBEAT <pool> <worker> [TTL <ms>] PARTITIONS <n> <p1> .. <pn>`, `FLOW.WORKER_LEAVE <pool> <worker>` and
    `FLOW.WORKERS <pool> [LIMIT <n>]`; capability `worker_heartbeat: true`.

It is not ownership, as a consumer group has: any worker may still claim any partition, and does when its own have nothing.

## Rejected

- *The list in the log.* It would survive a change of leader, and every worker that comes or goes would be a write and a new
  record. What it buys is one `ttl_ms` without `settling`, in which the workers keep what they have anyway.
- *The pool declares `n` buckets, named `0` to `n - 1`.* My first idea in the note. All workers and all who create
  Flows must know the same `n`, and a rolling change of it has two at once. A worker can still name buckets.
- *The node divides the partitions that hold Flows now.* The set would move as work comes and goes, and with it the assignment.
- *The answer lists the workers, and the SDK computes.* The hash rule would live in five SDKs.
- *An even split.* The hash gives each partition to a random worker, so with few partitions a worker may get none
  while another gets several. An even split needs to know who had what, which a new leader
  does not, or moves more when somebody goes. Naming several partitions for each worker evens it out.
- *A weight per worker*, for one with more GPUs. Not asked for. It fits the same hash later.
- *Workers known by their open push subscriptions.* A worker that claims has none.

## Review (solo, before the code)

- **What does it cost those who do not use it?** Nothing: claims do not look at the list.
- **What does a heartbeat cost?** It takes one lock, looks up its partitions and answers. No disk, no shard.
  Coming or going costs a step per named partition, not one per worker of the pool: each partition keeps those who named it in the order of
  their hashes.
- **Who can break it for others?** One with the right to claim from the pool's partitions. It can come under many names and
  draw partitions to itself; it costs the others warmth. It could take the Flows as well.
- **A worker whose clock is wrong?** Its clock is not asked. Time is the node's, by a clock that does not jump.
- **Two workers of one name** are one worker. The last list counts.
- **`epoch` over a change of leader.** It is the time of the last change in ms, or one more than the last one. It
  grows as long as the members' clocks agree. A worker compares it for being the same and nothing else.
- **What if the leader is cut off?** It may answer until it notices, as with any answer that is not stored. The new
  leader settles.
- **A leader that follows and leads again** starts with an empty list, so nobody who left meanwhile is still there. It
  empties the list as it stops leading, so a follower keeps no memory of it, and again as it begins to lead. Both are one step
  with the change itself, under the list's lock.

## Checked

On 31 Dec 2026, macOS (Apple M4 Max), Rust 1.99.0.

**Tests that failed before the code was there**, 24 of them:

- the commands as maps and as text, what is refused, the answers, the keys and rights of each, and the hash, pinned to values
  written down here (11);
- who lives and what is whose: a partition goes only to one that named it, pools apart, a worker's time, leaving, the epoch, the
  same split on any node, the bounds, and 40 random runs against a search through all workers (12);
- a member that leads again has heard of nobody. Without the reset it still told those of before (1).

Written with the code or after it: a worker that prefers what it was given claims it first; in a group of three a
follower refuses, and the next leader settles and comes to the same split; opcodes, text forms, the
capability, and a user who is limited to some keys or types, over a connection.

**After the first review** by another agent, each with a test that failed first (7):

- `FLOW.WORKERS` told a temporary login of some types who works in a pool, though it may not run `FLOW.INFO`;
- a node that stopped leading kept the workers it had heard of in memory;
- the end of one worker looked at all others, and a short list at every partition of the pool: 11.8 s and 89 s for what the two
  tests do, now 0.1 s and 0.4 s in the same build. Each worker's end is in one ordered list, and how many partitions are its own is counted as
  others come and go;
- the text form of a heartbeat took options that are for reads, and other commands took `pool` for a known option.

The review also asked whether the list could be emptied late, after the node began to lead and heard of some. The group's
order does not allow it, but it was not said where the list is, so it is now emptied under its lock in the same step.

**After it**: all tests of the workspace, 4,639, and the documentation's examples.

**Cost**, release build, on a machine with other work:

| A pool of | Another heartbeat | A worker comes | A list of 100 | All end at once |
|---|---|---|---|---|
| 10 workers, 16 partitions each | 0.7 us | 2 us | 0.2 us | 0.1 ms |
| 256 workers, 1,024 each (the most named) | 44 us | 212 us | 2 us | 27 ms |
| 16,384 workers, 16 each (the most) | 0.7 us | 3 us | 2 us | 37 ms |

So the most that is kept, each heard every 10 s, takes the lock for about 0.1% of the time. Only these three commands take it.

## New files

- `wf-application`: `flow/workers.rs`, the three commands read and answered; `flow/workers/rank.rs`, the hash;
  `flow/client_time.rs`, the client's clock, moved out of a file at its limit.
- `wf-node`: `supervision/workers.rs`, the list behind its lock and its clock; `supervision/workers/listed.rs`, all pools
  of a node, its bounds and whose time is up; `supervision/workers/pool.rs`, who lives in one pool and which partitions are whose.
- Tests: `wf-application` `flow/workers/tests.rs` and `tests/{keys,text}.rs`; `wf-node` `workers/listed/tests.rs`,
  `tests/{bounds,model}.rs` and `tests/queue_node/workers.rs`; `wf-api-tcp` `tests/session/auth/workers.rs`.
