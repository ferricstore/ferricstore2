# Claiming work

Workers take work by claiming it. A claim picks Flows of a type that are due,
marks them as held by the worker, and answers them. While a Flow is held no
other worker gets it. [The overview](README.md) says how to send a command.

| To | Use |
|---|---|
| take work that is due, or wait for some | [`FLOW.CLAIM_DUE`](#flowclaim_due) |
| take only work whose worker went away | [`FLOW.RECLAIM`](#flowreclaim) |
| hold on to work that takes long | [`FLOW.EXTEND_LEASE`](#flowextend_lease) |
| go on to the next step without letting go | [`FLOW.STEP_CONTINUE`](#flowstep_continue) |
| start a Flow and work on it yourself | [`FLOW.START_AND_CLAIM`](#flowstart_and_claim) |
| write down many Flows that are already done | [`FLOW.RUN_STEPS_MANY`](#flowrun_steps_many) |
| finish work and get more in one turn | [`FLOW.COMPLETE_AND_CLAIM`](#flowcomplete_and_claim) |
| have work sent to you | [`FLOW.PUSH.SUBSCRIBE`](#flowpushsubscribe) |

## Leases

A claim is a **lease**: it holds for `LEASE_MS`, 30 seconds unless you say
otherwise. The worker must finish, move, or
[extend](#flowextend_lease) the Flow before then. If it does not, because it
crashed or lost its network, the Flow is due again and the next claim takes it.
Nothing is lost and nobody has to notice the crash.

Two values prove that you hold a Flow. Give both back with every change:

- the **lease token** names this claim;
- the **fencing token** is a number that goes up with every claim. Pass it on to
  other systems you write to, and they can refuse a write from a worker that is
  behind.

A worker that was only slow, and comes back after its lease ran out, is
refused: `ERR stale flow lease`. So a Flow is *finished* once. The work itself
can be *done* twice, by the slow worker and by the next one, so make its effects
safe to repeat: use the Flow's id as the idempotency key of the payment or the
mail you send. [`FLOW.EFFECT.RESERVE`](governance.md#floweffectreserve) helps
with that.

```fs
> ["FLOW.CREATE", "job-1", "TYPE", "import"]
"OK"
> ["FLOW.CLAIM_DUE", "import", "WORKER", "w1", "LEASE_MS", 100, "RETURN", "jobs"]
[{"id": "job-1", "type": "import", "state": "running", "run_state": "queued",
  "partition_key": "__flow_auto__:63", "lease_token": "w1:1798149492928:1",
  "fencing_token": 1}]
# wait 300 ms: w1 is slow, and its lease runs out
> ["FLOW.CLAIM_DUE", "import", "WORKER", "w2", "RETURN", "jobs"]
[{"id": "job-1", "type": "import", "state": "running", "run_state": "queued",
  "partition_key": "__flow_auto__:63", "lease_token": "w2:1798149493239:2",
  "fencing_token": 2}]
> ["FLOW.COMPLETE", "job-1", "w1:1798149492928:1", "FENCING", 1]
{"error": {"code": "error", "message": "ERR stale flow lease", ...}}
> ["FLOW.COMPLETE", "job-1", "w2:1798149493239:2", "FENCING", 2]
"OK"
```

### A crashed Flow comes to any claim

`STATE` picks among the Flows that wait. A Flow whose lease ran out goes to the
next claim of its type, **whatever state that claim asks for**, so that work is
picked up again even in a state nobody asks for any more. Its `run_state` says
where it stood. Choose what to do by that, never by the state you asked for:

```fs
> ["FLOW.CREATE", "book-1", "TYPE", "shop", "STATE", "charge"]
"OK"
> ["FLOW.CLAIM_DUE", "shop", "STATE", "charge", "WORKER", "w1", "LEASE_MS", 100, "RETURN", "jobs"]
[{"id": "book-1", "type": "shop", "state": "running", "run_state": "charge",
  "partition_key": "__flow_auto__:47", "lease_token": "w1:1798149494101:1",
  "fencing_token": 1}]
# wait 300 ms: w1 crashed before it charged the card
> ["FLOW.CLAIM_DUE", "shop", "STATE", "ship", "RECLAIM_EXPIRED", "false", "WORKER", "w2", "RETURN", "jobs"]
[]
> ["FLOW.CLAIM_DUE", "shop", "STATE", "ship", "WORKER", "w2", "RETURN", "jobs"]
[{"id": "book-1", "type": "shop", "state": "running", "run_state": "charge",
  "partition_key": "__flow_auto__:47", "lease_token": "w2:1798149494412:2",
  "fencing_token": 2}]
```

`w2` asked for `ship` and got an order that is not paid. It charges the card, as
`run_state` says. A worker that can only ship gives the order back with
[`FLOW.RELEASE`](lifecycle.md#flowrelease), and the next claim for `charge` finds
it. Or it claims with `RECLAIM_EXPIRED false`, and another worker takes the
crashed Flows with [`FLOW.RECLAIM`](#flowreclaim).

## FLOW.CLAIM_DUE

Takes up to `LIMIT` Flows of a type that are due, highest priority first, and
the longest due first within a priority. This is the command a worker calls in
a loop.

```text
FLOW.CLAIM_DUE <type> WORKER <name> [STATE <state> ...] [LIMIT <n>] [LEASE_MS <ms>] [BLOCK <ms>] [option value ...]
```

**Which Flows**

| Option | Typed name | What it does | Default |
|---|---|---|---|
| | `type` | The type to work on. | required |
| `STATE` | `state`, `states` | Only waiting Flows in this state. Say it again for more. Flows whose lease ran out come [from every state](#a-crashed-flow-comes-to-any-claim). | every state |
| `PARTITION` | `partition_key` | Only this partition; `ANY` for all of them. | Flows made without a partition |
| `PARTITIONS` n key ... | `partition_keys` | Only these partitions. States times partitions may come to 64. | |
| `PRIORITY` | `priority` | Only this priority. | all |
| `PREFER_PARTITIONS` n key ... | `prefer_partitions` | Take from these first, best first, and from the others after. Up to 16. | none |
| `PREFER_STATES` n state ... | `prefer_states` | The same for states. With both, the partition counts first. Up to 16, and up to 64 when multiplied with the partitions. | none |
| `PREFER_WINDOW_MS` | `prefer_window_ms` | How long a Flow may be passed over for a preferred one. | 60,000 |
| `RECLAIM_EXPIRED` | `reclaim_expired` | Whether to take Flows whose lease ran out. | `true` |
| `RECLAIM_RATIO` | `reclaim_ratio` | How much of `LIMIT` goes to those first, in percent. | 25 |
| `FORK_GROUP`, `ARM` | `fork_group`, `fork_arm` | Only the Flows of one arm of a [fork](forks.md). | |

**How to hold them**

| Option | Typed name | What it does | Default |
|---|---|---|---|
| `WORKER` | `worker` | Your name, up to 256 bytes. Shown as `lease_owner`. | required |
| `LEASE_MS` | `lease_ms` | How long you hold them. Longer than the work usually takes. | 30,000 |
| `LIMIT` | `limit` | At most this many, up to 10,000. | 1 |
| `BLOCK` | `block_ms` | If there is nothing, wait this long for something. It answers as soon as there is. `0` waits without end. | do not wait |

**What to answer**

`RETURN` (`return`) picks the shape. The compact ones save bytes for busy
workers.

| `RETURN` | Each Flow is |
|---|---|
| `records` | the whole Flow with its payload, as [`FLOW.GET`](lifecycle.md#flowget) answers it. The default. |
| `jobs` | `{id, type, state, run_state, partition_key, lease_token, fencing_token}` |
| `jobs_compact` | `[id, partition_key, lease_token, fencing_token]` |
| `jobs_compact_state` | the same, and the state it was claimed from |
| `jobs_compact_attrs` | the same as `jobs_compact`, and its attributes |
| `jobs_compact_state_attrs` | the same as `jobs_compact`, the state and the attributes |

With `records`, the words `NOPAYLOAD`, `PAYLOAD MAXBYTES <n>`, `VALUE <name>` and
`VALUE_MAX_BYTES <n>` work as in [`FLOW.GET`](lifecycle.md#flowget).

**Answer:** a list, empty when nothing is due.

A worker's turn: claim, do the work, complete.

```fs
> ["FLOW.CREATE", "mail-1", "TYPE", "email", "PAYLOAD", "to ann@example.com"]
"OK"
> ["FLOW.CLAIM_DUE", "email", "WORKER", "mailer-1"]
[{"id": "mail-1", "priority": 0, "type": "email", "version": 2, "state": "running",
  "payload_ref": "f:{fa:194}:v:p:mail-1:1", "parent_flow_id": null,
  "root_flow_id": "mail-1", "correlation_id": null,
  "partition_key": "__flow_auto__:194", "retention_ttl_ms": 604800000,
  "history_hot_max_events": 0, "history_max_events": 100000, "ttl_ms": null,
  "fencing_token": 1, "lease_token": "mailer-1:1798149493253:1",
  "created_at_ms": 1798149493248, "updated_at_ms": 1798149493253,
  "next_run_at_ms": 1798149523253, "lease_deadline_ms": 1798149523253, "attempts": 0,
  "run_state": "queued", "lease_owner": "mailer-1", "terminal_retention_until_ms": null,
  "child_groups": {}, "parent_partition_key": null, "error_ref": null,
  "result_ref": null, "payload": "to ann@example.com", "payload_size": 18}]
> ["FLOW.COMPLETE", "mail-1", "mailer-1:1798149493253:1", "FENCING", 1, "RESULT", "sent"]
"OK"
> ["FLOW.CLAIM_DUE", "email", "WORKER", "mailer-1", "BLOCK", 50]
[]
```

In a loop, use a longer `BLOCK`, such as `5000`: the worker then waits at the
node and starts the moment work arrives, in place of asking again and again.

One state of a type, several at a time, in a short form:

```fs
> ["FLOW.CREATE_MANY", "tenant-a", "TYPE", "order", "STATE", "paid", "ITEMS", "o-1", "", "o-2", "", "o-3", ""]
"OK"
> ["FLOW.CLAIM_DUE", "order", "STATE", "paid", "PARTITION", "tenant-a",
   "WORKER", "packer-1", "LIMIT", 2, "RETURN", "jobs_compact"]
[["o-1", "tenant-a", "packer-1:1798149493321:1", 1],
 ["o-2", "tenant-a", "packer-1:1798149493321:1", 1]]
```

Flows made in a named partition are not in a claim that names none. Say the
partition, or `ANY`:

```fs
> ["FLOW.CLAIM_DUE", "order", "WORKER", "packer-1", "RETURN", "jobs_compact"]
[]
> ["FLOW.CLAIM_DUE", "order", "PARTITION", "ANY", "WORKER", "packer-1", "RETURN", "jobs_compact"]
[["o-3", "tenant-a", "packer-1:1798149493325:1", 1]]
```

A GPU worker that has model B loaded, and takes other work when there is none
for B:

```fs
> ["FLOW.CREATE", "r-1", "TYPE", "infer", "PARTITION", "model-a"]
"OK"
> ["FLOW.CREATE", "r-2", "TYPE", "infer", "PARTITION", "model-b"]
"OK"
> ["FLOW.CLAIM_DUE", "infer", "WORKER", "gpu-1", "PARTITION", "ANY",
   "PREFER_PARTITIONS", 1, "model-b", "RETURN", "jobs_compact"]
[["r-2", "model-b", "gpu-1:1798149493340:1", 1]]
```

A worker that serves every step of a comic page, and would rather draw, as its image
model is loaded:

```fs
> ["FLOW.CREATE", "page-1", "TYPE", "page", "STATE", "letter", "PARTITION", "book-7"]
"OK"
> ["FLOW.CREATE", "page-2", "TYPE", "page", "STATE", "draw", "PARTITION", "book-7"]
"OK"
> ["FLOW.CLAIM_DUE", "page", "WORKER", "artist-1", "PARTITION", "ANY",
   "PREFER_STATES", 1, "draw", "LIMIT", 2, "RETURN", "jobs_compact_state"]
[["page-2", "book-7", "artist-1:1798149493341:1", 1, "draw"],
 ["page-1", "book-7", "artist-1:1798149493341:1", 1, "letter"]]
```

`PRIORITY` counts before both. A Flow whose worker was lost is taken over whatever
state it was in, so a preferred state does not bring it forward; a preferred partition
does.

| Refusal | Why |
|---|---|
| `ERR flow worker is required` | No `WORKER`. |
| `ERR flow limit exceeds maximum 10000` | `LIMIT` is too high. |
| `GOVERNANCE_LIMIT_EXCEEDED` | The type's policy [caps how many run at once](governance.md#limits), and that many do. |
| `ERR too many blocked FLOW.CLAIM_DUE requests are waiting` | Too many claims wait at this node. Wait a little and ask again. |

## FLOW.RECLAIM

Takes only Flows whose lease ran out, never fresh work. `FLOW.CLAIM_DUE`
already takes those too, so most systems never need this. Use it for a worker
of its own that looks after what crashed workers left, for example to log it.

```text
FLOW.RECLAIM <type> WORKER <name> [LIMIT <n>] [LEASE_MS <ms>] [option value ...]
```

The options and the answer are [`FLOW.CLAIM_DUE`](#flowclaim_due)'s, but for the states:
it takes over Flows of every state, and prefers none.

```fs
> ["FLOW.CREATE_MANY", "site-a", "TYPE", "crawl", "ITEMS", "page-1", "", "page-2", ""]
"OK"
> ["FLOW.CLAIM_DUE", "crawl", "PARTITION", "site-a", "WORKER", "w1", "LEASE_MS", 100, "RETURN", "jobs"]
[{"id": "page-1", "type": "crawl", "state": "running", "run_state": "queued",
  "partition_key": "site-a", "lease_token": "w1:1798149493348:1", "fencing_token": 1}]
# wait 300 ms: w1 crashed
> ["FLOW.RECLAIM", "crawl", "PARTITION", "site-a", "WORKER", "janitor", "LIMIT", 10, "RETURN", "jobs"]
[{"id": "page-1", "type": "crawl", "state": "running", "run_state": "queued",
  "partition_key": "site-a", "lease_token": "janitor:1798149493657:2",
  "fencing_token": 2}]
```

The other page is still waiting and is not in the answer.

## FLOW.EXTEND_LEASE

Holds a Flow for longer. Call it now and then during long work, such as every
10 seconds with a lease of 30, so that a short lease finds a crash quickly and
long work still finishes. The workers of the TypeScript SDK do this for you, every
half lease. With Python, Go, Java and Elixir, call it from your handler, or take a
lease longer than your longest job.

```text
FLOW.EXTEND_LEASE <id> <lease token> FENCING <n> [LEASE_MS <ms>] [PARTITION <key>] [RETURN ok_on_success]
```

| Option | Typed name | What it does | Default |
|---|---|---|---|
| | `lease_token` | The token the claim gave you. | required |
| `FENCING` | `fencing_token` | The fencing token the claim gave you. | required |
| `LEASE_MS` | `lease_ms` | Hold it this long from now. | 30,000 |
| `PARTITION` | `partition_key` | Its partition. | none |
| `RETURN` | `return` | `ok_on_success` answers `OK` in place of the Flow. | the Flow |

**Answer:** the Flow, or `OK`. The tokens stay the same.

```fs
> ["FLOW.CREATE", "film-1", "TYPE", "encode"]
"OK"
> ["FLOW.CLAIM_DUE", "encode", "WORKER", "w1", "LEASE_MS", 5000, "RETURN", "jobs"]
[{"id": "film-1", "type": "encode", "state": "running", "run_state": "queued",
  "partition_key": "__flow_auto__:197", "lease_token": "w1:1798149493666:1",
  "fencing_token": 1}]
> ["FLOW.EXTEND_LEASE", "film-1", "w1:1798149493666:1", "FENCING", 1, "LEASE_MS", 60000, "RETURN", "ok_on_success"]
"OK"
```

`ERR stale flow lease` means the Flow is not yours any more: stop the work.

## FLOW.STEP_CONTINUE

Moves a Flow you hold to its next state and keeps holding it. Use it for work of
several steps that one worker does in a row: each step is written down, so if
the worker dies the next one starts at the step that was reached, not at the
beginning. (To let any worker take the next step, use
[`FLOW.TRANSITION`](lifecycle.md#flowtransition).)

This command has a typed form only.

| Typed name | What it does | Default |
|---|---|---|
| `id`, `partition_key` | The Flow. | `id` required |
| `lease_token`, `fencing_token` | From the claim, or from the last step's answer. | required |
| `from_state` | The step it is at: the Flow's `run_state`. | required |
| `to_state` | The next step. | required |
| `lease_ms` | Hold it this long from now. | 30,000 |
| `worker` | A new owner's name. | unchanged |
| `payload` | A new payload, such as what this step found. | unchanged |
| `return` | `jobs_compact` answers `[id, partition_key, lease_token, fencing_token]`. | the Flow |

It also takes the [shared changes](lifecycle.md#changes-every-command-can-make).

**Answer:** the Flow with **new tokens**. Use those from here on.

```fs
> ["FLOW.CREATE", "report-1", "TYPE", "report", "STATE", "collect"]
"OK"
> ["FLOW.CLAIM_DUE", "report", "WORKER", "w1", "RETURN", "jobs"]
[{"id": "report-1", "type": "report", "state": "running", "run_state": "collect",
  "partition_key": "__flow_auto__:213", "lease_token": "w1:1798149493685:1",
  "fencing_token": 1}]
> {"command": "FLOW.STEP_CONTINUE", "opcode": 546,
   "payload": {"id": "report-1", "lease_token": "w1:1798149493685:1", "fencing_token": 1,
               "from_state": "collect", "to_state": "render", "payload": "412 rows"}}
{"id": "report-1", "state": "running", "run_state": "render",
 "lease_token": "w1:1798149493690:2", "fencing_token": 2, ...}
> ["FLOW.COMPLETE", "report-1", "w1:1798149493690:2", "FENCING", 2, "RESULT", "report.pdf"]
"OK"
```

## FLOW.START_AND_CLAIM

Makes a Flow that you already hold. Use it when the work starts where it is
asked for, such as an agent's run or a request handler, and you still want its
steps on record and another worker to pick it up if you crash. It saves the
claim's round trip.

This command has a typed form only.

| Typed name | What it does | Default |
|---|---|---|
| `id`, `type` | As in [`FLOW.CREATE`](lifecycle.md#flowcreate). | required |
| `initial_state` | The first step. If the lease runs out, the Flow is due in this state. | required |
| `worker` | Your name. | required |
| `lease_ms` | How long you hold it. | 30,000 |
| `partition_key`, `payload`, `payload_ref`, `priority`, `attributes`, `state_meta`, `values`, `correlation_id`, `parent_flow_id`, `root_flow_id`, `max_active_ms`, `retention_ttl_ms`, `history_max_events`, `history_hot_max_events` | As in `FLOW.CREATE`. | as there |

**Answer:** the Flow, with its tokens.

```fs
> {"command": "FLOW.START_AND_CLAIM", "opcode": 547,
   "payload": {"id": "chat-1", "type": "agent", "initial_state": "plan",
               "worker": "agent-7", "payload": "Book me a table"}}
{"id": "chat-1", "state": "running", "run_state": "plan", "lease_owner": "agent-7",
 "lease_token": "agent-7:1798149493702:1", "fencing_token": 1, ...}
> ["FLOW.COMPLETE", "chat-1", "agent-7:1798149493702:1", "FENCING", 1, "RESULT", "table for two at 8"]
"OK"
```

## FLOW.RUN_STEPS_MANY

Makes Flows, takes each through its steps and completes it, all in one request.
Nothing works on them in between: use it to load finished work with its history,
or to measure a node, not to run anything.

This command has a typed form only.

| Typed name | What it does | Default |
|---|---|---|
| `type`, `worker` | As in the commands above. | required |
| `states` | The steps, in order. | this or `steps` |
| `steps` | A number up to 1,000: steps named `step_1`, `step_2` and so on. | this or `states` |
| `items` | `{"id": ..., "partition_key": ...}` for each Flow. The partition goes here, not beside `items`. Up to 100,000 items, and up to 100,000 items times steps. | required |
| `payload`, `result` | The same for every Flow. | none |
| `lease_ms`, `retention_ttl_ms` | As above. | |

**Answer:** `OK`.

```fs
> {"command": "FLOW.RUN_STEPS_MANY", "opcode": 548,
   "payload": {"type": "etl", "worker": "import", "states": ["extract", "load"], "result": "ok",
               "items": [{"id": "day-1", "partition_key": "2026"}, {"id": "day-2", "partition_key": "2026"}]}}
"OK"
> ["FLOW.GET", "day-1", "PARTITION", "2026", "PAYLOAD"]
{"id": "day-1", "state": "completed", "run_state": "load", "version": 3, "result": "ok",
 ...}
```

## FLOW.WORKER_HEARTBEAT

Says that a worker lives, and answers which partitions it should take from first.
Use it when workers keep something warm for a partition, such as a loaded model
or a full cache, and you do not want to say by hand which worker has which. The
workers of a **pool** send it; the node shares their partitions out. When a
worker goes, the others take over its partitions and nothing else moves.

```text
FLOW.WORKER_HEARTBEAT <pool> <worker> [TTL <ms>] PARTITIONS <n> <partition> ...
```

| Option | Typed name | What it does | Default |
|---|---|---|---|
| | `pool` | The workers that share partitions. The type they work on is a good name. | required |
| | `worker` | Your name, one of its own in the pool. | required |
| `PARTITIONS` n key ... | `partition_keys` | The partitions you could take from, up to 1,024. You are given some of these and no others. | required |
| `TTL` | `ttl_ms` | How long you count as living without another heartbeat, from 1,000 to 600,000. | 30,000 |

**Answer:**

| Field | What it says |
|---|---|
| `assigned_partitions` | Your own partitions now, in the order you named them. |
| `workers` | How many workers live in the pool. |
| `epoch` | Another number whenever a worker came, went or named other partitions. `0` while the pool has nobody. |
| `settling` | `true` while the node may not have heard of every worker, just after it started or began to lead its group. Keep the partitions you had; if you had none, take these. |

```fs
> ["FLOW.WORKER_HEARTBEAT", "render", "gpu-1", "PARTITIONS", 4, "anime", "photo", "comic", "sketch"]
{"assigned_partitions": ["anime", "photo", "comic", "sketch"], "epoch": 1798149493702,
 "workers": 1, ...}
> ["FLOW.WORKER_HEARTBEAT", "render", "gpu-2", "PARTITIONS", 4, "anime", "photo", "comic", "sketch"]
{"assigned_partitions": ["sketch"], "epoch": 1798149493704, "workers": 2, ...}
> ["FLOW.WORKER_HEARTBEAT", "render", "gpu-1", "PARTITIONS", 4, "anime", "photo", "comic", "sketch"]
{"assigned_partitions": ["anime", "photo", "comic"], "epoch": 1798149493704, "workers": 2, ...}
```

Name them in your next claim with [`PREFER_PARTITIONS`](#flowclaim_due), up to 16.
You still get work from the others when your own have none, so no Flow waits for
a worker that is busy or gone:

```fs
> ["FLOW.CREATE", "page-7", "TYPE", "render", "PARTITION", "photo"]
"OK"
> ["FLOW.CLAIM_DUE", "render", "WORKER", "gpu-1", "PARTITION", "ANY",
   "PREFER_PARTITIONS", 3, "anime", "photo", "comic", "RETURN", "jobs_compact"]
[["page-7", "photo", "gpu-1:1798149493710:1", 1]]
```

Good to know:

- Send it again after a third of `TTL`, on any connection. A closed connection does
  not end a worker; only time or `FLOW.WORKER_LEAVE` does.
- Take over what an answer gives you whenever it is not `settling`, also when its `epoch`
  is the one you know: that a node has settled is no change of the pool.
- The split is by chance, as the three and one above show. The more partitions there
  are for each worker, the more even it is; with as many as workers, some get none.
- It is advice and no lock. Any worker may claim from any partition, and a lease
  still says who holds a Flow.
- The node keeps the list in memory, up to 16,384 workers. In a group, ask the
  member that leads, as for a claim.
- Whoever may claim may send it. The pool's name and the partitions must fit the
  user's keys: one with `~acme:*` names its pools `acme:...`. Keys are what divides
  pools between tenants. A temporary login's `TYPE` does not: it may send a heartbeat
  to any pool its keys allow.

### FLOW.WORKER_LEAVE

Says that a worker stops. Its partitions go to the others at once, and not when its
time is up. Send it on a clean stop, after you have
[released](lifecycle.md#flowrelease) or finished what you hold.

```text
FLOW.WORKER_LEAVE <pool> <worker>
```

**Answer:** `OK`, also when the node does not know the worker.

```fs
> ["FLOW.WORKER_LEAVE", "render", "gpu-2"]
"OK"
```

### FLOW.WORKERS

Lists the workers that live in a pool, by name. Whoever may run `FLOW.INFO` may
run it, so a temporary login with a `TYPE` may not.

```text
FLOW.WORKERS <pool> [LIMIT <n>]
```

`LIMIT` (`limit`) is 100 when you do not say it, and at most 1,000.

**Answer:** `count`, all that live; `epoch` and `settling` as above; and of each
worker its name (`worker`), for how long it still counts as living
(`expires_in_ms`) and how many partitions are its own (`assigned`).

```fs
> ["FLOW.WORKERS", "render"]
{"count": 1, "workers": [{"worker": "gpu-1", "assigned": 4, ...}], ...}
```

## Commands the SDKs send

These save round trips for busy workers. They have a compact binary form on the
native port only, so there is nothing to type: an SDK's worker uses them when
the node says it can.

### FLOW.COMPLETE_AND_CLAIM

Completes the Flows of the last claim and claims the next ones in one turn. It
does what [`FLOW.COMPLETE_MANY`](lifecycle.md#flowcomplete_many) and then
`FLOW.CLAIM_DUE` do, with one answer that has both parts. If completing one
Flow is refused, the others are completed, as the workers of the SDKs ask with
`INDEPENDENT`; without that the Flows go together, as in `FLOW.COMPLETE_MANY`.
The claim runs either way.
[ADR-036](../adr/036-flow-complete-and-claim.md) has its bytes.

### FLOW.PUSH.SUBSCRIBE

Asks the node to send work as it becomes due, in place of asking for it. The
worker says what it wants, as in `FLOW.CLAIM_DUE`, and gives **credits**: how
many Flows it can take now. The node leases Flows and sends them until the
credits are used up. A connection can have 64 subscriptions, a batch up to
10,000 Flows and a subscription up to 100,000 credits.
[ADR-037](../adr/037-flow-push-delivery.md) has its bytes.

### FLOW.PUSH.CREDIT

Gives a subscription more credits, usually as many as the worker has just
finished. A worker that stops giving credits stops getting work: this is how it
keeps from being flooded.

### FLOW.PUSH.UNSUBSCRIBE

Ends a subscription. Flows that were already sent stay leased: finish them, or
[release](lifecycle.md#flowrelease) them.
