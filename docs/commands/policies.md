# Policies

A policy says how all Flows of a type behave: how often to retry and how long to
wait, how long to keep them once they end, whether they run one at a time, and
how many may run at once. Set it once, when you deploy, and leave those options
out of every other command. [The overview](README.md) says how to send a
command.

| To | Use |
|---|---|
| say how a type behaves | [`FLOW.POLICY.SET`](#flowpolicyset) |
| see what holds now | [`FLOW.POLICY.GET`](#flowpolicyget) |

A type without a policy has the defaults below. A Flow's own option, such as
`RETENTION_TTL_MS` on [`FLOW.CREATE`](lifecycle.md#flowcreate), wins over its
type's policy.

## FLOW.POLICY.SET

Sets the policy of a type. What you do not name stays as it is, or goes back to
its default with `REPLACE true`.

```text
FLOW.POLICY.SET <type> [option value ...] [STATE <state> [option value ...]] ...
```

Options after `STATE <state>` hold for that state only, up to the next `STATE`.

**How failures are retried** (for the type, or for a state)

| Option | Typed name | What it does | Default |
|---|---|---|---|
| `MAX_RETRIES` | `retry.max_retries` | How many times [`FLOW.RETRY`](lifecycle.md#flowretry) tries again, 0 to 1,000. | 3 |
| `BACKOFF` | `retry.backoff.kind` | How the wait grows: `none`, `fixed`, `linear` or `exponential`. | `exponential` |
| `BASE_MS` | `retry.backoff.base_ms` | The first wait. | 1,000 |
| `MAX_MS` | `retry.backoff.max_ms` | The longest wait. | 30,000 |
| `JITTER_PCT` | `retry.backoff.jitter_pct` | How much to vary each wait, 0 to 100 percent, so that many Flows that failed together do not all come back together. | 20 |
| `EXHAUSTED_TO` | `retry.exhausted_to` | The state a Flow goes to when its retries are used up. A state of your own keeps it from ending. | `failed` |

**How long they live**

| Option | Typed name | What it does | Default |
|---|---|---|---|
| `RETENTION_TTL_MS` | `retention.ttl_ms` | How long to keep a Flow after it ends, up to a year. | 7 days |
| `HISTORY_MAX_EVENTS` | `retention.history_max_events` | How many events of its history to keep, up to 1,000,000. The values they name are kept with them, [those replaced since too](values-and-signals.md#how-long-a-replaced-value-stays). For Flows made from then on: one that is there already keeps the number it was made with. | 100,000 |
| `ARCHIVE` | `archive` | Keep finished Flows in S3 when their retention ends, in this class of [the archive](archive.md); `NONE` (typed: `null`) for no longer. The class is one of those the node was started with. For the type only. | not kept |
| `MAX_ACTIVE_MS` | `max_active_ms` | Give up on a Flow this long after it was made, or `infinity`. For the type only. | no limit |
| `MAX_RELEASES` | `max_releases` | How many times a Flow may be [handed back](lifecycle.md#flowrelease) before a release counts as a retry. For the type only. | 100 |

In the typed form, `retention` stands beside `retry`, for the type or inside
`states.<state>`. The names a Flow is made with, `retention_ttl_ms` and
`history_max_events`, work there too; what `retention` says wins over them.

**In what order they run** (for a state)

| Option | Typed name | What it does | Default |
|---|---|---|---|
| `MODE` | `states.<state>.mode` | `parallel`: any Flow that is due. `fifo`: one at a time in each partition, oldest first. The next one waits until the one before has left the state, retries included. | `parallel` |

A `fifo` state is for work that must stay in order, such as the messages of one
conversation: put the conversation in the partition. Flows in it need a named
partition and cannot have a priority.

**What can be looked up**

| Option | Typed name | What it does | Default |
|---|---|---|---|
| `INDEXED_ATTRIBUTES` | `indexed_attributes` | Up to 3 attribute names, with commas between them. [`FLOW.ATTRIBUTES`](reading.md#flowattributes) and [`FLOW.ATTRIBUTE_VALUES`](reading.md#flowattribute_values) list these, and [`FLOW.STATS`](reading.md#flowstats) counts them over all states. [`FLOW.QUERY`](../flow-query.md) filters by any attribute without this. | none |
| `INDEXED_STATE_META` | `indexed_state_meta` | One name of the state's facts, kept in the policy and shown with it. `FLOW.QUERY` filters by any of them without this. | none |

**How to change it safely**

| Option | Typed name | What it does | Default |
|---|---|---|---|
| `REPLACE` | `replace` | `true` puts everything you do not name back to its default. | `false` |
| `EXPECTED_GENERATION` | `expected_generation` | Only if the policy's `generation` is still this, so two deploys cannot overwrite each other. `0`: only if there is none. | not checked |

**Governance** (typed form, for a state): `states.<state>.governance` can cap how
many Flows run at once. See [Governance](governance.md#limits).

**Answer:** the policy as it now is, with its `generation`, which goes up with
every change.

Try a payment five times, waiting 2, 4, 8 seconds and so on; then leave it for a
person in place of failing it; keep finished ones for a day:

```fs
> ["FLOW.POLICY.SET", "payment", "MAX_RETRIES", 5, "BACKOFF", "exponential", "BASE_MS", 2000,
   "MAX_MS", 60000, "EXHAUSTED_TO", "needs_help", "RETENTION_TTL_MS", 86400000]
{"type": "payment", "generation": 1, "version": null, "max_active_ms": null,
 "retry": {"max_retries": 5,
   "backoff": {"kind": "exponential", "base_ms": 2000, "max_ms": 60000, "jitter_pct": 20},
   "exhausted_to": "needs_help"},
 "retention": {"ttl_ms": 86400000, "history_max_events": 100000},
 "indexed_attributes": [], "indexed_state_meta": null, "governance": null, "states": {}}
> ["FLOW.CREATE", "pay-1", "TYPE", "payment"]
"OK"
> ["FLOW.GET", "pay-1"]
{"id": "pay-1", "retention_ttl_ms": 86400000, ...}
```

Here it is with no retries, so that the first failure goes to `needs_help`:

```fs
> ["FLOW.POLICY.SET", "payment", "MAX_RETRIES", 0]
{"type": "payment", "generation": 2,
 "retry": {"max_retries": 0,
   "backoff": {"kind": "exponential", "base_ms": 2000, "max_ms": 60000, "jitter_pct": 20},
   "exhausted_to": "needs_help"},
 ...}
> ["FLOW.CLAIM_DUE", "payment", "WORKER", "w1", "RETURN", "jobs_compact"]
[["pay-1", "__flow_auto__:190", "w1:1798150651777:1", 1]]
> ["FLOW.RETRY", "pay-1", "w1:1798150651777:1", "FENCING", 1, "ERROR", "card declined"]
"OK"
> ["FLOW.GET", "pay-1", "PAYLOAD"]
{"id": "pay-1", "state": "needs_help", "error": "card declined", ...}
```

One message at a time for each conversation, in the order they came:

```fs
> ["FLOW.POLICY.SET", "message", "STATE", "queued", "MODE", "fifo"]
{"type": "message", "generation": 1, ...}
> ["FLOW.CREATE_MANY", "chat-7", "TYPE", "message", "ITEMS", "m-1", "hi", "m-2", "are you there?"]
"OK"
> ["FLOW.CLAIM_DUE", "message", "PARTITION", "chat-7", "WORKER", "w1", "LIMIT", 10, "RETURN", "jobs_compact"]
[["m-1", "chat-7", "w1:1798150651825:1", 1]]
> ["FLOW.CLAIM_DUE", "message", "PARTITION", "chat-7", "WORKER", "w2", "LIMIT", 10, "RETURN", "jobs_compact"]
[]
> ["FLOW.COMPLETE", "m-1", "w1:1798150651825:1", "FENCING", 1, "PARTITION", "chat-7"]
"OK"
> ["FLOW.CLAIM_DUE", "message", "PARTITION", "chat-7", "WORKER", "w2", "LIMIT", 10, "RETURN", "jobs_compact"]
[["m-2", "chat-7", "w2:1798150651835:1", 1]]
```

The second claim got nothing because `m-1` was still being worked on.

A deploy that must not undo a newer one, in the typed form:

```fs
> {"command": "FLOW.POLICY.SET", "opcode": 542,
   "payload": {"type": "payment", "expected_generation": 1, "retry": {"max_retries": 4}}}
{"error": {"code": "error", "message": "ERR stale flow policy generation", ...}}
> {"command": "FLOW.POLICY.SET", "opcode": 542,
   "payload": {"type": "payment", "expected_generation": 2, "retry": {"max_retries": 4}}}
{"type": "payment", "generation": 3, ...}
```

| Refusal | Why |
|---|---|
| `ERR stale flow policy generation` | Somebody changed it since. Read it again. |
| `ERR flow policy has no option <name>` | A policy has no option of that name, or not for a state. Look for a typing error; nothing was set. |
| `ERR this node has no archive class '<name>'; it has: ...` | The node was started with other classes. |
| `ERR this node has no archive: ...` | The node was started without [an archive](archive.md). |
| `ERR flow priority is not supported for fifo state` | A Flow with a priority in a `fifo` state. |
| `ERR flow partition_key is required for fifo state` | A Flow without a partition in a `fifo` state. |

## FLOW.POLICY.GET

Reads the policy of a type, defaults included: what a new Flow of the type gets.

```text
FLOW.POLICY.GET <type> [STATE <state>]
```

| Option | Typed name | What it does | Default |
|---|---|---|---|
| `STATE` | `state` | Only what holds in this state. | the whole policy |

**Answer:** the policy. `generation` is `0` for a type nobody set one for.

```fs
> ["FLOW.POLICY.GET", "never-set"]
{"type": "never-set", "generation": 0, "version": null, "max_active_ms": null,
 "retry": {"max_retries": 3,
   "backoff": {"kind": "exponential", "base_ms": 1000, "max_ms": 30000, "jitter_pct": 20},
   "exhausted_to": "failed"},
 "retention": {"ttl_ms": 604800000, "history_max_events": 100000},
 "indexed_attributes": [], "indexed_state_meta": null, "governance": null, "states": {}}
> ["FLOW.POLICY.GET", "message", "STATE", "queued"]
{"type": "message", "state": "queued", "generation": 1, "version": null, "mode": "fifo",
 "max_active_ms": null,
 "retry": {"max_retries": 3,
   "backoff": {"kind": "exponential", "base_ms": 1000, "max_ms": 30000, "jitter_pct": 20},
   "exhausted_to": "failed"},
 "retention": {"ttl_ms": 604800000, "history_max_events": 100000},
 "indexed_attributes": [], "indexed_state_meta": null, "governance": null}
```
