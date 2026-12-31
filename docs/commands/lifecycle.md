# Creating, changing and finishing Flows

A Flow is one piece of work with an id, a type and a state: an order to ship,
an email to send, a document to index. These commands make Flows, move them and
end them. To *take* work, see [Claiming work](claiming.md). For how to send a
command, and the rules every command shares, see [the overview](README.md).

| To | Use |
|---|---|
| start one piece of work | [`FLOW.CREATE`](#flowcreate) |
| start many | [`FLOW.CREATE_MANY`](#flowcreate_many) |
| read one | [`FLOW.GET`](#flowget) |
| move one to its next state | [`FLOW.TRANSITION`](#flowtransition) |
| say it is done | [`FLOW.COMPLETE`](#flowcomplete) |
| say it went wrong, and try again later | [`FLOW.RETRY`](#flowretry) |
| hand it back untouched | [`FLOW.RELEASE`](#flowrelease) |
| say it went wrong for good | [`FLOW.FAIL`](#flowfail) |
| stop it because nobody wants it any more | [`FLOW.CANCEL`](#flowcancel) |
| do any of these to many at once | [the `_MANY` commands](#the-_many-commands) |

## FLOW.CREATE

Starts a Flow. Use it wherever you would put a message on a queue or a row in a
jobs table: the Flow is stored before the answer comes back, and a worker that
claims its type finds it.

```text
FLOW.CREATE <id> TYPE <type> [STATE <state>] [PAYLOAD <bytes>] [option value ...]
```

| Option | Typed name | What it does | Default |
|---|---|---|---|
| | `id` | The Flow's name, up to 256 bytes. Choose one that means something (`order-1042`): creating it twice is then refused, not done twice. | required |
| `TYPE` | `type` | What kind of work it is. Workers claim by type. Up to 128 bytes. | required |
| `STATE` | `state` | The state it starts in, up to 64 bytes. Not `running`, which only a claim gives. | `queued` |
| `PAYLOAD` | `payload` | The work's input, as bytes: JSON, or anything else. | none |
| `PAYLOAD_REF` | `payload_ref` | In place of a payload: the reference of a [shared value](values-and-signals.md#flowvalueput). | none |
| `PARTITION` | `partition_key` | The group it belongs to, such as a tenant. Give the same one in every later command about this Flow. | chosen from the id |
| `RUN_AT` | `run_at_ms` | Not to be claimed before this time, in milliseconds since 1970. | now |
| `PRIORITY` | `priority` | `0`, `1` or `2`. Higher is claimed first. | `0` |
| `ATTRIBUTE` name value | `attributes` | Facts to filter by, such as `region` `eu`. Up to 16. | none |
| `STATE_META` name value | `state_meta` | Facts about the state it is in. | none |
| | `values`, `value_refs` | [Named values](values-and-signals.md) beside the payload. Typed form only. | none |
| `CORRELATION_ID` | `correlation_id` | An id of your own that ties it to a request or a trace. Up to 256 bytes. | none |
| `PARENT_FLOW_ID`, `ROOT_FLOW_ID` | `parent_flow_id`, `root_flow_id` | Notes of where it came from. They tie nothing together: for children that report back, use [`FLOW.SPAWN_CHILDREN`](children.md). | none, its own id |
| `IDEMPOTENT` | `idempotent` | `true` answers `OK` when the same Flow is already there with the same content, so a retried request is safe. | `false` |
| `MAX_ACTIVE_MS` | `max_active_ms` | Give up on it this long after it was made: no change is taken any more, and it ends as `failed` when somebody next claims its type, or within ten minutes. Or `infinity`. | the type's [policy](policies.md) |
| `RETENTION_TTL_MS` | `retention_ttl_ms` | How long to keep it after it ends. | the policy, else 7 days |
| `HISTORY_MAX_EVENTS` | `history_max_events` | How many events of its history to keep, up to 1,000,000, with [the values they name](values-and-signals.md#how-long-a-replaced-value-stays). | the policy, else 100,000 |

**Answer:** `OK`.

A Flow for an order:

```fs
> ["FLOW.CREATE", "order-1", "TYPE", "order", "PAYLOAD", "3 books"]
"OK"
```

Give the Flow an id that says what it is, and a second create cannot start the
work twice. Say `IDEMPOTENT true` when the second one is your own retry and
should succeed:

```fs
> ["FLOW.CREATE", "order-1", "TYPE", "order", "PAYLOAD", "3 books"]
{"error": {"code": "error", "message": "ERR flow already exists", ...}}
> ["FLOW.CREATE", "order-1", "TYPE", "order", "PAYLOAD", "3 books", "IDEMPOTENT", true]
"OK"
> ["FLOW.CREATE", "order-1", "TYPE", "order", "PAYLOAD", "4 books", "IDEMPOTENT", true]
{"error": {"code": "error", "message": "ERR flow idempotency conflict", ...}}
```

The last one is refused because the content is not the same: it is a different
order under a used id.

A Flow for one tenant, first in line, which workers can filter by region:

```fs
> ["FLOW.CREATE", "order-2", "TYPE", "order", "PARTITION", "tenant-a",
   "PRIORITY", 2, "ATTRIBUTE", "region", "eu", "CORRELATION_ID", "req-77"]
"OK"
```

A reminder that is not to run before a time (here 1 January 2100):

```fs
> ["FLOW.CREATE", "remind-1", "TYPE", "reminder", "RUN_AT", 4102444800000]
"OK"
> ["FLOW.CLAIM_DUE", "reminder", "WORKER", "w1"]
[]
```

Two named values beside the payload, in the typed form:

```fs
> {"command": "FLOW.CREATE", "opcode": 513,
   "payload": {"id": "invoice-1", "type": "invoice", "payload": "total 40",
               "values": {"address": "12 Elm St", "currency": "EUR"}}}
"OK"
> ["FLOW.GET", "invoice-1", "VALUE", "address"]
{"id": "invoice-1", "state": "queued", "values": {"address": "12 Elm St"}, ...}
```

| Refusal | Why |
|---|---|
| `ERR flow already exists` | The id is taken in that partition. |
| `ERR flow idempotency conflict` | With `IDEMPOTENT true`: the id is taken by a Flow with other content. |
| `ERR flow running state is only entered by FLOW.CLAIM_DUE` | `STATE running`. |
| `busy` | The node has too much waiting, or is short of memory or disk. Wait `retry_after_ms` and send it again. |

## FLOW.CREATE_MANY

Starts many Flows in one request. Use it for imports, fan-outs and nightly jobs:
one request of 1,000 Flows costs far less than 1,000 requests.

```text
FLOW.CREATE_MANY <partition | AUTO | MIXED> [option value ...] ITEMS <id> <payload> [<id> <payload> ...]
```

The options before `ITEMS` are [`FLOW.CREATE`](#flowcreate)'s, and hold for
every Flow. The first word says where the Flows go:

| First word | Items | The Flows go to |
|---|---|---|
| a partition key | `id payload` | that partition |
| `AUTO` | `id payload` | a partition chosen from each id |
| `MIXED` | `id partition payload` | the partition each names |

With `PAYLOAD_REF` before `ITEMS`, the items leave the payload out. In the typed
form `items` is a list of ids, `[id, payload]`, `[id, partition, payload]`, or
maps that take any option of `FLOW.CREATE` and win over the shared ones.

| Option | Typed name | What it does | Default |
|---|---|---|---|
| `INDEPENDENT` | `independent` | `true` decides each Flow on its own, and answers a list. | `false` |
| `RETURN` | `return` | `items` answers a list for independent Flows; `ok_on_success` answers `OK` when all of them worked. | `items` |

Without `INDEPENDENT`, a batch into one named partition is all or nothing: one
id that is taken, and none is made. With `AUTO` or `MIXED` that holds for the
Flows that share a shard, so for all or nothing name the partition.

Up to 100,000 Flows in a request. Shared options count once for each Flow, and
may come to 64 MiB.

**Answer:** `OK`, or for independent Flows a list in the order sent: `"ok"`, or
`["error", "<why>"]`.

```fs
> ["FLOW.CREATE_MANY", "tenant-a", "TYPE", "email", "ITEMS", "mail-1", "hi Ann", "mail-2", "hi Bob"]
"OK"
```

One of these is there already. All or nothing refuses both; independent makes
the new one:

```fs
> ["FLOW.CREATE_MANY", "tenant-a", "TYPE", "email", "ITEMS", "mail-2", "hi Bob", "mail-3", "hi Cy"]
{"error": {"code": "error", "message": "ERR flow already exists", ...}}
> ["FLOW.CREATE_MANY", "tenant-a", "TYPE", "email", "INDEPENDENT", true,
   "ITEMS", "mail-2", "hi Bob", "mail-3", "hi Cy"]
[["error", "ERR flow already exists"], "ok"]
```

Different options for each, in the typed form:

```fs
> {"command": "FLOW.CREATE_MANY", "opcode": 527,
   "payload": {"type": "email", "partition_key": "tenant-a", "items": [
     {"id": "mail-4", "payload": "hi Di", "priority": 2},
     {"id": "mail-5", "payload": "hi Ed", "run_at_ms": 4102444800000}]}}
"OK"
```

## FLOW.GET

Reads one Flow: where it is, who holds it, what it was given and what came out.
Use it to answer "what happened to order 1042?" and to wait for a result. To
find Flows you do not have the id of, use [`FLOW.QUERY`](../flow-query.md).

```text
FLOW.GET <id> [PARTITION <key>] [PAYLOAD [MAXBYTES <n>] | NOPAYLOAD | FULL] [VALUE <name> ...] [VALUE_MAX_BYTES <n>]
```

| Option | Typed name | What it does | Default |
|---|---|---|---|
| `PARTITION` | `partition_key` | The partition it was made with. A Flow made with one is not found without it. | none |
| `PAYLOAD`, `NOPAYLOAD` | `payload` | Whether to send the payload, result and error themselves. | not sent |
| `FULL` | `full` | The same as `PAYLOAD`. | `false` |
| `MAXBYTES` | `payload_max_bytes` | Leave out a payload, result or error larger than this, and say its size. | 65,536, the most |
| `VALUE` name | `values` | Send this named value. `true` in the typed form sends all. | not sent |
| `VALUE_MAX_BYTES` | `value_max_bytes` | Leave out a named value larger than this, and say its size. | no limit |

**Answer:** the Flow, or `null` when there is none (or its
[retention](policies.md) is over). One that is kept for longer is read with
[`FLOW.ARCHIVE.GET`](archive.md#flowarchiveget).

```fs
> ["FLOW.GET", "order-1"]
{"id": "order-1", "priority": 0, "type": "order", "version": 1, "state": "queued",
 "payload_ref": "f:{fa:239}:v:p:order-1:1", "parent_flow_id": null,
 "root_flow_id": "order-1", "correlation_id": null,
 "partition_key": "__flow_auto__:239", "retention_ttl_ms": 604800000,
 "history_hot_max_events": 0, "history_max_events": 100000, "ttl_ms": null,
 "fencing_token": 0, "lease_token": null, "created_at_ms": 1798149437993,
 "updated_at_ms": 1798149437993, "next_run_at_ms": 1798149437993,
 "lease_deadline_ms": 0, "attempts": 0, "run_state": null, "lease_owner": null,
 "terminal_retention_until_ms": null, "child_groups": {}, "parent_partition_key": null,
 "error_ref": null, "result_ref": null}
> ["FLOW.GET", "order-1", "PAYLOAD"]
{"id": "order-1", "state": "queued", "payload": "3 books", "payload_size": 7, ...}
> ["FLOW.GET", "no-such-order"]
null
> ["FLOW.GET", "order-2"]
null
```

`order-2` is there, but in the partition `tenant-a`, which the last command did
not say.

Read the small named values and leave out the large ones. Those are named in
`value_omitted`, with their sizes in `value_sizes`:

```fs
> {"command": "FLOW.CREATE", "opcode": 513,
   "payload": {"id": "scan-1", "type": "scan",
               "values": {"page": "7", "text": "a long page of text"}}}
"OK"
> ["FLOW.GET", "scan-1", "VALUE", "page", "VALUE", "text", "VALUE_MAX_BYTES", 10]
{"id": "scan-1", "values": {"page": "7"}, "value_omitted": {"text": true},
 "value_sizes": {"text": 19}, ...}
```

| Field | What it says |
|---|---|
| `id`, `type`, `partition_key` | What it is. A partition starting `__flow_auto__:` was chosen from the id. |
| `state` | Where it is now. `running` while a worker holds it; `completed`, `failed` and `cancelled` are the ends. |
| `run_state` | While it runs: the state it was claimed from. |
| `version` | Goes up by one at every change. |
| `attempts` | How many times [`FLOW.RETRY`](#flowretry) was called. |
| `releases` | How many times it was [handed back](#flowrelease), when it was. |
| `priority`, `next_run_at_ms` | When it is claimed: not before the time, and higher priority first. `null` once it ended. |
| `lease_owner`, `lease_token`, `fencing_token`, `lease_deadline_ms` | Who holds it and until when. See [Claiming work](claiming.md#leases). |
| `payload`, `result`, `error` | The bytes, when asked for, with `payload_size` and so on. Too large, and `payload_omitted` is `true`. |
| `payload_ref`, `result_ref`, `error_ref` | Where the bytes are, for [`FLOW.VALUE.MGET`](values-and-signals.md#flowvaluemget). |
| `value_refs`, `values` | The references of its named values, and the values asked for. `value_omitted` and `value_sizes` name those over `VALUE_MAX_BYTES`. |
| `attributes`, `state_meta` | The facts given to it. |
| `parent_flow_id`, `parent_partition_key`, `root_flow_id`, `child_groups` | Its [family](children.md). |
| `correlation_id` | Your own id for it. |
| `created_at_ms`, `updated_at_ms` | Times, in milliseconds since 1970. |
| `retention_ttl_ms`, `terminal_retention_until_ms` | How long it is kept once it ends, and the time it goes. |
| `history_max_events`, `history_hot_max_events`, `max_active_ms`, `ttl_ms` | The limits it was made with. |

## FLOW.TRANSITION

Moves a Flow to another state. This is how work goes through steps: an order
from `paid` to `packed` to `shipped`, each state worked by whoever claims it.

```text
FLOW.TRANSITION <id> <from state> <to state> FENCING <n> [LEASE_TOKEN <token>] [option value ...]
```

| Option | Typed name | What it does | Default |
|---|---|---|---|
| | `from_state` | The state it must be in now. For a Flow you claimed that is `running`, not the state you claimed it from. | required |
| | `to_state` | The state it goes to. Not `running`, nor an end (`completed`, `failed`, `cancelled`). | required |
| `FENCING` | `fencing_token` | The Flow's fencing token, from the claim or from `FLOW.GET`. | required |
| `LEASE_TOKEN` | `lease_token` | The claim's token. Needed for a Flow that is held. | none |
| `RUN_AT` | `run_at_ms` | Not to be claimed in the new state before this time. | now |
| `PRIORITY` | `priority` | A new priority. | unchanged |
| `PAYLOAD`, `PAYLOAD_REF` | `payload`, `payload_ref` | A new payload for the next step. | unchanged |
| `PARTITION` | `partition_key` | Its partition. | none |

It also takes the [shared changes](#changes-every-command-can-make).

**Answer:** `OK`. The Flow is free: a worker that claims the new state gets it.

A worker packs an order, and leaves it for whoever ships:

```fs
> ["FLOW.CREATE", "order-3", "TYPE", "shop", "STATE", "paid"]
"OK"
> ["FLOW.CLAIM_DUE", "shop", "STATE", "paid", "WORKER", "packer-1", "RETURN", "jobs"]
[{"id": "order-3", "type": "shop", "state": "running", "run_state": "paid",
  "partition_key": "__flow_auto__:195", "lease_token": "packer-1:1798149438032:1",
  "fencing_token": 1}]
> ["FLOW.TRANSITION", "order-3", "running", "packed",
   "LEASE_TOKEN", "packer-1:1798149438032:1", "FENCING", 1, "PAYLOAD", "box 12"]
"OK"
> ["FLOW.GET", "order-3", "PAYLOAD"]
{"id": "order-3", "state": "packed", "lease_owner": null, "payload": "box 12", ...}
```

To keep hold of it through the next step, use
[`FLOW.STEP_CONTINUE`](claiming.md#flowstep_continue).

| Refusal | Why |
|---|---|
| `ERR flow wrong state` | It is not in the state you said. A Flow that is held is in `running`. |
| `ERR stale flow lease` | The token or the fencing token is not the current one: the lease ran out and another worker has it. |
| `ERR terminal flow state requires FLOW.COMPLETE, FLOW.FAIL, or FLOW.CANCEL` | `to_state` is an end. |

## FLOW.COMPLETE

Says the work is done, with its result. The Flow ends in the state `completed`:
no worker gets it again, and it stays readable until its retention is over.

```text
FLOW.COMPLETE <id> <lease token> FENCING <n> [RESULT <bytes>] [option value ...]
```

| Option | Typed name | What it does | Default |
|---|---|---|---|
| | `lease_token` | The token the claim gave you. | required |
| `FENCING` | `fencing_token` | The fencing token the claim gave you. | required |
| `RESULT` | `result` | What came out, as bytes. | none |
| `PAYLOAD` | `payload` | A new payload. | unchanged |
| `TTL` | `ttl_ms` | Keep it this long from now, in place of its retention. | its retention |
| `PARTITION` | `partition_key` | Its partition. | none |

It also takes the [shared changes](#changes-every-command-can-make).

**Answer:** `OK`.

```fs
> ["FLOW.CLAIM_DUE", "shop", "STATE", "packed", "WORKER", "shipper-1", "RETURN", "jobs"]
[{"id": "order-3", "type": "shop", "state": "running", "run_state": "packed",
  "partition_key": "__flow_auto__:195", "lease_token": "shipper-1:1798149438042:2",
  "fencing_token": 2}]
> ["FLOW.COMPLETE", "order-3", "shipper-1:1798149438042:2", "FENCING", 2, "RESULT", "track 9Z"]
"OK"
> ["FLOW.GET", "order-3", "PAYLOAD"]
{"id": "order-3", "state": "completed", "result": "track 9Z",
 "terminal_retention_until_ms": 1798754238047, ...}
```

| Refusal | Why |
|---|---|
| `ERR stale flow lease` | You no longer hold it. Do not repeat the work: another worker has it, or has finished it. |
| `ERR flow is terminal; use FLOW.REWIND` | It has already ended. |
| `ERR flow max_active_ms exceeded` | It ran past its `max_active_ms`, and is over. |

## FLOW.RETRY

Says the work failed, but is worth another try: the mail server did not answer,
the API said 503. The Flow goes back to the state it was claimed from and waits
before anyone gets it again; the wait grows with each attempt. When the attempts
are used up, it ends as `failed`.

```text
FLOW.RETRY <id> <lease token> FENCING <n> [ERROR <bytes>] [RUN_AT <ms>] [option value ...]
```

| Option | Typed name | What it does | Default |
|---|---|---|---|
| | `lease_token` | The token the claim gave you. | required |
| `FENCING` | `fencing_token` | The fencing token the claim gave you. | required |
| `ERROR` | `error` | What went wrong, as bytes. Kept with the Flow. | none |
| `RUN_AT` | `run_at_ms` | Try again at this time, in place of the policy's wait. | from the policy |
| `MAX_RETRIES` | `retry.max_retries` | Give up after this many, for this Flow now. | the policy, else 3 |
| `EXHAUSTED_TO` | `retry.exhausted_to` | The state it goes to when the attempts are used up. | the policy, else `failed` |
| | `retry.backoff` | How the wait grows. See [policies](policies.md#flowpolicyset). | the policy, else 1 s doubling to 30 s |
| `PAYLOAD` | `payload` | A new payload for the next attempt. | unchanged |
| `PARTITION` | `partition_key` | Its partition. | none |

It also takes the [shared changes](#changes-every-command-can-make).

**Answer:** `OK`, also when the attempts are used up.

```fs
> ["FLOW.CREATE", "mail-9", "TYPE", "outbox"]
"OK"
> ["FLOW.CLAIM_DUE", "outbox", "WORKER", "w1", "RETURN", "jobs"]
[{"id": "mail-9", "type": "outbox", "state": "running", "run_state": "queued",
  "partition_key": "__flow_auto__:240", "lease_token": "w1:1798149438056:1",
  "fencing_token": 1}]
> ["FLOW.RETRY", "mail-9", "w1:1798149438056:1", "FENCING", 1, "ERROR", "503 from mail server"]
"OK"
> ["FLOW.GET", "mail-9", "PAYLOAD"]
{"id": "mail-9", "state": "queued", "attempts": 1, "error": "503 from mail server",
 "next_run_at_ms": 1798149439113, ...}
```

`next_run_at_ms` is when it can be claimed again.

Set how often and how long to wait for all Flows of a type once, with
[`FLOW.POLICY.SET`](policies.md), and leave these options out.

## FLOW.RELEASE

Hands a Flow back without counting an attempt. Use it when nothing went wrong
with the work, and *this worker* cannot do it now: it is shutting down, or the
account it needs is at its rate limit. The Flow goes back to the state it was
claimed from.

```text
FLOW.RELEASE <id> <lease token> FENCING <n> [REASON <text>] [RUN_AT <ms>] [PARTITION <key>]
```

| Option | Typed name | What it does | Default |
|---|---|---|---|
| | `lease_token` | The token the claim gave you. | required |
| `FENCING` | `fencing_token` | The fencing token the claim gave you. | required |
| `REASON` | `reason` | Why, in 1 to 64 bytes. Kept in the history. | none |
| `RUN_AT` | `run_at_ms` | Not to be claimed before this time. | now |
| `PARTITION` | `partition_key` | Its partition. | none |

**Answer:** `OK`, and `OK` again if you repeat it, so a worker that is stopping
can send it twice.

After 100 releases (the policy's `max_releases`), a further one counts as a
retry, so a Flow nobody can do does not go round for ever.

```fs
> ["FLOW.CREATE", "video-1", "TYPE", "render"]
"OK"
> ["FLOW.CLAIM_DUE", "render", "WORKER", "w1", "RETURN", "jobs"]
[{"id": "video-1", "type": "render", "state": "running", "run_state": "queued",
  "partition_key": "__flow_auto__:137", "lease_token": "w1:1798149438071:1",
  "fencing_token": 1}]
> ["FLOW.RELEASE", "video-1", "w1:1798149438071:1", "FENCING", 1, "REASON", "shutting down"]
"OK"
> ["FLOW.GET", "video-1"]
{"id": "video-1", "state": "queued", "attempts": 0, "releases": 1, ...}
```

In a replicated group, every member must run a version that has this command and
the group's upgrade must be [finished](server.md#clusterupgrade).

## FLOW.FAIL

Says the work failed and another try would not help: the card is stolen, the
file is not an image. The Flow ends in the state `failed`.

```text
FLOW.FAIL <id> <lease token> FENCING <n> [ERROR <bytes>] [option value ...]
```

| Option | Typed name | What it does | Default |
|---|---|---|---|
| | `lease_token` | The token the claim gave you. | required |
| `FENCING` | `fencing_token` | The fencing token the claim gave you. | required |
| `ERROR` | `error` | What went wrong, as bytes. | none |
| `PAYLOAD` | `payload` | A new payload. | unchanged |
| `TTL` | `ttl_ms` | Keep it this long from now, in place of its retention. | its retention |
| `PARTITION` | `partition_key` | Its partition. | none |

It also takes the [shared changes](#changes-every-command-can-make).

**Answer:** `OK`.

```fs
> ["FLOW.CREATE", "photo-1", "TYPE", "resize", "PAYLOAD", "cat.txt"]
"OK"
> ["FLOW.CLAIM_DUE", "resize", "WORKER", "w1", "RETURN", "jobs"]
[{"id": "photo-1", "type": "resize", "state": "running", "run_state": "queued",
  "partition_key": "__flow_auto__:253", "lease_token": "w1:1798149438085:1",
  "fencing_token": 1}]
> ["FLOW.FAIL", "photo-1", "w1:1798149438085:1", "FENCING", 1, "ERROR", "not an image"]
"OK"
> ["FLOW.GET", "photo-1", "PAYLOAD"]
{"id": "photo-1", "state": "failed", "error": "not an image", ...}
```

A failed Flow can be put back with [`FLOW.REWIND`](forks.md#flowrewind) once the
cause is mended.

## FLOW.CANCEL

Ends a Flow because nobody wants it any more: the customer cancelled the order.
It works on a Flow that waits, which needs no lease, and on one a worker holds:
read the token with `FLOW.GET` and give it. The worker finds out when its next
command answers `ERR stale flow lease`. The Flow ends in the state
`cancelled`.

```text
FLOW.CANCEL <id> FENCING <n> [LEASE_TOKEN <token>] [REASON <bytes>] [TTL <ms>] [PARTITION <key>]
```

| Option | Typed name | What it does | Default |
|---|---|---|---|
| `FENCING` | `fencing_token` | The Flow's fencing token, from `FLOW.GET`. `0` before the first claim. | required |
| `LEASE_TOKEN` | `lease_token` | The current token. Needed for a Flow that is held; `FLOW.GET` has it. | none |
| `REASON` | `reason` | Why, as bytes. Read back as the Flow's error. | none |
| `TTL` | `ttl_ms` | Keep it this long from now, in place of its retention. | its retention |
| | `expected_version` | Only if its `version` is still this. | not checked |
| | `expect_state` | Only if it is in this state. | not checked |
| `PARTITION` | `partition_key` | Its partition. | none |

It also takes the [shared changes](#changes-every-command-can-make).

**Answer:** `OK`.

```fs
> ["FLOW.CREATE", "order-4", "TYPE", "order"]
"OK"
> ["FLOW.CANCEL", "order-4", "FENCING", 0, "REASON", "customer changed their mind"]
"OK"
> ["FLOW.GET", "order-4", "PAYLOAD"]
{"id": "order-4", "state": "cancelled", "error": "customer changed their mind", ...}
```

To cancel only if it is still where you last saw it, in the typed form:

```fs
> ["FLOW.CREATE", "order-5", "TYPE", "order"]
"OK"
> {"command": "FLOW.CANCEL", "opcode": 520,
   "payload": {"id": "order-5", "fencing_token": 0, "expected_version": 7}}
{"error": {"code": "error", "message": "ERR flow changed concurrently", ...}}
> {"command": "FLOW.CANCEL", "opcode": 520,
   "payload": {"id": "order-5", "fencing_token": 0, "expected_version": 1, "expect_state": "queued"}}
"OK"
```

## The `_MANY` commands

Each command above has a form for many Flows. Use them when a worker claims in
batches: one request ends all of them.

```text
FLOW.TRANSITION_MANY <partition | MIXED> <from state> <to state> [option value ...] ITEMS <id> <fencing> <lease token> ...
FLOW.COMPLETE_MANY   <partition | MIXED> [option value ...] ITEMS <id> <lease token> <fencing> ...
FLOW.RETRY_MANY      <partition | MIXED> [option value ...] ITEMS <id> <lease token> <fencing> ...
FLOW.RELEASE_MANY    <partition | MIXED> [option value ...] ITEMS <id> <lease token> <fencing> ...
FLOW.FAIL_MANY       <partition | MIXED> [option value ...] ITEMS <id> <lease token> <fencing> ...
FLOW.CANCEL_MANY     <partition | MIXED> [option value ...] ITEMS <id> <fencing> ...
```

With `MIXED`, each item gives its partition after its id. Use it for Flows made
without a partition: a claim's answer says which one each is in. Note that a
transition's items have the fencing token first; `-` stands for no lease token.

The options before `ITEMS` are the single command's and hold for every Flow. In
the typed form `items` is a list of lists in the same order, or of maps that
name `id`, `partition_key`, `lease_token` and `fencing_token` and may carry
their own `result`, `error` or `payload`.

`INDEPENDENT true` decides each Flow on its own. Without it, a batch that names
its partition is all or nothing: one Flow that is refused refuses them all, and
the answer is that error. With `MIXED`, the Flows of each partition go together:
one that is refused refuses the others in its partition, and no more.

**Answer:** as [`FLOW.CREATE_MANY`](#flowcreate_many)'s: `OK`, or for
independent Flows, and `MIXED` ones of which some were refused, a list in the
order sent.

### FLOW.COMPLETE_MANY

```fs
> ["FLOW.CREATE_MANY", "tenant-b", "TYPE", "sms", "ITEMS", "sms-1", "hi", "sms-2", "hello"]
"OK"
> ["FLOW.CLAIM_DUE", "sms", "WORKER", "w1", "PARTITION", "tenant-b", "LIMIT", 2, "RETURN", "jobs_compact"]
[["sms-1", "tenant-b", "w1:1798149438117:1", 1],
 ["sms-2", "tenant-b", "w1:1798149438117:1", 1]]
> ["FLOW.COMPLETE_MANY", "tenant-b", "RESULT", "sent",
   "ITEMS", "sms-1", "w1:1798149438117:1", 1, "sms-2", "w1:1798149438117:1", 1]
"OK"
```

A result for each, and one Flow whose lease is not the current one:

```fs
> ["FLOW.CREATE_MANY", "tenant-b", "TYPE", "sms", "ITEMS", "sms-3", "hi", "sms-4", "hello"]
"OK"
> ["FLOW.CLAIM_DUE", "sms", "WORKER", "w1", "PARTITION", "tenant-b", "LIMIT", 2, "RETURN", "jobs_compact"]
[["sms-3", "tenant-b", "w1:1798149438129:1", 1],
 ["sms-4", "tenant-b", "w1:1798149438129:1", 1]]
> {"command": "FLOW.COMPLETE_MANY", "opcode": 528,
   "payload": {"partition_key": "tenant-b", "independent": true, "items": [
     {"id": "sms-3", "lease_token": "w1:1798149438129:1", "fencing_token": 1, "result": "id 31"},
     {"id": "sms-4", "lease_token": "an old token", "fencing_token": 1, "result": "id 32"}]}}
["ok", ["error", "ERR stale flow lease"]]
```

### FLOW.TRANSITION_MANY

```fs
> ["FLOW.CREATE_MANY", "tenant-b", "TYPE", "parcel", "STATE", "paid", "ITEMS", "p-1", "", "p-2", ""]
"OK"
> ["FLOW.TRANSITION_MANY", "tenant-b", "paid", "packed", "ITEMS", "p-1", 0, "-", "p-2", 0, "-"]
"OK"
```

### FLOW.RETRY_MANY

```fs
> ["FLOW.CREATE_MANY", "tenant-b", "TYPE", "push", "ITEMS", "push-1", "", "push-2", ""]
"OK"
> ["FLOW.CLAIM_DUE", "push", "WORKER", "w1", "PARTITION", "tenant-b", "LIMIT", 2, "RETURN", "jobs_compact"]
[["push-1", "tenant-b", "w1:1798149438152:1", 1],
 ["push-2", "tenant-b", "w1:1798149438152:1", 1]]
> ["FLOW.RETRY_MANY", "tenant-b", "ERROR", "gateway down",
   "ITEMS", "push-1", "w1:1798149438152:1", 1, "push-2", "w1:1798149438152:1", 1]
"OK"
```

### FLOW.RELEASE_MANY

A worker that was told to stop hands back all it holds:

```fs
> ["FLOW.CREATE_MANY", "tenant-b", "TYPE", "scan", "ITEMS", "scan-1", "", "scan-2", ""]
"OK"
> ["FLOW.CLAIM_DUE", "scan", "WORKER", "w1", "PARTITION", "tenant-b", "LIMIT", 2, "RETURN", "jobs_compact"]
[["scan-1", "tenant-b", "w1:1798149438165:1", 1],
 ["scan-2", "tenant-b", "w1:1798149438165:1", 1]]
> ["FLOW.RELEASE_MANY", "tenant-b", "REASON", "shutting down",
   "ITEMS", "scan-1", "w1:1798149438165:1", 1, "scan-2", "w1:1798149438165:1", 1]
"OK"
```

### FLOW.FAIL_MANY

```fs
> ["FLOW.CLAIM_DUE", "scan", "WORKER", "w1", "PARTITION", "tenant-b", "LIMIT", 2, "RETURN", "jobs_compact"]
[["scan-1", "tenant-b", "w1:1798149438178:3", 3],
 ["scan-2", "tenant-b", "w1:1798149438178:3", 3]]
> ["FLOW.FAIL_MANY", "tenant-b", "ERROR", "scanner is broken",
   "ITEMS", "scan-1", "w1:1798149438178:3", 3, "scan-2", "w1:1798149438178:3", 3]
"OK"
```

### FLOW.CANCEL_MANY

```fs
> ["FLOW.CREATE_MANY", "tenant-b", "TYPE", "promo", "ITEMS", "promo-1", "", "promo-2", ""]
"OK"
> ["FLOW.CANCEL_MANY", "tenant-b", "REASON", "sale is over", "ITEMS", "promo-1", 0, "promo-2", 0]
"OK"
```

## Changes every command can make

`FLOW.CREATE`, `FLOW.TRANSITION`, `FLOW.STEP_CONTINUE`, `FLOW.COMPLETE`,
`FLOW.RETRY`, `FLOW.FAIL` and `FLOW.CANCEL` can change what is stored with the
Flow in the same write. So a step can record what it found out and move on
together, or not at all.

| Text | Typed name | What it does |
|---|---|---|
| `ATTRIBUTE` name value | `attributes` | Sets this attribute and keeps the others. |
| `ATTRIBUTE_MERGE` name value | `attributes_merge` | The same, and wins where both name one. |
| `ATTRIBUTE_DELETE` name | `attributes_delete` | Takes one away. |
| `STATE_META` name value | `state_meta` | Facts about the state it goes to. |
| | `values` | Named values to add. |
| | `value_refs` | Named values to add, by reference. |
| | `drop_values` | Names to take away. |
| | `override_values` | Names that may be replaced. Without it a name that is set keeps its value, and the change is refused. |

- An attribute's name is up to 64 bytes, and its value a text, number or boolean
  up to 256 bytes, or a list of up to 16 texts. Up to 16 attributes, 2,048 bytes
  in all.
- State facts: up to 16 for each state, for up to 64 states, 16,384 bytes in all.

```fs
> ["FLOW.CREATE", "claim-1", "TYPE", "insurance", "ATTRIBUTE", "region", "eu", "ATTRIBUTE", "kind", "car"]
"OK"
> {"command": "FLOW.TRANSITION", "opcode": 517,
   "payload": {"id": "claim-1", "from_state": "queued", "to_state": "review", "fencing_token": 0,
               "attributes": {"kind": "bike"}, "state_meta": {"reviewer": "Ann"},
               "values": {"photo": "bike.jpg"}}}
"OK"
> ["FLOW.GET", "claim-1", "VALUE", "photo"]
{"id": "claim-1", "state": "review", "attributes": {"kind": "bike", "region": "eu"},
 "state_meta": {"review": {"reviewer": "Ann"}}, "values": {"photo": "bike.jpg"}, ...}
```
