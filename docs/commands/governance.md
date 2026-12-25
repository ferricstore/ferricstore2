# Governance: effects, approvals, budgets, limits, circuits

Work that spends money, writes to other systems or acts for a person needs more
than a queue: not charging twice, asking first, stopping at a budget, not
flooding a service. These commands keep that record next to the Flows, in the
same store, so every worker sees the same answer.
[The overview](README.md) says how to send a command.

| To | Use |
|---|---|
| do something outside once, though the work may run twice | [effects](#effects) |
| ask a person first, and record what they said | [approvals](#approvals) |
| spend no more than so much an hour | [budgets](#budgets) |
| let only so many run at once | [limits](#limits) |
| stop calling a service that is down | [circuits](#circuits) |
| see all of it | [`FLOW.GOVERNANCE.OVERVIEW`](#flowgovernanceoverview) |

These commands have a typed form only. A scope is a name of your own for what is
being counted, such as `openai`, `refunds` or `tenant-a:mail`.

**The node keeps the books; your workers act on them.** An approval that is
granted moves no Flow by itself, and an open circuit blocks no claim: the worker
asks, and does what the answer says. The one thing the node enforces by itself is
the [`running` limit](#limits) of a policy.

A refusal here is not a failure of the command but its answer. Its `code` says
which:

| `code` | It means |
|---|---|
| `GOVERNANCE_CONFLICT` | It was decided otherwise before: another content for this key, or an end that is final. |
| `GOVERNANCE_EFFECT_DENIED` | The effect may not be done as asked. |
| `GOVERNANCE_BUDGET_EXHAUSTED` | The budget has not that much left. `retry_after_ms` says when it starts anew. |
| `GOVERNANCE_LIMIT_EXCEEDED` | As many as may run are running. |

## Effects

A worker can crash after it charged the card and before it said so. The next
worker then does the same Flow again, and must know. So write down an **effect**
before you do it, and its outcome after:

1. [reserve](#floweffectreserve) it. `reserved` means you are the first: do it.
   `already_reserved` means an earlier try got this far: find out from the other
   system whether it happened (that is what the idempotency key is for);
2. do it, giving the other system the same idempotency key;
3. [confirm](#floweffectconfirm) it, or say that it [failed](#floweffectfail).

### FLOW.EFFECT.RESERVE

Writes down that this Flow is about to do something outside. The Flow must be
claimed, by you.

| Typed name | What it does | Default |
|---|---|---|
| `id`, `partition_key` | The Flow. | `id` required |
| `lease_token`, `fencing_token` | From the claim. | required |
| `effect_key` | The effect's name in this Flow, such as `charge`. | required |
| `effect_type` | What kind it is, such as `payment`. | required |
| `operation_digest` | A hash of what will be done: the amount, the address. The same key with another digest is refused. | required |
| `idempotency_key` | The key you give the other system. | required |

**Answer:** the effect, with `decision`: `reserved`, or `already_reserved` with
its `status`.

```fs
> ["FLOW.CREATE", "order-1", "TYPE", "order"]
"OK"
> ["FLOW.CLAIM_DUE", "order", "WORKER", "w1", "RETURN", "jobs_compact"]
[["order-1", "__flow_auto__:239", "w1:1798149850150:1", 1]]
> {"command": "FLOW.EFFECT.RESERVE", "opcode": 576,
   "payload": {"id": "order-1", "lease_token": "w1:1798149850150:1", "fencing_token": 1,
               "effect_key": "charge", "effect_type": "payment",
               "operation_digest": "sha256-of-40-EUR", "idempotency_key": "order-1-charge"}}
{"flow_id": "order-1", "partition_key": "__flow_auto__:239", "type": "order",
 "state": "running", "effect_key": "charge", "effect_type": "payment",
 "status": "reserved", "operation_digest": "sha256-of-40-EUR",
 "idempotency_key": "order-1-charge",
 "policy_hash": "GhOdGuqe33wFNQiEo4hQB4PRmir8WPc1H2XeK87cwmU", "policy_version": null,
 "created_at_ms": 1798149850157, "updated_at_ms": 1798149850157, "decision": "reserved"}
```

Again, after a crash; and by mistake with another amount:

```fs
> {"command": "FLOW.EFFECT.RESERVE", "opcode": 576,
   "payload": {"id": "order-1", "lease_token": "w1:1798149850150:1", "fencing_token": 1,
               "effect_key": "charge", "effect_type": "payment",
               "operation_digest": "sha256-of-40-EUR", "idempotency_key": "order-1-charge"}}
{"effect_key": "charge", "status": "reserved", "decision": "already_reserved", ...}
> {"command": "FLOW.EFFECT.RESERVE", "opcode": 576,
   "payload": {"id": "order-1", "lease_token": "w1:1798149850150:1", "fencing_token": 1,
               "effect_key": "charge", "effect_type": "payment",
               "operation_digest": "sha256-of-90-EUR", "idempotency_key": "order-1-charge"}}
{"error": {"code": "GOVERNANCE_CONFLICT",
   "message": "Effect key already exists with a different operation_digest", ...}}
```

### FLOW.EFFECT.CONFIRM

Says that the effect was done.

| Typed name | What it does | Default |
|---|---|---|
| `id`, `partition_key`, `lease_token`, `fencing_token`, `effect_key` | As for reserving. | required, but for the partition |
| `external_id` | What the other system calls it, such as the charge's id. | none |
| `latency_ms` | How long it took. | none |

**Answer:** the effect. Said twice, `decision` is `already_applied`.

```fs
> {"command": "FLOW.EFFECT.CONFIRM", "opcode": 577,
   "payload": {"id": "order-1", "lease_token": "w1:1798149850150:1", "fencing_token": 1,
               "effect_key": "charge", "external_id": "ch_9"}}
{"effect_key": "charge", "status": "confirmed", "external_id": "ch_9",
 "decision": "confirmed", ...}
```

### FLOW.EFFECT.FAIL

Says that the effect was tried and did not happen. Takes what confirming takes,
and `error`.

```fs
> {"command": "FLOW.EFFECT.RESERVE", "opcode": 576,
   "payload": {"id": "order-1", "lease_token": "w1:1798149850150:1", "fencing_token": 1,
               "effect_key": "receipt", "effect_type": "mail",
               "operation_digest": "sha256-of-mail", "idempotency_key": "order-1-receipt"}}
{"effect_key": "receipt", "status": "reserved", "decision": "reserved", ...}
> {"command": "FLOW.EFFECT.FAIL", "opcode": 578,
   "payload": {"id": "order-1", "lease_token": "w1:1798149850150:1", "fencing_token": 1,
               "effect_key": "receipt", "error": "address bounced"}}
{"effect_key": "receipt", "status": "failed", "decision": "failed", ...}
```

### FLOW.EFFECT.COMPENSATE

Says that the effect was undone, such as a room that was held and let go. Takes
what confirming takes, and `reason`. It is for an effect that is still
`reserved`: one that was confirmed or failed is final, so reserve a new effect
such as `refund` for undoing it.

```fs
> {"command": "FLOW.EFFECT.RESERVE", "opcode": 576,
   "payload": {"id": "order-1", "lease_token": "w1:1798149850150:1", "fencing_token": 1,
               "effect_key": "hold-room", "effect_type": "booking",
               "operation_digest": "sha256-of-room-12", "idempotency_key": "order-1-room"}}
{"effect_key": "hold-room", "status": "reserved", "decision": "reserved", ...}
> {"command": "FLOW.EFFECT.COMPENSATE", "opcode": 579,
   "payload": {"id": "order-1", "lease_token": "w1:1798149850150:1", "fencing_token": 1,
               "effect_key": "hold-room", "reason": "customer cancelled"}}
{"effect_key": "hold-room", "status": "compensated", "decision": "compensated", ...}
> {"command": "FLOW.EFFECT.COMPENSATE", "opcode": 579,
   "payload": {"id": "order-1", "lease_token": "w1:1798149850150:1", "fencing_token": 1,
               "effect_key": "charge", "reason": "refund"}}
{"error": {"code": "GOVERNANCE_CONFLICT", "message": "Effect is already terminal", ...}}
```

### FLOW.EFFECT.GET

Reads one effect by the Flow's `id` (and `partition_key`) and the `effect_key`.
Needs no lease. **Answer:** the effect, or `null`.

```fs
> {"command": "FLOW.EFFECT.GET", "opcode": 580, "payload": {"id": "order-1", "effect_key": "charge"}}
{"flow_id": "order-1", "partition_key": "__flow_auto__:239", "type": "order",
 "state": "running", "effect_key": "charge", "effect_type": "payment",
 "status": "confirmed", "operation_digest": "sha256-of-40-EUR",
 "idempotency_key": "order-1-charge",
 "policy_hash": "GhOdGuqe33wFNQiEo4hQB4PRmir8WPc1H2XeK87cwmU", "policy_version": null,
 "created_at_ms": 1798149850157, "updated_at_ms": 1798149850163, "external_id": "ch_9"}
```

### FLOW.GOVERNANCE.LEDGER

Lists everything that was decided about one Flow's effects, denials included, for
an audit.

| Typed name | What it does | Default |
|---|---|---|
| `id`, `partition_key` | The Flow. | `id` required |
| `limit` | At most this many, up to 1,000. | 100 |
| `rev` | `true`: newest first. | `false` |
| `from_ms`, `to_ms` | Between two times. | all |

```fs
> {"command": "FLOW.GOVERNANCE.LEDGER", "opcode": 581, "payload": {"id": "order-1", "limit": 2}}
[{"kind": "effect_reserved", "effect_key": "charge", "status": "reserved",
  "at_ms": 1798149850157, ...},
 {"kind": "effect_confirmed", "effect_key": "charge", "status": "confirmed",
  "at_ms": 1798149850163, ...}]
```

## Approvals

An approval is a question to a person and their answer, on record: who asked,
who decided, when and why. Typical use: the Flow asks and moves to a state such
as `awaiting_approval`; your screen lists what is pending; the person decides;
your code then [signals](values-and-signals.md#flowsignal) the Flow.

### FLOW.APPROVAL.REQUEST

Asks.

| Typed name | What it does | Default |
|---|---|---|
| `id` | The approval's own id. | required |
| `scope` | What it is about, such as `refunds`. | required |
| `flow_id` | The Flow that asks. | required |
| `reason`, `requested_by` | Why, and who asks. | none |
| `assignees` | Who may decide. For your screen: the node does not check it. | none |
| `timeout_ms`, or `expires_at_ms` | When it is too late to answer. | never |
| `policy_hash`, `policy_version` | Notes on the rule that made you ask. | none |

**Answer:** the approval, in the `status` `pending`.

```fs
> {"command": "FLOW.APPROVAL.REQUEST", "opcode": 582,
   "payload": {"id": "refund-7", "flow_id": "order-1", "scope": "refunds", "reason": "over 100 EUR",
               "requested_by": "agent-7", "assignees": ["ann", "bob"], "timeout_ms": 86400000}}
{"id": "refund-7", "flow_id": "order-1", "scope": "refunds", "reason": "over 100 EUR",
 "requested_by": "agent-7", "requested_at_ms": 1798149850188,
 "assignees": ["ann", "bob"], "policy_hash": null, "policy_version": null,
 "expires_at_ms": 1798236250188, "status": "pending", "decided_by": null,
 "decided_at_ms": null, "decision_reason": null}
```

### FLOW.APPROVAL.APPROVE

Says yes. Takes the `id`, the `approver` and a `reason`.

```fs
> {"command": "FLOW.APPROVAL.APPROVE", "opcode": 583,
   "payload": {"id": "refund-7", "approver": "ann", "reason": "parcel was lost"}}
{"id": "refund-7", "status": "approved", "decided_by": "ann",
 "decision_reason": "parcel was lost", ...}
```

### FLOW.APPROVAL.REJECT

Says no. Takes the same. The first answer counts:

```fs
> {"command": "FLOW.APPROVAL.REJECT", "opcode": 584,
   "payload": {"id": "refund-7", "approver": "bob", "reason": "too much"}}
{"error": {"code": "GOVERNANCE_CONFLICT",
   "message": "Approval refund-7 already has terminal status approved", ...}}
```

### FLOW.APPROVAL.GET

Reads one approval by its `id`. **Answer:** the approval, or `null`. `status` is
`pending`, `approved`, `rejected` or `expired`: one that nobody answered in time
is `expired` from that moment, here and in the lists.

```fs
> {"command": "FLOW.APPROVAL.GET", "opcode": 585, "payload": {"id": "refund-7"}}
{"id": "refund-7", "status": "approved", "decided_by": "ann", ...}
```

### FLOW.APPROVAL.LIST

Lists approvals, newest first: what a person has to look at.

| Typed name | What it does | Default |
|---|---|---|
| `status`, `scope`, `flow_id` | Only these. | all |
| `limit` | At most this many, up to 1,000. | 100 |

```fs
> {"command": "FLOW.APPROVAL.REQUEST", "opcode": 582,
   "payload": {"id": "refund-8", "flow_id": "order-1", "scope": "refunds"}}
{"id": "refund-8", "status": "pending", ...}
> {"command": "FLOW.APPROVAL.LIST", "opcode": 595, "payload": {"status": "pending", "scope": "refunds"}}
[{"id": "refund-8", "status": "pending", ...}]
```

## Budgets

A budget is so much of something in a window of time: 100 EUR a day, a million
tokens an hour. **Reserve** what a call may cost before you make it, and
**commit** what it did cost after. So ten workers together stay under the
budget, also while their calls are still running.

### FLOW.BUDGET.RESERVE

Sets some aside, or is refused.

| Typed name | What it does | Default |
|---|---|---|
| `scope` | The budget. | required |
| `amount` | How much to set aside, 1 or more. Any whole unit: cents, tokens. | required |
| `limit`, `window_ms` | How much there is, and in how long. | needed the first time |
| `reservation_id` | Your name for this reservation. The same one again reserves nothing more. | made up |

**Answer:** the budget and the reservation: `used`, `remaining`,
`reservation_id`, `status`.

```fs
> {"command": "FLOW.BUDGET.RESERVE", "opcode": 589,
   "payload": {"scope": "llm-tokens", "limit": 1000, "window_ms": 3600000, "amount": 600,
               "reservation_id": "call-1"}}
{"scope": "llm-tokens", "limit": 1000, "window_ms": 3600000,
 "window_start_ms": 1798149850202, "used": 600, "remaining": 400, "over_budget": false,
 "reservations_count": 1, "reservation_id": "call-1", "reserved_amount": 600,
 "actual_amount": null, "status": "reserved", "usage": null, "overage_amount": 0,
 "reserved_at_ms": 1798149850202, "settled_at_ms": null}
> {"command": "FLOW.BUDGET.RESERVE", "opcode": 589,
   "payload": {"scope": "llm-tokens", "amount": 600, "reservation_id": "call-2"}}
{"error": {"code": "GOVERNANCE_BUDGET_EXHAUSTED", "message": "Governance budget exhausted",
   "retry_after_ms": 3599995, "retryable": false, "safe_to_retry": false}}
```

### FLOW.BUDGET.COMMIT

Says what it really cost. What was reserved and not used is free again.

| Typed name | What it does | Default |
|---|---|---|
| `scope`, `reservation_id` | The reservation. | required |
| `actual_amount` | What it cost. It may be more than was reserved. | required |
| `usage` | Notes of your own, such as the model. | none |

```fs
> {"command": "FLOW.BUDGET.COMMIT", "opcode": 599,
   "payload": {"scope": "llm-tokens", "reservation_id": "call-1", "actual_amount": 250,
               "usage": {"model": "small"}}}
{"scope": "llm-tokens", "used": 250, "remaining": 750, "status": "committed",
 "actual_amount": 250, ...}
> {"command": "FLOW.BUDGET.RESERVE", "opcode": 589,
   "payload": {"scope": "llm-tokens", "amount": 600, "reservation_id": "call-2"}}
{"scope": "llm-tokens", "used": 850, "remaining": 150, "status": "reserved", ...}
```

### FLOW.BUDGET.RELEASE

Gives a reservation back: the call was never made. Takes the `scope` and the
`reservation_id`.

```fs
> {"command": "FLOW.BUDGET.RELEASE", "opcode": 600,
   "payload": {"scope": "llm-tokens", "reservation_id": "call-2"}}
{"scope": "llm-tokens", "used": 250, "remaining": 750, "status": "released", ...}
```

### FLOW.BUDGET.GET

Reads one budget by its `scope`.

```fs
> {"command": "FLOW.BUDGET.GET", "opcode": 590, "payload": {"scope": "llm-tokens"}}
{"scope": "llm-tokens", "limit": 1000, "window_ms": 3600000,
 "window_start_ms": 1798149850202, "used": 250, "remaining": 750, "over_budget": false,
 "reservations_count": 2}
```

### FLOW.BUDGET.LIST

Lists budgets. Takes `limit` (100 unless given, up to 1,000) and `scope`.

```fs
> {"command": "FLOW.BUDGET.LIST", "opcode": 597, "payload": {}}
[{"scope": "llm-tokens", "used": 250, "remaining": 750, ...}]
```

## Limits

A limit is how many may run **at once**.

For Flows, set it in the type's policy and you are done. Claims then hand out no
more than that, whichever workers ask, and a Flow that ends or moves makes room
for the next:

```fs
> {"command": "FLOW.POLICY.SET", "opcode": 542,
   "payload": {"type": "render", "states": {"queued": {
     "governance": {"limits": {"running": {"limit": 1}}}}}}}
{"type": "render", "generation": 1, ...}
> ["FLOW.CREATE_MANY", "studio", "TYPE", "render", "ITEMS", "film-1", "", "film-2", ""]
"OK"
> ["FLOW.CLAIM_DUE", "render", "STATE", "queued", "PARTITION", "studio", "WORKER", "w1", "RETURN", "jobs_compact"]
[["film-1", "studio", "w1:1798149850239:1", 1]]
> ["FLOW.CLAIM_DUE", "render", "STATE", "queued", "PARTITION", "studio", "WORKER", "w2", "RETURN", "jobs_compact"]
{"error": {"code": "GOVERNANCE_LIMIT_EXCEEDED",
   "message": "Governance credits exhausted for flow-running:iHJw0MvFYK818TJtVenb3DXqIwHCzSZjP7bUky3u4mg",
   ...}}
> ["FLOW.COMPLETE", "film-1", "w1:1798149850239:1", "FENCING", 1, "PARTITION", "studio"]
"OK"
# wait 200 ms: the room is there a moment after the answer
> ["FLOW.CLAIM_DUE", "render", "STATE", "queued", "PARTITION", "studio", "WORKER", "w2", "RETURN", "jobs_compact"]
[["film-2", "studio", "w2:1798149850441:1", 1]]
```

What `running` takes:

| Field | What it does | Default |
|---|---|---|
| `limit` | At most this many run at once. | required |
| `enforcement` | `strict_global` asks the limit at every claim. `approximate_global` sets a few places aside for the claims that come next. Neither lets more run than `limit`. | `strict_global` |
| `lease_size` | How many places the node takes from the limit at a time. There is seldom a reason to set it. | as many as the claim asks for |

A claim gets all it asks for or nothing: `LIMIT` 5 is refused while only three more
may run. The refusal says so: `requested` is 5 and `free` is 3. So let workers under
a limit claim one Flow at a time, or ask again for `free`. With `BLOCK` 0 as well, a worker waits for its turn in place of being refused, and those that wait
are served in the order they came. The limit is on claims: a Flow that its maker
starts itself, with [`FLOW.START_AND_CLAIM`](claiming.md#flowstart_and_claim), is
not refused by it and not counted.

A worker that is gone keeps its place until its lease ends. After that, the next
claim that finds the limit full has it, whether it takes that Flow over or another.
If the worker was only late, it can still complete the Flow. It can extend its lease
or go on to the next step while a place is free, and is refused with `ERR flow limit
lease expired` when none is: it should stop, since the Flow will be handed to another.

The commands below are for limits on something else, such as connections to an old
database. A limit is a number of **credits**. A process leases some for its shard
(a number you give it, below the node's count of shards), spends one for each
thing it starts, and releases it when that ends. Credits of a process that dies
come back when its lease runs out.

### FLOW.LIMIT.LEASE

Takes credits for a shard, or keeps the ones it has.

| Typed name | What it does | Default |
|---|---|---|
| `scope` | The limit. | required |
| `shard_id` | Who is asking: a number from 0. | required |
| `amount` | How many credits, 1 to 1,000. | required |
| `ttl_ms` | How long they are yours unless you ask again. | required |
| `limit` | How many there are in all. | needed the first time |

**Answer:** `lease`, what this shard has (`available`, `in_use`,
`expires_at_ms`), and `owner`, the whole limit (`limit`, `free`).

```fs
> {"command": "FLOW.LIMIT.LEASE", "opcode": 591,
   "payload": {"scope": "old-db", "limit": 2, "shard_id": 0, "amount": 1, "ttl_ms": 60000}}
{"owner": {"scope": "old-db", "limit": 2, "free": 1, "config_version": 0, "epoch": 1,
   "leases": {"0": {"shard_id": 0, "epoch": 1, "expires_at_ms": 1798149910253, "available": 1,
       "in_use": 0, "pending_reclaim": 0, "drain_rate": 0.0, "last_spend_at_ms": null}},
   "policy_version_hash": null},
 "lease": {"shard_id": 0, "epoch": 1, "expires_at_ms": 1798149910253, "available": 1,
   "in_use": 0, "pending_reclaim": 0, "drain_rate": 0.0, "last_spend_at_ms": null}}
```

### FLOW.LIMIT.SPEND

Uses credits of the shard. Takes `scope`, `shard_id`, `amount` and `ttl_ms`.
**Answer:** the same, with `reservation_ids`: keep them for the release.

```fs
> {"command": "FLOW.LIMIT.SPEND", "opcode": 592,
   "payload": {"scope": "old-db", "shard_id": 0, "amount": 1, "ttl_ms": 60000}}
{"owner": {"scope": "old-db", "limit": 2, "free": 1, "config_version": 0, "epoch": 1,
   "leases": {"0": {"shard_id": 0, "epoch": 1, "expires_at_ms": 1798149910258, "available": 0,
       "in_use": 1, "pending_reclaim": 0, "drain_rate": 0.0,
       "last_spend_at_ms": 1798149850258}},
   "policy_version_hash": null},
 "lease": {"shard_id": 0, "epoch": 1, "expires_at_ms": 1798149910258, "available": 0,
   "in_use": 1, "pending_reclaim": 0, "drain_rate": 0.0,
   "last_spend_at_ms": 1798149850258},
 "reservation_ids": ["flr1:1:NJExonDsJVbyokvn_m1giQ:1"]}
> {"command": "FLOW.LIMIT.SPEND", "opcode": 592,
   "payload": {"scope": "old-db", "shard_id": 0, "amount": 1, "ttl_ms": 60000}}
{"error": {"code": "GOVERNANCE_LIMIT_EXCEEDED",
   "message": "Governance credits exhausted for old-db", ...}}
```

### FLOW.LIMIT.RELEASE

Gives spent credits back: the thing ended. Takes `scope`, `shard_id` and the
`reservation_ids`.

```fs
> {"command": "FLOW.LIMIT.RELEASE", "opcode": 593,
   "payload": {"scope": "old-db", "shard_id": 0, "reservation_ids": ["flr1:1:NJExonDsJVbyokvn_m1giQ:1"]}}
{"scope": "old-db", "limit": 2, "free": 1, "config_version": 0, "epoch": 2,
 "leases": {"0": {"shard_id": 0, "epoch": 2, "expires_at_ms": 1798149910258, "available": 1,
     "in_use": 0, "pending_reclaim": 0, "drain_rate": 0.0,
     "last_spend_at_ms": 1798149850258}},
 "policy_version_hash": null}
```

### FLOW.LIMIT.GET

Reads one limit by its `scope`.

```fs
> {"command": "FLOW.LIMIT.GET", "opcode": 594, "payload": {"scope": "old-db"}}
{"scope": "old-db", "limit": 2, "free": 1, "config_version": 0, "epoch": 2,
 "leases": {"0": {"shard_id": 0, "epoch": 2, "expires_at_ms": 1798149910258, "available": 1,
     "in_use": 0, "pending_reclaim": 0, "drain_rate": 0.0,
     "last_spend_at_ms": 1798149850258}},
 "policy_version_hash": null}
```

### FLOW.LIMIT.LIST

Lists limits, those of policies too (`flow-running:...`). Takes `limit` (100
unless given, up to 1,000) and `scope`.

```fs
> {"command": "FLOW.LIMIT.LIST", "opcode": 598, "payload": {"scope": "old-db"}}
[{"scope": "old-db", "limit": 2, "free": 1, ...}]
```

## Circuits

A circuit is a switch that all workers can see. Open it when a service is down,
and workers that look at it first leave the service alone; after `open_ms` they
may try again. You open and close it: the node does not watch your calls.

### FLOW.CIRCUIT.OPEN

Opens the circuit.

| Typed name | What it does | Default |
|---|---|---|
| `scope` | The service, such as `stripe`. | required |
| `open_ms` | How long until a worker may try it again. | 30,000 |
| `failure_threshold`, `window_ms`, `min_calls`, `failure_rate_pct`, `latency_threshold_ms`, `error_classes`, `half_open_max_probes`, `half_open_success_threshold` | Your rules for opening it, kept with it so that every worker reads the same ones. | 5; none; none; none; none; none; 1; 1 |

**Answer:** the circuit.

```fs
> {"command": "FLOW.CIRCUIT.OPEN", "opcode": 586, "payload": {"scope": "stripe", "open_ms": 60000}}
{"scope": "stripe", "failure_threshold": 5, "open_ms": 60000,
 "opened_at_ms": 1798149850268, "window_ms": null, "min_calls": null,
 "failure_rate_pct": null, "latency_threshold_ms": null, "error_classes": [],
 "half_open_max_probes": 1, "half_open_success_threshold": 1, "half_open_in_flight": 0,
 "half_open_successes": 0, "half_open_started_at_ms": null, "last_failure_ms": null,
 "last_success_ms": null, "updated_at_ms": 1798149850268,
 "events": [{"at_ms": 1798149850268, "kind": "manual_open", "status": "open", "failures": 0,
    "counted": false},
   {"at_ms": 1798149850268, "kind": "opened", "status": "open", "failures": 0,
    "counted": false}],
 "status": "open", "failures": 0, "failure_count": 0, "event_count": 2}
```

### FLOW.CIRCUIT.GET

Reads one circuit by its `scope`, before you call the service. `status` is `open`
or `closed`. **Answer:** the circuit, or `null` when it was never opened.

```fs
> {"command": "FLOW.CIRCUIT.GET", "opcode": 588, "payload": {"scope": "stripe"}}
{"scope": "stripe", "status": "open", "opened_at_ms": 1798149850268, "open_ms": 60000,
 ...}
> {"command": "FLOW.CIRCUIT.GET", "opcode": 588, "payload": {"scope": "never-opened"}}
null
```

### FLOW.CIRCUIT.CLOSE

Closes it: the service is back.

```fs
> {"command": "FLOW.CIRCUIT.CLOSE", "opcode": 587, "payload": {"scope": "stripe"}}
{"scope": "stripe", "status": "closed", ...}
```

## FLOW.GOVERNANCE.OVERVIEW

Reads approvals, budgets, limits and circuits together, for an operator's page.
Takes `limit` (how many of each), `scope`, `status` and `flow_id`.

**Answer:** `approvals`, `budgets`, `limits`, `circuits` and their `counts`.

```fs
> {"command": "FLOW.GOVERNANCE.OVERVIEW", "opcode": 596, "payload": {"scope": "llm-tokens"}}
{"approvals": [],
 "budgets": [{"scope": "llm-tokens", "limit": 1000, "window_ms": 3600000,
    "window_start_ms": 1798149850202, "used": 250, "remaining": 750,
    "over_budget": false, "reservations_count": 2}],
 "limits": [], "circuits": [],
 "counts": {"approvals": 0, "pending_approvals": 0, "budgets": 1, "limits": 0, "circuits": 0,
   "open_circuits": 0, "half_open_circuits": 0}}
```
