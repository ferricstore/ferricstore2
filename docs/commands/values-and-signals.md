# Values and signals

A Flow's payload is one value it is given when it is made. These commands store
more beside it, and tell a waiting Flow that something happened.
[The overview](README.md) says how to send a command.

| To | Use |
|---|---|
| store a large input once and share it | [`FLOW.VALUE.PUT`](#flowvalueput) |
| give a Flow a named value | [`FLOW.VALUE.PUT`](#flowvalueput) with an owner and a name |
| read values by their references | [`FLOW.VALUE.MGET`](#flowvaluemget) |
| tell a Flow about an event, and move it on | [`FLOW.SIGNAL`](#flowsignal) |

## Named values

A **named value** belongs to one Flow: `address`, `invoice_pdf`, `draft`. Steps
use them to leave results for later steps, without packing everything into the
payload. Set them

- in the write that makes or moves the Flow: the
  [`values`](lifecycle.md#changes-every-command-can-make) of `FLOW.CREATE`,
  `FLOW.TRANSITION` and the others;
- with a [signal](#flowsignal);
- on their own, with [`FLOW.VALUE.PUT`](#flowvalueput).

A name keeps its value: setting it again to something else is refused unless you
say so, with `override` here or `override_values` in the others. So two workers
cannot silently overwrite each other. Read them with
[`FLOW.GET ... VALUE <name>`](lifecycle.md#flowget). They go when the Flow goes.

## FLOW.VALUE.PUT

Stores a value and answers its reference.

Without an owner it is a **shared value**: put a large input once, and make a
thousand Flows that point at it with `PAYLOAD_REF`, in place of storing it a
thousand times. Only Flows of the same partition can point at it, so put it with
the `PARTITION` they have. With an owner and a name it is a named value of that
Flow.

```text
FLOW.VALUE.PUT <bytes> [TTL <ms>] [PARTITION <key>]
```

| Option | Typed name | What it does | Default |
|---|---|---|---|
| | `value` | The bytes. | required |
| `TTL` | `ttl_ms` | Remove a shared value after this long. Not for a named one. | keep it |
| `PARTITION` | `partition_key` | The partition of the Flows that use it. | none |
| | `owner_flow_id` | The Flow it belongs to. Goes with `name`. | none |
| | `name` | Its name there, up to 256 bytes. | none |
| | `override` | `true` replaces a value that is there. | `false` |

**Answer:** a map with `ref`, the reference to give to `PAYLOAD_REF`,
`value_refs` or [`FLOW.VALUE.MGET`](#flowvaluemget).

A node with [hardly any memory left](../../deploy/README.md#memory-and-disk) answers
`busy`. A worker that has a value to keep gives it in the command that ends or
moves the Flow, with [`values`](lifecycle.md#changes-every-command-can-make): that
one is always taken, and saves a round trip.

One price list for many Flows:

```fs
> ["FLOW.VALUE.PUT", "books 10, pens 2", "PARTITION", "shop"]
{"ref": "f:{f:jZAB0yxqcD2Vkhp3EVBQ8w}:v:s:AhAme7iKH_P82vIpDLJRzXV-:1",
 "partition_key": "shop"}
> ["FLOW.CREATE_MANY", "shop", "TYPE", "reprice",
   "PAYLOAD_REF", "f:{f:jZAB0yxqcD2Vkhp3EVBQ8w}:v:s:AhAme7iKH_P82vIpDLJRzXV-:1",
   "ITEMS", "store-1", "store-2"]
"OK"
> ["FLOW.CREATE", "store-3", "TYPE", "reprice", "PARTITION", "other-shop",
   "PAYLOAD_REF", "f:{f:jZAB0yxqcD2Vkhp3EVBQ8w}:v:s:AhAme7iKH_P82vIpDLJRzXV-:1"]
{"error": {"code": "error",
   "message": "CROSSSLOT Flow shared value refs must hash to the Flow shard", ...}}
> ["FLOW.CLAIM_DUE", "reprice", "PARTITION", "shop", "WORKER", "w1", "LIMIT", 2]
[{"id": "store-1", "payload": "books 10, pens 2", ...},
 {"id": "store-2", "payload": "books 10, pens 2", ...}]
```

A named value, which a second put may only change when it says so:

```fs
> ["FLOW.CREATE", "order-1", "TYPE", "order"]
"OK"
> {"command": "FLOW.VALUE.PUT", "opcode": 523,
   "payload": {"value": "12 Elm St", "owner_flow_id": "order-1", "name": "address"}}
{"name": "address", "version": 1, "ref": "f:{fa:239}:v:n:b3JkZXItMQ:YWRkcmVzcw:1",
 "partition_key": "__flow_auto__:239", "owner_flow_id": "order-1", "stored": true,
 "created": true}
> {"command": "FLOW.VALUE.PUT", "opcode": 523,
   "payload": {"value": "9 Oak Ave", "owner_flow_id": "order-1", "name": "address"}}
{"error": {"code": "error",
   "message": "ERR flow value address already exists with different digest; use OVERRIDE true",
   ...}}
> {"command": "FLOW.VALUE.PUT", "opcode": 523,
   "payload": {"value": "9 Oak Ave", "owner_flow_id": "order-1", "name": "address", "override": true}}
{"name": "address", "version": 2, "ref": "f:{fa:239}:v:n:b3JkZXItMQ:YWRkcmVzcw:2",
 "partition_key": "__flow_auto__:239", "owner_flow_id": "order-1", "stored": true,
 "created": false}
> ["FLOW.GET", "order-1", "VALUE", "address"]
{"id": "order-1", "values": {"address": "9 Oak Ave"}, ...}
```

## FLOW.VALUE.MGET

Reads values by their references: those `FLOW.VALUE.PUT` answers, and the
`payload_ref`, `result_ref`, `error_ref` and `value_refs` of a Flow. Use it for
values that are too large for a Flow's answer to carry (over 64 KiB).

This command has a typed form only.

| Typed name | What it does | Default |
|---|---|---|
| `refs` | The references. | required |
| `max_bytes` | Leave out a value larger than this, and say its size. | 65,536 |

**Answer:** a list in the order asked: the bytes, `null` for one that is not
there, or `{"ref", "value_size", "value_omitted"}` for one that is too large.

```fs
> ["FLOW.VALUE.PUT", "a long report", "PARTITION", "shop"]
{"ref": "f:{f:jZAB0yxqcD2Vkhp3EVBQ8w}:v:s:36j9mb_JkDYNtPd7p4qTD2VA:1",
 "partition_key": "shop"}
> {"command": "FLOW.VALUE.MGET", "opcode": 524,
   "payload": {"refs": ["f:{f:jZAB0yxqcD2Vkhp3EVBQ8w}:v:s:36j9mb_JkDYNtPd7p4qTD2VA:1"]}}
["a long report"]
> {"command": "FLOW.VALUE.MGET", "opcode": 524,
   "payload": {"refs": ["f:{f:jZAB0yxqcD2Vkhp3EVBQ8w}:v:s:36j9mb_JkDYNtPd7p4qTD2VA:1"], "max_bytes": 4}}
[{"ref": "f:{f:jZAB0yxqcD2Vkhp3EVBQ8w}:v:s:36j9mb_JkDYNtPd7p4qTD2VA:1",
  "value_size": 13, "value_omitted": true}]
```

A program that has to read a large value asks once, reads `value_size`, and asks
again with a `max_bytes` of that size.

A reference to a value of a Flow says the Flow's id and which value it is: the name
of a named one, or the payload, result or error and the Flow's version then. A value
that others refer to is kept when its Flow is removed. But if that id is used again,
and the new Flow has a value the reference fits, it gives the new one from then on.
Give each Flow an id of its own if others hold its references.

A [user limited to some partitions](server.md#acl) reads the values that are in them:
those of its Flows, and those put with a `PARTITION` of its own. For any other
reference the whole read is refused with `NOPERM`. With `PAYLOAD_REF` or `value_refs`
it attaches a value of the Flow's own partition, or one it may read. A value put
without a partition takes a user with every key, `~*`.

## FLOW.SIGNAL

Tells a Flow that something happened outside: the customer paid, a person
approved, the webhook came. The signal goes into the Flow's
[history](reading.md#flowhistory), may leave named values with it, and may move
it to its next state. It needs no lease.

```text
FLOW.SIGNAL <id> SIGNAL <name> [IF_STATE <state> ...] [TRANSITION_TO <state>] [IDEMPOTENCY_KEY <key>] [option value ...]
```

| Option | Typed name | What it does | Default |
|---|---|---|---|
| `SIGNAL` | `signal` | What happened, in a name of your own. | required |
| `IF_STATE` | `if_state` | Only if the Flow is in this state, or one of several; else the signal is refused and leaves nothing. | any state |
| `TRANSITION_TO` | `transition_to` | Move it to this state. Needs `IF_STATE`. | stay |
| `RUN_AT` | `run_at_ms` | With a move: not to be claimed before this time. | now |
| `IDEMPOTENCY_KEY` | `idempotency_key` | The event's own id. A second signal with it changes nothing and answers as the first. | none |
| `VALUE` name value | `values` | Leave this named value. | none |
| `VALUE_REF` name ref | `value_refs` | The same, by reference. | none |
| `OVERRIDE_VALUE` name | `override_values` | Let this name be replaced. | none |
| `DROP_VALUE` name | `drop_values` | Take this name away. | none |
| `PARTITION` | `partition_key` | The Flow's partition. | none |

**Answer:** `OK`.

A node with [hardly any memory left](../../deploy/README.md#memory-and-disk) answers
`busy` to a signal without `TRANSITION_TO`. One that moves its Flow is taken: a
Flow that waits for it could not end otherwise.

An order waits in a state that no worker claims, until the payment provider
calls back. The provider may call twice, so its event id is the key:

```fs
> ["FLOW.CREATE", "order-7", "TYPE", "shop", "STATE", "awaiting_payment"]
"OK"
> ["FLOW.SIGNAL", "order-7", "SIGNAL", "paid", "IF_STATE", "awaiting_payment",
   "TRANSITION_TO", "paid", "IDEMPOTENCY_KEY", "evt_81", "VALUE", "receipt", "R-556"]
"OK"
> ["FLOW.SIGNAL", "order-7", "SIGNAL", "paid", "IF_STATE", "awaiting_payment",
   "TRANSITION_TO", "paid", "IDEMPOTENCY_KEY", "evt_81", "VALUE", "receipt", "R-556"]
"OK"
> ["FLOW.CLAIM_DUE", "shop", "STATE", "paid", "WORKER", "packer-1", "VALUE", "receipt"]
[{"id": "order-7", "run_state": "paid", "values": {"receipt": "R-556"}, ...}]
```

A signal that only leaves a note:

```fs
> ["FLOW.CREATE", "ticket-1", "TYPE", "ticket"]
"OK"
> ["FLOW.SIGNAL", "ticket-1", "SIGNAL", "customer_wrote", "VALUE", "last_message", "any news?"]
"OK"
> ["FLOW.GET", "ticket-1", "VALUE", "last_message"]
{"id": "ticket-1", "state": "queued", "version": 2,
 "values": {"last_message": "any news?"}, ...}
```

| Refusal | Why |
|---|---|
| `ERR flow state mismatch` | It is not in a state that `IF_STATE` names. |
| `ERR flow signal idempotency conflict` | The key was used by a signal with other content. |
| `ERR flow not found` | There is no such Flow in that partition. |

To wait for a time in place of an event, give the Flow a `RUN_AT`. To start work
at a time or again and again, use a [schedule](schedules.md).
