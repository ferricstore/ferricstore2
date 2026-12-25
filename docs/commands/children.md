# Parents and children

One Flow can start others and wait until they are done: an order with a parcel
for each warehouse, a book with a Flow for each chapter, an agent that asks
three others. The node counts the children for you and moves the parent on when
the last one ends. [The overview](README.md) says how to send a command.

## FLOW.SPAWN_CHILDREN

Makes a group of children for a Flow, and says what the parent does when they
end. Children and the parent's change are one write: all of it happens, or none.

```text
FLOW.SPAWN_CHILDREN <parent id> PARTITION <key> GROUP <name> FENCING <n> [option value ...] ITEMS <id> <type> <payload> ...
```

| Option | Typed name | What it does | Default |
|---|---|---|---|
| | `id` | The parent. | required |
| `PARTITION` | `partition_key` | The parent's partition. The children go there too. | required |
| `GROUP` | `group_id` | A name for this group of children, up to 128 bytes. A second spawn of the same group with the same children answers `OK` and makes nothing. | required |
| `FENCING` | `fencing_token` | The parent's fencing token. | required |
| `LEASE_TOKEN` | `lease_token` | The parent's lease token, when a worker holds it. | none |
| `FROM_STATE` | `from_state` | Only if the parent is in this state: `running` when it is held. | not checked |
| `WAIT_STATE` | `wait_state` | The state the parent waits in. Choose one that no worker claims. | required, unless `WAIT none` |
| `WAIT` | `wait` | `all`: until every child has ended. `any`: until one has completed. `none`: do not wait; the parent goes to `SUCCESS` at once. | `all` |
| `SUCCESS` | `success` | The state the parent goes to when it need not wait any longer. A worker can claim it there at once. | required |
| `FAILURE` | `failure` | The state it goes to when a child fails and that counts. | required |
| `ON_CHILD_FAILED` | `on_child_failed` | `fail_parent`: one failed child sends the parent to `FAILURE`. `ignore`: a failed child counts as ended. | `fail_parent` |
| `ON_PARENT_CLOSED` | `on_parent_closed` | What becomes of children that still run when the parent ends or need not wait for this group any longer: `cancel_children`, or `abandon_children`, which lets them go on. With `WAIT none` they go on until the parent ends. | `cancel_children` |
| `RETENTION_TTL_MS`, `MAX_ACTIVE_MS`, `HISTORY_MAX_EVENTS`, `HISTORY_HOT_MAX_EVENTS` | the same in small letters | For every child, as in [`FLOW.CREATE`](lifecycle.md#flowcreate). | as there |

Children live beside their parent, which is why they and its change can be one write.
`ITEMS MIXED <id> <partition> <type> <payload> ...` names a partition for each child,
but one that is not the parent's is refused, except for the few names that happen to
be stored in the same place. In the typed form the children are `children`, a list of maps that take
`FLOW.CREATE`'s options, and `exhaust_to` may hold `success` and `failure`.
Options beside `children`, such as `type`, `priority` or `values`, hold for all
of them. Up to 100,000 children.

**Answer:** `OK`.

An order is split into two parcels, and goes on when both are packed:

```fs
> ["FLOW.CREATE", "order-1", "TYPE", "order", "PARTITION", "shop", "STATE", "paid"]
"OK"
> ["FLOW.CLAIM_DUE", "order", "PARTITION", "shop", "WORKER", "w1", "RETURN", "jobs_compact"]
[["order-1", "shop", "w1:1798149548200:1", 1]]
> ["FLOW.SPAWN_CHILDREN", "order-1", "PARTITION", "shop", "GROUP", "parcels",
   "LEASE_TOKEN", "w1:1798149548200:1", "FENCING", 1, "FROM_STATE", "running", "WAIT_STATE", "packing",
   "WAIT", "all", "SUCCESS", "packed", "FAILURE", "needs_help",
   "ITEMS", "parcel-1", "parcel", "3 books", "parcel-2", "parcel", "1 lamp"]
"OK"
> ["FLOW.GET", "order-1", "PARTITION", "shop"]
{"id": "order-1", "state": "packing", "lease_owner": null,
 "child_groups": {"parcels": {"child_partitions": {"parcel-1": "shop", "parcel-2": "shop"},
     "children": {"parcel-1": "running", "parcel-2": "running"},
     "exhaust_to": {"failure": "needs_help", "success": "packed"},
     "on_child_failed": "fail_parent", "on_parent_closed": "cancel_children",
     "request_hash": "6e7ea3d7a9e11bacb6ada9ff8e26a3656961391612d901ccbeb2df3453c90db0",
     "resolved": null, "results": {},
     "summary": {"cancelled": 0, "completed": 0, "failed": 0, "total": 2},
     "wait": "all"}},
 ...}
```

Workers take the parcels like any other Flow. When the last one is done, the
order moves by itself:

```fs
> ["FLOW.CLAIM_DUE", "parcel", "PARTITION", "shop", "WORKER", "w2", "LIMIT", 2, "RETURN", "jobs_compact"]
[["parcel-1", "shop", "w2:1798149548212:1", 1],
 ["parcel-2", "shop", "w2:1798149548212:1", 1]]
> ["FLOW.COMPLETE", "parcel-1", "w2:1798149548212:1", "FENCING", 1, "PARTITION", "shop"]
"OK"
> ["FLOW.GET", "order-1", "PARTITION", "shop"]
{"id": "order-1", "state": "packing", ...}
> ["FLOW.COMPLETE", "parcel-2", "w2:1798149548212:1", "FENCING", 1, "PARTITION", "shop"]
"OK"
> ["FLOW.GET", "order-1", "PARTITION", "shop"]
{"id": "order-1", "state": "packed",
 "child_groups": {"parcels": {"child_partitions": {"parcel-1": "shop", "parcel-2": "shop"},
     "children": {"parcel-1": "completed", "parcel-2": "completed"},
     "exhaust_to": {"failure": "needs_help", "success": "packed"},
     "on_child_failed": "fail_parent", "on_parent_closed": "cancel_children",
     "request_hash": "6e7ea3d7a9e11bacb6ada9ff8e26a3656961391612d901ccbeb2df3453c90db0",
     "resolved": "success",
     "results": {"parcel-1": {"status": "completed"}, "parcel-2": {"status": "completed"}},
     "summary": {"cancelled": 0, "completed": 2, "failed": 0, "total": 2},
     "wait": "all"}},
 ...}
```

Ask three models the same question and go on with the first answer, in the typed
form. The parent waits in `asked`. When one has answered, the other two are
cancelled:

```fs
> ["FLOW.CREATE", "ask-1", "TYPE", "question", "PARTITION", "lab"]
"OK"
> {"command": "FLOW.SPAWN_CHILDREN", "opcode": 544,
   "payload": {"id": "ask-1", "partition_key": "lab", "group_id": "models", "fencing_token": 0,
               "from_state": "queued", "wait_state": "asked", "wait": "any",
               "on_child_failed": "ignore",
               "exhaust_to": {"success": "answered", "failure": "no_answer"},
               "type": "model_call", "payload": "Why is the sky blue?",
               "children": [{"id": "ask-1-a"}, {"id": "ask-1-b"}, {"id": "ask-1-c", "priority": 2}]}}
"OK"
> ["FLOW.CLAIM_DUE", "model_call", "PARTITION", "lab", "WORKER", "w3", "RETURN", "jobs_compact"]
[["ask-1-c", "lab", "w3:1798149548236:1", 1]]
> ["FLOW.COMPLETE", "ask-1-c", "w3:1798149548236:1", "FENCING", 1, "PARTITION", "lab", "RESULT", "Scattering."]
"OK"
> ["FLOW.GET", "ask-1", "PARTITION", "lab"]
{"id": "ask-1", "state": "answered", ...}
```

A child cannot live in another partition:

```fs
> ["FLOW.CREATE", "trip-1", "TYPE", "trip", "PARTITION", "berlin"]
"OK"
> {"command": "FLOW.SPAWN_CHILDREN", "opcode": 544,
   "payload": {"id": "trip-1", "partition_key": "berlin", "group_id": "hotels", "fencing_token": 0,
               "wait": "none", "exhaust_to": {"success": "booked", "failure": "stuck"},
               "children": [{"id": "hotel-1", "type": "hotel", "partition_key": "rome"}]}}
{"error": {"code": "error",
   "message": "CROSSSLOT Flow dependency keys must hash to the same shard", ...}}
```

Good to know:

- Each child has `parent_flow_id`, `parent_partition_key` and `root_flow_id`, so
  a [query](../flow-query.md) finds a family.
- The parent reads its children's results itself, with
  [`FLOW.GET`](lifecycle.md#flowget).
- A Flow can have several groups, one after another. A group that is done
  cancels its own children only, never those of another group.
- A parent that ended stays ended. Children that go on after it
  (`abandon_children`) still have their results in its group.
- A parent may end with its spawn (`WAIT none` and `SUCCESS completed`). The
  children it has just made go on; those of its earlier groups are cancelled.
- A child or a parent cannot be [rewound](forks.md#flowrewind).

| Refusal | Why |
|---|---|
| `ERR flow child group idempotency conflict` | The group is there, with other children or options. |
| `ERR flow parent is terminal` | The parent has ended. |
| `ERR flow running state is only entered by FLOW.CLAIM_DUE` | `running` is named as `SUCCESS`, `FAILURE` or `WAIT_STATE`. |
| `ERR stale flow lease` | The parent is held, and the tokens are not the current ones. |
| `ERR flow already exists` | A child's id is taken. |
| `CROSSSLOT Flow dependency keys must hash to the same shard` | A child names another partition than the parent's. |
