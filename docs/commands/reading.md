# Reading and counting Flows

These commands change nothing and lease nothing. Use them for dashboards,
support questions and tests. [The overview](README.md) says how to send a
command.

| To | Use |
|---|---|
| read one Flow | [`FLOW.GET`](lifecycle.md#flowget) |
| see what happened to it, step by step | [`FLOW.HISTORY`](#flowhistory) |
| find Flows by type, state, time or attribute | [`FLOW.QUERY`](#flowquery) |
| see which indexes answer queries | [`FLOW.QUERY.INDEXES`](#flowqueryindexes) |
| count a type's Flows by state | [`FLOW.INFO`](#flowinfo) |
| count one state, or by attribute | [`FLOW.STATS`](#flowstats) |
| list the attributes in use, and their values | [`FLOW.ATTRIBUTES`](#flowattributes), [`FLOW.ATTRIBUTE_VALUES`](#flowattribute_values) |
| remove what is past its retention now | [`FLOW.RETENTION_CLEANUP`](#flowretention_cleanup) |

## FLOW.HISTORY

Reads what happened to one Flow: every claim, move, retry and signal, with its
time and who did it. Use it to answer "why did this order take four hours?", and
to find the event to [rewind](forks.md#flowrewind) or [fork](forks.md#flowfork)
from.

```text
FLOW.HISTORY <id> [PARTITION <key>] [COUNT <n>] [REV true] [option value ...]
```

| Option | Typed name | What it does | Default |
|---|---|---|---|
| `PARTITION` | `partition_key` | The Flow's partition, if it was made with one. | none |
| `COUNT` | `count` | At most this many: the newest ones, oldest first. | 10,000, the most |
| `REV` | `rev` | `true`: newest first. | `false` |
| `EVENT` | `event` | Only this kind of event. | all |
| `WORKER` | `worker` | Only the events of this worker. | all |
| `FROM_MS`, `TO_MS` | `from_ms`, `to_ms` | Between two times, both included. | all |
| `FROM_EVENT`, `TO_EVENT` | `from_event`, `to_event` | Between two event ids, both included. | all |
| `FROM_VERSION`, `TO_VERSION` | `from_version`, `to_version` | Between two versions of the Flow, both included. | all |
| `VALUES` | `values` | `true`: with the payload, result and error of each event. | `false` |
| `PAYLOAD_MAX_BYTES` | `payload_max_bytes` | Leave out those larger than this. | 65,536, the most |

**Answer:** a list of `[event id, fields]`. An event id is
`<milliseconds>-<version>`. Here **a field is text**, also when it is a number. A Flow
that is not there has an empty list.

```fs
> ["FLOW.CREATE", "order-1", "TYPE", "order"]
"OK"
> ["FLOW.CLAIM_DUE", "order", "WORKER", "w1", "RETURN", "jobs_compact"]
[["order-1", "__flow_auto__:239", "w1:1798149681343:1", 1]]
> ["FLOW.RETRY", "order-1", "w1:1798149681343:1", "FENCING", 1, "ERROR", "printer is out of paper"]
"OK"
> ["FLOW.HISTORY", "order-1"]
[["1798149681337-1",
  {"event": "created", "at": "1798149681337", "state": "queued", "lease_owner": "",
   "attempts": "0", ...}],
 ["1798149681343-2",
  {"event": "claimed", "at": "1798149681343", "state": "running", "lease_owner": "w1",
   "attempts": "0", ...}],
 ["1798149681352-3",
  {"event": "retry", "at": "1798149681352", "state": "queued", "lease_owner": "",
   "attempts": "1", ...}]]
> ["FLOW.HISTORY", "order-1", "EVENT", "retry", "VALUES", true]
[["1798149681352-3",
  {"at": "1798149681352", "attempts": "1", "correlation_id": "",
   "created_at_ms": "1798149681337", "error_ref": "f:{fa:239}:v:e:order-1:3",
   "event": "retry", "fencing_token": "1", "id": "order-1", "lease_deadline_ms": "",
   "lease_owner": "", "next_run_at_ms": "1798149682411", "parent_flow_id": "",
   "payload_ref": "", "priority": "0", "result_ref": "", "rewound_to_event_id": "",
   "root_flow_id": "order-1", "state": "queued", "type": "order",
   "updated_at_ms": "1798149681352", "version": "3", "retry_backoff_base_ms": "1000",
   "retry_backoff_kind": "exponential", "retry_backoff_max_ms": "30000",
   "retry_decision": "scheduled", "retry_exhausted_to": "failed",
   "retry_jitter_pct": "20", "retry_max_retries": "3",
   "retry_next_run_at_ms": "1798149682411", "retry_run_state": "queued",
   "error": "printer is out of paper", "error_size": 23}]]
```

| Event | What happened |
|---|---|
| `created` | It was made. |
| `claimed` | A worker took it. |
| `lease_extended` | The worker holds it for longer. |
| `step_continued` | It went to its next step and stayed with the worker. |
| `transitioned` | It went to another state. |
| `retry` | An attempt failed. |
| `released` | A worker handed it back. `reason` says why. |
| `signaled` | A signal came. `signal` is its name. |
| `value_put` | A named value was stored. |
| `children_spawned` | It started children. |
| `child_completed`, `child_failed`, `child_cancelled` | One of its children ended. |
| `children_cancelled` | It ended, and its children were cancelled. |
| `completed`, `failed`, `cancelled` | It ended. |
| `rewound` | It was put back. `rewound_to_event_id` says where to. |

A Flow keeps its newest 100,000 events, unless its
[policy](policies.md#flowpolicyset) says otherwise, and
[the values they name](values-and-signals.md#how-long-a-replaced-value-stays).

## FLOW.QUERY

Finds Flows: the failed orders of a tenant, everything that has waited since
yesterday, the family of one parent. It has a small language of its own, and
[a page of its own](../flow-query.md) with every clause, error and limit.

```text
FLOW.QUERY FQL1 <query> [<parameter> <value> ...]
```

```fs
> ["FLOW.CREATE_MANY", "tenant-a", "TYPE", "invoice", "STATE", "sent", "ITEMS", "i-1", "", "i-2", ""]
"OK"
> ["FLOW.QUERY", "FQL1",
   "FROM runs WHERE partition_key = @tenant AND state = 'sent' RETURN COUNT",
   "tenant", "tenant-a"]
{"quality": {"coverage": "complete", "exactness": "authoritative", "freshness": "current",
   "pagination": "none"},
 "result": {"kind": "count", "value": 2},
 "usage": {"duplicate_entries": 0, "hydrated_records": 0, "memory_high_water_bytes": 0,
   "range_pages": 1, "range_seeks": 1, "residual_checks": 4, "response_bytes": 0,
   "result_records": 1, "scanned_bytes": 0, "scanned_entries": 2, "wall_time_us": 0},
 "version": "ferric.flow.query.result/v1"}
```

## FLOW.QUERY.INDEXES

Says which indexes the node answers queries from, and whether they are complete.
Use it when a query is refused for want of an index, or after an upgrade.

```text
FLOW.QUERY.INDEXES [<index id>]
```

**Answer:** `indexes`, a list. `state` is `active` and `queryable` is `true` when
an index can be used, and `fields` are what it finds by, in order.

```fs
> ["FLOW.QUERY.INDEXES", "flow_catalog_partition_type_state_updated"]
{"contract_version": "ferric.flow.query.indexes/v1",
 "indexes": [{"id": "flow_catalog_partition_type_state_updated", "state": "active",
    "queryable": true,
    "fields": [{"direction": "asc", "encoding": "hashed", "name": "partition_key"},
      {"direction": "asc", "encoding": "hashed", "name": "type"},
      {"direction": "asc", "encoding": "hashed", "name": "state"},
      {"direction": "asc", "encoding": "ordered", "name": "updated_at_ms"}],
    ...}],
 "observed_at_ms": 1798149681363, "registry": {"catalog_version": 1, "epoch": 1},
 "services": {"lifecycle_worker": "ready", "registry": "ready", "statistics_store": "ready",
   "statistics_worker": "ready"},
 "statistics_max_age_ms": 300000}
```

## FLOW.INFO

Counts the Flows of a type in the five states every type has. It is the quick
look at a queue: how much waits, how much runs, how much failed.

```text
FLOW.INFO <type> [PARTITION <key>]
```

Without a partition it counts the Flows that were made without one.

**Answer:** `queued`, `running`, `completed`, `failed`, `cancelled`, and
`inflight`: how many are leased. Flows in states of your own, such as `paid`, are
in none of them: count those with [`FLOW.STATS`](#flowstats).

```fs
> ["FLOW.CREATE_MANY", "tenant-a", "TYPE", "email", "ITEMS", "e-1", "", "e-2", "", "e-3", ""]
"OK"
> ["FLOW.CLAIM_DUE", "email", "PARTITION", "tenant-a", "WORKER", "w1", "RETURN", "jobs_compact"]
[["e-1", "tenant-a", "w1:1798149681369:1", 1]]
> ["FLOW.INFO", "email", "PARTITION", "tenant-a"]
{"cancelled": 0, "completed": 0, "failed": 0, "inflight": 1,
 "partition_key": "tenant-a", "queued": 2, "running": 1, "type": "email"}
```

## FLOW.STATS

Counts the Flows of a type in one state, any state of yours included, or those
with given attributes.

```text
FLOW.STATS <type> [STATE <state>] [ATTRIBUTE <name> <value> ...] [PARTITION <key>]
```

| Option | Typed name | What it does | Default |
|---|---|---|---|
| `STATE` | `state` | The state. `any` counts all of them and needs an attribute. | `queued` |
| `ATTRIBUTE` name value | `attributes` | Only Flows with this attribute. | all |
| `PARTITION` | `partition_key` | Only this partition. | Flows made without one |

`STATE any` finds attributes that the type's policy
[indexes](policies.md#flowpolicyset).

**Answer:** `type`, `state`, `attributes` and `count`.

```fs
> ["FLOW.POLICY.SET", "ticket", "INDEXED_ATTRIBUTES", "region,plan"]
{"type": "ticket", "indexed_attributes": ["region", "plan"], ...}
> ["FLOW.CREATE", "t-1", "TYPE", "ticket", "STATE", "open", "ATTRIBUTE", "region", "eu", "ATTRIBUTE", "plan", "pro"]
"OK"
> ["FLOW.CREATE", "t-2", "TYPE", "ticket", "STATE", "open", "ATTRIBUTE", "region", "us"]
"OK"
> ["FLOW.CREATE", "t-3", "TYPE", "ticket", "STATE", "answered", "ATTRIBUTE", "region", "eu"]
"OK"
> ["FLOW.STATS", "ticket", "STATE", "open"]
{"attributes": {}, "count": 2, "state": "open", "type": "ticket"}
> ["FLOW.STATS", "ticket", "STATE", "any", "ATTRIBUTE", "region", "eu"]
{"attributes": {"region": "eu"}, "count": 2, "state": "any", "type": "ticket"}
```

## FLOW.ATTRIBUTES

Lists the indexed attributes of a type, and how many Flows have each. Use it to
fill the filter menu of a dashboard.

```text
FLOW.ATTRIBUTES <type> [STATE <state>] [COUNT <n>] [PARTITION <key>]
```

`STATE` is `queued` unless given; `any` looks at every state. `COUNT` is 100
unless given, and up to 1,000. Only attributes that the type's policy
[indexes](policies.md#flowpolicyset) are listed.

**Answer:** a list of `{name, count}`, the most used first.

```fs
> ["FLOW.ATTRIBUTES", "ticket", "STATE", "any"]
[{"count": 3, "name": "region"}, {"count": 1, "name": "plan"}]
```

## FLOW.ATTRIBUTE_VALUES

Lists the values of one indexed attribute, and how many Flows have each: how
many tickets for each region.

```text
FLOW.ATTRIBUTE_VALUES <type> <attribute> [STATE <state>] [COUNT <n>] [PARTITION <key>]
```

The options are those of [`FLOW.ATTRIBUTES`](#flowattributes).

**Answer:** a list of `{value, count}`, the most used first.

```fs
> ["FLOW.ATTRIBUTE_VALUES", "ticket", "region", "STATE", "any"]
[{"count": 2, "value": "eu"}, {"count": 1, "value": "us"}]
> ["FLOW.ATTRIBUTE_VALUES", "ticket", "region", "STATE", "open"]
[{"count": 1, "value": "eu"}, {"count": 1, "value": "us"}]
```

## FLOW.RETENTION_CLEANUP

Removes ended Flows whose retention is over, and ends the Flows that ran past
their `MAX_ACTIVE_MS`. The node does both by itself: use this in tests, or to
free space now. A Flow whose type is [kept in the archive](archive.md) stays until
it is there, and is not counted.

```text
FLOW.RETENTION_CLEANUP [LIMIT <n>]
```

| Option | Typed name | What it does | Default |
|---|---|---|---|
| `LIMIT` | `limit` | At most this many at once. | 100 |
| | `continuation` | The last answer's `continuation`, to go on from there. | from the start |

**Answer:** how many were removed: `flows`, their `history` and `values`;
`active_timeouts`, how many were ended; and `more?` with a `continuation` when
there is more to do.

```fs
> ["FLOW.CREATE", "tmp-1", "TYPE", "scratch", "MAX_ACTIVE_MS", 50]
"OK"
# wait 200 ms: nobody worked on it in time
> ["FLOW.RETENTION_CLEANUP", "LIMIT", 1000]
{"active_timeouts": 1, "continuation": null, "flows": 0, "history": 0, "more?": false,
 "values": 0}
> ["FLOW.GET", "tmp-1", "PAYLOAD"]
{"id": "tmp-1", "state": "failed",
 "error": {"max_active_ms": 50, "reason": "max_active_ms"}, ...}
```
