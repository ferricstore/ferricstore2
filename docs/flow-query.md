# Querying Flows: FQL1

`FLOW.QUERY` finds Flows by what they are: their type, state, times,
attributes. It answers from committed records, so a Flow is in the answer as
soon as its write was answered. This page is the whole language, with its
errors and [the mistakes people make](#common-mistakes). A test
(`crates/wf-application/tests/query_docs.rs`) reads every query below through
the node's own parser, so they work as written.

To read one Flow you have the id of, use
[`FLOW.GET`](commands/lifecycle.md#flowget). To read what happened to
it, use [`FLOW.HISTORY`](#history-flowhistory-or-from-events). To take work,
use [`FLOW.CLAIM_DUE`](commands/claiming.md#flowclaim_due): a query never leases
anything.

## A first query

Over [HTTP](transports/http.md), a command is a list: the language version, the
query, then each parameter's name and value.

```sh
curl -u default: http://127.0.0.1:8080/v1/commands -d '{"commands":[[
  "FLOW.QUERY", "FQL1",
  "FROM runs WHERE partition_key = @tenant AND state = @state ORDER BY updated_at_ms DESC LIMIT 2 RETURN RECORDS (run_id, state, updated_at_ms)",
  "tenant", "tenant-a", "state", "failed"]]}'
```

The SDKs take the query and a map of parameters:

| SDK | A query | One Flow's history |
|---|---|---|
| TypeScript | `client.query(query, params)` | `client.history(id, options)` |
| Python | `client.query(query, params)` | `client.history(id, ...)` |
| Go | `client.FlowQuery(ctx, query, params)` | `client.History(ctx, options)` |
| Java | `client.flowQuery(query, params)` | `client.history(id, options)` |
| Elixir | `FerricStore.Flow.query(client, query, params)` | `FerricStore.Flow.history(client, id, opts)` |

Do not take the SDKs' older calls for these: `flowQuery` and `flowHistory` in
TypeScript, `flow_query` and `flow_history` in Python and Elixir,
`TelemetryFlowQuery` and `FlowHistory` in Go. They are deprecated, ask for the
Elixir server's telemetry (`FERRICSTORE.TELEMETRY`), and are refused here.

FQL1 looks like SQL and is not SQL. It starts with `FROM`, joins predicates with
`AND` only, and has four kinds of query:

| To read | Write | It needs |
|---|---|---|
| one Flow | `FROM runs WHERE ... RETURN RECORD` | `run_id =`, and `partition_key =` if the Flow was made with one |
| a page of Flows | `FROM runs WHERE ... ORDER BY ... LIMIT n RETURN RECORDS` | exactly one `partition_key =` |
| how many Flows | `FROM runs WHERE ... RETURN COUNT` | exactly one `partition_key =` |
| one Flow's events | `FROM events WHERE ... ORDER BY event_id ... LIMIT n RETURN RECORDS` | `run_id =`, and `partition_key =` if the Flow was made with one |

There is no query over all partitions. Ask each partition, or keep the Flows you
want to see together in one partition.

## Examples

One Flow by its id:

```fql
FROM runs WHERE partition_key = @tenant AND run_id = @id RETURN RECORD
```

A Flow made without a partition key is found by its id alone:

```fql
FROM runs WHERE run_id = @id RETURN RECORD (run_id, state, attempts)
```

The latest failures of a type:

```fql
FROM runs
WHERE partition_key = @tenant AND type = 'order' AND state = 'failed'
ORDER BY updated_at_ms DESC LIMIT 25
RETURN RECORDS (run_id, attempts, updated_at_ms)
```

The next page of the same query, with the cursor of the last answer:

```fql
FROM runs
WHERE partition_key = @tenant AND type = 'order' AND state = 'failed'
ORDER BY updated_at_ms DESC LIMIT 25 CURSOR @cursor
RETURN RECORDS (run_id, attempts, updated_at_ms)
```

How many are in one of several states:

```fql
FROM runs WHERE partition_key = @tenant AND state IN ('queued', 'running') RETURN COUNT
```

Flows created in a time window, the end left out:

```fql
FROM runs
WHERE partition_key = @tenant AND created_at_ms FROM @from TO @until
ORDER BY created_at_ms ASC LIMIT 100 RETURN RECORDS
```

Leases that ran out:

```fql
FROM runs
WHERE partition_key = @tenant AND state = 'running' AND lease_deadline_ms BETWEEN 1 AND @now
ORDER BY lease_deadline_ms ASC LIMIT 100 RETURN RECORDS (run_id, lease_deadline_ms)
```

By attribute, and by state metadata. A name with a dot, a space or another sign
goes in brackets:

```fql
FROM runs
WHERE partition_key = @tenant AND attribute.region = 'eu' AND attribute['customer.id'] = @customer
ORDER BY priority DESC, created_at_ms ASC LIMIT 50
RETURN RECORDS (run_id, attribute.region, attribute['customer.id'])
```

```fql
FROM runs WHERE partition_key = @tenant AND state_meta['failed']['reason'] = 'timeout' RETURN COUNT
```

Flows that lack an attribute, and Flows with no parent:

```fql
FROM runs WHERE partition_key = @tenant AND attribute.region IS MISSING RETURN COUNT
```

```fql
FROM runs WHERE partition_key = @tenant AND parent_flow_id IS NULL RETURN COUNT
```

All that came from one root:

```fql
FROM runs
WHERE partition_key = @tenant AND root_flow_id = @root
ORDER BY created_at_ms ASC LIMIT 100 RETURN RECORDS (run_id, parent_flow_id, state)
```

What happened to one Flow:

```fql
FROM events
WHERE run_id = @id AND partition_key = @tenant
ORDER BY event_id ASC LIMIT 100
RETURN RECORDS (event_id, fields['event'], fields['state'])
```

## Fields

| Field | Type | |
|---|---|---|
| `partition_key`, `run_id`, `type`, `state`, `run_state`, `parent_flow_id`, `root_flow_id`, `correlation_id` | text | `run_id` is the Flow's id, and comes back as `id` |
| `created_at_ms`, `updated_at_ms`, `next_run_at_ms`, `lease_deadline_ms` | integer | milliseconds since 1970 |
| `priority`, `attempts`, `version`, `max_active_ms` | integer | |
| `attribute.<name>`, `attribute['<name>']` | text, integer, float or boolean | one attribute |
| `state_meta.<state>.<name>`, `state_meta['<state>']['<name>']` | text, integer, float or boolean | metadata kept for one state |
| `event_id` | text | `FROM events` only |

Keywords and built-in field names are read in any case; attribute names and
values are not.

An attribute's type counts: one stored as the text `'5'` is not equal to the
integer `5`. An attribute that is a list matches when any of its items does.

A built-in field that is not set is null (`IS NULL`). An attribute that was never
given is missing (`IS MISSING`), and `IS NULL` finds only one that is there and
null.

## Predicates

| Write | Means |
|---|---|
| `field = value` | equal |
| `field IN (a, b, ...)` | equal to one of 1 to 20 different values |
| `field BETWEEN a AND b` | from `a` to `b`, both included |
| `field FROM a TO b` | from `a` up to `b`, `b` left out; only on the four time fields |
| `field IS NULL`, `field IS MISSING` | see [Fields](#fields) |

There is no `OR`, `NOT`, `!=`, `<`, `>`, `LIKE`, join or arithmetic. For one of
several values use `IN`; for "after a time" use `BETWEEN` with a far upper bound.

## Values and parameters

A value is a text in single quotes (`'it''s'` holds one quote), an integer, or a
parameter, `@name`. Give what comes from a user as a parameter; it can then never
change the query.

- Every parameter in the query must be given, and none beside them. One that is
  used twice is given once.
- The name in the map has no `@`.
- The value must have the field's type: `"5"` is no integer for `priority`.
- Floats and booleans can only be parameters.
- `LIMIT` is a number in the query, never a parameter. `CURSOR` is always a
  parameter.
- In the list form of the command, as in the `curl` above, every value is sent as
  text. The node reads it by the field's type, so `"5"` works for `priority`
  there. For an attribute it stays text: write an integer into the query.

## Order, limit and pages

`ORDER BY` takes one or two of `created_at_ms`, `updated_at_ms`,
`next_run_at_ms`, `lease_deadline_ms`, `priority`, `attempts`, `version` and
`max_active_ms`, each with `ASC` or `DESC`. Flows without the field come last
either way. Equal Flows keep one fixed order, so no page repeats or skips one of
them. `FROM events` is ordered by `event_id` alone.

`LIMIT` is 1 to 100. If more follow, the answer has `page.has_more` and a
`page.cursor`. Send the same query with `CURSOR @cursor` before `RETURN`. A
cursor:

- belongs to its query: the same predicates, parameter values and `ORDER BY`.
  `LIMIT` and the projection may change;
- lasts 5 minutes;
- is known to the node that gave it, until that node restarts. Start again from
  the first page then.

Pages read live records: a Flow that changes while you page can move to a page
you have read already, or have yet to read.

## The answer

```json
{
  "version": "ferric.flow.query.result/v1",
  "records": [{"id": "order-2", "state": "failed", "updated_at_ms": 1798138169197}],
  "page": {"has_more": true, "cursor": "fqc1_AQAAAaKp..."},
  "quality": {"exactness": "authoritative", "freshness": "current", "coverage": "complete", "pagination": "live_seek"},
  "usage": {"scanned_entries": 3, "result_records": 1}
}
```

`usage` has more counters than shown. A count has
`"result": {"kind": "count", "value": 3}` and neither `records` nor `page`. A
Flow that is not there is an empty `records`, not an error.

`RETURN RECORD` and `RETURN RECORDS` alone answer the whole record without its
payload, result and error; read those with `FLOW.GET`. A list in parentheses, up
to 32 fields, answers those only: any field above, all `attributes`, all
`state_meta`, and for events `event_id`, `fields` and `fields['<name>']`.

## Errors

A refused query says what is wrong, where, and what to write instead:

```fql-refused
FROM runs WHERE partition_key = 'tenant-a' ORDER BY updated_at_ms ASC LIMIT @n RETURN RECORDS
```

```json
{
  "code": "unsupported_query_shape",
  "message": "ERR FQL1 query shape is not supported",
  "detail": "LIMIT at the reported position must be a literal integer, not a parameter or keyword.",
  "hint": "Write a literal integer between 1 and 100 directly in the query (for example, LIMIT 25).",
  "position": {"byte": 77, "line": 1, "column": 77},
  "context": {"max_limit": 100, "min_limit": 1},
  "retryable": false,
  "safe_to_retry": false,
  "retry_after_ms": 0
}
```

- `code` is stable: decide on it, not on the texts.
- `detail` says what is wrong and `hint` how to fix it. Both are always there.
- `position` counts from 1 and is there when one place in the query is at fault.
  `column` counts characters, `byte` bytes.
- `context` holds limits and names a program can use, such as
  `supported_fields`, `supported_order_fields` or `missing_parameters`.
- Nothing of your query's values is in the reply, so it can go into a log. The
  names of missing parameters are.

Sending a refused query again does not help, except with a new cursor.

| `code` | What it means |
|---|---|
| `invalid_syntax` | The text cannot be read: a quote that is not closed, an unknown sign, no `FROM`; or a list with the same value twice, or a range whose start is after its end. |
| `unsupported_query_shape` | It can be read, but FQL1 has no such query: a part is missing, out of place or not supported. |
| `unsupported_source` | `FROM` takes `runs` and `events` only. |
| `unsupported_field` | There is no such field, or not in this place. `context` lists the fields. |
| `invalid_parameter_type` | A value has not the type of its field, is empty, or is an integer beyond 64 bits. |
| `missing_parameter` | `@name` is in the query and not in the parameters. `context.missing_parameters` names them. |
| `unexpected_parameter` | More parameters were given than the query has. |
| `invalid_parameters` | The parameters are not a map of names to values. |
| `duplicate_projection_field` | `RETURN` names a field twice. |
| `query_projection_limit_exceeded` | `RETURN` names more than 32 fields. |
| `query_too_large` | The query is longer than 16,384 bytes. |
| `query_value_too_large` | A value is longer than its field takes ([limits](#limits)). |
| `query_cursor_invalid` | The cursor was changed, is of another query or node, or came with `EXPLAIN`. |
| `query_cursor_expired` | The cursor is older than 5 minutes. |
| `query_cursor_too_large` | The cursor is longer than any the node gives. |
| `unsupported_query_version` | The version is not `FQL1`. |

## Common mistakes

| This fails | with | Write |
|---|---|---|
| `SELECT * FROM runs` | `invalid_syntax` | `FROM runs WHERE ...`: there is no `SELECT` |
| `FROM runs WHERE state = 'failed' ORDER BY updated_at_ms DESC LIMIT 10 RETURN RECORDS` | `unsupported_query_shape` | add `partition_key = @p`: a page and a count need exactly one |
| `FROM runs WHERE partition_key IN ('a', 'b') RETURN COUNT` | `unsupported_query_shape` | one query for each partition |
| `FROM runs WHERE partition_key = 'a' RETURN RECORDS` | `unsupported_query_shape` | add `ORDER BY ... LIMIT n` before `RETURN RECORDS` |
| `FROM runs WHERE partition_key = 'a' AND state = 'failed' RETURN RECORD` | `unsupported_query_shape` | `RETURN RECORD` is for one `run_id`; for more use `RETURN RECORDS` |
| `FROM runs WHERE partition_key = 'a' AND attr.region = 'eu' RETURN COUNT` | `unsupported_field` | `attribute.region` |
| `FROM runs WHERE id = 'order-1' RETURN RECORD` | `unsupported_field` | `run_id` |
| `FROM runs WHERE partition_key = 'a' ORDER BY updated_at_ms LIMIT 10 RETURN RECORDS` | `unsupported_query_shape` | `ORDER BY updated_at_ms DESC`: the direction is required |
| `FROM runs WHERE partition_key = 'a' ORDER BY run_at_ms ASC LIMIT 10 RETURN RECORDS` | `unsupported_field` | `next_run_at_ms` |
| `FROM runs WHERE partition_key = 'a' ORDER BY state ASC LIMIT 10 RETURN RECORDS` | `unsupported_query_shape` | order by a number or time field |
| `FROM runs WHERE partition_key = 'a' ORDER BY updated_at_ms DESC LIMIT 500 RETURN RECORDS` | `unsupported_query_shape` | at most `LIMIT 100`, then the cursor |
| `FROM runs WHERE partition_key = 'a' ORDER BY updated_at_ms DESC LIMIT @n RETURN RECORDS` | `unsupported_query_shape` | the number itself |
| `FROM runs WHERE partition_key = 'a' ORDER BY updated_at_ms DESC LIMIT 10 CURSOR 'fqc1_abc' RETURN RECORDS` | `unsupported_query_shape` | `CURSOR @cursor` |
| `FROM runs WHERE partition_key = 'a' AND updated_at_ms > 1000 RETURN COUNT` | `invalid_syntax` | `updated_at_ms BETWEEN 1001 AND @now` |
| `FROM runs WHERE partition_key = 'a' AND state = "failed" RETURN COUNT` | `invalid_syntax` | single quotes, or a parameter |
| `FROM runs WHERE partition_key = 'a' AND state = failed RETURN COUNT` | `unsupported_query_shape` | single quotes, or a parameter |
| `FROM runs WHERE partition_key = 'a' AND state = 'x' OR state = 'y' RETURN COUNT` | `unsupported_query_shape` | `state IN ('x', 'y')` |
| `FROM runs WHERE partition_key = 'a' AND correlation_id IS NOT NULL RETURN COUNT` | `unsupported_query_shape` | count all, and take away those that are `IS NULL` |
| `FROM runs WHERE partition_key = 'a' AND priority = '5' RETURN COUNT` | `invalid_parameter_type` | `priority = 5` |
| `FROM runs WHERE partition_key = 'a' AND priority FROM 1 TO 5 RETURN COUNT` | `unsupported_query_shape` | `priority BETWEEN 1 AND 4`: `FROM ... TO` is for times |
| `FROM events WHERE run_id = 'order-1' ORDER BY updated_at_ms ASC LIMIT 10 RETURN RECORDS` | `unsupported_query_shape` | `ORDER BY event_id ASC` |

Two more answer nothing instead of an error:

- **A Flow you know is there is not found.** It was made with a partition key, and
  the query has only its `run_id`. Add `partition_key = @p`.
- **An attribute filter finds nothing.** The attribute was stored as text and is
  compared with an integer, or the other way round.

## What a query costs

`partition_key`, `type` and `state` (with `=` or `IN`) choose what is read, and so
does a range on `updated_at_ms`. Every other predicate is checked on each Flow
read. With 1 million Flows in a partition, `attribute.region = 'eu'` alone reads
1 million; with `type` and `state` beside it, only those of that type and state.

`ORDER BY updated_at_ms` alone reads in that order and stops when the page is
full. Any other order, or a second field, reads every Flow that matches to find
the first ones.

`usage.scanned_entries` in the answer is how many were read. `EXPLAIN` before a
query answers its plan and reads nothing; `EXPLAIN ANALYZE` runs it and answers
the counters without the records. Neither takes a `CURSOR`.

```fql
EXPLAIN FROM runs
WHERE partition_key = @tenant AND type = 'order' AND attribute.region = 'eu'
ORDER BY updated_at_ms DESC LIMIT 25 RETURN RECORDS
```

In the plan (`ferric.flow.explain/v1`), `constrained_dimensions` are the
predicates that choose what is read and `residual_predicates` those that are
checked on each Flow. `order` is `native` when the page is read in its order, and
`bounded_top_k` when every Flow that matches is read first.

## Limits

| | |
|---|---|
| query | 16,384 bytes, 256 tokens |
| predicates | 12 |
| values in one `IN` | 20 |
| parameters | 64, each name at most 128 bytes |
| `ORDER BY` fields | 2 |
| `LIMIT` | 1 to 100 |
| fields in `RETURN` | 32 |
| cursor | 4,096 bytes, 5 minutes |
| `partition_key` value | 65,535 bytes |
| `run_id` value | 65,483 bytes |
| attribute and state metadata value | 256 bytes; name 64 bytes |
| any other text value | 1,024 bytes |

## History: `FLOW.HISTORY` or `FROM events`

Both read one Flow's events. `FLOW.HISTORY` answers up to 10,000 at once and
filters them; `FROM events` answers chosen fields, in pages of up to 100 with a
cursor.

```sh
curl -u default: http://127.0.0.1:8080/v1/commands -d '{"commands":[[
  "FLOW.HISTORY", "order-1", "PARTITION", "tenant-a", "COUNT", "20", "REV", "true"]]}'
```

It answers a list of `[event_id, fields]`. An event's id is
`<milliseconds>-<version>`. In the list form every field is text.

| Option | |
|---|---|
| `PARTITION` | the Flow's partition key, if it was made with one |
| `COUNT` | how many: 10,000 unless given, and at most |
| `REV` | `true`: newest first. Without it the newest `COUNT` events come oldest first |
| `FROM_EVENT`, `TO_EVENT` | between two event ids, both included |
| `FROM_MS`, `TO_MS` | between two times, both included |
| `FROM_VERSION`, `TO_VERSION` | between two versions of the Flow, both included |
| `EVENT` | one kind of event, such as `created` or `completed` |
| `WORKER` | the events of one worker |
| `VALUES` | `true`: with payload, result and error, each up to `PAYLOAD_MAX_BYTES` (64 KiB unless given, and at most) |

A Flow keeps its last 100,000 events unless its policy says otherwise.
