# Schedules

A schedule makes Flows by itself: every minute, every weekday at nine, or once
next Tuesday. It is kept by the node like any Flow, so it goes on after a
restart, and in a group whichever member leads runs it. Use it in place of cron
on some machine that nobody remembers. [The overview](README.md) says how to
send a command.

| To | Use |
|---|---|
| make or change a schedule | [`FLOW.SCHEDULE.CREATE`](#flowschedulecreate) |
| read one, or all | [`FLOW.SCHEDULE.GET`](#flowscheduleget), [`FLOW.SCHEDULE.LIST`](#flowschedulelist) |
| stop it for a while | [`FLOW.SCHEDULE.PAUSE`](#flowschedulepause), [`FLOW.SCHEDULE.RESUME`](#flowscheduleresume) |
| run it now | [`FLOW.SCHEDULE.FIRE`](#flowschedulefire) |
| end it | [`FLOW.SCHEDULE.DELETE`](#flowscheduledelete) |

These commands have a typed form only.

## FLOW.SCHEDULE.CREATE

Makes a schedule. Each time it is due it makes one Flow, the **target**, which a
worker claims like any other. For one piece of work at a later time you need no
schedule: give the Flow a [`RUN_AT`](lifecycle.md#flowcreate).

**When**: give one of these.

| Typed name | What it does |
|---|---|
| `cron` | Five fields: minute, hour, day of month, month, day of week. `0 9 * * MON-FRI` is nine o'clock on weekdays, `*/15 * * * *` every quarter of an hour. |
| `every_ms` | Again and again, with this many milliseconds between, starting now or at `start_at_ms`. |
| `delay_ms` | Once, this long from now. |
| `at_ms` | Once, at this time. |

| Typed name | What it does | Default |
|---|---|---|
| `id` | The schedule's name. | required |
| `target` | The Flow to make. See below. | required |
| `kind` | `cron`, `interval`, `delay` or `one_shot`. | from the field above |
| `timezone` | For `cron`: the zone its hours are in, such as `Europe/Rome`. It follows summer time. | `Etc/UTC` |
| `start_at_ms`, `end_at_ms` | Not before, and not after, these times. | none |
| `max_fires` | End after this many. | no limit |
| `overlap_policy` | What to do when the last Flow has not ended yet. See below. | `allow` |
| `overlap_retry_ms` | With `queue_after_previous`: how long to wait before looking again. It doubles, up to 30 seconds. | 1,000 |
| `catchup_policy` | For `every_ms`: after the node was down, `fire_once` makes one Flow for all the times that were missed. | `fire_once` |
| `overwrite` | `true` replaces a schedule of this id. | `false` |
| `expected_state`, `expected_version` | With `overwrite`: only if it is still this. | not checked |

**The target**

| Field of `target` | What it does | Default |
|---|---|---|
| `type` | The Flow's type. | required |
| `state` | Its first state. | `queued` |
| `id_prefix` | Its ids are `<prefix>:<time>:<count>`, so each time makes a new Flow. | the schedule's id |
| `id` | Its id. Only for schedules that run once. | |
| `partition_key`, `priority`, `payload_ref`, `value_refs`, `correlation_id`, `parent_flow_id`, `root_flow_id` | As in [`FLOW.CREATE`](lifecycle.md#flowcreate). | as there |
| `payload`, `values` | The same, up to 8 KiB together. For more, store a [shared value](values-and-signals.md#flowvalueput) and give `payload_ref`. | none |

Give `payload_ref` and `value_refs` the references of shared values. A schedule does not
keep a value of a Flow: that one goes when
[nothing else names it](values-and-signals.md#how-long-a-replaced-value-stays).

**When the last one has not ended yet** (`overlap_policy`)

| | |
|---|---|
| `allow` | Make the next one all the same. |
| `skip` | Leave this time out. |
| `queue_after_previous` | Make it once the last one has ended. |
| `fail_schedule` | Stop the schedule in the state `failed`, for a person to look at. |

**Answer:** the schedule. `next_run_at_ms` is when it is next due. A node with
[hardly any memory left](../../deploy/README.md#memory-and-disk) answers `busy`.

A report on weekdays at nine, Rome time:

```fs
> {"command": "FLOW.SCHEDULE.CREATE", "opcode": 549,
   "payload": {"id": "daily-report", "cron": "0 9 * * MON-FRI", "timezone": "Europe/Rome",
               "target": {"type": "report", "payload": "sales"}}}
{"id": "daily-report", "kind": "cron", "state": "active", "cron": "0 9 * * MON-FRI",
 "timezone": "Europe/Rome",
 "target": {"payload": "sales", "state": "queued", "type": "report"}, ...}
```

Look at a mailbox every minute, but never twice at once:

```fs
> {"command": "FLOW.SCHEDULE.CREATE", "opcode": 549,
   "payload": {"id": "mailbox", "every_ms": 60000, "overlap_policy": "skip",
               "target": {"type": "check_mail", "id_prefix": "mail"}}}
{"id": "mailbox", "kind": "interval", "state": "active", "every_ms": 60000,
 "overlap_policy": "skip", ...}
```

Once, a moment from now. A worker then finds the Flow:

```fs
> {"command": "FLOW.SCHEDULE.CREATE", "opcode": 549,
   "payload": {"id": "welcome-ann", "delay_ms": 50,
               "target": {"type": "welcome", "id": "welcome-mail-ann", "payload": "ann@example.com"}}}
{"id": "welcome-ann", "kind": "delay", "state": "active", "delay_ms": 50, ...}
# wait 1500 ms: the time comes
> ["FLOW.CLAIM_DUE", "welcome", "WORKER", "w1"]
[{"id": "welcome-mail-ann", "payload": "ann@example.com", ...}]
> {"command": "FLOW.SCHEDULE.GET", "opcode": 550, "payload": {"id": "welcome-ann"}}
{"id": "welcome-ann", "state": "completed", "fire_count": 1,
 "end_reason": "one_shot_fired", "last_target_id": "welcome-mail-ann", ...}
```

## FLOW.SCHEDULE.GET

Reads one schedule by its `id`.

**Answer:** the schedule, or `null` when there is none. One that has ended is
kept for a while.

| Field | What it says |
|---|---|
| `state` | `active`, `paused`, `running` (making a Flow just now), `completed`, `failed` or `cancelled` |
| `next_run_at_ms` | When it is next due. |
| `fire_count`, `last_fire_at_ms`, `last_target_id` | How many Flows it made, and the last one. |
| `skipped_count`, `coalesced_count` | How many times were left out because of `overlap_policy`, and how many missed ones were made up for by one Flow. |
| `last_overlap_at_ms`, `last_overlap_reason`, `last_overlap_target_id` | The last time the Flow before was in the way. |
| `last_planning_error` | Why the next time could not be found. |
| `end_reason` | Why it ended: `one_shot_fired`, `max_fires`, `end_at_ms` or `timestamp_limit`. |
| `version` | For `expected_version`. |
| `flow_id` | The Flow that keeps the schedule. Leave it alone. |
| the others | What it was made with. |

```fs
> {"command": "FLOW.SCHEDULE.GET", "opcode": 550, "payload": {"id": "daily-report"}}
{"attempts": 0, "catchup_policy": null, "coalesced_count": 0,
 "created_at_ms": 1798149681766, "cron": "0 9 * * MON-FRI", "delay_ms": null,
 "end_at_ms": null, "end_reason": null, "every_ms": null, "fire_count": 0,
 "flow_id": "__ferricstore_schedule__:daily-report", "id": "daily-report",
 "initial_run_at_ms": 1798185600000, "kind": "cron", "last_catchup_at_ms": null,
 "last_coalesced_count": 0, "last_fire_at_ms": null, "last_overlap_at_ms": null,
 "last_overlap_reason": null, "last_overlap_target_id": null,
 "last_planning_error": null, "last_skipped_at_ms": null, "last_target_id": null,
 "max_fires": null, "next_run_at_ms": 1798185600000, "overlap_policy": "allow",
 "overlap_queued_due_at_ms": null, "overlap_retry_ms": null, "skipped_count": 0,
 "start_at_ms": null, "state": "active",
 "target": {"payload": "sales", "state": "queued", "type": "report"},
 "timezone": "Europe/Rome", "updated_at_ms": 1798149681766, "version": 2}
> {"command": "FLOW.SCHEDULE.GET", "opcode": 550, "payload": {"id": "no-such"}}
null
```

## FLOW.SCHEDULE.LIST

Lists schedules, the soonest due first.

| Typed name | What it does | Default |
|---|---|---|
| `state` | Only this state, or `all`. | `active` |
| `kind`, `target_type`, `timezone` | Only these. | all |
| `from_ms`, `to_ms` | Due between two times. | all |
| `count` | At most this many, up to 1,000. | 100 |
| `rev` | `true`: the latest first. | `false` |

**Answer:** a list of schedules.

```fs
> {"command": "FLOW.SCHEDULE.LIST", "opcode": 553, "payload": {"target_type": "report"}}
[{"id": "daily-report", "state": "active", "cron": "0 9 * * MON-FRI", ...}]
> {"command": "FLOW.SCHEDULE.LIST", "opcode": 553, "payload": {"state": "completed"}}
[{"id": "welcome-ann", "state": "completed", "end_reason": "one_shot_fired", ...}]
```

## FLOW.SCHEDULE.PAUSE

Stops a schedule until it is resumed. Use it while the system it calls is down.
Takes the `id`, and `expected_state` and `expected_version` if you like.

**Answer:** the schedule.

```fs
> {"command": "FLOW.SCHEDULE.PAUSE", "opcode": 555, "payload": {"id": "daily-report"}}
{"id": "daily-report", "state": "paused", ...}
```

## FLOW.SCHEDULE.RESUME

Lets a paused schedule go on, from the next time it is due. Takes what
`FLOW.SCHEDULE.PAUSE` takes.

**Answer:** the schedule.

```fs
> {"command": "FLOW.SCHEDULE.RESUME", "opcode": 556, "payload": {"id": "daily-report"}}
{"id": "daily-report", "state": "active", ...}
```

## FLOW.SCHEDULE.FIRE

Makes the schedule's Flow now, without waiting for its time. Use it to try a new
schedule, or for a "run now" button.

| Typed name | What it does | Default |
|---|---|---|
| `id` | The schedule. | required |
| `fire_at_ms` | Make it as if it were this time. | now |

**Answer:** `fired`, `target_id` (the Flow it made) and the `schedule`.

```fs
> {"command": "FLOW.SCHEDULE.FIRE", "opcode": 554, "payload": {"id": "daily-report"}}
{"fired": 1, "target_id": "daily-report:1798149683336:1", ...}
> ["FLOW.CLAIM_DUE", "report", "WORKER", "w1"]
[{"id": "daily-report:1798149683336:1", "payload": "sales", ...}]
```

## FLOW.SCHEDULE.FIRE_DUE

Makes the Flows of every schedule that is due. The node does this by itself, all
the time: use it in tests.

| Typed name | What it does | Default |
|---|---|---|
| `limit` | At most this many schedules. | 100 |
| `worker` | Your name. | the node's |
| `lease_ms` | How long a schedule may take to make its Flow. | 30,000 |

**Answer:** how many it looked at (`claimed`), and how many Flows it made
(`fired`), left out (`skipped`) or made up for (`coalesced`), with the `errors`.

```fs
> {"command": "FLOW.SCHEDULE.FIRE_DUE", "opcode": 552, "payload": {}}
{"claimed": 0, "coalesced": 0, "errors": [], "fired": 0, "skipped": 0}
```

## FLOW.SCHEDULE.DELETE

Ends a schedule. The Flows it made stay. Takes what `FLOW.SCHEDULE.PAUSE` takes.

**Answer:** `OK`. It can still be read for a while, in the state `cancelled`.

```fs
> {"command": "FLOW.SCHEDULE.DELETE", "opcode": 551, "payload": {"id": "daily-report"}}
"OK"
> {"command": "FLOW.SCHEDULE.GET", "opcode": 550, "payload": {"id": "daily-report"}}
{"id": "daily-report", "state": "cancelled", ...}
```
