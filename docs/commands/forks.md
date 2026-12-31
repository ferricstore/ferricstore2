# Going back and trying another way

A Flow keeps its history, so it can start again from any point of it.
**Rewinding** puts the Flow itself back. **Forking** leaves it alone and makes
copies that start from that point, to try other ways side by side.
[The overview](README.md) says how to send a command.

| To | Use |
|---|---|
| run a Flow again from an earlier point | [`FLOW.REWIND`](#flowrewind) |
| run copies of it from an earlier point | [`FLOW.FORK`](#flowfork) |
| see how the copies do | [`FLOW.FORK.GET`](#flowforkget) |
| stop the copies | [`FLOW.FORK.CANCEL`](#flowforkcancel) |

## FLOW.REWIND

Puts a Flow back to where it was at an event of its
[history](reading.md#flowhistory): the state and the payload it had then. Use it
to run failed Flows again after you fixed the bug that broke them.

```text
FLOW.REWIND <id> TO_EVENT <event id> [EXPECT_STATE <state>] [RUN_AT <ms>] [REASON <text>] [PARTITION <key>]
```

| Option | Typed name | What it does | Default |
|---|---|---|---|
| `TO_EVENT` | `to_event` | The event to go back to, from `FLOW.HISTORY`. | required |
| `EXPECT_STATE` | `expect_state` | Only if it is in this state now, such as `failed`. | not checked |
| `RUN_AT` | `run_at_ms` | Not to be claimed before this time. | now |
| `REASON` | `reason` | Why. Kept in the history. | none |
| `PARTITION` | `partition_key` | Its partition. | none |

**Answer:** `OK`. The history stays, and gains a `rewound` event.

A deploy broke the PDF step. Once it is fixed, the Flow runs again from where it
was made:

```fs
> ["FLOW.CREATE", "pdf-1", "TYPE", "pdf", "PAYLOAD", "invoice 7"]
"OK"
> ["FLOW.CLAIM_DUE", "pdf", "WORKER", "w1", "RETURN", "jobs_compact"]
[["pdf-1", "__flow_auto__:193", "w1:1798149741745:1", 1]]
> ["FLOW.FAIL", "pdf-1", "w1:1798149741745:1", "FENCING", 1, "ERROR", "font is missing"]
"OK"
> ["FLOW.HISTORY", "pdf-1"]
[["1798149741737-1", {"event": "created", "state": "queued", ...}],
 ["1798149741745-2", {"event": "claimed", "state": "running", ...}],
 ["1798149741752-3", {"event": "failed", "state": "failed", ...}]]
> ["FLOW.REWIND", "pdf-1", "TO_EVENT", "1798149741737-1", "EXPECT_STATE", "failed", "REASON", "font added"]
"OK"
> ["FLOW.CLAIM_DUE", "pdf", "WORKER", "w1"]
[{"id": "pdf-1", "state": "running", "payload": "invoice 7", ...}]
```

It is refused while a worker holds the Flow, for a Flow that has children or a
parent, and for an event the history does not have
(`ERR flow rewind target event not found`).

One that is [kept in S3](archive.md) comes back with
[`FLOW.ARCHIVE.RESTORE`](archive.md#flowarchiverestore) first.

## FLOW.FORK

Makes copies of a Flow as it was at an event, and leaves the Flow alone. Use it
to compare: the same conversation from the same point with two prompts, three
runs of each. The copies are Flows of their own, set apart from real work, and go
away by themselves.

```text
FLOW.FORK <id> TO_EVENT <event id> GROUP <group> ARM <arm> [COUNT <n>] [TTL <ms>] [option value ...]
```

| Option | Typed name | What it does | Default |
|---|---|---|---|
| `TO_EVENT` | `to_event` | The event to start from. | required |
| `GROUP` | `group` | The experiment's name: up to 64 letters, digits, `.`, `_` and `-`. | required |
| `ARM` | `arm` | The way this copy tries, such as `prompt-b`: up to 32 of the same. | required |
| `COUNT` | `count` | How many copies, up to 100. | 1 |
| `TTL` | `ttl_ms` | How long the copies are kept, up to a year. | 7 days |
| `ATTRIBUTE` name value | `attributes` | Attributes for the copies. | the Flow's own |
| `RUN_AT` | `run_at_ms` | Not to be claimed before this time. | now |
| `EXPECTED_VERSION` | `expected_version` | Only if the Flow's `version` is still this. | not checked |
| `PARTITION` | `partition_key` | The Flow's partition. | none |

**Answer:** the `ids` of the copies, and the `type` and `partition_key` they were
given. Sent twice, it answers the same and makes nothing new. A user limited to
some partitions needs the right to read and to write both the Flow's partition and
`__flow_fork__:<group>`, as in `~acme:* ~__flow_fork__:*`.

Ordinary claims never see the copies. A worker for one arm asks for it with
`FORK_GROUP` and `ARM`, and the type of the *original*:

```fs
> ["FLOW.CREATE", "chat-1", "TYPE", "agent", "STATE", "answer", "PAYLOAD", "Where is my order?"]
"OK"
> ["FLOW.HISTORY", "chat-1"]
[["1798149741771-1", {"event": "created", "state": "answer", ...}]]
> ["FLOW.FORK", "chat-1", "TO_EVENT", "1798149741771-1", "GROUP", "tone", "ARM", "short"]
{"arm": "short", "event_id": "1798149741771-1", "group": "tone",
 "ids": ["chat-1~tone~short~0"], "partition_key": "__flow_fork__:tone",
 "source_id": "chat-1", "type": "agent#fork:tone:short"}
> ["FLOW.FORK", "chat-1", "TO_EVENT", "1798149741771-1", "GROUP", "tone", "ARM", "friendly"]
{"arm": "friendly", "ids": ["chat-1~tone~friendly~0"], ...}
> ["FLOW.CLAIM_DUE", "agent", "WORKER", "w1", "FORK_GROUP", "tone", "ARM", "short"]
[{"id": "chat-1~tone~short~0", "run_state": "answer", "payload": "Where is my order?",
  "lease_token": "w1:1798149741792:1", "fencing_token": 1, ...}]
> ["FLOW.COMPLETE", "chat-1~tone~short~0", "w1:1798149741792:1", "FENCING", 1,
   "PARTITION", "__flow_fork__:tone", "RESULT", "It arrives today."]
"OK"
```

## FLOW.FORK.GET

Reads an experiment: every arm with its copies, and how many are in which state.
Read a copy's result with [`FLOW.GET`](lifecycle.md#flowget), in the partition the
answer names.

```text
FLOW.FORK.GET <group>
```

**Answer:** `arms`, by name, each with `counts` by state and `runs`. A group that
is not there has no arms. Up to 1,000 copies are listed.

```fs
> ["FLOW.FORK.GET", "tone"]
{"arms": {"friendly": {"counts": {"answer": 1},
     "runs": [{"attempts": 0, "id": "chat-1~tone~friendly~0", "state": "answer",
        "updated_at_ms": 1798149741784, "version": 1}],
     "type": "agent#fork:tone:friendly"},
   "short": {"counts": {"completed": 1},
     "runs": [{"attempts": 0, "id": "chat-1~tone~short~0", "state": "completed",
        "updated_at_ms": 1798149741799, "version": 3}],
     "type": "agent#fork:tone:short"}},
 "group": "tone", "partition_key": "__flow_fork__:tone"}
```

## FLOW.FORK.CANCEL

Cancels every copy of an experiment that has not ended.

```text
FLOW.FORK.CANCEL <group> [REASON <text>]
```

**Answer:** `cancelled`, the ids it cancelled; `already_terminal`, how many had
ended before; and `failed`, those it could not cancel. Send it again for these.

```fs
> ["FLOW.FORK.CANCEL", "tone", "REASON", "short wins"]
{"already_terminal": 1, "cancelled": ["chat-1~tone~friendly~0"], "failed": [],
 "group": "tone"}
```
