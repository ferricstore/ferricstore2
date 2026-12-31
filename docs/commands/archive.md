# Keeping finished Flows

A finished Flow goes when its [retention](policies.md#flowpolicyset) ends. A type
whose policy names a class of the archive is kept: the node writes its Flows,
with their history and values, into packs in an S3 bucket, and only then lets
them go. An operator [sets the bucket and the classes](../../deploy/README.md#finished-flows-in-s3).
[The overview](README.md) says how to send a command.

| To | Use |
|---|---|
| keep the finished Flows of a type | [`FLOW.POLICY.SET`](policies.md#flowpolicyset) with `ARCHIVE` |
| see what is kept and what waits | [`FLOW.ARCHIVE.STATUS`](#flowarchivestatus) |

This version writes packs and tells of them. It has no command yet that reads a
Flow back.

How it goes:

- **When its retention ends**, the Flow waits for others, an hour unless your
  operator set another time, and they are written together. Until then it can be
  read as before.
- **Once it is in the bucket**, it is gone from the node: `FLOW.GET` answers
  `null` and its id is free.
- **A Flow is never lost between the two.** It goes only after the store has
  confirmed the pack. While the store cannot be reached, Flows wait on the node.
- **The policy is read when the retention ends.** Naming a class today keeps the
  Flows that are there already.
- **A [fork's copies](forks.md) are not kept**: they take the type's policy without
  the class.

## FLOW.ARCHIVE.STATUS

Tells what is in the archive, what waits for it, and what went wrong last.

```text
FLOW.ARCHIVE.STATUS
```

**Answer:** `configured`, whether this node has an archive; `last_error` and
`last_error_at_ms`, why the last try failed, `null` once one goes well; and
`classes`, a map for each:

| Field | What it says |
|---|---|
| `class` | its name |
| `packs`, `flows` | how many packs it has, and how many Flows are in them |
| `bytes`, `raw_bytes` | what they take in the bucket, and what they took before they were compressed |
| `finished_from_ms`, `finished_to_ms` | when the first and the last of these Flows ended |
| `begun` | packs being written, or left unfinished; the node deletes those |
| `waiting`, `waiting_bytes` | the Flows that wait, and what they take on disk |
| `waiting_since_ms` | when the retention of the first of them ended, whether it can be read or not |
| `unreadable` | those of them that cannot be read, because their file is damaged or that of a value they refer to: they stay on the node |

It needs the right to `FLOW.INFO` on every key, since it tells of all types. A
[temporary login](server.md#temporary-logins) with a `TYPE` may not ask. In a group
the leader answers.

```fs
> ["FLOW.POLICY.SET", "invoice", "ARCHIVE", "audit"]
{"type": "invoice", "generation": 1, "archive": "audit", ...}
> ["FLOW.ARCHIVE.STATUS"]
{"configured": true, "last_error": null, "last_error_at_ms": null,
 "classes": [
   {"class": "audit", "packs": 0, "flows": 0, "bytes": 0, "raw_bytes": 0, "begun": 0,
    "finished_from_ms": null, "finished_to_ms": null, "unreadable": 0,
    "waiting": 0, "waiting_bytes": 0, "waiting_since_ms": null}]}
```
