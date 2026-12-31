# Keeping finished Flows

A finished Flow goes when its [retention](policies.md#flowpolicyset) ends. A type
whose policy names a class of the archive is kept: the node writes its Flows,
with their history and values, into packs in an S3 bucket, and only then lets
them go. An operator [sets the bucket and the classes](../../deploy/README.md#finished-flows-in-s3).
[The overview](README.md) says how to send a command.

| To | Use |
|---|---|
| keep the finished Flows of a type | [`FLOW.POLICY.SET`](policies.md#flowpolicyset) with `ARCHIVE` |
| read one that is kept | [`FLOW.ARCHIVE.GET`](#flowarchiveget) |
| see which Flows are kept | [`FLOW.ARCHIVE.LIST`](#flowarchivelist) |
| bring one back, to rewind it or to query it | [`FLOW.ARCHIVE.RESTORE`](#flowarchiverestore) |
| see how much is kept and what waits | [`FLOW.ARCHIVE.STATUS`](#flowarchivestatus) |
| delete one for good | [`FLOW.ARCHIVE.ERASE`](#flowarchiveerase) |

How it goes:

- **When its retention ends**, the Flow waits for others, an hour unless your
  operator set another time, and they are written together. Until then it can be
  read as before.
- **Once it is in the bucket**, it is gone from the node: `FLOW.GET` answers
  `null` and its id is free. `FLOW.GET` never looks in the archive, so it is always
  quick; ask `FLOW.ARCHIVE.GET` for what may be older.
- **A Flow is never lost between the two.** It goes only after the store has
  confirmed the pack. While the store cannot be reached, Flows wait on the node.
- **The policy is read when the retention ends.** Naming a class today keeps the
  Flows that are there already.
- **A [fork's copies](forks.md) are not kept**: they take the type's policy without
  the class.

## FLOW.ARCHIVE.GET

Reads one Flow of the archive. Use it to show what is older than its retention,
such as last year's order.

```text
FLOW.ARCHIVE.GET <id> [PARTITION <key>] [FROM <ms>] [TO <ms>] [HISTORY <n>] [MAXBYTES <n>]
```

| Option | Typed name | What it does | Default |
|---|---|---|---|
| `PARTITION` | `partition_key` | The partition it was made with. A Flow made with one is not found without it. | none |
| `FROM`, `TO` | `from_ms`, `to_ms` | It finished between these times, both included. | any time |
| `HISTORY` | `history` | Send this many of its events, the last ones, up to 10,000. | 0 |
| `MAXBYTES` | `max_bytes` | Leave out a payload, result, error or value larger than this, and say its size. | no limit |

**Answer:** the Flow as [`FLOW.GET`](lifecycle.md#flowget) told it with its
payload and all its values, and two fields more: `history` when you ask for it, and
`archive` with the `class` and the `pack` it is in. `null` when no pack has it; one
that still waits for its pack is read with `FLOW.GET`.

- **An id that was used again** is in the archive once for each time. You get the
  last one; `TO` finds one before it.
- **It takes as long as the bucket does**, usually three small reads. `FROM` and `TO` make a
  search over years of packs shorter. It gives up after 20 seconds.
- **`unreadable` in `archive`** names packs that are damaged and may have a later Flow
  of this id, or had one that was deleted, and `why`. It is empty when all is well.
- **What cannot be told is an error, never `null`:** the bucket does not answer, the
  Flow has to be thawed first, or a pack that may have it is damaged. A Flow that a
  rule of the bucket deleted is `null`.
- **An answer has at most 64 MiB**, as everywhere. Use `MAXBYTES` for Flows with more.
- Four reads run at a time on a node and 64 wait; one more is answered `busy`.

It needs the right to `FLOW.GET` on the partition, or on every key without one, and
a [temporary login](server.md#temporary-logins) with a `TYPE` reads Flows of that
type. Every member of a group answers.

```fs
> ["FLOW.POLICY.SET", "invoice", "ARCHIVE", "audit"]
{"type": "invoice", "generation": 1, "archive": "audit", ...}
> {"command": "FLOW.RUN_STEPS_MANY", "opcode": 548,
   "payload": {"type": "invoice", "worker": "billing", "states": ["draft", "sent"],
               "payload": "3 books", "result": "paid", "retention_ttl_ms": 1,
               "items": [{"id": "invoice-7", "partition_key": "acme"}]}}
"OK"
# wait 1000 ms: its retention ends, and it goes to the bucket
> ["FLOW.GET", "invoice-7", "PARTITION", "acme"]
null
> ["FLOW.ARCHIVE.GET", "invoice-7", "PARTITION", "acme", "HISTORY", 1]
{"id": "invoice-7", "partition_key": "acme", "type": "invoice", "state": "completed",
 "payload": "3 books", "result": "paid", "updated_at_ms": 1798149437993,
 "history": [["1798149437993-3", {"event": "completed", "state": "completed", ...}]],
 "archive": {"class": "audit", "pack": "01a2c9ff-03c6-7d45-8cef-054731c16be8", "unreadable": []},
 ...}
> ["FLOW.ARCHIVE.GET", "invoice-8", "PARTITION", "acme"]
null
```

## FLOW.ARCHIVE.LIST

Lists the Flows of a type in the archive, the newest pack first and in each the
Flow first that finished last. Use it to find an id, or to go through all there
is. It reads the packs' indexes alone, so it also works while the Flows themselves
are in a storage class that has to be thawed.

```text
FLOW.ARCHIVE.LIST <type> [PARTITION <key>] [STATE <state>] [FROM <ms>] [TO <ms>] [LIMIT <n>] [CURSOR <cursor>]
```

| Option | Typed name | What it does | Default |
|---|---|---|---|
| `PARTITION` | `partition_key` | Only Flows of this partition. | all |
| `STATE` | `state` | Only those that finished in this state: `completed`, `failed`, `cancelled` or one of your own. | all |
| `FROM`, `TO` | `from_ms`, `to_ms` | Only those that finished between these times, both included. | any time |
| `LIMIT` | `limit` | At most this many, up to 1,000. | 100 |
| `CURSOR` | `cursor` | Go on where the answer with this cursor ended. | the start |

**Answer:** `flows`, each with `id`, `partition_key`, `type`, `state`,
`created_at_ms`, `finished_at_ms`, `version`, `class` and `pack`; `cursor`, `null`
once that is all; and `unreadable`, the packs that cannot be read and `why`.

- **Go on until `cursor` is `null`.** An answer may have fewer Flows than `LIMIT`, or
  none, and a cursor: a list looks into 64 packs at a time.
- **A Flow may be listed twice**, with the same `id` and `version`, when it changed its
  place on the node while a pack was made. Both are the same.
- **What a rule of the bucket deleted** is listed until the rule deletes the index too,
  and up to an hour longer by a node that has the index in memory.

It needs the right to `FLOW.QUERY` on the partition, or on every key without one,
and a temporary login with a `TYPE` lists that type. Every member of a group answers.

```fs
> ["FLOW.ARCHIVE.LIST", "invoice", "PARTITION", "acme", "LIMIT", 10]
{"flows": [
   {"id": "invoice-7", "partition_key": "acme", "type": "invoice", "state": "completed",
    "created_at_ms": 1798149437993, "finished_at_ms": 1798149437993, "version": 3,
    "class": "audit", "pack": "01a2c9ff-03c6-7d45-8cef-054731c16be8"}],
 "cursor": null, "unreadable": []}
> ["FLOW.ARCHIVE.LIST", "invoice", "STATE", "failed"]
{"flows": [], "cursor": null, "unreadable": []}
```

## FLOW.ARCHIVE.RESTORE

Brings one Flow of the archive back to the node, a finished Flow as it was. Use it
when reading is not enough: to run it again with [`FLOW.REWIND`](forks.md#flowrewind),
or to find it with a [query](reading.md#flowquery).

```text
FLOW.ARCHIVE.RESTORE <id> [PARTITION <key>] [FROM <ms>] [TO <ms>] [RETENTION_TTL_MS <ms>]
```

| Option | Typed name | What it does | Default |
|---|---|---|---|
| `PARTITION` | `partition_key` | The partition it was made with. | none |
| `FROM`, `TO` | `from_ms`, `to_ms` | It finished between these times, both included. | its last run |
| `RETENTION_TTL_MS` | `retention_ttl_ms` | How long it stays from now on. | as long as it stayed the first time |

**Answer:** the Flow as [`FLOW.GET`](lifecycle.md#flowget) tells it now, and
`archive` with the `class` and the `pack` it is in, as `FLOW.ARCHIVE.GET` says it.

- **It is the same Flow**, with its history, its values and the time it finished. Values
  of other Flows that it refers to come back with it when they are gone, and go with
  the last Flow that names them.
- **Nothing happens because of it**: no parent is told, and no worker gets it.
- **It stays in the archive too.** When its retention ends again it goes, and is written
  to a new pack only if something was done to it. A rule of the bucket deletes it by
  the age of its first pack, also while it is back.
- **Wait for the answer** before you send what needs the Flow: the bucket is read first.
- **A node short of memory or disk** refuses it as `busy`, as it refuses new Flows.

It needs the right to `FLOW.CREATE`, and to read and write the partition, or every
key without one: the answer tells the Flow. A temporary login with a `TYPE` brings
Flows of that type back. In a group the leader answers.

| Error | Why |
|---|---|
| `ERR flow already exists` | The node has a Flow of this id, or has it back already. |
| `ERR flow not found` | It is in no pack, or in none that finished at that time. |
| `ERR a later Flow of the id may be in a pack that cannot be read, ...` | You named no `TO`, and the last run cannot be told. Name the time you mean. |
| `ERR a later Flow of the id was in ... and is deleted; TO says which one is meant` | The last run is gone from the bucket. Name the time of the one you mean. |
| `ERR the Flow refers to ..., which names another value by now` | The id of the Flow that had the value was used again, or it had none when this Flow was packed. Read it with `FLOW.ARCHIVE.GET`. |
| `ERR the Flow refers to ..., which cannot be read here` | The file of the Flow that has the value is damaged. Read it with `FLOW.ARCHIVE.GET`. |
| `ERR flow is too large: ...` | It takes more than one change may, about 31 MiB. Read it with `FLOW.ARCHIVE.GET`. |

```fs
> ["FLOW.ARCHIVE.RESTORE", "invoice-7", "PARTITION", "acme", "RETENTION_TTL_MS", 86400000]
{"id": "invoice-7", "partition_key": "acme", "type": "invoice", "state": "completed",
 "updated_at_ms": 1798149437993, "terminal_retention_until_ms": 1798235840112,
 "archive": {"class": "audit", "pack": "01a2c9ff-03c6-7d45-8cef-054731c16be8", "unreadable": []},
 ...}
> ["FLOW.GET", "invoice-7", "PARTITION", "acme"]
{"id": "invoice-7", "partition_key": "acme", "type": "invoice", "state": "completed", ...}
```

## FLOW.ARCHIVE.STATUS

Tells what is in the archive, what waits for it, and what went wrong last.

```text
FLOW.ARCHIVE.STATUS [OBJECTS <true|false>]
```

| Option | Typed name | What it does | Default |
|---|---|---|---|
| `OBJECTS` | `objects` | Name the objects in the bucket that the node reads, two for each pack. For an operator who [compares them with the bucket](../../deploy/README.md#erased-flows-versions-and-backups) after a restore. | `false` |

**Answer:** `configured`, whether this node has an archive; `last_error` and
`last_error_at_ms`, why the last try failed, `null` once one goes well; `objects`, a list of
names, when you ask for it; and `classes`, a map for each:

| Field | What it says |
|---|---|
| `class` | its name |
| `packs`, `flows` | how many packs it has, and how many Flows are in them; one that is in two [counts twice](#flowarchivelist) |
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
> ["FLOW.ARCHIVE.STATUS"]
{"configured": true, "last_error": null, "last_error_at_ms": null,
 "classes": [
   {"class": "audit", "packs": 1, "flows": 1, "begun": 0,
    "finished_from_ms": 1798149437993, "finished_to_ms": 1798149437993, "unreadable": 0,
    "waiting": 0, "waiting_bytes": 0, "waiting_since_ms": null, ...}]}
```

## FLOW.ARCHIVE.ERASE

Takes one Flow out of the archive for good. Use it when somebody asks you to
delete what you keep of them. **It cannot be taken back.**

```text
FLOW.ARCHIVE.ERASE <id> [PARTITION <key>] [FROM <ms>] [TO <ms>]
```

| Option | Typed name | What it does | Default |
|---|---|---|---|
| `PARTITION` | `partition_key` | The partition it was made with. A Flow made with one is not found without it. | none |
| `FROM`, `TO` | `from_ms`, `to_ms` | Only runs that finished between these times, both included. | every run of the id |

**Answer:** `flows` and `packs`, how many it was taken out of how many; and `node`,
what the node still has of the id:

| `node` | What it means |
|---|---|
| `null` | nothing |
| `finished` | It finished and its retention has not ended. It goes then, and is not archived unless something is done to it before. |
| `running` | It runs. It is archived when it ends: erase it then. |

- **The answer comes when it is done**: each pack that had the Flow is written again
  without it, and the old one is deleted from the bucket. All others stay as they were,
  and can be read all the time.
- **An error means that something is left.** What could be done is done. Send it again
  once the reason is gone; it goes on from there. When nothing is found any more the
  answer has zeros and is no error.
- **A pack that is damaged or has to be thawed** cannot be written again. The error names
  the object: thaw it, or delete it if you can do without the Flows in it.
- **It takes a second or so for each pack**, and one runs at a time: another is answered
  `busy`, as one that has to wait more than 10 seconds for a pack that is being made.
- **Not reached**: copies of its values in other Flows that refer to them, your backups,
  and versions that the bucket keeps, until they end. The node's own files have it until
  they are compacted.
- **After a restore from a backup** that is older than the erase, the Flow is back: erase it
  again. The rest of its pack needs
  [the bucket's versions](../../deploy/README.md#erased-flows-versions-and-backups).
- **The rest of the pack are new objects** for the bucket, so a rule counts their age anew.

It needs the right to `FLUSHALL`, which `+@admin` and `+@dangerous` give, and to read
and write the partition, or every key without one. In a group the leader answers.

| Error | Why |
|---|---|
| `ERR not all is erased: ... was begun and not finished, and may have it; ...` | A node ended while it made a pack. What there is of it is deleted at the time the error says. |
| `ERR not all is erased: <object>: ...` | This object is damaged, or has to be thawed. |
| `ERR not all is erased: there are packs it did not look into in 20 seconds; ask again` | There are many packs, or the bucket is slow. |
| `ERR the archive cannot be read now: ...` | The bucket does not answer. |

```fs
> ["FLOW.ARCHIVE.ERASE", "invoice-7", "PARTITION", "acme"]
{"flows": 1, "packs": 1, "node": "finished"}
> ["FLOW.ARCHIVE.GET", "invoice-7", "PARTITION", "acme"]
null
> ["FLOW.ARCHIVE.ERASE", "invoice-7", "PARTITION", "acme"]
{"flows": 0, "packs": 0, "node": "finished"}
```
