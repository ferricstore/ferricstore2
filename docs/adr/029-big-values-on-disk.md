# ADR-029: A running Flow's values above 64 KiB go to disk once they wait

Status: accepted (2026-12-04). Solo decision after the embedded spike of
3 Dec; the user agreed it holds for a node serving clients as much as for
one embedded in an application ("the big value to disk i think is
relevant also for not embedded") and asked to build it without hurting
the server ("make sure you don't hit the server side"). Proposed on
3 Dec as "at the end of their round"; built that way first, measured
worse for Flows done within a second, and changed to the delay below. No
independent review is claimed. Amended by ADR-054 (24 Dec 2026): a big value does
not wait in memory while the node is short of it, and what is on its way to disk
at once is sized by the machine. Amended by ADR-055 (28 Dec 2026): that is one sum
with the finished Flows and replaced values on their way. Amended by
[ADR-059](059-a-change-logs-what-it-changed.md) (29 Dec 2026): every change that
knows what its Flow was names what it left.

## Context

A Flow's values before this change:

- A create logs its payload (`Logged::Create`) and a completion its result
  (`Logged::Complete`). The log record is each value's durable copy; a
  replicated entry carries it to the followers.
- The shard's record held the payload and the result while the Flow ran
  and after it finished, until the Flow moved to the cold files (ADR-016).
- A running Flow's replaced versions past `kept_memory_bytes` (16 KiB)
  move to the cold writer at the end of a round and become references
  (file, offset, length) that hold their file (ADR-016 phase D).
- A read returns a value inline up to 64 KiB (`DEFAULT_PAYLOAD_MAX_BYTES`;
  `payload_max_bytes` may not exceed it) and reports a larger one as
  omitted with its size, as Elixir does; `FLOW.VALUE.MGET` with a larger
  `max_bytes` returns its bytes.

The embedded spike (`spikes/embedded` on `claude/embedded-spike`, macOS,
4 shards, background priority), heap-profiled with dhat by allocation
site. 1,000 Flows with a 2 MiB payload and a 2 MiB result, 100 agents
each creating, claiming and completing one at a time: 1,620 MiB live at
the peak, of which

| MiB | what |
|---|---|
| 640 | snapshot captures: each shard's image copies its records' values (`capture.rs`) |
| 386 | the records' payloads and results |
| 206 | logged changes encoded for the log, and 64 more in a log block |
| 164 | finished Flows' images on their way to the cold files, 128 more in the cold writer |

A backlog (the same 1,000 Flows created first, then worked by 100
agents) kept every payload in memory until claimed: 6.7 GB footprint four
seconds after the creates, and each snapshot copied the backlog again.

## Decision

- **A big value is a payload, result or error above 64 KiB**, larger than
  any read returns inline. Smaller ones stay where they are, and nothing a
  client reads changes. Named values are not covered yet.
- **It goes to disk once it has waited in memory.** A running Flow's big
  value that is still in memory `value_disk_after` (2 s by default) after
  the change that set it goes to the cold writer, into the files kept
  versions use. Once durable, the record names its place and drops the
  bytes. A Flow done sooner never writes it a second time: a finished Flow
  takes its values to disk inside its own image, read back from a value
  file when there. Schedules keep their definition in memory (their poll
  reads it every second). At most 64 MiB a shard are on their way at once;
  the rest wait in their Flows.
- **The domain carries the place, the node the file.** `WorkflowRecord`'s
  values are `FlowValue`: the bytes, or `OnDisk` (file, offset, length;
  boxed, so a record is no bigger). Reading the bytes back and holding the
  file are the node's: `FlowMeta::placed` holds each value's file, beside
  the place the record names; a value replaced while on disk passes its
  hold to the kept version, which the next after-image carries as kept
  versions do (read back).
- **Images**: a snapshot names the place (`3`, file, offset, length) and
  a restore holds the file again; a cold image and a portable image
  (ADR-022) read the bytes back; a logged after-image names "the value the
  Flow has" (`4`), which every member and every replay holds at that point
  of the log, from the change that set it: in memory, or in the Flow's
  cold image where its member demoted the finished Flow sooner than the
  leader (demotion is each member's own). A member applying the image
  takes its own copy, in memory or on disk.
- **Every member moves its own values**, a follower as it applies the
  change that set them, a member installing a snapshot after its install.
- **Reads are unchanged**: inline up to 64 KiB; a value on disk is above
  that, so a read reports it omitted with its size, and `FLOW.VALUE.MGET`,
  history values, a rewind and an idempotent create's check read the file.
  The page cache is the cache.

Not built: admission by bytes (each shard's backlog bounded by the bytes
it holds waiting, not only by items, ADR-017). A burst of big creates
still sits in memory until its values have waited and been written.

## Alternatives

- **At the end of its round** (the first build). Every big value went to a
  value file as soon as its round was durable. For the 100-agent case,
  where a Flow lives about a second, each payload was written to a value
  file, read back and written again with its Flow's image: the cold writer
  fell behind and every queue in front of it grew. Peak footprint 4.4 to
  5.2 GB against main's 1.6 to 1.8 GB, 2,943 MiB live at the peak.
- **The value file first, the log carrying only the place.** One write of
  each value, but a round with a big value waits for two syncs in turn, and
  a replicated entry must carry the bytes anyway. Kept for later, for a
  node of its own.
- **The log record as the value's home.** One write, but a segment could
  then be removed only once every value in it moved, tying log retention to
  Flows' lifetimes.
- **A cap on value size.** Bounds each value, not the number in flight.

## Consequences

- A backlog's values leave memory once they wait: memory follows the
  values in flight and the delay, not the backlog. Snapshots name them
  instead of copying them, so the data directory grows less too.
- A Flow done within the delay costs nothing new.
- A value of a Flow that waited is written twice (the log, then a value
  file) and read back once when the Flow finishes.
- The snapshot capture still copies values in memory: the 100-agent case
  keeps its 512 to 640 MiB of captures. Bounding that, and the replay's
  transient memory on reopen, are separate changes.

## Verification

RED first (`tests/queue_node/big_values.rs`): a big payload's Flow left
the cold files empty ("cold files hold 0 of 100000 bytes"), for each of a
payload going to disk, a snapshot naming it and a crash replaying it; and
under the first build, a Flow done at once put 300,335 bytes on disk for a
100,000-byte payload and result, a value file and its image. After: those
pass, with a replaced payload on disk read across a rewind and a crash, an
after-image naming the payload on disk (the log holds it once) and replayed,
the 2 s delay, values up to 64 KiB staying in memory, and a replicated
group whose members each move their own and whose snapshot carries the
bytes to a member that installs it (`replica_big_values.rs`).

Measured on macOS, main (c26d207) against this change, alternating:

| | main | this change |
|---|---|---|
| 100 agents, 2 MiB, peak live (dhat) | 1,620, 1,544, 1,250 MiB | 1,464, 1,114, 1,156 MiB |
| backlog, footprint 4 s after the creates | 6.7, 6.7 GB | 1.0, 2.0 GB |
| backlog, peak footprint while worked | 7.6, 7.3 GB | 6.0, 4.8 GB |
| backlog, data directory | 9.8, 10.2 GB | 4.7, 6.6 GB |
| backlog, Flows worked a second | 94, 94 | 102, 93 |

The server with small values (the parity rig's `ab.sh`: the SDK queue
benchmark, 400,000 Flows, 4 clients, six alternating pairs): 249.6k to
273.0k Flows a second against 262.5k to 273.7k, CPU 7.8 to 8.1 ms per 1k
Flows against 7.8 to 8.0, RSS 413 to 438 MB against 404 to 463 (within
either arm's spread). Idle after 1.6M Flows (`mem.sh`): footprint 908 and
844 MB against 850 and 861. A Flow's fields grow by one pointer for the
holds; its record not at all (both checked by tests). macOS only; the
change is platform independent.

Amendment (5 Dec): a value on its way to disk is placed only when the Flow
still holds exactly the bytes written. The writer and the shard share
those bytes until the shard settles the answer, and the shard compares
them, where a CRC32 of the bytes was compared before. A value changed
meanwhile to other bytes of the same length and CRC32 was placed, and
the Flow read back its old bytes. Kept versions (ADR-016) are checked the
same way. The shared bytes live from the write until the shard settles,
within the 64 MiB a shard sends at once.

