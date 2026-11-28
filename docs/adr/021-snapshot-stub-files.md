# ADR-021: Snapshots write each finished Flow's stub once

Status: accepted (2026-11-28). Solo decision after the user's "yea look"
(why CPU per Flow grows with the Flows a node keeps); no independent review
is claimed.

## Context

CPU per 1k Flows on the SDK queue benchmark grows with the finished Flows a
node keeps: 7.95 ms at 400k Flows against 9.26 ms at 1.6M (fa11d41, whole
runs profiled with `sample`). Of the extra busy samples per 1k Flows (5.98
to 7.52), snapshots account for 73%: capturing on the shard threads (0.58,
most of it encoding stubs) and writing, hashing and checking on the
snapshot thread (0.54). The rest is larger indexes (catalog, removal
schedule, table).

ADR-016 made finished Flows stubs, but every snapshot still encodes,
writes, hashes and decodes every stub: about 250 bytes each, so the last
snapshot of the 1.6M run is 327 MB, more than the 256 MB of log written
between two snapshots. With R finished Flows kept and a snapshot every S
Flows of log, each Flow pays for R/S stubs written: at 10M finished Flows,
a 2.5 GB snapshot for every 256 MB of log, and a capture stall on every
shard to encode its share.

A stub does not change: a finished Flow's stub is replaced only when the
Flow changes (a rewind, a fencing retry that changes it) or is removed, and
retention removes stubs in removal order.

## Decision

- **Stub files.** A stub is written to disk once, by the first snapshot
  after the Flow became one, into the stub file of its removal hour
  (`stubs/<hour>.stubs` in the data directory, one per hour for the whole
  node, as cold files are per removal hour). A stub file is a run of
  chunks, each a `u32` length, the CRC32 of the chunk and one shard's new
  stubs of that hour in the stub encoding images used. The snapshot thread
  appends every shard's chunks and syncs the files before it writes the
  snapshot, whose body names each stub file it uses with its length.
- **What a shard image keeps of its stubs.** Its low removal: the earliest
  removal it has scheduled, so every stub of an earlier removal is gone;
  and the stubs written to a stub file that left out of removal order (a
  rewind or a change, or a removal while an earlier one is still pending),
  each as its removal time and cold location, the identity of a stub on
  disk. Removals in order cost nothing: the low removal passes them.
- **Loading** reads each named stub file up to its length, checks every
  chunk and restores each stub unless its removal is before the low removal
  of the shard it belonged to, found by partition with the snapshot's shard
  count, or it is listed as gone. Restored stubs are found by partition
  with the node's shard count, as before, so a restart may change it; a
  gone stub still in a named file stays listed by the shard it now belongs
  to.
- **Lifetime.** A snapshot names the stub files of every hour from the
  hour of its lowest low removal on; one it no longer names is deleted once
  it is written. Opening truncates each named file to its named length (a
  failed snapshot's appends) and deletes stub files no snapshot names.
- **A failed snapshot** leaves the stubs it would have written to the next
  one: each capture is told the last snapshot written, and a shard writes
  again the stubs of a capture whose snapshot was not.
- Snapshot body version 18. Replicated members' snapshots (ADR-018, every
  Flow in full) do not change here.

## Consequences

A snapshot's size, its stub encoding and its write follow the hot Flows
and the stubs made since the last snapshot, not every Flow kept; a restart
still reads every kept stub once. Stub files take about 200 bytes per kept
finished Flow on disk (314 MB after 1.6M Flows), as the stub section did
in each snapshot, and the current hour's file also keeps the stubs already
removed during that hour until it ends.

Measured against fa11d41 on the SDK queue benchmark (4 clients),
alternating runs: 400k Flows level (8.0 ms of CPU per 1k Flows either
way); 1.6M Flows 9.5 to 9.1 ms (median of three, lower in each pair), RSS
after the run 1.95 to 1.33 GB, the last snapshot 327 to 21 MB; 4M Flows
10.95 to 9.8 ms, RSS 4.79 to 2.25 GB. Memory fell because a snapshot no
longer builds one buffer of every stub and decodes it again to check,
pages the allocator kept.

Still growing with kept Flows: a capture scans the whole table for its hot
Flows (0.18 busy samples per 1k Flows at 1.6M, against 0.64 for the whole
capture), and the larger catalog, removal schedule and table cost the rest
of what grows. Not decided here: shrinking the stub encoding, a table of
hot Flows for the capture, and the same change for replicated members'
snapshots.
