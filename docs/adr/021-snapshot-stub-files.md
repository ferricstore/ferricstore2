# ADR-021: Snapshots write each finished Flow's stub once

Status: accepted (2026-11-28). Solo decision after the user's "yea look"
(why CPU per Flow grows with the Flows a node keeps); no independent review
is claimed. Amended by ADR-054 (24 Dec 2026): new stubs are handed over in
chunks of 768 KiB at most, so an hour's file has several a snapshot, and a stub
says by a mark which capture handed it over. Amended by ADR-056 (28 Dec 2026):
the files are synced as they are written, not only at the end.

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
  and the stubs written to a stub file that left from that removal on (a
  rewind or a change, or a removal while an earlier one is still pending),
  each as its removal time and cold location, the identity of a stub on
  disk. A stub that left stays listed by its shard for as long as its stub
  file exists: a snapshot names every file from the hour of its lowest low
  removal on, so a Flow finishing later with an earlier removal (a shorter
  retention, a clock gone back, a node opened with another retention) would
  name the file again, and restore a stub the low removal had passed. Each
  capture is told the hour of the oldest stub file that exists and drops
  the entries of earlier hours, whose files no snapshot can name again; it
  writes only those from the low removal on, as the restore skips the rest.
- **Loading** reads each named stub file up to its length, checks every
  chunk and restores each stub unless its removal is before the low removal
  of the shard it belonged to, found by partition with the snapshot's shard
  count, or it is listed as gone. Restored stubs are found by partition
  with the node's shard count, as before, so a restart may change it; a
  stub it skips (gone, or removed before the low removal) stays listed as
  gone by the shard it now belongs to, so a later snapshot that names its
  file under a lower low removal does not restore it. A stub is told from
  one that left by the order of the stub file: a cold file's id is used
  again once the highest files were deleted before a restart, so a Flow
  that finishes later can share a stub's removal and cold location (as
  can the stubs of two shards), so each listing as gone, kept by the shard
  that listed it, skips one stub of that shard, the first in the stub
  files.
- **Lifetime.** A snapshot names the stub files of every hour from the
  hour of its lowest low removal on; one it no longer names is deleted once
  it is written. Opening truncates each named file to its named length (a
  failed snapshot's appends) and deletes stub files no snapshot names.
- **A failed snapshot** leaves the stubs it would have written to the next
  one: each capture is told the last snapshot written, and a shard writes
  again the stubs of a capture whose snapshot was not. A snapshot that is in
  place but whose directory could not be synced is not failed in that way:
  after a crash it or the one before is the newest, so the stub files keep
  every length it names and every file the one before names, the shards
  keep its stubs as written, and the log and the older snapshots stay until
  a later snapshot is durable.
- Snapshot body version 18. Replicated members' snapshots (ADR-018, every
  Flow in full) do not change here.

## Consequences

A snapshot's size, its stub encoding and its write follow the hot Flows
and the stubs made since the last snapshot, not every Flow kept; a restart
still reads every kept stub once. Stub files take about 200 bytes per kept
finished Flow on disk (314 MB after 1.6M Flows), as the stub section did
in each snapshot, and the current hour's file also keeps the stubs already
removed during that hour until it ends; the shard lists those stubs as
gone for as long: 32 bytes each in its memory, and the vector's room at most
four times that (11.5 MB of entries at the end of an hour of 100 removals a
second; with a retention under an hour, more than the stubs kept), and in a
snapshot's image only those removed from its low removal on.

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

## Amendment: a stub that left stays listed while its file can be named (14 Dec, Wave 13)

A capture dropped the stubs that left with a removal before the shard's low
removal, and a restore skipped such stubs without listing them. Both
assumed the low removal never falls: a Flow that finishes later with an
earlier removal (a shorter retention, a clock gone back, a node opened with
another retention) lowers it, the next snapshot names the file again, and a
restore brought back the stub of a Flow that had been rewound or replaced.
A restore puts such a stub in place of the live Flow of its key without an
error (`put_stubbed` replaces), so the node opened with the wrong Flow.

- A shard lists a stub that left until the oldest stub file that exists is
  of a later hour (each capture is told that hour), and its image writes the
  entries from its low removal on.
- A restore lists every stub it skips as gone again, by the shard it now
  belongs to.
- The listings are a multiset kept per shard of the snapshot: each skips
  one stub, the first of that shard in the stub files with the removal and
  cold location, so a Flow that took the place of a stub that left (a cold
  file's id is used again after a restart) or a stub of another shard with
  the same removal and place is restored. A stub below its shard's low
  removal takes none.
- `pruned_below` with a rewrite, the rule of replicated snapshot parts
  (ADR-022), was not used: a stub file is appended to under the lengths the
  previous snapshot still names, so every live stub written again would be
  restored twice, and writing new files needs another file name scheme.

No byte of the snapshot, the WAL or the wire changes (body version 18).

## Amendment: a snapshot in place whose directory sync failed (14 Dec, Wave 13)

`SnapshotFiles::write` renames the snapshot into place and then syncs the
directory. When that sync failed, the node treated the snapshot as not
written and cut the stub files back to the lengths the one before names,
under a snapshot that was already in place; a crash before the next one
landed left a newest snapshot naming stub files that were shorter or
rewritten, and the node did not open (`SnapshotImage`). A sync that fails
after the rename now ends in `SnapshotError::Unsynced`, and the node keeps
the stub files as that snapshot names them (`StubFiles::keep`), stays on
the older snapshots and the log, and reports the failure as before.

## Amendment: opening syncs the snapshots directory first (14 Dec, Wave 13)

A snapshot visible in the directory is not known durable until the directory
is synced: it may have been renamed into place and its sync failed
(`Unsynced`) or the process may have been killed between the two. An open
that loaded it deleted the stub files it does not name, the cold files and
the log segments it makes redundant before anything synced the directory;
a power loss that lost its rename then left the snapshot before it newest,
with the files it names gone. `SnapshotFiles::newest` now syncs the
directory before it reads, and a node whose snapshots directory cannot be
synced does not open. For a restart this replaces "stay until a later snapshot
is durable" (a snapshot in place whose directory could not be synced, above):
an open that syncs the directory makes that snapshot durable, and trims by it.

