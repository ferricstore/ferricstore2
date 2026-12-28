# ADR-022: Replicated snapshots write each finished Flow once

Status: accepted (2026-11-29). Solo decision after the user agreed to take
replicated members' snapshots next ("yea why not", after ADR-021); no
independent review is claimed. Amended by ADR-046 (20 Dec 2026): a shard
writes every finished Flow again while it leads and at its first export
once it follows, as its member may have adopted a follower's snapshot,
which names none of its parts; a capture that fails all the same stops the
member's node. Amended by ADR-054 (24 Dec 2026): an install moves finished
Flows and big values to disk as they arrive. Amended by ADR-056 (28 Dec 2026):
parts are synced and renamed by their bytes too, not only 64 at a time.
Amended by ADR-058 (28 Dec 2026): from format level 3 on a part holds a long history's
lists once.

## Context

A replicated member's snapshot (ADR-018 phase 3) is portable: every Flow
in full, finished ones read back from their cold files, decoded and
encoded again. Followers take one every 100k applied entries (about 1.3M
Flows on the SDK queue benchmark), and the leader fetches the newest one
to drop its log behind it. Measured on a three-member group (ee4201e, 4
SDK clients on the leader): at 2.4M Flows a follower's snapshot was 1.25
GB and the follower spent 4.1 busy samples per 1k Flows on it, a third of
its busy time (writing the file 1.45, reading finished Flows back 1.13,
encoding 0.6, SHA-256 0.23). Follower CPU per 1k Flows was 7.0 ms at 800k
Flows (no snapshot yet) and 11.1 ms at 2.4M. Each snapshot costs time in
proportion to every Flow kept, so with long retention snapshots would
outweigh everything else a follower does.

A finished Flow does not change until it is rewound or removed (ADR-021).

## Decision

- **Parts.** The group snapshot store keeps *parts*: immutable files of
  bytes (`group-snapshots/parts/<id>.part`, a CRC32 and the bytes). A
  snapshot's stored body is a run of items, each inline bytes or a
  reference to a part; the file also lists the parts it references. A
  part is written and synced before the snapshot that first references
  it is finished. Reading a snapshot inlines every part, checking its
  CRC, so whoever reads it (an install, the leader's fetch, a send to a
  lagging member) gets one portable stream as before; its length is the
  inlined length. The SHA-256 covers the stored body.
- **A capture writes each finished Flow once.** A machine's capture writes
  through a snapshot writer: bytes as before, a new part, or a part an
  earlier snapshot wrote, named again. A shard's export sends its hot
  Flows as before, then its finished Flows as parts: the parts of earlier
  captures still holding a Flow it keeps, and new parts (one per removal
  hour) with the finished Flows made since its last capture, each a
  finished block: its removal time, its cold location on this member (its
  identity) and the record. Its head names its earliest scheduled removal
  and the finished Flows written to parts that left out of removal order
  (ADR-021's low removal and gone list). Fewer than 64 new finished Flows
  of an hour, in under 1 MiB, go in the snapshot itself and wait for the
  next one: each part costs a file and a sync and is named by every later
  snapshot, and with snapshots a few entries apart parts of a few Flows
  each would pile up.
- **Install** skips a finished block whose removal is before the low
  removal or that is listed as gone, and restores the rest as before
  (they move to the installing member's own cold files).
- **Lifetime.** The store deletes a part once no kept snapshot file
  (adopted or finished) names it and no sink or open reader holds it: on
  adopting a snapshot and on open (a part a reader held then goes with the
  next adoption). A part an earlier snapshot wrote that is gone when named
  again fails the capture, and the machine then writes every finished
  Flow again in its next one.
- After an install (a restart restores the member's own newest snapshot
  this way), a member's finished Flows are new: its next snapshot writes
  them all to parts once. A leader takes no snapshots of its own, so it
  counts no new finished Flows; a member's first export after it led, or
  after its count outgrew the table, looks for every finished Flow not in
  a part (one pass over the table).
- The stored format changes (new magic bytes, so a member's snapshots
  from before are refused), and so does the portable stream (the section
  and the finished blocks); the leader's fetch and installs still read
  one portable stream.

## Consequences

A follower's snapshot writes its hot Flows and the Flows finished since
its last one; the leader still copies the whole portable stream when it
fetches a follower's snapshot, which is left for the next step (fetching
only parts it does not hold). Parts take about as much disk as the
finished Flows in the newest snapshot did. A member restarted restores
every Flow as before.

Measured on a three-member group, 2.4M Flows, 4 SDK clients on the
leader, against ee4201e: a follower's snapshot work fell from 4.13 to 2.58
busy samples per 1k Flows, what is left being each finished Flow read
back, encoded and written to a part once, and the hot Flows; its stored
file from 1.26 GB to 113 MB (the Flows in memory under load) beside 1.16
GB of parts written once. Alternating runs (seven pairs): follower CPU
10.4 and 10.8 to 8.7 and 8.6 ms per 1k Flows (medians of the sets), lower
in every pair. A first version had the leader count its new finished
Flows for exports it never takes (leader 11.3 to 11.6 ms); with leaders
counting none, 11.7 to 11.5, lower in each of three pairs.

## Amendment: finished Flows copied as their cold files hold them (3 Dec)

A follower's profile (three members, 2.4M Flows, 4 clients) still spent
a third of its shards' time in the export: each finished Flow's image was
read back (two reads and a checksum), decoded into a Flow and encoded
again, its history as events. With snapshots against without them, a
follower's CPU was 7.72 against 6.73 ms per 1k Flows.

- **A finished block carries the cold image.** After its removal and
  cold location comes the Flow's image as its cold file holds it (the
  record and its packed history), copied, not decoded. Install decodes it
  as a cold read does and restores the Flow with that history.
- **Runs read at once.** The export reads a part's images with
  `ColdStore::read_each`: each run of records adjacent in one file (the
  Flows finished since the last export mostly are) is one read of up to
  1 MiB, each image checked against its length and checksum as a single
  read checks it.
- The stored formats change again (snapshot files `WFGSNP03`, parts
  `WFGPRT02`), so files from before are refused rather than misread; only
  test and benchmark data exist.

Alternating runs against 6e01361 (three pairs): follower CPU 7.6 to 7.8
against 7.1 ms per 1k Flows, lower in every pair; the leader level at
11.4 to 11.5. The review entry "A follower's snapshot copies finished
Flows as their cold files hold them" has the profile and the stress run.

## Amendment: deferred part syncs and vectored writes (12 Dec, Wave 10A)

Profiling `rep3_snapshot_under_load` and `rep3_saturated_cc` showed `Parts::write_as`
performing 4 separate `write_all` syscalls and a synchronous `sync_data()` per
part while shard exports were blocked waiting for each part's id (`export.rs`
`id.recv()`), freezing shards 1..15 across 16–48 serial syncs on the follower
building the snapshot.

`Parts::stage` now writes the 20-byte header and body to `.part.tmp` in one
vectored write and returns the held id immediately without syncing, unblocking
all 16 shard exports at once so follower replay resumes immediately. At
`Sink::complete()`, `Parts::commit_staged` syncs all newly staged part files on
the background snapshot writer thread, checks `closed`, renames every `.part.tmp`
to `.part`, and syncs the `parts/` directory before syncing and renaming the
snapshot file. Dropping an unfinished `Sink` removes its staged `.part.tmp`
files and releases all holds. On-disk part format (`WFGPRT02`) and crash-safety
guarantees are unchanged.

## Amendment: install skips finished blocks by identity (14 Dec, Wave 13)

An install skips a finished block whose removal and cold location are listed
as gone, whichever block of that identity comes first or later. ADR-021's
restore counts its listings instead, because a stub file outlives the
process and a cold file's id can be used again after a restart. Here no
two blocks of one export can share an identity: what a member knows of its
parts and of the stubs that left is in memory and dies with the process, and
after a restart its finished Flows are exported again under new identities.
