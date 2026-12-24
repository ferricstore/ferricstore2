# ADR-026: A finished Flow's indexes in fewer bytes

Status: accepted (2026-11-30). Solo decision after the user chose the
larger indexes as the next step; no independent review is claimed.
Amended by ADR-054 (24 Dec 2026): a full chunk an ordered run goes
past the end of stays full, and the new entry starts the next.

## Context

After ADR-025 a shard's memory still grew with every finished Flow it
keeps: each one on disk costs its key, its stub in the map of stubs, and
an entry in the removal schedule and in its catalog set. Measured on the
SDK queue benchmark at 4M Flows (16 shards, ids of 57 bytes): about 410
bytes a Flow.

- The map of stubs: 112 bytes a bucket (an 8-byte key and a 104-byte
  slot, room for a Flow loaded for a round beside its 96-byte stub),
  about 59% full: 187 bytes a Flow.
- The key: 128 bytes, the shared partition and id (64) and the id's
  bytes (64).
- The removal schedule (`BTreeMap<(u64, u64), Key>`) and the catalog
  set (`BTreeSet<(u64, Key)>`): both grow at their end, where a B-tree
  splits a full node in two and leaves each a little over half full;
  about 40 to 60 bytes an entry each.

CPU per 1k Flows grew 8.0 ms at 400k, 8.75 at 1.6M and 9.0 at 4M; a
profile of the 4M run showed no one cause, the B-tree searches and the
allocator among the few that grew.

## Decision

- **Stubs in 64 bytes.** A stub keeps its image's place field by field
  (file, offset, length), so they pack with its other fields, and its
  type and state names by number (`cold::names`): one shared copy of
  each name per shard, numbered in four bytes, instead of two 16-byte
  shared pointers. A bucket of the map of stubs is 72 bytes.
- **Loaded Flows apart.** A Flow on disk loaded for a round keeps its
  record in a third, small map beside its stub (`records`), emptied when
  the round ends, so a stub's bucket holds no room for one. A lookup
  probes it only when it is not empty, which it is in most rounds.
- **Indexes in full chunks.** The removal schedule is a sorted map in
  chunks of up to 64 entries (`ordered`), keyed by the least key a chunk
  may hold. An entry past a full chunk's end, or its last entry when one
  goes inside it, goes to the front of the next chunk when it has room,
  else starts a new chunk; so an index growing at or near its end keeps
  every chunk but the last full. A chunk that falls to 15 entries joins a
  neighbour with room.
- **Catalog sets by size.** A catalog set (`ordered::Set`) is a B-tree up
  to 1,024 members and chunks past that, back to a B-tree under 256. The
  queued and running sets of a partition fill at one end and empty at
  the other, often to nothing, and a B-tree is cheaper there: chunks for
  every set cost 0.4 ms of CPU per 1k Flows at 1.6M, and in a
  measurement of the index operations alone a set per partition made and
  dropped as it empties cost 112 to 120 ns a Flow as B-trees and 174 to
  178 ns as chunks (64 Flows in flight a partition). The sets of
  finished Flows grow large at their end, where chunks are as fast and
  half the size.
- **Restores pack.** A restore (replay at start, a follower's import)
  adds entries out of order, so it packs the removal schedule and the
  catalog sets in chunks once after.

## Consequences

Measured on the SDK queue benchmark (4 clients) against f1c1b43: a node
of its own at 4M Flows (three rounds) CPU level (8.90 and 8.93 ms per 1k
Flows), RSS 2,287 to 1,918 MB, the memory macOS charges (`footprint`)
2,075 to 1,520 MB; at 1.6M (five pairs) CPU 8.90 and 8.86, RSS 1,348 to
1,201 MB. Three members at 2.4M: leader 11.2 to 10.9 ms per 1k Flows,
followers level, leader RSS 2,126 to 1,869 MB, followers 2,230 to 2,054.
A finished Flow's index is now about 300 bytes, from about 410.

A Flow on disk read by key while some Flow is loaded for the round costs
one more probe, of the small map of loaded Flows. The removal sweep takes
entries from the front of a chunk, which moves the rest of the chunk (up
to 63 entries); the sweep is not on a command's path.

The key (128 bytes) is now the largest cost of a Flow on disk. One
allocation holding partition and id with a thin pointer would save about
48 bytes and an allocation a Flow, but needs `unsafe` or a new crate and
changes how every index looks a Flow up; it is left for later (the 13 Dec
addendum records what a safe inline buffer would buy).

## Not taken: catalog members told apart by entry sequence (3 Dec)

Members of one update time were ordered by key, so a claim of hundreds of
Flows in one round compared their ids. Members `(update time, entry
sequence, key)` compared numbers instead, but on three members CPU was
level (leader 11.3 against 11.2 ms per 1k Flows, followers 7.3 each way)
and RSS 90 to 110 MB higher: the catalog's cost is reaching the B-trees'
nodes, about the same in both builds, not comparing keys. Members stay
16 bytes (review log, 3 Dec).

## Addendum: stub in 56 bytes (13 Dec 2026, wave 12C)

A stub's file and offset are now 32 bits each (`cold::Stub`, private
fields read through `file()` and `location()`), so the stub is 56 bytes
and a bucket of the map of stubs 64 bytes, from 64 and 72. At the load of
about 0.59 that is 13 bytes a finished Flow, a step function: buckets
are powers of two, so the saving at a given Flow count depends on where
the map sits in its doubling (not yet measured; measure several counts).

- **Why 32 bits lose nothing.** A cold file rolls at `MAX_FILE_BYTES`
  (64 MiB) and a record's offset is where the previous record ended: the
  writer closes a file at or past the cap before each append run, and
  a run stops once it reaches the cap, so every record starts below
  the cap and a file only passes it through its last record. File ids are
  a counter from the largest existing id plus one. Only `Framed` batches
  give a stub its location (kept versions and placed values never do).
  `wf-storage` pins this in `every_framed_location_starts_below_the_file_cap`;
  losing it would stop cold demotion, so the test is the tripwire.
- **A location that does not fit is refused, never cut.** `stub_with_ids`
  returns `None`. At a snapshot restore that is the existing
  `SnapshotImage` error. When a Flow finishes it is the same path as an
  image that changed since it was encoded: the Flow stays in memory and
  its file reference is released. That failure is silent, so a writer
  that ever appended past 4 GiB would stop demotion with no error and
  memory would grow; no release writes such a location.
- **Not taken: ids inline in the key.** The key is still two allocations
  and 128 to 160 bytes. A safe inline buffer exists
  (`wf_domain::value::InlineBytes`), but the pipeline's real ids are 65
  to 68 bytes (`vireale:<type>:<uuid>:<attempt>`, `llm:<64 hex>`), and a
  fixed size of 38 would spill all of them and make the shared header 16
  bytes larger. A size of about 70 would save 32 bytes on 57 to 68 byte
  ids and cost 48 on longer ones; it needs an id-length histogram and a
  Linux and macOS A/B first.
- **Not taken: a 48-byte stub.** It needs `history` and `values` as 16
  bits (the counts must stay exact for cleanup), the type and state
  numbers as 16 bits (the bound "none once every number is taken"), or
  48-bit times (exact millis go to 2^53).
