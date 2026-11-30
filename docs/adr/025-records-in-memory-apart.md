# ADR-025: A shard keeps its Flows in memory apart from those on disk

Status: accepted (2026-11-29). Solo decision after the user chose the
snapshot table scan as the next step ("yea lets go"); no independent
review is claimed.

## Context

A shard's records table held every Flow it keeps in one hash map: those
only in memory, and the finished ones on disk with their stubs (ADR-016).
Every snapshot walked the whole map to find the Flows in memory: a node's
own image (`image`), a replicated member's export (`export_rest`), and the
kept versions on disk (`kept_on_disk`). Since ADR-021 and ADR-022 a
snapshot writes only the stubs made since the last one, so this walk was
the part of a snapshot's cost left that grew with every Flow kept: about
80 ns a stub a snapshot in a profile of the 1.6M-Flow benchmark, nearly
all of it cache misses in a map of the whole table. A command's lookups
probed that same large map.

## Decision

- **Two maps.** The records table (`state::records`) keeps the Flows only
  in memory in one hash map, each a box (16 bytes a bucket), and those with
  a stub (on disk, or loaded for a round) in another. A lookup tries the
  map of Flows in memory first. Reads see a borrowed view of the slot
  (`Placed`); a slot is stored and taken whole (`Slot`).
- **Moving between them.** A slot is stored in the map of its kind, and
  one with a stub leaves the map of those in memory. A Flow comes back
  into memory only after it is taken out of its slot (every change takes
  it out first), so storing one in memory does not look among the stubs.
- **Walks.** Snapshots, exports, the kept versions on disk and a lane
  rebuild walk the map of Flows in memory; the cold files, the stubs not
  yet listed and a failed export's reset walk the stubs. Each snapshot
  shrinks the map of Flows in memory once it has four times the room it
  needs, so a burst that finished leaves no large map to walk.

## Consequences

Measured on the SDK queue benchmark (4 clients) against e28932e: a node of
its own at 4M Flows (six alternating pairs) 9.12 to 8.97 ms of CPU per 1k
Flows, Flows/s level; at 1.6M (four pairs) 8.78 to 8.68. RSS read as the
clients finish came out about 90 MB higher at 4M, while the memory macOS
charges the process (`footprint`, two pairs) was 1915 and 2060 MB before
and 1888 and 1902 after: the difference is pages the allocator gave back
and the system has not yet taken. A three-member group at 2.4M Flows
(three pairs) is level: leader 11.1 ms per 1k Flows, followers 8.7 to 8.8.
In one 4M run the map of Flows in memory held 45k to 180k Flows at each
snapshot across 16 shards, about 5 MB.

A Flow on disk read by key costs one more probe, of the small map, and a
new Flow is looked for in both. A first version kept whole slots (112
bytes a bucket) in the map of Flows in memory, about 36 MB at the room
that map took in the 4M run, against 5 MB for boxes.
