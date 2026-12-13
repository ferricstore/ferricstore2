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

## Amendment: a shard that takes no snapshot compacts while it idles (13 Dec, Wave 12B)

Solo decision from the wave 12B audit (item 1.1); no independent review is
claimed.

The slab (`records::slab`) gives memory back only when a snapshot or export
calls `Records::compact` and `prune_empty_indexes` (ADR-022 and ADR-023: a
leader takes no snapshots, and a follower's share is its own). A leader that
had a burst therefore kept the burst's slots for as long as one Flow created
late stayed live, because `trim_trailing` pops only vacant tail slots, and it
kept the empty catalog, queue and leased buckets and the partition numbers
of Flows long gone.

`ShardState::upkeep(now)` (`state/upkeep.rs`) now does both, from the idle
branch of the shard loop and nowhere else (`driver::idle`: a round with no
request, no log and no credit release). The cost of the walk is paid only by
a shard with nothing queued, so the busy path pays nothing and no request
waits behind it. It runs on every role, because the loop is the same.

- **Trigger, in O(1).** The slab is sparse when it reserves at least 4,096
  slots (about 2 MiB) and more than four per live Flow, read from the
  capacity, not `slots.len()`: `trim_trailing` can leave a slab at 8x its
  live entries with `slots.len()` under 4x. From 64 slots up (the floor is
  4,096) that is also `compact_with`'s own guard, and `shrink_to(2 * len)`
  then falls under half the block, which is what lets mimalloc move it and
  free the old one. After
  compaction the capacity is twice the live count, so it cannot fire again
  by itself. The indexes (catalog buckets, leased buckets and queues) are
  pruned when they doubled since the last prune past 1,024 buckets, or hold
  more than four per Flow (a shard whose Flows all expired without the
  indexes growing). Pruning keeps the order of the catalog's bucket lists
  (`Catalog::prune_empty` drops entries in place instead of rebuilding them
  from the hashed buckets), so a leader's listings (`schedules()`, the
  fork's `group_keys`) do not change order when it prunes at idle.
- **Cooldown and cold work.** At most one compaction and one prune per 5 s,
  and none while `needs_cool()`: entries about to be demoted would be moved
  for nothing, and the first trigger of a drained burst fires while they are
  still in memory. Each idle tick re-reads the trigger, and a cold answer
  wakes the shard, so nothing is stranded.
- **Slot ids.** Compaction moves live entries, so every `SlotId` held
  outside the slab must follow. The holders are the hot key map (rewritten
  in `Records::compact`) and the due queues (rewritten by the closure in
  `compact_slab`); the candidates of a claim are transient and cleared first;
  lanes, the catalog, the attribute index, expiries, deadlines and the cold
  state are keyed by `Key`. The proof is
  `compacted_and_uncompacted_shards_agree_under_random_ops`: a shard that
  compacts and a shard that never does take the same creates, claims,
  lease changes, completions, sweeps and cold settlements, and answer with
  equal replies, WAL bytes, rows and counters, with `check_slot_indexes()`
  after each round.
- **Not done.** Posting buckets of the attribute index do not count toward
  the prune trigger (they are pruned when another trigger fires), and
  `Records::stubbed` never shrinks. A shard that is never idle never
  compacts, as before; its holes are reused in LIFO order. A tail evacuation
  in bounded steps from the loop tail is the escalation if a bench shows it
  matters.

Physical layout and timing only: no WAL, snapshot, on-disk or wire byte
changes.

Measured (13 Dec, macOS arm64, 16 shards, release builds of main 4c089465 and
this wave in interleaved rounds, no errors). Footprint is macOS's `footprint`:
`ps` RSS still counts pages the allocator has freed, so it hides what a Linux
RSS would show.

- A three-member group, a burst of 320,000 queued Flows, 512 more created
  last, the burst completed and expired (retention 3 s), then 20 s idle, six
  rounds each: the leader's footprint 508 to 425 MB (-16%), the two
  followers' 1,010 to 768 MB (-24%). CPU over the run 6.42 to 6.52 s (+1.5%);
  the drain 65k to 61k Flows/s (-7%, inside the spread of the base runs,
  59k to 71k). `ps` RSS moved -1% to +1%, as said above.
- One node, 640,000 and 512 (three rounds, then three more with footprint):
  no difference, footprint 572 to 578 MB at idle. A single node snapshots
  itself, so the snapshot's own compaction already gave the memory back
  within seconds of the drain (footprint 750 to 850 MB right after, 570 MB
  at idle, on main as well); upkeep adds nothing there.
- Saturated runs (`saturated_1000_cc`, replicated `rep3_saturated_cc`), three
  rounds, twice: level (throughput -5% to +9% against run spreads of 8% to
  15%; CPU an operation within 5%). The busy path pays nothing, as designed.

Estimates not measured: the pause is about 5 ms for 62k slots a shard and 60
to 150 ms for 625k, and the transient peak is the old block plus the new one
(twice the live count). During the drains above, upkeep compacted a shard at
25,000 to 30,000 live Flows; the throughput of those drains is in the spread
of the base runs.
