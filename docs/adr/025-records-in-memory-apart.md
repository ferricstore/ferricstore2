# ADR-025: A shard keeps its Flows in memory apart from those on disk

Status: accepted (2026-11-29). Solo decision after the user chose the
snapshot table scan as the next step ("yea lets go"); no independent
review is claimed. Amended by ADR-054 (24 Dec 2026): the tables grow a part at
a time: slots in blocks of 4,096, and the stubs' map as 16 maps that double one
after another.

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
  `Records::stubbed` never shrank (done in Wave 13B, below). A shard that
  is never idle never compacts, as before; its holes are reused in LIFO
  order. A tail evacuation in bounded steps from the loop tail is the
  escalation if a bench shows it matters.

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

## Amendment: the lease and error out of line (13 Dec 2026, wave 12C)

A Flow in memory lives in a slot of the slab, `Option<(Key, Entry)>`, and
the entry held its whole record. The record carried its lease inline,
152 bytes since the 10 Dec commits that stored the lease token and worker
inline (f996b145, ab74d027, 2c7ff6a5), though only the Flows leased and in
flight have one. Derived from the field types and confirmed by the size
tests:

| | record | entry | slab slot |
|---|---|---|---|
| before | 392 | 512 | 520 |
| lease boxed | 248 | 368 | 376 |
| lease and error boxed | 232 | 352 | 360 |

So a Flow in memory with no lease, the case for every queued, waiting and
finished-but-not-yet-demoted one, costs 160 bytes less of slab, 31%, and
its record is four cache lines, not seven. A leased Flow in flight pays the
slot and a 160-byte box: 520 bytes, level with before.

- **`WorkflowRecord::lease` is `Option<Box<Lease>>`.** `Lease`, the token
  and worker types and `WorkflowRecordData` are unchanged, so no WAL,
  snapshot, cold image or wire byte moves. This partly reverses the choice
  of 10 Dec to keep the lease inline: the box is one allocation where the
  two byte vectors were two before those commits, so a claim still
  allocates less than it did, but one more than at 0.2.7.
- **`error` is `Option<Box<FlowValue>>`.** Most Flows have none. A record
  can hold a result as well as an error (a retry's error stays when the
  Flow later completes), so the two do not share a slot. The result stays
  inline: boxing it would save 16 more bytes (slot 344) and cost an
  allocation on every completion that carries a result; it is not done
  without a bench of a result-carrying run.
- **Allocation, per Flow.** The box is allocated by a claim (also on log
  replay and follower apply), a start-and-claim, a restore of a leased
  record, and every clone of a leased record, which includes the saved copy
  of each item of a dependent `*_MANY` batch. It is freed by a completion,
  failure, retry, cancel or transition, which clear the lease. Create,
  lease extension and `STEP_CONTINUE` edit it in place and do not allocate.
  A reclaim drops the old box and allocates a new one.
- **Costs left as they were.** Reading an error is a second pointer hop,
  only on a Flow that has one. The cold cache charges a decoded entry a
  fixed 512 bytes (`FIXED_OVERHEAD_BYTES`), now 160 more than the entry,
  which only makes it hold fewer entries than it could; it is not tuned
  here because that changes cache hit rates.

Measured (13 Dec, macOS arm64, 16 shards, release builds of main 4c089465
and this wave in interleaved rounds, no errors; footprint is macOS's
`footprint`, because `ps` RSS still counts pages the allocator has freed):

- 800,000 queued Flows (64 B payload), six rounds each: RSS 922 to 686 MB
  (-26%), footprint 821 to 639 MB (-22%); creating them 285k to 277k/s
  (-2.6%, inside the spread of the runs, 237k to 319k) at 1.96 and 1.89 us
  of CPU an operation.
- The same with 300,000 of them leased (about 40 B worker names), six
  rounds each: footprint 722 to 612 MB (-15%); claiming 328k to 325k/s
  (-0.8%); CPU 1.48 to 1.60 us an operation (+8%, which is 0.45 and 0.48 CPU
  seconds, below what the 10 ms sampler resolves between runs).
- Saturated runs, three rounds each (`saturated_1000_cc`, `w10b`, `w11d`,
  replicated `rep3_saturated_cc`): level. Throughput moved -4% to +8% and
  CPU an operation -11% to +2%, each within its runs' spread; the
  replicated followers' footprint was 6% lower.

Instruction counts (14 Dec, Cachegrind and Callgrind in the Linux VM,
aarch64; main 778031ec against this wave). The binary is the `wf-node` unit-test
executable from `cargo test --release`, which builds with `[profile.release]`
as the node does (fat LTO, one codegen unit, overflow checks on), with mimalloc
as the global allocator. One shard is driven as a round does: creates, claims
in batches of 100 (`claim_packed`), then completes (`apply_complete_direct`)
with every lease live at once; per-op Ir is the difference of adjacent-phase
runs over N Flows. Noise: three replicates at 1k differ by up to 32 Ir/op
(complete on this wave; 21 on main; about 19 for create and claim). Only the
1M claim was replicated (it differs by -0.9 on main and -8.7 here); the other
1M rows are single runs.

| step (1M Flows) | main | this wave | |
|---|---:|---:|---:|
| create | 3,309 | 3,160 | -4.5% (-149) |
| claim | 2,606 | 2,696 | +3.4% (+90); replicate +3.1% (+82) |
| complete | 1,978 | 2,020 | +2.1% (+42) |
| create, claim and complete | 7,894 | 7,876 | -0.2% (-18) |
| claim, then complete (phased) | 4,584 | 4,715 | +2.9% (+131) |
| complete, then claim (the worker loop) | 4,344 | 4,429 | +2.0% (+86) |
| extend a lease | 1,789 | 1,765 | -1.4% |

At 1k Flows the claim is +3.25% (+82) and the complete +0.8% (+15, inside
that step's spread). Callgrind toggled on the call, 100,000 Flows:
`claim_packed` 2,517 against 2,593 (+3.0%, +77), and at 1k 2,444 against 2,520
(+3.1%). Its window on a complete holds only the part of
`apply_complete_direct` before it hands over to `finish_complete_direct`
(642 against 671 of about 1,980 Ir), so that +30 is a partial capture. It
agrees with the free's cost below but is not a step total.

Claims and completes one Flow at a time (batch 1, single runs) came out +0.5%
(claim), +0.8% (complete) and -0.5% (complete, then claim). There the box's own
instructions are the same as at batch 100, but a per-call mimalloc aligned
slow path that the change does not touch (about 93 Ir/op on main, 12 to 36
here, cause not found) shrank by 57 to 81 and hides them. These runs neither
confirm nor bound the box.

In one shard step, then, a batched claim costs 3.1% to 3.4% more instructions
(the review's line was about 3%), a claim and its completion 2.0% (worker
loop) to 2.9% (every lease live) more, and a Flow's create, claim and
complete together come out level (-18 of 7,894, inside the noise): the
smaller entry saves about as many instructions at create as the box costs
later. These are instruction counts of one shard step with the probe's own
code in the denominator, not time. The create's saving is wide copies and the
box's cost is allocator code, so the one measured CPU time of a claim (macOS,
+8% above) is the number to watch.

`Catalog::insert` and `remove` move by up to about 12 Ir/op between runs of
the same binary (the hasher is seeded per process; the mechanism is not
confirmed), and sit inside the subtractions. The stable cost of the box is
about +84 for the claim, +29 for the complete, +113 phased and +86 in the
worker loop; the table's +90, +42 and +131 include that variation.

Where the claim's +84 to +90 goes: the box's allocation, about +82
(mimalloc +74, of which `mi_theap_malloc_aligned` +23, `_mi_page_malloc_zero`
+14, `mi_malloc_aligned` +10, the free-list and page refills +11 and about
+16 more over its slow path and size-class helpers; and `box_new_uninit` +8),
writing the lease into it, +15 in `claim_in_place`, less 8 in the history push
(code generation, not the lease), 3 net in drop glue (-5 for the old inline
lease, +2 for the box) and 2 in the claim closure. The first run's other +6
is `Catalog::insert`; the replicate is +82. The refills happen when every
lease is live at once; the worker loop is +86.

The complete's stable +29 is the free: `mi_free` +27 and the box's drop glue
+11, less 5 in the old drop glue and 5 in `complete_in_place`. A further +37
in `builtin_state_tag`, an `#[inline]` function that this build outlines, is
offset by -36 in `push_record_with_worker_arc`; no source in the history
changed, and a claim does not call it.

The create's -149: `memcpy` falls by 200 (the entry is 160 bytes smaller),
of which about 55 comes back in `create_direct_keyed` (the former body of
`apply_create_direct`, which is now a wrapper), as inline copies of the
smaller slot and the `Result<Key>` return, and 4 more in the outlined
history match.

The simulated cache (32 KiB, 8-way L1; 32 MiB LL), at 1M Flows, agrees with
the sizes: a create has 21 to 25% fewer write misses, a claim touches 0.9 more
L1 write lines and 0.6 more last-level lines (the box's first write), and
reads on a complete miss as often as before (D1mr 15.1 on main against 15.0
here).

Not measured here:

- the error box (no step in the probe fails, retries or times out), the stub,
  and `FLOW.CREATE_MANY`'s saved Key;
- governed claims that stamp a credit (the record is cloned, so a leased
  record pays one more allocation and free), and reclaiming claims (an
  allocation over an existing box); both pay at least one more allocation
  and free per Flow than the probed path;
- FIFO, non-default-metadata and stub Flows, which go through `decide`, and
  completes that carry a result;
- follower and replay apply, which allocate and free the box per Flow on each
  replica (only footprint was measured);
- the released build: native releases use profile-guided optimisation
  (`scripts/build-release-pgo.sh`), and inlining can fall differently there
  (`builtin_state_tag` moved 37 Ir between the two builds here). The
  allocator's share (+82 of the claim, +27 of the complete) is C code and
  does not depend on inlining;
- allocator costs on macOS and x86-64, and wall-clock time on Linux.

## Amendment: three memory fixes in Wave 13B (14 Dec)

Solo decision from the Wave 13 audit (items K1, 1.3-S, W13-A); measured on the
kit's Linux Docker runs; no independent review is claimed.

- **K1, the key block.** `Key` is an `Arc` of `KeyInner { hash, parts }`, and
  `parts` was `(Partition, Vec<u8>)`: 56 B of inner plus the 16 B header is
  72 B, which mimalloc rounds up to its 80 B class. The id is now a
  `Box<[u8]>` (`KeyParts`, which `Key` derefs to): 64 B, an exact class.
  `Parts` (`(Partition, Vec<u8>)`) stays the type of the log, lookups and
  commands, and `Key::to_parts` makes one. Resident-set slope on Linux
  (mimalloc, 100k to 800k Flows, two identical rounds): a stub 399.4 to
  384.5 B (-3.7%), a hot Flow 973.8 to 959.8 B (-1.4%); Cachegrind Ir of the
  packed lifecycle within 0.6%. The size is pinned by
  `a_flow_key_block_stays_in_the_64_byte_class`.
- **1.3-S, the map of stubs.** `Records::stubbed` kept the room of its
  largest burst: hashbrown's `capacity()` falls through tombstones, so
  `shrink()` never saw it sparse, and nothing shrank it. `Records::shrink`
  now also shrinks the map when its capacity is over four times its length
  (`shrink_to(2 * len)`), and `upkeep` has a third trigger (capacity at the
  4,096 floor, over four times the stubs, 5 s cooldown of its own). The
  12B shape (11,000 stubs a shard) holds 1.06 MB a shard, 17 MB a node, after
  a burst; one idle tick gives it back.
- **W13-A step 1, deleted cold files.** `ColdReader` dropped the handles of
  files the store deleted only when it read a file after `delete_epoch`
  moved, so an idle shard kept every deleted file open; on Linux a deleted
  file's blocks are freed with its last descriptor. `ColdReader::release_stale`
  does that drop and `ShardState::upkeep` calls it first, on every idle tick.
  Step 2 (the cold cache and scratch at idle) needs `c.cold.retained_b` of at
  least 16 MiB measured first and is not built.
