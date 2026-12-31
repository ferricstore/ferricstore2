# ADR-016: Finished Flows on disk

Status: accepted (2026-11-21). Solo decision, step 3 of the 21 Nov
architecture plan the user approved ("Do all of it as you recommended");
no independent review is claimed. Phases land one at a time.
Amended by ADR-054 (24 Dec 2026): replay moves finished Flows to
disk while it reads the log, not after it, and cold files the snapshot does
not name go before it starts.
Amended by ADR-055 (28 Dec 2026): a finished Flow whose replaced values take
more than a record stays in memory with their places, and what is on its way to
disk counts as one sum.
Amended by ADR-058 (28 Dec 2026): from format level 3 on an image holds a long
history's lists once.
Amended by [ADR-060](060-every-member-of-a-group-counts.md) (29 Dec 2026): a member
that is sent a snapshot moves the values its running Flows replaced to disk as they
arrive.
Amended on 30 Dec 2026: only the removal hours used last keep their file open (the last
section).
Amended by ADR-069 (31 Dec 2026): a replaced value goes when neither the
Flow's history nor a Flow names it, no longer only with its Flow.

## Context

Every Flow stays in a shard's memory, with its whole history and values,
from creation until its retention ends (7 days by default). On 21 Nov a
finished Flow cost about 1.2 KB at 400k Flows after ADR-015 (1.7 to 2 KB
before it). At 1,000 Flows/s, 7 days of finished Flows is about 600M
Flows: roughly 700 GB of memory. Snapshots encode every Flow on the shard
threads (1M Flows: 330 to 390 ms, 126 MB) and decode them again to check,
so their stalls, file size and memory grow with retained data, and so does
restart time (0.66 s per 1M Flows).

Most retained Flows are finished: they are read (GET, HISTORY, value reads,
QUERY, INFO) but change only by a rewind or their removal.

## Decision

**Phase A: finished Flows leave memory.** When a Flow becomes terminal, the
shard writes its whole image (record, fields, history: the after-image
encoding, `image::encode_one`) to a cold file and keeps only a stub: where
the image is (file, offset, length) and what the indexes need without a
read (type, state, version, update time, removal time). The records table
holds `Hot(Box<Entry>)` or `Cold(Stub)`; ADR-025 (29 Nov) keeps the two in
separate maps, so snapshots walk only the Flows in memory; ADR-026 (30
Nov) packs a stub in 64 bytes.

- Reads of a cold Flow (GET, HISTORY, value reads by reference, QUERY rows,
  attribute reads, an idempotent create's comparison, a fencing retry of a
  terminal command) decode its image from the file. A rewind loads it back
  into memory as a hot Flow.
- Demotion happens at the end of a shard round, after every request of the
  round ran, so no command sees a Flow change form mid-round. Replay
  demotes the same way, so a restart ends with the same split.
- Cold files live in `cold/` under the data directory, are written by
  `wf_storage::cold` (append-only, one writer per shard, never reopened for
  writing after a restart), and hold records of `u32` length, CRC32 and
  image. File ids are node-wide, so a stub keeps working when a restart
  changes the shard count. Each shard writes one file per removal hour, so
  Flows that leave together share files; a file is deleted once its last
  stub is removed.
- A snapshot syncs every shard's cold files before its marker, so every
  stub it holds points at durable bytes. Bytes written after it are
  rewritten by replay, which logs no demotion of its own. After replay the
  node deletes cold files no stub names.

Phase A landed on 21 Nov: a first version wrote cold files on the shard
threads, which then spent about half their time blocked in `write`; one
cold writer thread now writes and syncs every queued image and answers,
and a Flow becomes a stub only once its image is durable. Idle after 1.6M
Flows: physical footprint 1.45 GB (was 2.1), RSS 1.9 GB (was 3.5), 822 MB
of cold files; CPU per 1k Flows +22% (8.8 to 9.0 ms against 7.2 to 7.4).

Since 11 Dec the cold writer coalesces its syncs: it appends each batch on
arrival and syncs once at most 50 ms after a round's first batch, or sooner
at 2 MiB or 512 batches, so its `sync_data` stops competing with the log's on
every shard round. Answers still come only after the sync, so a Flow still
becomes a stub only once its image is durable, and a snapshot still names
only durable bytes. Waiting for the answers (node open, export) asks the
writer to sync at once instead of waiting out the window.

Memory, measured idle after 1.6M Flows with c2b1016: physical footprint
1.57 GB with mimalloc, 745 MB with the system allocator; with
`MIMALLOC_PURGE_DELAY=0`, 885 MB at 7 to 9% more CPU. Mimalloc keeps the
pages a burst freed until their thread allocates again (v3 waits 1 s), so
the idle figure shows the burst's peak, reused by later allocations; live
data is about 465 bytes per finished Flow (key, table slot with stub,
catalog member, removal entry). The default stays; deployments that want
memory back at once can set the variable.

**Phase B: checkpoints of the hot state.** Snapshot images hold hot Flows
and stubs, are written shard by shard without one whole-node buffer, and
are checked by CRC instead of a full decode.

Phase B after phase A: images now hold only hot Flows and small stubs, so
capture stalls, snapshot size and restart time follow the hot state. The
full decode of each image before the log behind it is removed stays: it is
cheap now, and it is what stops an undecodable snapshot from replacing the
log. Every snapshot still wrote every stub, so snapshots grew with the
finished Flows kept; ADR-021 (28 Nov) writes each stub once, to stub
files.

**Phase C: value versions.** A replaced named value, payload, result or
error keeps its old version in a value file while history or a rewind can
name it, so a rewind restores it and `FLOW.HISTORY values: true` reads it
(audit gaps G6, G7).

Phase C landed on 21 Nov: `FlowMeta::retained` keeps replaced and dropped
named values and replaced payloads, results and errors (with their term
flag) by version, until the Flow is removed (audit gap G37 revised);
reads by reference, rewind and `FLOW.HISTORY values: true` use them, and
they travel with the Flow's image to disk. Named value versions now rise
above every version the name has had, so a reference never names two
values. A logged after-image carries only the versions its change kept
(24 Nov, perf note P2), and replay adds them to those the Flow had;
snapshots, cold files and the portable image carry every one. Since
[ADR-069](069-an-old-value-goes-when-nothing-names-it.md) a version goes
once nothing names it: an event of the history, the Flow itself or another.

**Phase D: kept value versions of hot Flows on disk.** A running Flow
kept every replaced version until it was removed (phase C; now those its
events name), so a long-lived Flow that replaces values often grew in
memory without bound.

Phase D landed on 24 Nov. Once the versions a running Flow keeps in memory
(each at least 64 bytes; smaller ones cost about as much on disk) pass
`kept_memory_bytes` (16 KiB by default), the end of the round hands them
to the cold writer, in a file group of their own that rolls by size only.
Once durable, each becomes a reference (file, offset, length) that holds
its file until its last copy goes; reads by reference, history values and
rewinds read the file, and the page cache is the cache. A snapshot image
carries the versions in memory in each record and names those on disk in
a section of its own (image version 17); a logged after-image carries only
versions still in memory; a cold image and a portable image read the ones
on disk back, so a finished Flow's file holds its whole image and the
value files can go. Short Flows stay under the budget and never write a
value twice. What stays in memory per version on disk is its key and
reference (about 100 bytes). Measured: 100 Flows replacing 1 KiB payloads
200 times each grew RSS by 10 MB against 27 MB with every version in
memory, for about 3% more time per change.

Cold files and value files now share one lifetime rule: an unused file
waits until a snapshot begun after it became unused is written, since
replay from the last snapshot reads the files it names (see the review
entry of 24 Nov); a replicated member deletes it at once.

## Consequences

Memory per finished Flow becomes its key, stub, catalog member and removal
entry (estimated 200 to 300 bytes) instead of its whole state; reading a
finished Flow costs a file read (usually the page cache). A crash between a
demotion and the next snapshot loses no data: the log still holds the
change and replay writes the image again.

Not decided here: moving stubs themselves to disk (sorted per-file indexes
and filters) for retention beyond what stubs in memory allow.

## Amendment: wider cold-sync coalescing window (12 Dec, Wave 10A)

Profiling a three-node replicated cluster under 256 concurrent workers
(`rep3_saturated_cc`) showed `wf-cold` spending 28–43% of wall time in `write`
and `F_FULLFSYNC` on all three nodes because `COALESCE_BATCHES = 512` fired a
cold sync roughly every 25 ms (~40 syncs/s per node) across 16 active shards,
directly competing with `wf-group-log` durability syncs. Because finished Flows
are already durable in the group log and `ColdQueue::flush()` still flushes
immediately for checkpoints, snapshots, and clean close, `ColdQueue` now
coalesces up to 120 ms, 8 MiB, or 8,192 shard batches per cold sync round (up
from 50 ms / 2 MiB / 512 batches).

## Amendment: cold-tier throughput, bounded reader FDs, and zero-`Term` `FLOW.GET` (12 Dec, Wave 10C)

Sustained cold-demotion, cold-read, and retention-cleanup profiling identified
five cold-tier bottlenecks addressed together in Wave 10C:

1. **Bounded open cold reader FDs (`MAX_OPEN_READERS = 64`):** `ColdStore`
   previously kept every opened cold `File` in an unbounded map forever, and
   each shard `ColdReader` cached up to 128 `Arc<File>` handles (`16 × 128`),
   risking `EMFILE` under long retention. `ColdStore` now caps open readers at
   64 with LRU-style eviction and bumps `delete_epoch` on eviction so shard
   caches (capped at 32) promptly drop stale `Arc<File>` clones.
2. **Pre-framed cold batches & immediate shard cold-ack wakeups:** shards now
   pre-size `image::encode_one` and compute `[u32 len][u32 crc32]` framing in
   parallel (`ColdQueue::send_framed`) before handing a single contiguous buffer
   to `wf-cold`, which streams large batches straight to the file without extra
   copies (with a 16 MiB coalescing threshold). When `wf-cold` completes a sync
   round, its completion callbacks wake the waiting shards immediately via
   `ShardInbox::wake_cold()` instead of waiting up to 250 ms for the shard sweep
   tick, cutting demotion peak RSS and tail latency.
3. **Batched cold releases & single-pass retention cleanup:** `ColdStore::release_batch`
   acquires the `files` lock once per batch instead of once per expired Flow;
   `FLOW.RETENTION_CLEANUP` scans the expiry heap in one pass and removes each
   entry in a single lookup (`remove_entry_with_slot`).
4. **CLOCK `ColdCache` with pre-encoded `FLOW.GET` wire cache:** `ColdCache`
   uses `foldhash` and CLOCK (second-chance) eviction instead of pure FIFO, and
   caches pre-encoded FSNP typed-map bytes per immutable `Location` tagged by
   `(policy_epoch, include_payload)`. Any `FLOW.POLICY.SET` / `install_policy`
   increments `policy_epoch` on the shard so `indexed_state_meta` updates are
   immediately visible.
5. **Zero-`Term` `FLOW.GET` end-to-end:** typed `FLOW.GET` requests decode via
   `fast_get`, encode directly via `View::encode_term_into` (or hit
   `ColdCache::get_encoded` in O(1) with zero allocations), and transcode
   straight into `flow_record_v1` (`0x84`) when negotiated without constructing
   any intermediate `Term::Map`.

## Amendment: a removal hour keeps its file, not its open file (30 Dec 2026)

Every removal hour has a file of its own, so that a file goes whole once its hour is over. The
writer thread kept each of them open until then: one per hour of the retention. A node with the
default retention of 7 days had 168 files open for writing after a week (seen on a live v0.2.7:
219 cold files open, 168 of them for writing), each with the buffer it had grown. A retention of
30 days takes 720, one of a year 8,760. macOS lets a process have 256 open files by default and
many Linux hosts 1,024: past that, no finished Flow leaves memory and no client connects.

- **The 16 hours used last keep their file open** (`KEPT_OPEN`). Any other hour has a writer
  without an open file and without a buffer. Its next image opens the same file again, to append.
  So the number of files does not change, nor when they are deleted. A file that is not sealed is
  never deleted, so it is there. The readers have a limit of their own (64, above).
- **A round over many hours syncs each file once, as before.** Images under 64 KiB wait in memory
  until the round's sync, which opens the files of the other hours one at a time. Only a big
  image, which goes to its file at once, can make a file be synced and closed within the round.
- **What was written is synced before the file is closed.** Linux tells of a failed write on the
  files that are open then, and may not tell one opened later. When that sync fails, the writer is
  broken, and the round's own sync fails with it: nobody is told that an image is there.

Tests: `many_removal_hours_keep_few_files_open` (168 hours, three times over) and
`one_round_over_many_hours_keeps_few_files_open` (small and big images), which failed before;
`a_file_that_fails_as_it_is_let_go_fails_its_round` and
`the_files_of_hours_that_are_over_go_with_their_flows`, which hold what the change must not break.
