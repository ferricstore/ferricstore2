# Key-value in ferricstore2: what it would be for, and a design

Status: decided 9 Dec. ferricstore2 stays workflow-only (option A):
the workflow engine is what it offers that others don't. Redis
compatibility (C, D) is not worth its cost now; it may come later, by its
own decision. Partition state (B) is dropped: parent and child runs and a
run's own data already cover the cases it was meant for (section 11).
Sections 6 to 9 stay as the record of what it would have been. Nothing
here is built. The Redis-string port shipped as v0.2.0 was
withdrawn on 9 Dec (see the review log, "Key-value port withdrawn").

A performance review by Gemini 4 Neon (xhigh, 9 Dec) is folded into
sections 6, 7 and 9. Its micro-probes ran on the M4 Max outside the
repositories and are quoted as "the probe"; none is an end-to-end
measurement. Section 10 lists what it found in today's code.

## 1. What ferricstore2 is

Elixir FerricStore is two products in one server:

- a Redis-compatible database: strings, hashes, lists, sets, sorted sets,
  streams, probabilistic structures, pub/sub, locks, rate limits and
  fetch-or-compute;
- Flow, a durable workflow engine built on that database.

ferricstore2 ports only Flow (ADR-001: "general Redis/KV compatibility is
outside scope"). Its job is to hold runs durably and hand them to workers
once each, with leases, fences, retries, schedules, history and governance,
replicated and fast.

So "should ferricstore2 have key-value?" really asks two things. Does a
workflow store need state that is not a run? And if it does, what shape
serves workflows, rather than a copy of Redis?

## 2. Who would use it today

- **Vireale core and Inspeactor** use FerricStore only for Flows: create,
  claim, complete, retry, lease extension, schedules, `submit_and_await`
  and values. They make no key-value, lock, rate-limit or fetch-or-compute
  calls. Settings caching is Cachex in the process, and the realm locks are
  Postgres revision locks.
- **The five SDKs** offer `kv_*`, `lock`, `ratelimit` and
  `fetch_or_compute` because the Elixir server serves them. Their
  integration suites use keys in a few places (Python's failover test
  writes and reads one key next to a Flow). Those test the Elixir server; no app
  needs them.
- **Embedded TypeScript** (`embedded()`): an app that runs ferricstore2 as
  its only store needs a second store (Redis, SQLite) for anything that is
  not a run. This is the strongest case for state in ferricstore2.

No current consumer needs Redis strings. The gap that exists is narrower.

## 3. What workflow apps need beyond a run

| Need | Example | ferricstore2 today |
|---|---|---|
| Do it once | the same request makes one run | idempotent create ids, idempotency keys, `FLOW.EFFECT` reserve and confirm |
| Limit concurrency or rate | at most 4 renders at once; N calls a minute | `FLOW.LIMIT` lease, spend and release; `FLOW.BUDGET`; `FLOW.CIRCUIT` |
| Mutual exclusion | one chapter at a time per realm | no plain lock; a one-credit `FLOW.LIMIT`, spent before the work and released after, comes close |
| Data of one run | input, result, artifacts | payload, result, named values, attributes |
| Big data many runs read | a prompt pack used by 50 runs | shared values: immutable references with a lifetime |
| Timers | retry later; a nightly job | `run_at`, schedules, lease timeouts |
| **Mutable state shared by the runs of a partition** | a realm's page count; "chapter 3 lettering done"; a tenant's settings; a cursor | **nothing** |

Named values belong to one Flow, and shared values never change. So the
real gap is the last row, mutable state that belongs to a partition (a
realm, a tenant, a chapter) rather than to one run, with a plain lock a
close second.

## 4. Options

### A. Stay workflow-only (today)

- Key-value calls from the SDKs are refused by name, as now.
- Apps keep partition state in their own database (Vireale: Postgres).
- Cost: none.
- Limits: an embedded app needs a second store. A run's completion and
  its partition-state change are two systems, so a crash between them
  leaves one without the other, and the app has to reconcile.

### B. Partition state, part of the workflow model

Small named values owned by a partition, kept on the partition's shard
next to its runs.

- **What a value is:** a partition and a name; bytes up to 1 MiB; a
  version that rises with every change; an optional expiry.
- **Commands** (FLOW namespace, typed map and text, like every Flow
  command):
  - `FLOW.STATE.GET` and `FLOW.STATE.MGET` (names of one partition);
  - `FLOW.STATE.SET`, with `if_version` or `if_absent` and `ttl_ms`;
  - `FLOW.STATE.INCR`, an integer delta with optional bounds;
  - `FLOW.STATE.DEL`, with `if_version`;
  - `FLOW.STATE.APPLY`, several changes to one partition's names, all or
    nothing (section 8);
  - `FLOW.STATE.LIST`, the names in a partition, paged.
- **The point: state changes atomic with runs.** `FLOW.CREATE`,
  `FLOW.COMPLETE` and `FLOW.TRANSITION` take an optional `state` list
  (each entry a name, an operation and an optional `if_version`). The
  shard decides the run change and the state changes together and logs
  them as one group: all or nothing. For example, a page's render
  completes and the realm's `pages_done` rises in the same step, or a
  chapter's run is created only while `chapter_open` is still at
  version 7. Redis beside a workflow engine cannot give that.

Costs:

- State lives in memory on every member. A cap per partition and per
  node bounds it, with a clear refusal past the cap.
- A new command family in all five SDKs.
- Elixir has no such commands. Either Elixir gains them too, so the two
  servers keep one feature set, or ferricstore2 leads and the SDKs check a
  capability before using them.

### C. Redis strings (what v0.2.0 did)

- `GET`, `SET`, `INCR`, `EXPIRE` and the rest as Redis defines them; the
  SDKs' `kv_*` calls work unchanged.
- Benefit: SDK code and tests written against Elixir run as they are.
- Costs:
  - It grafts a second product onto a workflow store.
  - Keys route by Redis hash slot, not by partition, so they can never
    change atomically with a run.
  - Each next family (locks, scan, hashes) is another port.
  - Memory on every member.

### D. Full Redis compatibility

Not considered: that is the Elixir product.

## 5. Recommendation

- **Now: A.** Nothing that uses ferricstore2 needs key-value today.
- **When an app needs partition state, B.** The likely first users are
  embedded TypeScript apps, or Vireale moving realm counters and flags out
  of Postgres. Design it with Elixir so the SDKs keep one contract.
- **Not C.** It adds the most surface for the least workflow value.

## 6. B in detail

- **Data:** each shard keeps a map from partition to that partition's map
  from name to entry, so a partition's name is stored once, its caps are
  two counters, and `MGET` and `LIST` touch only its own names. An entry
  is 40 bytes inline:
  - a value: an integer (what `INCR` keeps), up to 22 bytes held in
    place, or larger bytes in an `Arc` shared with the log record and the
    reply;
  - a version;
  - an expiry time.

  Names are 1 to 1,024 bytes. A partition is a named one or `GLOBAL`;
  Flows' automatic partitions get no state.
- **Routing:** a partition's state lives where its runs live (the
  partition's slot, then its shard), so a run and its partition's state
  are always on one shard. That is what makes them atomic together.
- **Versions:** each shard keeps one counter that rises with every change
  it makes, and a changed entry takes the next number. Compare-and-set
  compares versions, not bytes, so it is cheap. A count per entry starting
  at 1 would be fooled: set, delete and set again gives version 1 twice,
  so a stale `if_version: 1` would overwrite the new value. The counter is
  kept in snapshots, and a shard count change starts each shard above the
  highest version it receives.
- **Log:** state changes are after-images (set with its version and
  expiry; remove). One state batch record names its partition once for
  all its changes, and it is grouped with the run's after-image when it
  comes with a run change. Replay stores the changes and decides nothing.
- **Snapshots:** state is exported as its own run of blocks of a few MiB,
  grouped by partition, as finished Flows are. It is not put in one
  trailer: with 16 shards exporting at once, that would multiply peak
  memory and could pass the 256 MiB frame limit. An image without state
  blocks restores no state.
- **Expiry:** a read treats an expired entry as missing. The serving
  member removes expired entries in a logged sweep, so followers forget
  them too. Expiry times are kept in a heap: a delete or a new expiry
  leaves the old heap item, which the sweep skips. The heap is compacted
  when it holds twice the live items.
- **`APPLY`:** refuses the same name twice in one call. Then every
  condition and cap is checked against the state before the call, and the
  changes are applied together. Repeated names would let two
  `INCR max: 10` both pass on 9.
- **`INCR`:** keeps the value as an integer, so incrementing it allocates
  nothing and needs no decimal parsing. `GET` returns an integer for it
  and bytes for a value `SET` stored. The SDK contract must say so, and
  Elixir must match.
- **The `state` option:** applies only when the run actually changes. An
  idempotent repeat of a create, a second completion of the same lease,
  or a completion refused for `max_active_ms` applies none of its state
  ops. The state ops are checked before the run is written, so a refused
  op leaves the run untouched. Replies stay `OK` unless the client asks
  for the new versions.
- **`LIST`:** returns names, versions and sizes, never values. A partition
  with up to 64 names is scanned and sorted. A larger one builds a sorted
  name index on its first `LIST` and keeps it. Pages use the last name as
  the cursor, and one call skips at most a bounded number of expired
  names.
- **Limits:** a value is at most 1 MiB (bigger data goes in shared
  values). A partition holds at most a set number of names and bytes (for
  example 10,000 and 64 MiB), and the node's backpressure counts state
  writes like other writes.
- **Reads:** followers answer them, as they answer Flow reads (ADR-018).
- **ACL:** by partition, the key Flows already use; reads need read
  access, everything else write access.
- **Wire:** typed-map opcodes after the fork ones (0x025C on) and
  `COMMAND_EXEC` text.
  - Each request is decoded straight from the frame into its command,
    not through the generic value and term trees: 26 ns against 123 ns
    for a `SET` in the review's probe.
  - Replies are encoded into one buffer.
  - `MGET`, `APPLY` and `LIST` replies also get negotiated compact forms
    from the start: the typed map repeats field names on every item, which
    made them 1.6 to 1.9 times larger in the probe.
- **SDKs:** `state.get`, `state.set`, `state.incr`, `state.delete` and
  `state.list`, plus a `state` option on create, complete and transition.
  `FERRICSTORE.CAPABILITIES` gains `flow_state`, so an SDK refuses clearly
  on a server without it.
- **Elixir:** the same commands in core's Flow module, built first or
  alongside, so the features stay matched.
- **Tests:**
  - the decision on its own;
  - on a node: atomic with complete, restart, snapshot, follower reads;
  - TCP;
  - SDK integration in all five SDKs;
  - a stress pair.
- **Order of work:** an ADR; Elixir; ferricstore2; the SDKs; releases.

The withdrawn port's machinery (log records, snapshot section, expiry
sweep, follower reads) carries over; it stays on branch
`claude/kv-strings`.

## 7. Many CPUs

How a node uses its cores today (ADR-011, ADR-018):

- Tokio's worker threads, one per core by default (`--threads`), parse
  frames, encode replies and run TLS. They never touch shard state.
- Each shard is one thread that owns its records outright, without locks.
  There are 16 shards by default (`--shards`), at most 1,024 (one per
  slot), and every member of a cluster uses the same count.
- One log writer thread commits every shard's round with one sync.
- Followers answer reads, which spreads read load over machines.

Partition state keeps that shape:

1. **Writes spread like runs.** State lives on its partition's shard, so
   state writes spread over the shard threads exactly as runs do. A larger
   machine runs more shards: the setting is read at start, and replay routes
   by partition, so changing it is safe. The right count for a core count
   is measured, not guessed.
2. **No locks and no shared map.** One thread owns each partition, so an
   `if_version` check is a plain comparison, with no lock or
   compare-and-swap loop.
3. **No extra sync.** A state change rides in its shard's round, and the
   one group sync covers the runs and state of every shard.
4. **A hot partition is the limit.** A partition's runs and state share one
   thread, so one very busy partition is bounded by one core, and so is
   `GLOBAL`. That is the price of changing state atomically with runs.
   Apps spread state over partitions (per tenant, realm or chapter) and keep
   `GLOBAL` for rarely written settings. Several changes to one name in
   one round log one after-image (each caller still gets its own value and
   version), so a hot counter logs one record per round, not one per
   increment. A Flow change and its state never split across log blocks.
   Before release, a stress test measures one counter that thousands of
   runs a second increment.
5. **Reads go to the owning shard thread first,** as Flow reads do today:
   consistent, and ordered after writes. Followers take part of the load.
   - **Release without the detour.** A read-only round whose earlier rounds
     are all committed releases its replies on the shard thread at once.
     It skips the completer (single node) and the proposer task (leader).
     On a follower, `when_readable` already waited, so it skips the
     proposer too. Reads before the first write in a mixed round go out at
     once too; only reads after a write wait for that round's commit.
   - **The cache comes last.** If a many-core measurement then shows these
     reads are the limit, the committed-read cache in section 9 lets Tokio
     threads answer them without the hop.
6. **No cross-shard work.** `MGET`, `LIST` and `APPLY` name one partition,
   so nothing fans out over shards. Each shard sweeps its own expired
   entries (bounded per round) and holds its share of the node's memory
   cap, so no node-wide thread or lock is needed.

## 8. Transactions that exist today, and how B handles them

| Where | What | Scope |
|---|---|---|
| Elixir `MULTI`/`EXEC` with `WATCH` | Queued key commands, checked and applied in one Raft entry on the keys' shard | Keys of one shard; `CROSSSLOT` otherwise. `FLOW.*` commands are refused inside `MULTI` (`TransactionPolicy`) |
| Elixir `compound_command` | One key's read, decide and write in one entry | One key |
| Elixir Flow commands | Each command is atomic on its shard; a spawn's children must share the parent's slot | One slot |
| SDKs | Go `Watch` and `Transaction`, Java `transaction()`, Python sessions: `MULTI`/`EXEC` over keys | Keys |
| ferricstore2 | One shard thread decides each Flow command and logs it as one record (a group record when it changes several things), so replay applies all of it or none. A spawn's children outside the parent's slot are refused (`CROSSSLOT`). There is no `MULTI` | One slot |

So today nothing changes a key and a Flow together. Elixir refuses Flow
commands inside `MULTI`, and keys route by key slot while Flows route by
partition slot. Elixir's `MULTI` also costs more than a plain write: in
WARaft mode it adds synced transaction-log appends, about 20 ms against
under 1 ms for a `SET` on macOS (measured 25 Oct).

B's answers:

1. **Run and state in one step:** the `state` list on create, complete and
   transition (section 4). Every entry must name the run's partition, the
   same rule as for spawns; otherwise `CROSSSLOT`.
2. **Several names at once:** `FLOW.STATE.APPLY partition [ops]`. Each op
   is a set, increment or delete with an optional `if_version` or
   `if_absent`, and a name may appear only once (section 6). All
   conditions are checked first, then every change is applied and logged
   as one state batch record. This takes the place of `MULTI`/`EXEC` for
   state.
3. **Versions instead of `WATCH`:** a read returns each entry's version, a
   write passes `if_version`, and a conflict is refused with the current
   version so the client re-reads and retries. Nothing is tied to one
   connection (Go's `Watch` holds one physical session), so it works through
   pools, reconnects and failover.
4. **No interactive `MULTI`:** commands queued over several round trips do
   not fit lanes, pipelining or failover. One command carries the whole
   change. `MULTI`/`EXEC` from the SDKs stays refused by name, as now.
5. **Across partitions: refused** (`CROSSSLOT`), as in Elixir's `MULTI` and
   in spawns. Partition slots come from a hash of the name, so two
   partitions never share a slot on purpose. Work that spans partitions
   uses a Flow as the saga: one run applies each step, with retries,
   idempotency keys and `if_version` guards. That is the engine's own job.
6. **Unknown outcomes:** a write whose reply timed out may have committed,
   as Elixir reports (`outcome_unknown`). A retry with `if_version` fails
   cleanly if the first attempt applied; a run change retries through its
   idempotency key.
7. **Replay** applies the group's after-images and decides nothing, so a
   crash loses the whole round or none of it.
8. **Elixir** applies `APPLY` and the `state` option in one Raft entry on
   the partition's shard, as it applies Flow commands, without the
   cross-shard transaction log.

## 9. Cache: which library

**State is not a cache.** It is durable, authoritative data and is never
evicted: past a cap, new writes are refused. So the store is a plain map
owned by the shard thread, like the shard's records (`HashMap` with
`foldhash`, already a dependency). Only that thread touches it, so it needs
no concurrent structure and no cache library.

Elixir differs: it keeps every key in memory (the ETS keydir, 256 MiB by
default) and a hot cache of values (64 KiB at most each) in front of
Bitcask on disk, with `maxmemory-policy volatile-lru`. B's first version
keeps state in memory only (values up to 1 MiB, capped per partition), so
it has no disk to put a value cache in front of.

**Where our `ShardedCache` (packedgen) fits.** These are two later,
measured steps:

1. **A committed-read cache for many cores** (section 7, point 5). When a
   round commits, the thread that releases its replies writes each changed
   entry (bytes, version and expiry) into a `ShardedCache` and removes
   deleted or expired ones, before any reply goes out. That thread is the
   completer, the proposer on a leader, or replay on a follower. The shard
   thread can't do it: it is already deciding later, uncommitted rounds.
   Tokio threads read the cache without locks; a miss or an expired entry
   goes to the shard thread. Eviction is safe because the shard's map
   stays the truth.
   - **Keys and weight:** the key is (partition, name), and an entry is
     looked up under the cache's pin, so the reply is encoded without
     touching a reference count. The cache is bounded by entry count, not
     bytes: a byte budget split over its 256 internal shards would refuse
     values above 256 KiB.
   - **Expiry:** the entry's own expiry time is checked against the
     committed clock. The cache's 100 ms TTL ticks are not used.
   - **`MGET`:** a partition keeps a sequence number, odd while an
     `APPLY`'s changes are being written. An `MGET` from the cache reads it
     before and after; if it was odd, changed, or any name missed, the
     `MGET` goes to the shard thread. So it never sees half an `APPLY`.
   - This uses ShardedCache where it is strongest: concurrent reads (at 16
     threads, about 13 times quick_cache's hits in the November comparison)
     and density (about 28 bytes per entry beyond key and value).
   - Its weaker side, one thread's writes (0.5 to 0.6 times quick_cache on
     `u64` upserts), falls on the shard threads, which write once per change.
   - Values are shared through `Arc`, so their bytes are held once.
   - Publishing before the reply keeps read-your-writes. Every cached
     entry carries a generation number. A leader that loses leadership, or
     a shard that reloads a snapshot, raises the generation, and older
     entries are ignored at once. The cache's `clear` is not relied on: it
     took 0.8 ms for 100,000 entries in the probe, and inserts racing it
     may survive.
2. **If state ever spills to disk** (larger caps), a hot-value cache in
   front of the files, like Elixir's hot cache. That is ShardedCache again.

Not moka or quick_cache: in the November comparison of ten crates,
ShardedCache had the best hit ratio, the fewest bytes per entry and by far
the best concurrent reads.

A cache never holds the truth in a replicated store. Followers must
forget exactly what the leader forgets, so evictions that each machine
decides for itself (S3-FIFO) cannot be how state expires or is dropped.
That is why expiry is a logged sweep, and why option C's Redis-style
eviction would need logged evictions, not a local cache.

Gates before packedgen enters ferricstore2 (`docs/library-decisions.md`
already lists it as "conditional on safety and workload gates"):

- **A published, pinned release.** `packedgen` is not on crates.io yet,
  and ferricstore2 pins every dependency exactly.
- **A safety review.** packedgen uses `unsafe` in `sharded_cache` and
  `sharded_arena`. ferricstore2 forbids `unsafe` in its own code, not in
  dependencies, but this one needs clean Miri, loom and TSan runs first.
- **Fit checks.** MIT fits Apache-2.0; 64-bit only fits ferricstore2's
  Linux and macOS targets.
- **An ADR,** with the dependency allowlist and the architecture checks
  updated.
- **A measurement** showing the shard-thread hop is the read limit.
  Without one, the cache is not added.

## 10. Found in today's code

These hold for every command, with or without key-value.

Checked against the code:

1. **A leader answers reads without confirming it still leads.**
   - How: `Router::when_readable` (`composition/router.rs`) answers at once
     when `role.serves()`. A read-only round goes to the proposer with no
     body, and the proposer reports it done without asking a quorum
     (`wf-consensus/src/group/proposer.rs`, `run`).
   - When the role changes: only when OpenRaft's metrics name another
     leader (`member.rs`, `demote`).
   - The risk: a leader cut off from the others may keep that role while
     the others elect a new leader and accept writes. Its clients would
     then read stale values. Followers do not have this gap: they ask the
     leader for a read index, and the leader confirms a quorum first.
   - Next step: a test that cuts the leader off, writes through the new
     one and reads from the old one. If it reads stale, the fix is a read
     index or a quorum-acknowledged lease check on the leader too.
2. **Frames are read without a buffer.** `session/connection.rs` reads
   the first byte, the rest of the header and the body from the bare
   socket, so each frame costs at least three reads. The review's probe
   put 100 pipelined frames of 100 B at 776 ns each this way against
   53 ns through a 64 KiB buffer. A buffered reader must keep the idle and
   frame deadlines.

From the review, not yet checked line by line:

3. Read-only rounds go through the completer (single node) or the
   proposer task, which spawns a task per round (leader and follower).
   This is the detour removed in section 7, point 5.
4. Routing a named partition hashes it with SHA-256 and builds two
   strings (88 ns in the probe). A fixed 24-byte stack tag halves that,
   and a small per-connection cache cut it to 4 ns.
5. A follower decodes every record of an entry and routes each by
   partition on the one Raft apply thread. An entry is one shard's round
   and members share the shard count, so tagging the entry with its shard
   would let each shard thread decode its own.
6. A replicated round is copied about four times between the shard and
   the entry log. Writing the proposal once, from the records, saves two
   copies.
7. Generic requests decode frame → value → term → command, and replies go
   back through about five copies. Decoding and encoding directly applies
   to every command.

## 11. Decisions

Decided 9 Dec:

1. **Redis compatibility (C, D): not now.** The work goes to the workflow
   engine. If it comes later, it starts from its own decision and an ADR
   that reverses ADR-001's scope. The withdrawn string port on
   `claude/kv-strings` is the starting point. Until then, the SDKs'
   key-value calls are refused by name, as now. An app that needs
   key-value runs Redis or Elixir FerricStore beside ferricstore2.
2. **Partition state (B): dropped.** Its example, a realm's pages done
   rising as each page's run completes, is a parent and its children:
   - The chapter is a parent run, and each page is a child.
   - A child's completion updates the parent's group in the same round,
     all or nothing (`supervision/shard/state/children.rs`). The parent
     moves on when the group resolves.
   - Data of one run lives in its payload, result, named values and
     attributes, which `FLOW.TRANSITION` changes. Data many runs read
     lives in shared values.

   What is left, a value that unrelated runs change often, has no user,
   and a parent run usually models it better. A plain lock is left out
   for the same reason: a one-credit `FLOW.LIMIT` lease already excludes,
   and its lease frees a crashed holder.

Open:

3. Section 10, finding 1, is a correctness question in released code.
   Its test comes first, whatever is decided about key-value.
