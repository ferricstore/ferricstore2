# Finished Flows on S3: a design

Status: draft v3, 10 Dec. The user approved the six decisions in section 6
on 10 Dec and asked for the cost work in section 5. Nothing here is built:
an ADR comes first, and building waits for the user.

Two Gemini 4 Neon reviews (xhigh) are folded in: an online survey of how
others do this, and a review of draft v1 against the code. Claims about
the code were checked where marked "checked"; the rest are the review's
and are marked as such.

## 1. Today

- **When a Flow finishes,** its whole image goes to a cold file and
  memory keeps a 64-byte stub plus index entries, about 300 bytes in all
  (ADR-016, ADR-026).
  - Checked: one cold writer thread serves every shard, and files are
    keyed by removal hour only, rolling at 64 MiB
    (`wf-storage/src/cold/queue.rs`). So a file mixes every shard and
    every type.
- **Reads of a finished Flow** decode its image from the file, on the
  shard thread; the page cache is the cache.
- **Retention:**
  - the node default is 7 days;
  - a Flow sets `retention_ttl_ms` at create;
  - a type or state policy sets `retention.ttl_ms`, but only in the text
    form of `FLOW.POLICY.SET` (checked: `policy.rs` says the typed
    protocol has no top-level `retention`).

  When retention ends, the shard's sweep logs one `Expire` and replay
  removes the same Flows.
- **After removal the Flow is gone.** Elixir has no archive either.

What this limits:

- **Memory:** about 300 bytes per kept Flow, so 7 days at 1,000 Flows/s
  (600M Flows) is about 180 GB. Long retention cannot stay in memory.
- **Disk:** the cold images.

## 2. What S3 would give

1. **Keep finished Flows for months or years,** at object-storage prices,
   with nothing left in memory.
2. **Only for the workflow types that need it.**
3. **Pull back:** read an archived Flow and its history, list a type's
   archived Flows by time, restore one.
4. Later: free local disk during retention, and SQL analytics over the
   archive.

## 3. What others do (from the survey)

- **Temporal OSS archival:** one S3 object per run history, plus
  several objects per run for its search index. Reads fall back to S3
  when a run left the database. Its list queries are limited to `=`
  filters. It is still marked experimental.
- **Temporal Cloud** replaced it with hourly batch exports to the
  customer's bucket, with no read-back. That is a signal that per-run
  objects did not scale.
- **Kafka (KIP-405) and Redpanda:** only the leader uploads. Upload
  metadata is committed through consensus in two phases (started, then
  finished), and only finished uploads are read. Local data is deleted
  only after the finished mark commits. Orphans from a crash are found by
  that metadata, not by listing the bucket.
- **Everyone at volume packs** thousands of records into immutable
  objects of tens of MiB, each with a footer index for range GETs.
- **Pitfalls others hit:**
  - small objects under Glacier's 128 KB minimum billed size;
  - unfinished multipart uploads billed forever without an abort rule;
  - NAT gateway fees ($0.045/GB) without an S3 VPC endpoint;
  - new AWS SDK checksum headers breaking R2, B2 and GCS;
  - B2 lacking conditional writes;
  - KMS throttling without S3 Bucket Keys;
  - deleting locally before the remote copy committed (Cadence's
    "best effort" lost data that way).

Cost of packing (survey, 1,000 Flows/s, 1 KiB each, a month):

| Layout | PUT requests | S3 Standard storage |
|---|---|---|
| One object per Flow | about $13,000 | $60 |
| 32 MiB packs | about $0.41 | $60 |

## 4. The design

### Phase 1: archive when retention ends

A Flow whose type is archived is written to S3 before its retention
removes it. Nothing changes while it is retained.

**Archive classes.** The node names classes. Each is a prefix with its
own S3 lifecycle rules (for example `audit-7y`: Glacier Instant
Retrieval after 30 days, deleted after 7 years). A type's policy names a
class (`archive: "audit-7y"`). It is a type-level policy key in both the
typed and text `FLOW.POLICY.SET`, decided when retention ends, so Flows
created on the fast path (which keep no per-Flow policy) are covered too.
The default is no class, so nothing is uploaded unless a type asks.
`FLOW.FORK` arms do not inherit a class.

**Write path.**

1. **Sweep.** Due Flows of a type with a class are not expired. The
   shard holds their cold files, materializes what they reference, and
   hands them to the archiver; the shard never waits.
   - Checked: an image stores attached values and stored payloads as
     references only (`shard/image/meta.rs`), so the archived image must
     carry those bytes, as `FLOW.FORK` does (ADR-035).
   - `FLOW.RETENTION_CLEANUP` skips them and counts them as pending, so
     it neither removes them nor loops.
2. **Packs.** The archiver runs on the leader, off the shard threads,
   with bounded read and upload rates.
   - It fills one pack per class across all shards and types, closing it
     at 64 MiB or after an hour.
   - A pack holds framed, checksummed records, each with a schema
     version, in 64 KiB blocks compressed with zstd (section 5, lever 2).
   - Its index is a second, small object next to it (lever 4). The index
     lists entries sorted by (partition, id, generation), each with type,
     final state, finish time, block and position, plus a bloom filter and
     per-type counts.
   - Both end with a trailer holding the format version and checksums.
3. **Two-phase commit through the log.** A node-wide registry on shard 0,
   where policies already live, tracks packs:
   - It logs `ArchiveIntent { pack }` before the upload. The pack key is
     `<prefix>/<cluster id>/<class>/<yyyy>/<mm>/<dd>/<uuidv7>.fpk`, unique
     per attempt, so a retry never collides.
   - The upload carries request checksums (CRC32C) so S3 checks the
     bytes, a failed multipart upload is aborted, and an S3 lifecycle rule
     aborts any that are left. A HEAD request cannot check a multipart
     object.
   - Each shard then logs its own entries: `Archived { pack, entries }`
     and the `Expire` of those Flows, in records of at most 4,096 Flows
     or 1 MiB (checked: a record above 32 MiB would stop the shard).
   - An entry commits only if the Flow is still the same stub: same
     location, removal time and sequence. A Flow changed meanwhile (by a
     rewind, a named value put on a finished Flow, or a late child event)
     is left for a later pack.
4. **Failure.** No Flow is removed before its entry commits, so an
   outage only delays removal.
   - The backlog is bounded: past a set size, creates of archived types
     are refused with a clear error, rather than filling memory or disk.
   - `FLOW.ARCHIVE.STATUS` reports the backlog, the oldest pending Flow
     and the last error. The node has no metrics endpoint.
5. **Orphans.** An intent with no committed entries after a grace period
   (a crashed upload, a lost leadership) is deleted by key. The bucket is
   never listed to decide what to delete.
6. **Shutdown.** A stopping leader stops archiving before it hands over
   (ADR-033, ADR-034).

**Identity.** An archived Flow is (partition, id, generation). The
generation is its creation time and sequence, because an id can be
created again after removal or restored and finished again. A GET without
a generation returns the newest.

### Finding an archived Flow

There is no per-member index of every Flow. The review sized one at 160
to 300 GB per billion Flows on each member, with no clean way to install
it with a snapshot.

- **The pack registry** (about 200 bytes per pack, about 80,000 packs a
  month at 1,000 Flows/s) lives in shard 0's state and its snapshots. It
  holds each pack's key, class, types, finish-time range and index
  object.
- **Bloom filters** take about 1.25 GB per billion Flows at 10 bits per
  Flow. They are cached on each member's disk and fetched again when
  missing; they are disposable.
- **A GET** goes:
  1. registry, pruned by class, type and time when given;
  2. bloom filters;
  3. the pack's index object, cached on the member's disk;
  4. one range GET of the record's block.

  That is two S3 reads on a cold cache. UUIDv7 ids carry their creation
  time, which prunes most packs without any hint.

### Pulling back

- **`FLOW.ARCHIVE.GET partition id [generation] [history]`:** any member
  answers, off the shard threads. The reply has `FLOW.GET`'s shape.
- **`FLOW.ARCHIVE.LIST type from to [state] [cursor]`:** prunes by the
  registry's types and finish times, then reads footers.
- **`FLOW.ARCHIVE.RESTORE partition id [generation] [retention_ttl_ms]`**
  (second step): fetches the Flow first, then logs a `Restore` that puts
  it back as a finished Flow. It is refused if any Flow with that
  (partition, id) exists. It does not fire the triggers of a Flow turning
  terminal (child notes, closing, schedules) and adds no history event.
  Parents and children still cannot be rewound.
- **`FLOW.GET`** stays local, so it never waits on S3.
- **Storage classes:** objects in Glacier Flexible Retrieval or Deep
  Archive cannot be read with range GETs. A GET there answers "needs
  restore", naming the pack. Standard, Standard-IA, Intelligent-Tiering's
  instant tiers and Glacier Instant Retrieval serve reads directly. Index
  objects never go below Instant Retrieval, so LIST works on every class.

### Deletes

- **Whole packs** go by S3 lifecycle per class. The registry drops packs
  past their class's lifetime, and a read of a deleted pack answers "not
  found".
- **One Flow (a GDPR request), third step:** write the pack again
  without it, commit the swap in the log, then delete the old pack, in
  that order. With S3 versioning on, old versions stay until removed.
  Object Lock and erasure exclude each other, so a class picks one.

### Security and operation

- **ACL:** archive commands are checked by partition, as Flow commands
  are (ADR-030). Delete needs admin.
- **The S3 client** uses rustls, as the node does.
- **Credentials:** environment, profile, IMDSv2 and IRSA, refreshed
  without stalling uploads. They are never logged.
- **Encryption:** SSE-S3 by default; SSE-KMS with S3 Bucket Keys when a
  class asks for it (lever 6).
- **Cluster id:** a durable cluster id (a UUID made when the cluster
  forms and kept in the log) plus an ownership marker object, so two
  clusters never share a prefix or delete each other's packs. Today the
  node name derives from the configured cluster and is not durable
  (checked: `main.rs`).
- **Settings:** each is a `FERRICSTORE_*` variable with a flag, and the
  `AWS_*` variables are read by the client.
- **Upgrades:** new log record kinds need every member upgraded before a
  class is set. The node refuses to start with classes set but no store
  configured.

### Library

`object_store` (Apache Arrow), with default features off and only `aws`:
- Tokio and rustls;
- range GETs and multipart;
- conditional puts where the store supports them;
- AWS credentials;
- in-memory and local-file stores for tests.

Compression is the `zstd` crate, new to the allowlist (lever 2).

Raft, not a conditional write, decides what is archived, so stores
without conditional writes (B2) still work. `rusty-s3` signs the few calls
`object_store` lacks (restoring from Glacier). The ADR updates the
dependency allowlist, and the local cache lives in `wf-storage`, the only
crate allowed the filesystem.

### Phase 2 (later): upload soon after finishing

Packs written shortly after Flows finish would let members point stubs at
S3 and delete local copies. That frees disk and shrinks snapshots during
retention (Kafka's and Redpanda's model). Reads of such stubs need an
async fetch outside the shard thread. Not before phase 1 is measured.

### Phase 3 (later): analytics

A separate exporter turns packs into Parquet for Athena or DuckDB, so
`arrow` and `parquet` stay out of the node.

### Tests

- A fault-injecting store: failed and slow PUTs, 503s, partial
  multipart, a crash at each step of the two-phase commit.
- MinIO in Linux CI.
- Leader change mid-upload; restart; snapshot install with the registry;
  restore; erasure.
- Rewind, named value put and child events racing an upload.
- Packs of mixed types and shards; an id archived twice.
- A stress pair.

### Order

1. Measure the zstd ratio on real Flow images (block sizes 16, 64 and
   256 KiB), then an ADR (library, compression, cluster id, log records).
2. Classes and the policy key.
3. The archiver, intents and `Archived`.
4. `ARCHIVE.GET` and `STATUS`.
5. `LIST`.
6. `RESTORE`.
7. Erasure.
8. The SDKs, behind a `flow_archive` capability.

## 5. Cost, and how to keep it low

Added 10 Dec. Prices are us-east-1 list prices from December 2026 price
guides, not AWS's own page; check that page before budgeting. The example
throughout: 1,000 Flows/s finishing, 2 KB per Flow image, three members.
That is 2.6 billion Flows and 5.2 TB a month before compression.

### Where the money goes

| | Storage per TB-month | Writes per 1,000 | Reads per 1,000 | Retrieval per GB | Minimums |
|---|---|---|---|---|---|
| S3 Standard | $23 | $0.005 | $0.0004 | none | none |
| Standard-IA | $12.50 | $0.01 | $0.001 | $0.01 | 30 days, 128 KB |
| Intelligent-Tiering | $23, then $12.50 after 30 idle days, $4 after 90 | $0.005 | $0.0004 | none | none; $0.0025 per 1,000 objects a month |
| Glacier Instant Retrieval | $4 | $0.02 | $0.01 | $0.03 | 90 days, 128 KB |
| Glacier Deep Archive | about $1 | $0.05 | restore first, 12 to 48 hours | $0.0025 to $0.02 | 180 days |

A lifecycle move costs $0.01 to $0.05 per 1,000 objects.

**Packs make requests nearly free.** At 64 MiB, about 20,000 packs a month
(compressed) need:
- about 200,000 write requests ($1);
- 20,000 moves to Glacier Instant Retrieval ($0.40).

One object per Flow would cost about $13,000 a month in writes alone. So
the bill is bytes stored. The levers below are ordered by how much they
save.

### Lever 1: shorter local retention (the biggest)

A retained finished Flow keeps about 300 bytes in memory and its image on
local disk, on each of three members.

| At 1,000 Flows/s | Memory (3 members) | Disk (3 members, gp3 $0.08/GB) | Total a month |
|---|---|---|---|
| 7 days retained (today's default) | 544 GB, about $2,700 | 3.6 TB, about $290 | about $3,000 |
| 1 day retained, then archived | 78 GB, about $390 | 0.5 TB, about $41 | about $430, plus the archive |

- Memory is priced at about $5 per GB-month: r7g.large on demand, $78 for
  16 GiB. It is about $2.50 with a 3-year plan.
- A year of archive in Glacier Instant Retrieval is about $90 a month
  (Lever 3).
- So the archive is mainly a memory saving: a Flow-month in S3 costs about
  1,000 times less than one in memory.

What a shorter retention changes:
- A create with the id of a retained Flow is refused (checked:
  `DomainError::AlreadyExists` in `create_claim.rs`), so retention is
  also the window for duplicate creates.
- `FLOW.GET` and `QUERY` answer locally only within it; after it,
  `FLOW.ARCHIVE.GET` answers.

Types that need a long duplicate window keep a long retention.

### Lever 2: compress in blocks

- **How:** records go into 64 KiB blocks, each compressed with zstd.
- **Expected ratio:** 3 to 5 times, because neighbouring records of a type
  share field names, states and payload shapes.
- **Must be measured** on real Flow images before the ADR.
- **Why blocks, not records:** per-record compression would need trained
  dictionaries per type, with dictionary versions to keep forever. Blocks
  get most of the gain without them.
- **Read cost:** a GET reads one block, and S3 charges a range GET the same
  as a small one.
- **CPU:** 1,000 Flows/s is about 2 MB/s, a few percent of one core at a
  middle level. It runs on the archiver thread, never a shard.
- **Dependency:** the node has no compression crate today. The ADR adds
  `zstd` to the allowlist.

At 4 times, a month is 1.3 TB instead of 5.2 TB. Every other number in
this section assumes 4 times.

### Lever 3: the storage class for how long and how often

| Class kept | All Standard | Glacier Instant Retrieval after 30 days | Intelligent-Tiering | Instant Retrieval, then Deep Archive after 1 year |
|---|---|---|---|---|
| 1 year (15.6 TB) | $360 | $87 | $110 | — |
| 7 years (109 TB) | $2,500 | $460 | $490 | $180 |

Uncompressed, a year in Standard would be $1,430.

- **Kept 4 months or more and read rarely:** Glacier Instant Retrieval
  after 30 days. Reads stay instant at $0.03/GB retrieved.
- **Unknown read pattern:** Intelligent-Tiering.
  - Its monitoring fee counts objects, and packs are few (240,000 a year,
    $0.60 a month).
  - It has no retrieval fee and no minimum duration.
  - Turn on only its instant tiers. The optional Archive Access tiers
    make reads wait hours.
- **Kept for years for audit:** move to Deep Archive after the first
  year.
  - A GET there answers "needs restore", naming the pack.
  - A restore brings back the whole 64 MiB pack, for under a cent.
- **Kept less than 4 months:** stay in Standard. Glacier Instant
  Retrieval's 90-day minimum would bill days that are never used.
- **The node checks the lifecycle, and does not set it.** At start, and
  in `FLOW.ARCHIVE.STATUS`, it reads each class's lifecycle rules and
  warns when:
  - an expiry is shorter than a class's minimum;
  - multipart uploads are never aborted;
  - old versions never expire.

  The rules stay with the operator's tooling.

### Lever 4: keep each pack's index in a small object of its own

Each pack's index goes to a separate object: its footer entries, bloom
filter and per-type counts, compressed. That is about 20 bytes per Flow,
about 4% of the pack.

- The index object never goes below Glacier Instant Retrieval, while its
  pack can go to Deep Archive.
- So `LIST`, and a GET deciding which pack to restore, work on any class.
- Instant Retrieval is enough for it: members cache index objects on
  disk, so reading one again is rare.
- Over 7 years, about 4.4 TB of index objects in Instant Retrieval costs
  about $18 a month.
- The member cache of index objects has a size limit and drops the least
  used. UUIDv7 ids name their creation time, so a GET needs only the
  index objects of packs from that time. With the limit, a member never
  holds every bloom filter: 7 years would be about 270 GB of them.

### Lever 5: the network path

- **In the same region, through an S3 gateway endpoint,** uploads and
  reads cost nothing.
- **Through a NAT gateway,** add $0.045/GB: $59 a month compressed, $234
  uncompressed. A bucket in another region adds $0.02/GB.
- **Only the leader uploads,** once, never one copy per member.
- **Reads are free from any member.** S3 does not charge between zones in
  a region. A copy from a peer member pays $0.01/GB in each direction.
- `FLOW.ARCHIVE.STATUS` shows the bucket's region. The node warns when it
  differs from the node's region, if the node knows its region.

### Lever 6: encryption and requests that add up

- **SSE-S3 by default:** free.
- **SSE-KMS:** $1 per key a month plus $0.03 per 10,000 calls.
  - With S3 Bucket Keys, the calls are few.
  - Without them, a million reads a month is about $3.
  - The node sets the Bucket Key header on every SSE-KMS upload.
- **No LIST or HEAD in normal operation:**
  - LIST is charged at the write rate;
  - the registry already knows every pack;
  - orphans are deleted by key.

### Lever 7: erasure in batches

- Rewriting a pack in Instant Retrieval before 90 days bills the old copy's
  remaining days. A pack in Deep Archive must be restored first.
- So erasure requests queue per pack. A pack is rewritten once, for all
  its requests, after its class's minimum has passed.
- Until then, a GET of an erased Flow answers "not found", by checking the
  queue.
- With versioning on, the class needs a rule that deletes old versions;
  otherwise every rewrite is stored twice.

### Lever 8: what a class keeps

A class may keep less than the whole image, for types where the record
alone is enough:
- the record, without history;
- the record and final values, without payloads.

Bytes per Flow then drop by the history's share. This is an option to
decide, not part of phase 1.

### Other stores

The library speaks to S3-compatible stores. Prices from the same guides:

| Store | Storage per TB-month | Requests | Reads out | Notes |
|---|---|---|---|---|
| Backblaze B2 | about $7 | writes free | free up to 3 times the stored amount | no minimum duration; no conditional writes |
| Wasabi | about $8 | free | free up to the stored amount | 90-day minimum |
| Cloudflare R2 | $15 ($10 Infrequent Access) | $4.50 per million writes | free | no minimum |

- **A cluster in AWS:** S3 is cheapest. Sending bytes out to another store
  pays AWS internet egress, about $0.09/GB, so $117 a month at 1.3 TB.
  Instant Retrieval at $4 per TB is also below B2 and Wasabi for data kept
  past 30 days.
- **A cluster outside AWS:**
  - B2 or Wasabi for archives read now and then;
  - R2 when archives are read heavily from outside.

  S3 there pays $0.09/GB on every read out.

### The example, all in

At 1,000 Flows/s, keeping a year, with 1-day local retention and levers 2
to 6: about $90 a month for the archive, and about $430 for what stays
local. Today it is about $3,000 a month for 7 days, and nothing after
that.

## 6. Decisions

Approved by the user on 10 Dec:

1. Phase 1 first (archive when retention ends), with phase 2 (early
   upload, freeing disk) later.
2. Archive classes named on the node and chosen per type.
3. Pull back: GET, LIST and STATUS first; RESTORE next; erasure after.
4. No per-member index: a registry plus bloom filters, and GET takes
   (partition, id).
5. `object_store` as the library.
6. ferricstore2 only, behind a capability, with Elixir later or never.

Open, from section 5:

7. Lever 8: whether a class may keep less than the whole image.
8. Whether the default retention should drop below 7 days once archiving
   exists (lever 1). It stays 7 days unless the user decides otherwise.
