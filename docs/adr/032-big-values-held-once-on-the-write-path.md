# ADR-032: A value waiting to be written is held once on the write path

Status: accepted (2026-12-04). Solo decision after the agent-like spike
run of 4 Dec; the user agreed it holds for the server as for the embedded
node, with the limit's default set per mode, and asked that the server not
be hurt ("make sure server is not hit by this"). No independent review is
claimed.

## Context

The write path of a change before this decision:

- The shard encodes each logged change (`Logged::encode`) into a `Vec`
  grown as it is written. For a create, the priority byte after the
  payload doubles the buffer: a 2 MiB payload's record held 4 MiB. A
  group encoded each of its changes into a buffer of its own, then copied
  it in; a round's proposal grew the same way.
- The group log's writer (ADR-011) copies every queued record of a write
  into one buffer of blocks (`block::encode`), then writes and syncs it.
  The appenders may queue `max_queued_bytes` (64 MiB) more while it does.
- A request holds its share of the node's inbound limit
  (`--max-node-inbound-bytes`, 256 MiB) until its reply is written, after
  its change is durable (ADR-017).

The embedded spike, agent-like (`SPIKE_STEP_MS=10000-30000`: 400 Flows,
2 MiB payloads, 100 in flight, each held 10 to 30 s; macOS, 4 shards,
dhat, main 7dfce5e): 592 MiB live at the peak, of which

| MiB | what |
|---|---|
| 260 | 65 logged records of about 2 MiB, each in a 4 MiB buffer (`command.rs`) |
| 200 | the Flows' payloads in their records (`create_claim.rs`) |
| 72 | the application's own payloads, in flight (the spike's buffers) |
| 58 | one write's blocks, copying its records (`block.rs`) |

## Decision

- **A logged record is counted, then written into a buffer of its exact
  size.** `Logged` writes to an `Out`: a `Vec`, or a `Count` of the bytes.
  A group writes its changes in place after their lengths. A run of
  after-images sharing a payload (perf note P1) is sized from its lengths
  (each image holds the payload as `1`, length, bytes; the run logs one
  mark byte instead), so each image is still split once; a round's
  proposal is sized from its records. The bytes are the same as before.
- **A big record goes to its segment from where it is.** A write is
  pieces: a buffer holding the block headers, the record lengths and the
  records under 64 KiB, and each record of 64 KiB or more itself.
  `SegmentWriter::append_all` takes them in order (by default one
  `append` each). The file writer writes a write of several pieces in one
  vectored write from its end: one range, as the one buffer was, so a piece
  ending mid-page reads no page back. A single piece keeps its `pwrite`.
  Space is set aside once a write (ADR-027). The CRC covers the same bytes, hashed a run of
  the buffer at a time, so a block of short records is still hashed in
  one call and written in one append. The segment format is unchanged
  (version 3).
- **The limit on bytes in flight is the inbound limit.** A request's bytes
  count against `--max-node-inbound-bytes` until its reply, so that limit
  bounds a burst's request bytes and the records they wait on. No new
  setting: the server keeps 256 MiB. An application embedding the node may
  pass a smaller one (`nodeArgs`); the TS SDK's default is left as is until
  measured further (below).

## Alternatives

- **One copy shared by the Flow's record and its log record** (the value
  as shared bytes). The write path would hold no copy at all, but
  `FlowValue` (143 files) and every image encoder on the hot path would
  change. Not done; measured first without it.
- **Every record written in place** (vectored, at any size). A write of
  thousands of short records would become thousands of writes.
- **A new limit on the log's queued bytes.** The inbound limit already
  bounds what the queue can hold for clients' requests.

## Consequences

- A big record waiting to be written takes its own bytes, once: no
  doubled buffer, no copy in the writer.
- A write with big records is one vectored write before its one sync. A
  torn write is cut as before: its blocks carry the offset where it began.
- Short records: the count before each encode is the cost, the reallocs
  it saves the gain, a net gain (below). The block encoder keeps one
  branch a record for the 64 KiB test.
- The Flows' payloads in their records (the 200 MiB) stay until ADR-029
  moves them; the application's own copies are its own.

## Verification

RED first, on main 7dfce5e:
- `command/tests.rs`: every kind of change held its record in a larger
  buffer ("change 0: 2097213 bytes held in a buffer of 4194424"), and a
  round's proposal 18,874,846 bytes in 33,555,472; `shared/tests.rs`: a
  run's record 1,422 bytes in 2,010.
- `tests/group_log/in_place.rs`: a 1 MiB record reached the segment
  inside one 1,048,646-byte append ("appends of [1048646] bytes"); short
  records in one append a write, and big records across two blocks read
  back where the log says, passed before and after.
- A write torn in any of its pieces (the buffer before a big record, the
  big record, the buffer after it) is cut at the reopen and the records
  before it stay: the block's checksum covers every piece (added at the
  main thread's review; it guards the change, it was not RED).

After: those pass, with the shard's, the group log's (44) and wf-storage's
unit tests; workspace clippy and the panic ratchet clean.

Measured on macOS (background priority, a loaded machine), main 7dfce5e
against this change, alternating:

| | main | this change |
|---|---|---|
| spike, peak live (dhat) | 744, 514, 534 MiB | 368, 416, 346 MiB |
| of which logged records waiting | 388, 176 MiB (in 4 MiB buffers) | 124, 128 MiB |
| of which a write's blocks | 28, 96 MiB | none |
| bytes allocated for logged records, a run | 2,400 MiB | 1,600 MiB |

Short records (the server's case), timed in-process under mimalloc, the
best of 21 runs, three alternating rounds, ns a record:

| | main | this change |
|---|---|---|
| create (100-byte payload) | 142 to 180 | 60 to 87 |
| claim | 110 to 165 | 57 to 70 |
| complete (100-byte result) | 133 to 148 | 55 to 75 |
| a round of 100 creates as records | 160 to 213 | 69 to 103 |
| the same as a proposal | 202 to 299 | 92 to 118 |
| a run of 100 after-images sharing a payload | 81 to 94 | 81 to 86 |
| a write's blocks, 1,024 records of 150 bytes (median of 4) | 23.1 | 26.1 |
| a write's blocks, 64 records of 4 KiB (median of 4) | 392 | 405 |

A small record costs about 100 ns from change to block against 180. The
first build counted a run by splitting each image twice and collected
each block's records: the run then cost 77 to 121 ns, the blocks 23 to
34; both were rebuilt as above.

The embedded node over TCP (the TS SDK, 400 Flows, 2 MiB payloads and
results, 100 in flight, each held 10 to 30 s), the node's peak RSS sampled
every 100 ms: at the default inbound limit 483, 479, 614, 821, 760 MiB on
main against 601, 704, 511, 551, 498 on this change (medians 614 and 551);
with mimalloc purging at once (`MIMALLOC_PURGE_DELAY=0`) 547, 527, 623
against 497, 493, 562. With `--max-node-inbound-bytes` 64 MiB 587 and 452
MiB, 16 MiB 423 and 369. RSS swings by a few hundred MiB between runs of one
build; the in-process heap above is the steadier measure.

Durable group-log appends (a release test, best of three alternating
rounds' medians, MB/s; loaded machine). The first build wrote each piece
with its own `pwrite`: with four appenders, 256 KiB records ran 371, 473,
371 against main's 539, 455, 520 and 1 MiB records 674, 686, 600 against
824, 629, 868. One vectored write restored parity: 443, 524, 527 against
481, 479, 462 (256 KiB) and 820, 814, 916 against 786, 745, 192 (1 MiB);
16 and 64 KiB records equal within noise.

The server with small values (the parity rig's `ab.sh`: the SDK queue
benchmark, 400,000 Flows, 4 clients), eight pairs, each binary first in
four: 30.2k Flows a second (median) against main's 27.7k, CPU 21.8 ms per
1k Flows against 23.1, RSS 491 to 562 MB against 500 to 591. Load averages
of 10 to 25 spread single runs from 17k to 41k: no slowdown shows, and no
gain is claimed from it.

Replica stress (`stress-replica.sh`, default tests, 16 copies x 10 rounds,
each arm built in its own worktree), look and liveness counts:

| pair | main | this change |
|---|---|---|
| main first, loaded machine | 15, 18 (ce5f85a) | 34, 218 |
| this change first | 19, 20 (411c7cd) | 27, 37 |
| main first, final build | 14, 0 (39cc248) | 21, 33 |

The looks are the same kinds on both arms: a write refused mid-term
(ForwardToLeader), "members did not apply", lost rounds. The one that
reads like loss, `cluster.rs:287` "18 acknowledged", is the run's progress
floor; the applied-once checks before it passed. `replica_frames`, whose
consensus entries pass 64 KiB, failed 22+11 and 16+3 times against 0 and
6+1 while each piece had its own `pwrite`, and once with one vectored
write. This change still came out a little worse in all three pairs, in
tests that see only its short-record path, which issues the same `pwrite`
of the same bytes as main. No mechanism found; the main thread's quieter
runs (look 0 on main) are to settle it before this lands.
