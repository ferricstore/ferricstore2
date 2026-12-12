# ADR-027: Log segments set their space aside

Status: accepted (2026-12-02). Solo decision after the user asked to
measure it on Linux first and build it if it helped there; no independent
review is claimed.

## Context

The group log (ADR-011) appends each write to the end of its segment
file and syncs it with `sync_data` (`fdatasync` on Linux, `F_FULLFSYNC`
on macOS). Every such write changes the file's length. On Linux a data
sync that changes the length must also commit the file system's journal
(the length is needed to read the data back); a sync of bytes written
inside the file's length need not. On macOS, under many processes'
syncs, the file system holds a write that grows a file until its
pending syncs finish.

Measured apart (N processes each writing a record and syncing its own
file, 5 to 8 s a case, two rounds alternating the order; p50 of a write
and its sync):

| | append | into zeros written beforehand |
|---|---|---|
| Linux 7.0, ext4, Docker's VM on an M4 Max, 1 process, 46 B | 0.20 / 0.30 ms | 0.09 / 0.11 ms |
| same, 4 KiB | 0.23 / 0.24 ms | 0.08 / 0.08 ms |
| GitHub's ubuntu-24.04 runner (ext4, `nobarrier`), 1 process, 4 KiB | 0.16 / 0.12 ms | 0.04 / 0.04 ms |
| macOS 26, APFS, M4 Max, 1 process, 46 B | 4.2 ms | 4.2 ms |
| same, 64 processes: the write alone | 31 to 33 ms | 0.0 ms |

Space reserved with `fallocate` was as fast for one process but fell
behind with more (its extents are converted when written), and macOS has
no such call; zeros written beforehand are fast on both.

Under the replica stress run on macOS (some 700 logs on one disk), a
saved vote took 304 ms at p50 and 1.6 s at p99, half of it the write of
its 46 bytes (`docs/reviews/workflow-completion-coordination.md`, "Why a
saved vote took seconds under stress").

## Decision

- **A segment writes zeros ahead of its appends.** When a write grows
  the file, the segment writes zeros after it, as many bytes as the
  segment then holds, between 64 KiB and 1 MiB, before the write's sync.
  Later writes land inside the file's length until the zeros run out: a
  small log stays small, and a busy one changes its length once a
  mebibyte. Writes are positioned (`pwrite`), not appended.
- **Only the last segment ends in zeros.** Before a new segment is
  created, the current one is cut to its last block and synced
  (`SegmentWriter::seal`); a clean drop of the log does the same. A
  closed log (its owner stopping) leaves its segments as they are, and a
  crash leaves the zeros: opening cuts them with the torn tail, and the
  writer sets space aside again on its next write.
- **One log at a time writes a directory's segments.** A closed log's
  writer finishes the write in hand (ADR-018). Appended, its bytes could
  only land after a newer log's; positioned, they land where they were
  meant to go, which a log opened since may have cut and written over:
  the first stress run of this change saw a log refused at its next open
  this way. An open now takes an exclusive lock on the directory's
  `lock` file (`SegmentStorage::exclusive`, `flock`) before recovery
  reads anything, waiting up to 60 s, and the writer thread holds it
  until it stops. A closed log's writer no longer syncs a write it will
  never acknowledge, so a reopen waits about one write. Two processes
  opening one data directory now wait for each other instead of writing
  together.
- **Block format 3 names where its write began.** Blocks written into
  space already in the file reach the disk in any order, so a crash can
  keep a later block of the last write without an earlier one. Recovery
  used to refuse a bad block followed by a valid one as damage. Each
  block now carries the offset in its segment at which its write began
  (header 32 bytes, was 24). A bad block followed by a valid block of the
  same write (one that began at or before the bad bytes) is a torn last
  write and is cut there; followed by a block of a later write it is
  damage and refuses to open, since the writer syncs each write before
  it starts the next. Format 2 logs are refused at open, as format 1 logs
  were (ADR-015): only test and benchmark data exist.

Damage inside the last write is cut as a torn tail, as damage in the
last block was before: neither can be told from a write the crash
interrupted. Nothing acknowledged depends on it, since a write is
acknowledged only after its sync.

## Consequences

The A/B and the replica stress results are recorded in
`docs/reviews/workflow-completion-coordination.md`, "Log segments set
their space aside".

- A data directory holds up to 1 MiB of zeros after its newest segment's
  blocks while the node runs, and after a crash until the next open.
- Recovery reads that space with the last segment and searches it for
  later blocks.
- Tools that read segment files must stop at the first invalid block of
  the last segment, as recovery does.

## Amendment: 4 MiB pre-allocation cap and 256 KiB zero chunks (12 Dec, Wave 10A)

Under sustained 3-node WAL load (~125 MB / 10 s per member), `FileWriter::set_aside`
hit the 1 MiB `AHEAD` ceiling ~125 times per 10 s, spending ~8–10% of `wf-group-log`
wall time in `pwrite` growth stalls (16 × 64 KiB `pwrite` calls per extension).
`AHEAD` is now `(64 KiB, 4 MiB)` with a 256 KiB `ZEROS` buffer: small logs still
set aside only 64 KiB (clamped by `self.end`), while busy logs extend 4× less
often with 4× fewer `pwrite` syscalls per extension.
