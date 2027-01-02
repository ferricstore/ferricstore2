# ADR-049: Backup and restore of a node of its own

Status: accepted (2026-12-22). The user's "K go", given in answer to "should I
publish v0.2.11, add the SDK helpers, then start on backup and restore?",
which said that it adds stored data: an id and a list of the backup's files
with checksums. Design and review are solo; no independent review is claimed.
The idea and its open questions are in `docs/notes/backup-restore.md`.
Amended by ADR-056 (28 Dec 2026): its files are synced as they are written.

## Context

A bad deploy, an operator's mistake or a bug that damages state has no way
back today: replicas repeat the damage, and no document says how to copy a
running node's data. Source observations, at `235a0cfa`:

- A node of its own opens from its newest snapshot, the stub files and cold
  files that snapshot names, and the log from the snapshot's base segment on
  (ADR-013, 016, 021). Replay needs nothing else: a cold file written later is
  written again by replay. So **these files, with the log cut at a block's
  end, are the node as it was at that moment**, and opening them is the
  recovery the node does after every crash.
- A snapshot in place deletes the log, the stub files and the cold files
  before it. A copy has to be safe from that.
- A cold file's id is one above the highest present, so an id can come back
  with other bytes after a restart. A path does not name one content for good.
- The log carries no time. Its blocks carry a checksum each.
- The log's space set aside (ADR-027) reads as zeros after the last block, and
  a block can be in the file before its sync. Only the log's writer knows how
  far it is durable.
- `GroupLog::open` returns every record at once, in memory. That suits two
  segments, not a day of log.
- An overdue schedule fires once and counts what it missed; an expired lease is
  reclaimed; a Flow past its retention is removed. A restored node does all
  three as soon as it opens, as after any long stop.
- A group member keeps other files: a follower's snapshot with its parts, and
  a log of Raft entries that may still be replaced (ADR-018, 022, 024).

## Decision

1. **A node of its own backs itself up while it runs**, to a directory given
   by `--backup-dir`. It copies a *base* (a snapshot and the files it names)
   and then the log after it, every `--backup-sync-ms`. That interval is what a
   lost machine loses: 5 s by default. The operator copies the directory
   elsewhere with their own tool. No request waits for a backup.
2. **A new base** is taken every `--backup-base-hours` (24), and once the log
   since the last passes 64 segments (8 GiB), so a restore never replays more
   than that. Bases and log are kept so that **any moment of the last
   `--backup-keep-days` (7) can be restored**: a base goes once the one after it
   is older than that.
3. **`ferricstore2 restore --from <dir> --data-dir <new> [--at <time>]`** writes
   a normal data directory: the newest base before the moment, and the log cut
   at the last sync before it. Without `--at` it is the newest moment. It
   refuses a data directory that is not empty and checks every checksum. Until
   it is whole the directory holds a file `restoring`, and a node does not open
   it. (Not a rename at the end: a container's volume cannot be renamed over.)
4. **`ferricstore2 backup list --from <dir>`** names what can be restored.
   **`ferricstore2 backup verify --from <dir> --scratch <new>`** restores there,
   opens it held (decision 5) without a listener, says what it holds and removes
   it. A backup nobody restores is a hope, so the documentation asks for this
   on a timer.
5. **`--hold true` opens a node that does nothing by itself.** Claims find
   nothing, a start that claims is refused, no schedule fires, no Flow times out
   and none is removed. Everything else works, so an operator can look, cancel
   what the outside world has seen already, and then start the node without the
   flag. It is a setting of the node and stores nothing.
6. **A data directory has an id**, a version 7 UUID in the file `identity`,
   made when it is first backed up. A backup directory holds one directory for
   each id, so several nodes share one. A restored data directory has no id and
   gets its own: its history parts from the first one's, and would overwrite it.
   For the same reason a data directory whose log is not the one backed up
   under its id (an older copy of the disk put back) takes a new id, with a
   warning.
7. **A backup never holds up its node for long.** Log not yet copied is kept, up
   to 32 segments (4 GiB); past that the node drops it as without a backup and
   the next base starts anew, with a warning. A backup directory that is
   missing, full or slow is reported in the log and tried again, at most a
   minute apart. The node starts and serves without it. The directory itself is
   never created, so a disk that is not mounted is an error and not a backup in
   its mount point.
8. **Groups come next, in their own ADR.** A member given `--backup-dir` refuses
   to start and says so. The backup's format does not stand in the way: a base
   is a list of files, and a member's are other files. (Superseded by
   [ADR-052](052-backup-of-a-group.md): a member backs itself up.)

### Forms

`<backup dir>/<id>/`:

- `bases/<snapshot id>.base`: text, one item a line, written whole or not at
  all. The first line is `ferricstore2-base 1`; then `id`, `release`, `taken`
  (ms), `shards`, `segment` (the first of its log), `ready <segment> <length>`
  (how much log makes it whole: its markers); then a `file <sha256> <length>
  <modified> <path>` for each file, its path as in the data directory; the last
  line is `sum <sha256>` of everything before it.
- `files/<sha256>`: the files' bytes, each once whatever its path and however
  many bases name it.
- `log/<segment>.wfgl`: the log's segments, byte for byte.
- `log/<segment>.synced`: a line for each sync that copied something:
  `<time ms> <length> open|closed <crc32>`. A copy takes the time, then the
  log's durable end, and copies to there and no further. `closed` says the
  segment is whole and the next one follows it; `open` ends a copy. Only an
  `open` line is a moment `--at` finds: at a `closed` one the node already held
  more. Without `--at` a copy that did not end is restored too, so what reached
  the backup is never lost. A torn last line is not read, and cut before the
  next.
- `lock`: held by the node that writes there.

Files are readable by their owner only: they hold what the data directory
holds, password hashes and payloads included.

A restore needs a release that reads the base's snapshot and log, as an upgrade
does. `release` says which one wrote it, and a refusal names it.

### How a base is taken

1. The backup thread takes a snapshot as the snapshot thread does, under the
   same lock. Cold files retired before the snapshot began are swept first
   (`snapshot_written`), and before any stub files, older snapshots or log
   segments are deleted, the snapshot, the stub files and the remaining cold
   files are hard-linked into `<data dir>/backup/`, so their bytes stay
   whatever the node deletes later. A cold file whose path, length and
   modification time are those the last base recorded is not copied again.
2. The snapshot's markers are durable then, so the log's durable end is where
   the base is whole.
3. The files are copied, each hashed as it is read. The log keeps being copied
   between pieces, so a large base does not widen the loss.
4. Once the log is copied up to `ready`, the base's list is written. Then what
   no kept base needs is deleted, and the links.

Everything is found again from the backup directory after a crash: a base with
no list does not exist, and the log goes on from its last whole line.

## Consequences

- One more snapshot a day, one read and one copy of the log. Measured below.
- The log's opening hands its records over a segment at a time, so a restored
  node's memory does not follow the length of its log. Every start gains this.
- Two more ways to lose a backup than to lose data: nobody copies the directory
  off the machine, or nobody verifies it. Both are said in the documentation,
  and a backup directory on the data directory's own disk is warned about.
- What the outside world saw after the restored moment, the store does not know.
  Work done since is done again. `--hold` exists for that.

## Alternatives

- **A command that copies a stopped node's directory.** No log after it, so no
  moments, and the node must stop.
- **Volume snapshots.** They work today, as a crash does, and stay a good answer
  where a platform has them. They are neither portable nor checked, and the
  moment is the snapshot's.
- **A separate process that reads the node's files.** It cannot hold back the
  deletions, nor know how far the log is durable.
- **A format of its own for the state** (an export). A second writer and reader
  of every field, for good; every change would have to keep both.
- **Time in the log's blocks.** A changed log format, for a precision finer than
  the interval a backup is copied at.
- **Files named by their path in the backup.** An id used again would put other
  bytes under an older base.
- **Holding claims with a mark in the data.** One more stored form, and another
  command to end it. A flag in the node's settings survives its restarts too.
- **Native object storage.** Later, with the archive's client
  (`docs/notes/s3-archive-design.md`); files that never change under one name
  suit it.

## New files and types

- `wf-storage`: module `backup` with `BackupError`; `backup/base.rs` (`Base`,
  `BaseFile`), `backup/synced.rs` (`Synced`, a segment's lines),
  `backup/directory.rs` (`BackupDirectory`, the writer's side), `backup/log.rs`
  (`BackupLog` and `Tail`, its log, written between a base's files),
  `backup/restore.rs` (`Backups`, the reader's side, and `Moment`),
  `backup/links.rs` (`Links`, the files held for a base), `backup/identity.rs`
  (a data directory's id). `GroupLog::durable_end` and `GroupLog::read_range`
  in `log/group/reads.rs`; `GroupLog::open_replaying` in `log/group/open.rs`.
- `wf-node`: `composition/backup.rs` with `Backup`, `Parts`, `Running` and
  `BackupConfig`; `composition/backup/session.rs` (`Session`: whose backup, and
  where the log follows it); `composition/backup/copier.rs` (`Copier`);
  `composition/snapshot/keep.rs` with `Keep`, the log a backup still needs;
  `composition/replay.rs` (`Replay`) and `composition/config.rs`, moved out of
  `composition.rs`; `supervision/backups.rs`, its thread; the shard state's
  `hold.rs`; `settings/backup.rs`;
  `settings/verbs.rs` (`Verb`: what `backup` and `restore` ask);
  `src/verbs.rs`, what the binary does for them; `QueueNodeConfig::held`.
- Dependencies: `jiff` in `wf-node`, for the times the commands read and print.
  It is in the workspace already.

## Design review (solo)

- *Can a base name a file that is gone?* The links are made under the lock the
  deletions take (`Snapshots::take`), after the snapshot is in place, after
  `snapshot_written(begun)` sweeps only cold files already unused before capture
  began, and before stub, log, or older-snapshot deletions. Cold files still
  referenced by the snapshot are deleted only by a later `snapshot_written`,
  under the same lock.
- *A link shares its bytes with a file still written to.* Stub files and the
  newest cold file only grow, and a base takes the length it named. A stub file
  is cut back only to what a written snapshot names, never less than a base's.
- *Is the log in the backup ever ahead of the node's?* No: only durable bytes
  are copied, and opening never cuts those. So a node goes on where its backup
  ends, and one whose bytes differ there is not the same history.
- *A gap.* If the node dropped a segment that was not copied whole, that segment
  is never `closed`, so no restore walks past it.
- *The clock.* A moment is found by the node's own times, in milliseconds: it
  has every change answered before its millisecond, and perhaps not one answered
  within it. A clock set back gives lines out of order: the last line not after
  the moment is taken.
- *Two nodes with one data directory's copy* have one id. The second finds the
  lock held and does not back up. After the first stops, its log differs: a new
  id.
- *A restore cut short* leaves `restoring` in the directory, which a node
  refuses by name.
- *What a held node still does:* snapshots and backups, which change nothing a
  client can see.
- *A copy that takes long.* It goes only to where the log was durable when it
  took its time. Marked with the time it began and copied to wherever the log had
  got to, it would hold changes made after the moment it names.
- *File systems without hard links* cannot hold a base's files; each base then
  fails, with the reason in the log.

## Checked

On 22 Dec 2026, macOS (Apple M4 Max), Rust 1.99.0. Linux is the gate's.

- **Tests first**, for the storage side, the node, the hold, the settings and
  the commands. What they caught: a copy that ran on held changes made after the
  moment it named (above), and an `identity` file that is not text was tried
  again for ever, not replaced.
- **Read while its node runs.** `list` and `verify` failed with "No such file"
  when the node deleted the oldest base or log between their listing and their
  reading; a test did it three times in three. A file gone since it was listed
  is now skipped, as the backup needs it no more.
  A reader lists the bases, then the log. When a slow one found the log of every
  base it had listed gone, it said that the backup held no whole base yet, though
  there were newer ones. Now a base that is gone by the time the log was read is
  left out, and when all are, it starts again (`directory.rs`, `held`; 2 Jan 2027,
  seen once on a disk in memory). A backup holds no base only if none was listed:
  all that were may be gone before the first of them is read.
- **Killed at any point.** `backup::killed` kills a node five times while it
  copies its log every 2 ms and takes one base after another. Each time the
  backup restores to a node with every Flow acknowledged by the moment it names,
  and the next node goes on with the same backup. 72 runs of it, 24 at a time,
  passed: 360 kills.
- **Every moment**, for four moments of a node that deleted its log, stub files
  and cold files since: each opens again with every record as it was read then.
- **The binary** is killed, its data directory deleted, and `list`, `verify`,
  `restore`, a start on hold and one without bring the work back
  (`tests/process/backup.rs`).
- **What a base costs**, with the backup on the data's own disk, the worst place:
  a base of 1.1 GB took 2.4 to 3.2 s. Eight clients that create, claim and
  complete 10 Flows at a time took 40 to 50 ms a round at the median meanwhile
  and 42 to 49 ms without a backup; the 99th percentile was 66 to 112 ms against
  58 to 71 ms.
- **Without a backup**, against `235a0cfa`: a 1.1 GB data directory opens in 432
  to 445 ms (425 to 458 ms before), and a round takes 35 to 36 ms at the median,
  as before.
- **Under load.** The backup and hold tests passed 30 rounds, six copies at a
  time. Of the groups' tests, run beside `235a0cfa`'s at the same time, 60
  rounds of `replica_parts` failed 3 times here and 18 times there, two of those
  by "holds 200 of the 200 finished Flows again". The branch's own first run hit
  that once too; it is older than this change (seen at `808cbc21`).
- **On Linux** (Docker, 4 CPUs, six copies at a time) the storage's, node's and
  binary's backup tests passed 48 rounds. Its quick syncs showed two tests that
  asked for too much, and nothing wrong in the backup: a change answered in the
  moment's own millisecond (above), and the 32 segments counted while a snapshot
  was being taken, whose own log stays until the next.
