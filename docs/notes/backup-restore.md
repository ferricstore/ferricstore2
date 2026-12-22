# Backup, point-in-time restore and branching

Status: approved on 22 Dec 2026 ("K go"); ADR-049 decides what is built first.
This is the note as it was written on 18 Dec 2026, against
v0.2.8 (main `cfdbee9f`).

## What it is

- **Backup.** A consistent copy of the store taken while it runs, plus every
  change after it, shipped somewhere else.
- **Point-in-time restore.** Build a fresh store as it was at a chosen moment.
- **Branching.** Restore a copy for debugging or rehearsal, with every side
  effect switched off.

## What exists today

- There is no backup or restore command, and no document that describes a
  safe way to copy a running node's data directory.
- Durability today is replicas plus the local disk. Replicas protect against
  losing a machine. They do not protect against operator error or a bug that
  damages state, because the damage is replicated.
- The data directory holds `log/` (group log segments), `snapshots/` or
  `group-snapshots/`, `cold/` (finished Flows and big values, in files that
  no longer change once sealed), `parts/`, `stubs/` and `state/`.
- Snapshots exist. A node of its own snapshots itself. In a group only
  followers do, because a follower's state equals its applied position
  (ADR-018, 021, 022). A member can be rebuilt from its peers. A cluster
  cannot be rebuilt from nothing.
- The S3 archive design (`docs/notes/s3-archive-design.md`, approved, not
  built) moves finished Flows to object storage at the end of retention. It
  is for cost and history, not recovery. It chose the `object_store` crate
  and notes that the cluster has no durable id yet.
- The only backup practice in use is keeping the old Docker volume, as the
  Vireale cutover did.

## Design sketch

- **A backup set** is a base image at an applied position (the shard images
  and the cold and part files they name) plus every committed log entry
  after that position.
- **Who takes it.** A follower, or a node of its own. Never the leader, whose
  state runs ahead of what is committed.
- **Version 1 writes to a directory.** The operator syncs it with their own
  tool. That needs no cloud library. Native object storage comes later,
  through the same client the archive design chose.
- **Cheap bases.** Sealed cold files never change, so each is copied once and
  a new base is mostly a list of files.
- **Continuous.** Sealed log segments are shipped as they close, and the open
  tail every few seconds. The loss window is that interval.
- **Keep rule.** For example 7 daily bases and the log between them.
- **Restore.** `ferricstore2 restore --from <dir> [--at <time or position>]
  --data-dir <new>`. It picks the newest base before the target, replays
  entries up to it, and writes a normal data directory. The result is a new
  cluster with a new id and one member, which can grow by adding members.
- **Time has moved.** After a restore every old lease has expired, so its
  Flow is reclaimed. Schedules have missed fires, so a restore states a
  catch-up rule: none, one or all. A `--hold` flag starts with all claims
  paused so an operator can look first.
- **Verify.** A manifest lists a checksum per file. A scheduled job restores
  into a scratch directory and compares the state hash (note 9).
- **Branch.** A restore with claims paused for every type, schedules paused
  and outbound calls off. It needs a "pause claims" switch that does not
  exist today.

## Pros

- It closes the largest hole in operations. Today a bad deploy, an operator
  mistake or a bug that damages state on every replica has no way back.
- Restore to a moment comes naturally, because the log is the store.
- Branching gives a way of working that competing engines lack: restore
  yesterday 14:03 on a laptop, then rewind and fork the failing run.
- It shares its plumbing with the approved S3 archive: the cluster id, the
  manifests and, later, the object client.
- Followers do the work, so the leader hardly notices.
- A directory-first version adds no dependencies.

## Cons and risks

- Restore has to keep working across versions. Every format change (the
  snapshot image is at version 18, the log block at 3, the record kinds at
  28) must stay restorable, which means restore tests in CI for good.
- A restored store can redo work whose effects already happened in the real
  world after the restore point: an email sent, a charge made. That is
  inherent, and it needs plain documentation and the `--hold` flag.
- A branch that is not fully quiet repeats real side effects. The pause
  switch has to be trustworthy.
- Production data on a laptop is a privacy risk.
- A backup nobody tests is not a backup. The verify job and a lag metric
  (note 3) are part of the work.
- The cluster id and the manifest are new stored state.
- Native object storage later brings a large dependency tree.
- Storage and transfer cost money.

## Open decisions

- Directory first (my recommendation), or native object storage at once.
- The default loss window.
- Who may run a restore, and from where.
- The default catch-up rule for schedules.
- Whether a node of its own gets this before groups do. Vireale runs nodes
  of their own.

## Size

Version 1 (base and log to a directory, restore, verify) is medium to large.
Branching is medium, mostly the pause switch. Native object storage belongs
with the archive build.
