# ADR-052: Backup of a group, and a group founded from a backup

Status: accepted (2026-12-23). The user's "do 1 and 2", given in answer to a
list whose second entry was "Backup for clusters: backup works only on a single
node today; a cluster member refuses `--backup-dir`". It adds stored data: a
second form of a base's list and of a copied segment's lines, both in the
backup directory, and a mark in a data directory while it changes from one kind
to the other. Design and review are solo; no independent review is claimed.
ADR-049 decision 8 left this to a record of its own.

## Context

Replicas repeat a mistake: a group has no copy of an earlier moment. Source
observations, at `b3a51c7d`:

- A member's log is an `EntryLog`: a `GroupLog` like a lone node's, whose
  records are Raft entries, truncations, votes and purges. The last entries of
  a follower's log may still be replaced. How far entries are committed is not
  in the log.
- A member's snapshots (`group-snapshots/<index>.gsnap`, and the parts they
  name) are never changed once adopted. A follower takes one every 100,000
  entries, and a leader keeps a follower's. The log keeps every entry after the
  newest.
- A follower behind the leader's log installs a snapshot. The entries between
  its last one and the snapshot were never in its log.
- A committed round's body holds the records a lone node's log holds. A lone
  node's directory (`log/`, `snapshots/`, `stubs/`, `cold/`) and a member's
  (`group/`, `group-snapshots/`, `cold/`) have only `cold/` in common.
- **Neither kind of node looks at which kind of directory it opens.** Two tests
  written for this record show it: a member started on a lone node's directory
  starts empty and deletes its cold files, the lone node's finished Flows; a
  lone node started on a member's directory starts empty.
- A new group forms when every member holds nothing: the lowest voter writes
  the first entry, index 0, with the voters. The others read "last entry 0" as
  a group being formed, and vote.
- A read on any member waits for the leader's read index (`Reader`), so a member
  can know that it applied everything committed by a moment.

## Decision

### A member backs itself up

1. **Each member given `--backup-dir` backs itself up, alone**, as a lone node
   does: under its own data directory's id, with its own bases and its own copy
   of its log. Members agree on nothing and need not lead. One backup is enough
   to restore from; a second on another machine is a second copy. They may
   share one backup directory.
2. **A base is the member's newest snapshot**, the file and the parts it names,
   held by hard links while they are copied. The member takes no snapshot for
   it, so a base costs its shards nothing. Without a snapshot yet, a base names
   no files and its log starts at the first entry. A new base is due as for a
   lone node (24 hours or 64 segments after the last), but only once there is a
   newer snapshot: the same one again would hold nothing new.
3. **The log is copied byte for byte**, uncommitted entries included, up to
   where it is durable. Each copy's line says **which entries of it count**: up
   to entry `applied`, which the member had applied, so it is committed.
4. **A moment means what it means on a lone node**: everything acknowledged by
   then is in it. So a copy takes the time first, then waits as a read does until
   the member has applied everything committed by then, and then until its log is
   durable up to there. With no leader to ask, or a member cut off, there is no
   new moment: the copy fails, the log says so, and
   `ferricstore_backup_timestamp_seconds` falls behind.
5. **A gap in the log starts anew.** Entries a member skipped by installing a
   snapshot are not in its log, so a base from before them does not lead past
   them. Each line also says the entry its log goes on `from`; a base serves
   only lines whose `from` its snapshot reaches. The member takes the next base
   at once. `from` is read after the log's durable end, and a copy that goes on
   after a restart takes the highest one its lines since the last base name. A
   base without a snapshot serves only a log that has the first entry.

### Restoring

6. **`restore` always writes the data directory of a lone node**, from a
   member's backup too. It copies the snapshot, opens a lone node on hold in the
   new directory, installs the snapshot and applies the committed entries after
   it as a follower would, writes a lone node's snapshot, and removes the
   group's files. The `restoring` mark stays until all of that is done. So
   `verify`, `--hold`, `--at` and `list` work as they do for a lone node, and an
   operator looks at one node before a cluster starts on it.

### Founding a group from data

7. **A voter started on a lone node's directory founds its group with what is
   in it.** That is how a restored cluster starts, and how a lone node grows
   into one: one member on the directory, the others on empty ones. Before it
   changes anything, the member asks every other member what it holds, and
   waits until all have answered. If any holds a group's entries, or reads only
   older formats, or if this member does not vote, it refuses to start and says
   why; the directory is then still a lone node's.
8. **The data becomes the group's first entry's snapshot**: at index 0, with the
   voters, the state a group formed as usual has once its first entry is
   applied. The other members find "last entry 0", as when a group forms, and
   vote; they get the data as any member behind the log gets a snapshot. No
   message between members changes. The entry's id is term 0 and the highest
   member number there is: newer than the first entry any member writes, so
   whoever holds the data votes for no member that formed a group without it.
   The finished Flows that the lone node's own snapshots name are written again,
   since their files are not the group's.
9. **The change survives a crash at any step.** The mark `founding` is written
   first and removed last; the lone node's files are removed only once the
   snapshot is durable. A member that finds the mark and no snapshot starts the
   change again; with the snapshot it removes what is left. The directory's
   backup id is removed too: its log is another one now.
10. **A node on its own refuses a member's directory**, and one with the mark. A
    directory that holds both kinds of data and no mark opens as before, with a
    warning that names what the node does not read: a release from before this
    record let either kind start beside the other's data, and refusing would
    stop a node that works.

### Keeping the data when a group forms at the same moment

The members ask each other what they hold and act on the answers. Three rules
close what the simulation and the tests found open:

11. **A member that holds data in the first entry's place takes no entries that
    follow another first entry.** They are of a group formed without the data,
    and OpenRaft would apply them on top. It logs one error that says what to do.
12. **A member forms a group only on answers that came together.** An earlier
    answer may be from before the other was given its data.
13. **A member answers what it holds only once its Raft core has reported what
    it started from.** Until then OpenRaft's metrics say "nothing", and a member
    asked in the first milliseconds after its start said so too, whatever its
    log held. This was so for every restart, not only a founding: the answer is
    also what a member that lost its disk catches up by (ADR-042).

A limit stays: a founder that meets a group already *past* its first entries is
sent that group's snapshot like any member behind, and cannot tell it from its
own group's. Decision 7 is what prevents it: every member answered "nothing"
just before.

### Forms

- `bases/<number>.base` of a member starts with `ferricstore2-base 2`, and after
  `release` has `member <id> <entry>`: the member's id and the last entry its
  snapshot holds, 0 without one. The number counts this backup's bases, since a
  member may back up one snapshot twice; `snapshot` repeats it. `ready` is where
  the log was durable when the snapshot was held. A lone node's list stays
  `ferricstore2-base 1`. A release from before reads neither the second form nor
  a directory that has one, and says that the list is not one it reads.
- `log/<segment>.synced` of a member: an open line is `<time ms> <length> open
  <from> <applied> <crc32>`. Closed lines are as before.
- `<data dir>/founding`: a line of text for whoever finds it.

A lone node reads and writes what it did.

### How the committed entries are found again

A copy holds a member's log as it was: an entry may be there twice, once as an
uncommitted one that lost. The log is read twice. The first reading follows
entries and truncations as the member's own start does and notes which record
holds each entry from the snapshot's to `applied`; purges are ignored, since
they name entries the snapshot of another moment holds. A missing entry is a
damaged backup. The second reading hands on the noted records in order. An entry
up to `applied` is committed, and a committed entry is never replaced, so the
last record of it before the cut is the one.

## Consequences

- A cluster has a way back from a bad deploy, and a lone node a supported way to
  become a cluster.
- A member's backup asks the leader for its read index once a sync (5 s). It
  holds log back as a lone node's does, up to 32 segments.
- Restoring a member's backup holds its Flows in memory once more than copying
  does, as starting a node does, and writes the finished ones twice.
- A group restored from a moment has a new history: members of the old group
  must start on empty directories.
- A founded group's data goes to each other member whole, once.
- A member that founds a group serves nothing, its probes included, until the
  others have answered, as it serves nothing while it replays.
- Two members that each hold a lone node's data wait for each other and change
  nothing; the log names whom each one waits for.
- A backup taken by a member that has never seen a snapshot replays from the
  first entry: at most 100,000 entries and what followed.

## Alternatives

- **Restore the same directory on every member.** Nothing shows that the copies
  are the same moment; two different ones would be one group with two states.
- **A backup by the leader only, or one for the group.** It would need a holder
  that moves, a lock on a shared directory, and a chain that starts anew at
  every change of leader.
- **Write a lone node's log from the committed entries.** Restoring gets simpler
  and copying harder: a second log writer, and a place in the log that has to be
  found again after a crash without bytes to compare.
- **Ask for a snapshot for each base.** The leader has none of its own to take,
  and the log already bounds what is replayed.
- **Restore into a member's directory.** The entries' terms, votes and members
  are the old group's. A restore would also have to know the new peers.
- **Found the group with one voter and add the others.** A change of leader
  would lose the intent, and until then one disk holds every acknowledged Flow.
- **Import over the network into a running group.** It would need a protocol,
  and has to refuse a group that holds data all the same.

## New files and types

- `wf-storage`: `backup/kind.rs` with `Kind` (whose a data directory is),
  `kind`, `founding` and `Founding` (the change from one kind to the other,
  under its mark); `MemberBase` in `backup/base.rs` and `Reach` in
  `backup/synced.rs`, what a member adds to the two forms;
  `backup/restore/entries.rs`, the committed entries of a backup, and
  `Restoring`, a restored directory not yet a lone node's.
  `log/entries/committed.rs` with `Committed` and `Places`, the two readings;
  `log/entries/held_back.rs` with `Floor`, what a backup asks of an entry log;
  `log/entries/replay.rs`, moved out of `entries.rs`.
- `wf-consensus`: `group/copied.rs` with `skip_head` and `committed`, a
  snapshot and an entry read without a group; `group/founding.rs` with `found`,
  `others` and `Others`, what the other members answered.
- `wf-node`: `composition/backup/source.rs` with `Parts`, `Source`, `Member`,
  `Mark` and `Held`, what is copied and up to where, for either kind of node;
  `composition/backup/base.rs`, taking a base, moved out of `backup.rs`;
  `composition/directory.rs` with `Takes`, whose directory a node opens;
  `composition/replica/founding.rs`, founding a group as a member starts;
  `composition/replica/restored.rs`, a member's backup made a lone node's
  directory.
- Tests: `wf-storage/tests/backup/{kind,member}.rs`;
  `wf-consensus/tests/simulation/{scenarios/founded,world/founding}.rs` and
  `src/group/peer/tests/status.rs`; `wf-node/tests/queue_node/replica_backup.rs`,
  `queue_node/replica/{directory,founding}.rs`,
  `process/{group,group_backup}.rs`.

## Design review (solo)

Done by the author on 23 and 24 Dec 2026, after the code; no independent review
is claimed. What it looked for, and what came of it:

- **Can a moment hold less than was acknowledged by it?** The time is taken
  before the member asks its leader, the answer names everything committed by
  then, and the log is copied only up to where it is durable and holds that. A
  failed copy keeps the last moment and says so.
- **Can it hold something that was never committed?** Entries past `applied` are
  in the copy and are not applied. An entry is found by the last record of it
  before the cut; a committed one is never replaced.
- **Can a base lead over a gap?** `from` is read after the log's end, so a purge
  the copy holds is known by then, and a restart reads the highest `from` of the
  lines since the base.
- **Can a founding lose the data?** The lone node's files go only once the
  snapshot is durable, and each stop between the steps is a test. Three ways to
  lose it in the group were found and are decisions 11 to 13. A fourth was in
  the export: the finished Flows that the lone node's own snapshots already
  named were left out.
- **What does it cost a node that uses none of it?** A member's status answer
  passes through its Raft core once more, and a member that starts looks at which
  files its directory has. Nothing is on the path of a request.
- **What a release from before does with these files.** It says that a member's
  base is not one it reads. It opens a directory in the middle of a founding,
  since it does not know the mark: do not go back to an older release until the
  member serves.

## Checked

On 23 and 24 Dec 2026, macOS (Apple M4 Max), Rust 1.99.0. Linux is the gate's.

- **Tests first.** With `--backup-dir` ignored, the five tests of a member's
  backup failed ("never: the member's backup reaches the moment"). Seven of
  eight founding tests failed before there was a founding: the lone node started
  with 0 of 20 Flows, both founders started. A member started on a lone node's
  directory left 0 of its cold files where 1 was: a loss of finished Flows in
  every release so far.
- **What three of them at once found.** Run beside each other the founding tests
  failed often. One cause was decision 13; its test failed with "holds nothing,
  term 0" for a member with a log. The other was the finished Flows of earlier
  snapshots; its test failed with "w0 is gone". Since then 12 of 12 such runs
  pass, and so does founding with another shard count.
- **Simulation.** Without decision 11 a founder and a group formed without it
  part at the first write (seed 1); without decision 12 an answer from before
  the data forms such a group. With both, 45,000 runs (seeds 20000 to 35000, the
  founding, faults and roles scenarios) broke once: seed 29321 ends with no
  leader. It does the same on `main`: it is about roles, and ADR-053 fixes it.
- **Three processes under load, 36 seeds, 69,915 Flows.** Eight writers; members
  killed with `kill -9`, the leader among them; one away for 3 s (in 26 trials
  until it needed a snapshot); at last all killed at once. All three backups
  were restored at a moment and at their end. Every Flow acknowledged by the
  moment was there, and finished if that had been acknowledged. Each trial then
  gave one restored directory to a member of a new group that was killed again
  as it started. The group had every Flow, also after the founder was gone for
  good.
- **How soon a member has moments again.** One that comes back and needs a
  snapshot adds its next moment about 2 s after its start: the group has to
  build the snapshot and send it first. Trials that asked for a moment before
  then got the one from before it went, as decision 5 has it.
- **`GET /leader`** (ADR-038) said 200 before the member took commands; a founded
  group's first claim found it.
- **An upgrade from v0.2.11** with work under way, on two seeds each: a lone
  node, a group member by member, its leader first, and one with a wiped member.
  Nothing acknowledged was lost.
