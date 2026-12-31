# ADR-068: Finished Flows are kept in S3 after their retention

Status: accepted (2026-12-31), built in steps (see "Steps"). The user approved the six decisions of
[the design note](../notes/s3-archive-design.md) on 10 Dec and asked for the build on 31 Dec ("do all of those").
Design and review are solo; the user has another agent review the code before it is merged.

## Context

A finished Flow is removed when its retention ends, and is gone. Kept longer, it costs about 300 bytes of memory and its
image on disk, on every member. The note says what an archive would bring, what others do and what it costs. This record
says what is built, what the code and the measurements changed, and how it is safe.

What the code gives, at `3ca86172`:

- **A finished Flow's image stands almost alone.** Its cold file has the record, the history and every value that was replaced
  (ADR-016). Only values it was given by reference are elsewhere: another Flow's, or shared ones.
- **The shard's sweep is the one place that removes for age.** It takes the first of a list ordered by removal time and logs `Expire`.
- **Small records for the whole node exist**: users are kept as governance records on shard 0, in the log, in snapshots and in backups.
- **A fork's arms have a type of their own** with a copy of the source's policy (ADR-035).

## Measured

15,500 finished Flows of four kinds made by a real node, their real images, macOS (Apple M4 Max), zstd 1.5.7:

| | One Flow at a time | 16 KiB blocks | 64 KiB blocks | 256 KiB blocks |
|---|---|---|---|---|
| All four mixed, as they came, level 3 | 1.7 times | 3.8 times | 4.4 times | 4.7 times |

In 64 KiB blocks at level 3 the kinds alone come to 2.6 times (pages of prose) up to 9.4 times (mails). Sorting
by type or partition first does not help (4.2 times). Level 9 saves 5 to 8% more for about five times the CPU. Level 3 takes
about 700 MB/s of one core. So: **64 KiB blocks, level 3, in the order they come.**

## Decision

**What is kept**

1. **A type's policy names a class: `archive: "audit"`** (`FLOW.POLICY.SET t ARCHIVE audit`; `ARCHIVE NONE` takes it away).
   It is read when a Flow's retention ends, so it holds for Flows that exist already. No class, no archive. The node has the classes in
   `FERRICSTORE_ARCHIVE_CLASSES`; a name it does not have is refused. A class is a prefix in the bucket, for
   which the operator sets storage class and expiry.
2. **A fork's arms are not archived**: the copy of the policy leaves the class out.
3. **Everything a `FLOW.GET` and a `FLOW.HISTORY` could tell** the moment before goes in: the image, and the bytes of the
   values it has by reference, or had: its history names them. A value that was gone by then is missing there too.

**How it gets there**

4. **The shard sets due Flows of such a type aside** in place of removing them. They stay as they are, in memory and on disk, and can still be
   read and are counted by `FLOW.INFO` and `FLOW.STATS`. Only the leader does; a follower does not know of it, and a new leader sets them aside again.
   `FLOW.RETENTION_CLEANUP` leaves them, does not count them as removed, and its limit is of the others.
5. **One thread on the leader, the archiver, packs them**, one pack per class over all shards, closed at 64 MiB of images or 100,000 Flows, or when the
   oldest has waited an hour (`FERRICSTORE_ARCHIVE_MAX_WAIT_MS`) and the class was not emptied within the last one. After a full pack the rest goes at once, and the
   class that waits longest goes first. It reads the cold files itself, so a shard only tells where they are, of at most 512 Flows or 4 MiB in one turn. Of those whose
   image is still in memory it writes out one in a turn.
6. **A pack is two objects**, `<prefix>/<class>/flows/<yyyy>/<mm>/<dd>/<uuidv7>.fpk` with the Flows and `<prefix>/<class>/index/…/<uuidv7>.fpi` with its index: where each Flow is,
   its key, type, state and times, and a bloom filter of the keys, 10 bits each. Each is one PUT, so there is no unfinished multipart upload. Every block
   has a checksum. They are in folders of their own because a rule of the bucket goes by prefix: the Flows of a class can move to where an object must be thawed first, and its
   indexes stay where they can be read. A pack can be read without this node's data, and the index can be made again from the pack.
7. **Three steps in the log, and no Flow goes before the third**:
   1. the pack's name, as *begun*, before its first byte is sent;
   2. the pack as *stored*, with its counts and times, once both objects are there;
   3. each shard's `Expire` of the Flows in it that are still what was read: same place on disk or, for one that never went there, same version and
      same removal time.

   A Flow that changed meanwhile stays and goes into a later pack. So does one that only went from memory to disk meanwhile: it is in two packs with the same content.
8. **What a crash leaves.** Before step 2: objects whose name is in the log as begun. Once they are older than an upload may take the leader says in the log
   that the pack is *given up*, deletes them, then their name. One that is given up is never stored: a member that led when it was begun, and leads again, may still be at it. Between 2 and 3: Flows that are in a pack and still here. They are
   packed once more; a read takes the newest. Nothing is lost at any point, and the bucket is never listed.
   A leader's own failed try is deleted the same way before its next one begins, under a new name. So while a store is away nothing more is begun than one pack,
   and the delete asks whether it is back at little cost. It deletes only what shard 0 still tells as begun after it answered everything asked before, so a pack whose
   *stored* is under way is never taken for a failed one. A name comes after that of the last pack whatever the clock says, so the order of the names is the order of the packs.
9. **While the store cannot be reached, Flows wait** and use memory and disk as before their retention ended. The guards for
   both (ADR-054, ADR-057) bound it, as for anything else, and what the archiver itself changes is taken when nothing else is: it is little, and lets the disk go. `FLOW.ARCHIVE.STATUS` tells how many wait, since when, and the last error; the log warns, and
   the metrics page has it. The same holds for a class that a policy names and the node does not have any more.
   **A Flow whose file is damaged stays**, or that of a value it refers to, is counted as unreadable, and is looked at again once per `MAX_WAIT`; it does not hold up the others. The
   metrics tell since when a Flow waits that can be read, so one that cannot does not look like an archive that stopped. Only the leader's page tells what waits.

**Which packs there are**

10. **The registry is one record per pack on shard 0**, a governance record of a new kind: about 200 bytes. It is in the log, in snapshots and in backups. An older release cannot read the
    kind, so it needs **format level 5** (ADR-047), as does the policy's key.
11. **No list of every Flow on a member.** A read asks the filters of the packs, newest first and 64 at a time, then the index of
    those that may have it, then one block. Filters and indexes read once are kept in memory, 32 MiB of each at most, apart, so that a list does not push the filters out.
    Each is read again after an hour, so a list tells what the bucket's rule deleted no longer than that. A pack whose index is gone from the bucket is not asked for again for ten minutes,
    and what was kept of it goes.

**Pulling back**

12. **`FLOW.ARCHIVE.GET id [PARTITION p] [FROM ms] [TO ms] [HISTORY n] [MAXBYTES n]`** answers as `FLOW.GET` with the payload and every value did, and
    adds the class, the pack and, when asked for, the last `n` events. The times are those of finishing: they make the search shorter, and find an earlier Flow of an id that was used again.
    **nil means that no pack has it**, and is said only when every pack that may have it could be asked. So:

    | What the node finds | What it answers |
    |---|---|
    | No object, as after a rule of the bucket | as if the pack did not have the Flow |
    | The Flow, in an object that is frozen or damaged | an error that names the object |
    | No Flow, and packs whose index is frozen or damaged | an error that says how many, and the first |
    | The Flow, and newer packs that cannot be read | the Flow, with those packs in `unreadable` |
    | A later Flow of the id in an index, whose object is gone | the one before it, with that pack in `unreadable`; nil when there is none before |
    | No answer from the store | an error, whatever was found before that pack was reached |

    An object that ends before the part that is asked for is damaged, and no failure of the store. `unreadable` names a pack and never where it is: its class may be one the caller knows
    nothing of. The error about the Flow's own pack names the object, for somebody has to thaw it.

13. **`FLOW.ARCHIVE.LIST type [PARTITION p] [STATE s] [FROM ms] [TO ms] [LIMIT n] [CURSOR c]`** tells ids, states and times from the indexes alone, newest pack
    first and in each the Flow that finished last first. It works when the packs themselves are in a class that must be thawed, and says which indexes it could not read. One answer looks into 64 packs or for 5 seconds.
    The cursor is a pack's name and how many of its Flows were told, so packs that come meanwhile change nothing. A Flow that is in two packs (decision 7) is told twice: to leave one out
    the node would have to remember what it told.
14. **`FLOW.ARCHIVE.STATUS [OBJECTS true]`**: packs, Flows and bytes by class, what waits, the last error. `OBJECTS` names the objects of every stored pack, for who compares them with the bucket.
15. **`FLOW.ARCHIVE.RESTORE id [PARTITION p] [FROM ms] [TO ms] [RETENTION_TTL_MS ms]`** makes it a finished Flow of the node again, as it was, for that long from now, or for as long as it
    stayed the first time. It can be queried, rewound and read by `FLOW.GET` then. The answer is that of `FLOW.GET`, and where the Flow is in the archive.
    - **Nothing fires**: no parent is told, nothing waits for it, no event is added and nothing is counted.
    - **Values it only refers to** come from the pack when they are gone here, and go with the last Flow that names them. One that is here with the same bytes stays whose it is. The Flow must not tell
      what it never had, so it is refused when one is here with other bytes, since the id of its Flow was used again, when one is here that was not when the Flow was packed, and when one is here
      and cannot be read. When the id is used again later, the reference names what the later Flow has, as it does for every Flow that holds a value of one that is gone.
    - **It is refused** when the id is taken, when it is in no pack, when it is more than one change of the log may take (`GET` still reads it), when the group does not write level 5, and while the
      node is short of memory or disk, as a create is.
    - **Without `TO` the last run of the id is meant**, so a newer pack that cannot be read is a refusal. With `TO` it is one line in `unreadable`, as for `GET`: a pack that is damaged for good
      must not lock up all that is older.
    - **It is one record in the log**, of a new kind of level 5, with the image as the pack has it and the values that were gone. Every member puts back the same, whatever a later release writes.
    - **The Flow remembers its pack and its version then.** When its retention ends and it is still that version, and the pack is there and of the class its type names, it goes without a second
      pack. Otherwise a list would tell it twice, an old run of an id would become the last one, and a new pack would start the bucket's rule again. One that changed is archived as any other.
      So the age of the first pack decides how long the bucket has it, also while it is back.
16. **`FLOW.ARCHIVE.ERASE id [PARTITION p] [FROM ms] [TO ms]`** takes a Flow out of every pack that has it: every run of the id, or those that finished in that time. The answer tells how many
    Flows and packs that were, and whether the node has one of the id. Nothing found is no error, so it can be asked again.
    - **A pack is written again without the Flow**, under a new name, and one change of the log says that the new one is stored and the old one given up. No read finds both or neither. Then the old
      objects are deleted, as those of any pack that is given up, also by a later leader. A pack that had nothing else is only given up. One whose Flows a rule deleted, and whose index is there, gets a new index.
    - **The new name comes just before the old one**: the same millisecond, and random bits a little below. So the order of the packs stays, and with it which run of an id is the last. No two packs that
      were begun have the same millisecond (decision 8), so packs that do are the same pack, written again.
    - **It answers only when it is done.** A pack that is frozen, damaged or cannot be read, one that another member began and did not finish, and more to do than 20 seconds allow are errors that say what is
      left. What could be done is done by then, and asking again goes on from there. "Erased" that is not is the one wrong answer this command must never give.
    - **A finished Flow of the id that is still on the node** stays until its retention ends and is not archived then, unless something is done to it. It is marked as one that came back from a pack
      that is none. The mark is no new version, so an image that was on its way to disk without it counts as an old one. One that runs is told as `running`: it is archived when it ends.
    - **The archiver and an erase take turns**, so neither sees half of what the other does: the archiver's is one pack long, an erase's all it does. Who waits has the next one. Another erase, and one that
      waited 10 seconds, are told to come back. A restore that found its Flow in a pack that was written again meanwhile is refused, to be asked again.
    - **A read that misses an object asks which packs there are once more**, after all that was committed by then is shown: a member that does not lead asks the leader, as at the start of each read. If one it
      looked at is not there any more it looks again. So a Flow whose pack is written again is never told as gone.
    - **What it does not reach**: a copy of its values in other Flows that refer to them, backups and versions that the bucket keeps, and files of the node that still have the image until they are compacted.
      The others in the pack are new objects for the bucket, so the age of a rule starts again for them.
    - **A backup from before an erase** lists the pack that the erase deleted, and not the one that took its place. A node restored from it finds the rest of that pack only if the bucket kept the old
      version. So the guide asks who has backups and erases for a bucket with versioning whose old versions stay as long as the backups. After a restore the operator compares the objects that the node
      on hold names with those of the bucket. Times would not do: the store has whole seconds and its own clock, and what is taken for deleted later than it was brings an erased Flow back unseen.
    - **It says nothing that the group did not confirm.** A leader that is cut off from the others may not know that they have another leader and packs of theirs. So every command of the archive asks
      first whether this member still leads, or what it has to apply, and an erase asks again when it is done. One that was no leader for a while meanwhile, and finds a pack it did not look into, says so.
17. **`FLOW.GET` never looks in the archive**, so it never waits for S3.
18. Any member that has the store's settings answers GET and LIST. The others are the leader's: only it knows what waits, and writes. The reads run on
    four threads of their own; 64 may wait, for 10 seconds, and the next is told to come back. One search ends after about 20 seconds. **Before it looks, shard 0 says that every change of a pack
    before it is shown**, on a follower once it applied what the leader had committed, so a Flow is never told as neither here nor there to who asks one after the other.
19. **Rights**: as `FLOW.GET` on the Flow's partition, and for a login of some types the type found there. `RESTORE` as a create. `ERASE` as `FLUSHALL`, which `+@admin` and `+@dangerous` have and nobody gives to a worker.

**The store**

20. **The library is `object_store`** with `aws-base` and `ring`, without its own HTTP client, which would bring a second one, a second
    TLS provider and CMake. The HTTP client is hyper with the node's own rustls, on the archive's own small runtime. See "Dependencies".
21. **A new crate, `wf-archive`**, has it, `zstd` and the pack's form. `wf-node` has the archiver and the reads. A port in `wf-ports` is between them, so all tests of the
    node run on a store in memory that can be told to fail.
22. **Settings**: `FERRICSTORE_ARCHIVE_URL` (`s3://bucket/prefix`), the two above, and the `AWS_*` variables for region, keys, roles and endpoint. A node with classes
    and no store, or the other way round, does not start. Keys are never logged. The bucket and the prefix stay the same as long as the data does: the registry has
    names, not addresses.
23. **A stop ends the archive at once**: the store is closed first, which ends the call the archiver waits in (at most ten minutes otherwise). What it was
    writing shows as begun and is deleted later. A leader that lost its group stops the same way before its next step.

## Dependencies

The node's Linux build gets 54 more crates, three of them for zstd; 25 are new to the lock file, the others were in it for tools. All pass
the policy but two things, each written down in `deny.toml`:

- **chrono is unmaintained** (RUSTSEC-2026-0543, Sep 2026; no fault is known). `object_store` has it in its API and goes over to jiff in its next breaking
  release ([issue 909](https://github.com/apache/arrow-rs-object-store/issues/909)). Here it reads the store's dates and when credentials end, both from
  the store and over TLS. This is the first advisory that is ignored, for this one crate, and an update of `object_store` ends it.
- **BSD-2-Clause** is a new licence, of a part of zstd. It is permissive, as BSD-3-Clause is.

The other way was a client of our own: a signature is 200 lines, and then come roles for pods and tasks, instance credentials and
their renewal, each to be kept right for years. That is the larger risk.

## What differs from the note

| The note | Here | Why |
|---|---|---|
| A cluster id in each name, and a marker object | Neither | Names are UUIDv7 and never meet. A node deletes only what its own log names. |
| Each shard logs the entries of its Flows in a pack | Only `Expire` | The index object has them. The log would carry each key twice. |
| Filters and indexes kept on disk | In memory | A year of hourly packs is a few MB of filters. On disk only when somebody has more than fits. |
| Creates of archived types are refused past a set backlog | The memory and disk guards | They bound the same thing, and know the machine. |
| The node reads the bucket's lifecycle rules and warns | The guide says what to set | The library has no such call. |

## Rejected

- *One object per Flow.* $13,000 a month at 1,000 Flows/s for the writes alone.
- *Our own S3 client.* Signing is small; roles, instance credentials and their renewal are not.
- *Every member uploads its own.* Three times the cost, and three truths.
- *Take the Flows out of memory while they wait*, by a list on disk. They wait an hour at most when the store is well.
- *A small object in place of an erased pack's index, that says where the rest went*, so that a node restored from an older backup finds it. It would have to stay as long as any backup, which
  the node does not know, and packs stored after that moment would still be unknown to the restored node. Versions of the bucket solve both, and have a rule that ends them.
- *The archive by an export outside the node.* It cannot know that a Flow it read did not change before it was removed.

## Review (solo, before the code)

- **What does it cost those who do not use it?** The sweep asks once whether any type has a class. Nothing else runs.
- **Can a Flow be lost?** It goes only by `Expire` after the pack is committed as stored, and both objects were
  answered for with the store's checksum by then. The operator can lose it: by an expiry rule in the bucket, or by deleting there.
- **Can the wrong Flow go?** `Expire` names those whose place on disk, or version and removal time, are what the archiver read. An id that finished again has others.
- **A leader that is cut off and goes on uploading** cannot commit step 2. What it uploads after the new leader deleted the begun name stays as an orphan. An upload is
  given up after 10 minutes and the new leader deletes after 30, so that needs a PUT that lands 20 minutes late.
- **A commit whose answer is lost** (the leader changed) is neither done nor failed. The archiver leaves the objects as they are; the next leader finds the name begun or stored.
- **A copy of a cluster made from a backup** has the original's names. If it is used beside the original, on the same bucket, a pack that was begun in the backup is stored in the original and would be
  deleted by the copy. So the copy gets a prefix of its own, and a node deletes only below its own prefix. The backup guide says so.
- **An image form becomes a form for years.** A pack says at which format level its Flows were written, no later one than the last that changed how a Flow is written (level 5 so far, ADR-069), and one stored pack is kept in the tests as a file, so a release that no longer reads it fails.
- **A pack with a bad byte** fails its block's checksum: the Flows of that block are told as unreadable, the others are read.
- **Memory**: one pack being built (at most 64 MiB and one Flow), 64 MiB of filters and indexes, and for each of four reads 64 filters or 4 MiB of indexes as they are stored, and one block. A Flow that waits takes what it took before.
- **Snapshots while Flows wait** name each cold Flow that went after the first of those that wait was due (28 bytes), since its place in the order of removal no longer
  says that it is gone. With the store away for a day at 100 other Flows/s that is 240 MB in a snapshot; the alert is for well before that.
- **A value shared by many Flows** is in the pack once for each of them. In one block it compresses to almost nothing; over blocks it is repeated. A list of shared
  values would make a Flow's body unreadable without a second lookup.
- **Personal data**: a Flow erased is also in a pack that was begun and not finished. Those are deleted by name, which is why they are in the log.

## Steps

Each with its tests first, and reviewed:

1. The pack's form and the store (`wf-archive`, the port).
2. Level 5: the policy's key, setting aside, the archiver, the registry, `STATUS`, settings.
3. `GET` and `LIST`.
4. `RESTORE`.
5. `ERASE`.
6. The guide with the bucket's rules, and what the SDKs need.

Clients are told of it (`flow_archive` in the handshake) since step 3. Older nodes do not know the commands, so in a group that is being upgraded a client may get an error from one.

## Checked

**Step 6**, 31 Dec 2026, against MinIO with versioning. Three Flows in one pack, one erased, a moment of the backup, a second one erased and a fourth Flow packed; then a restore of that moment. The node found
none of the three. With the guide's commands, taken from the guide and run by the AWS CLI, the second and the third were read, the first stayed gone, the pack of the fourth was named as unknown, the second
was erased again, and the bucket had the one pack that the node knows. A first form of the guide compared times: the review showed that a store which tells whole seconds hides what was deleted in the
second of the restored moment. A second form took away one delete marker of each object; AWS adds one for each delete that is sent, also of what is deleted, and a delete that failed half way is sent again.
MinIO adds none, so that was tried with an object that was written and deleted twice. MinIO took the two rules that delete; it has no Glacier, so the one that moves was checked against the AWS documentation only.

**Step 5**, 31 Dec 2026, macOS (Apple M4 Max). Tests first: a pack without some of its Flows, its names, the registry, the command and its rights, and the shard failed before their code; of the 20 tests of
a node, 19 (every other Flow reads as before; a run of a time; a pack written again and again keeps its place; a cursor; one that came back, waits or runs; a store that fails at each point; a pack that is
frozen, damaged or half deleted; one another member began; reads, a restore, the archiver and a second erase meanwhile; a group whose leader ends in the middle). The twentieth is about rights. Who has
the next turn and when a read looks again were tested after their code.

Found by those tests, each a fault of the code:

- A Flow that had just finished was on its way to disk when it was erased. That image came to be the Flow, without the mark, so the Flow was archived again.
- Who began to wait for a turn between two others was forgotten.
- A member that did not lead said that a Flow is nowhere while its pack was written again: it looked once more without asking the leader first.

Found by reading it again: when the time was over just as it saw that a pack's index is deleted, the pack was left out, and the answer was that all is done. The test for it failed first.

Found by the review, by the thread that reviews this work:

- A leader cut off from the others answered that nothing is left, from what it knew alone. `STATUS` and `RESTORE` did the same with what waits and what is nowhere. The test for all three failed first.
  From that came the second question at the end, and that a pack which was not looked into is told. For a node that loses the lead and has it back within one erase there is no test.
- What was seen missing between the group's word on which packs there are and the start of a search counted as old, so a read could tell a Flow of a pack that was just written again as gone. No test can
  stop a node at that point: the time is now taken before the group is asked.
- A pack that the log says is given up was left for 30 minutes by the next leader, and an erase had to wait for it. The test failed first.
- An erase that gave up waiting took the archiver's turn away. The test failed first.

By hand, a release build with 16 shards beside a real MinIO in a container, 200,000 Flows of 3 KB in 11 packs, with all that the review found corrected:

| | |
|---|---|
| 30 erases one after the other, one pack of 11 MB each | median 0.35 s, longest 0.6 s; 0.8 and 1.1 s in an earlier run on a machine that was very busy |
| 20,500 reads by four clients meanwhile | each found what is there; median 1.2 ms, 99% within 12 ms (0.9 and 5 ms before) |
| Creates by another client, before and meanwhile | median 4.2 and 5.0 ms |
| 100 other Flows, compared with what was told before | the same; 11 packs, and 30 Flows fewer |
| The node killed ten times in the middle of an erase | none of the ten was told as erased while a pack was left half written; all others are there |

**Step 4**, 31 Dec 2026, macOS (Apple M4 Max). Tests first, each failing before its code: the command in both forms and its rights (4), its record and the field of the Flow (5), the shard (6: as it was on
the leader, on a member that reads the log and on one that gets a snapshot; its values and whose they are; what is refused) and a node with a store in memory (10: over a snapshot and a start, no
second pack, another class, a rewind, a group, a damaged newer pack, a full disk, a login of some types).

By hand, a release build with 16 shards beside a real MinIO in a container, 200,000 Flows of 3 KB in 11 packs, two runs:

| | |
|---|---|
| 299 restores one after the other | median 8 and 9 ms, 99% within 17 and 50 ms |
| 16 clients at once | 1,400 and 730 a second, median 10 and 16 ms |
| Creates by another client, before and meanwhile | median 4.2 and 8.1 ms, then 5.0 and 8.6 ms |
| 30 of them, compared with what their packs tell | the same |
| The node killed at once after the last | all 300 that were to stay are there |
| The others, their five seconds over | gone within 6 s; 11 packs and 200,000 Flows in them, as before |

A review of that step found these, each with a failing test before its fix:

- A shared value that came back with a Flow went with it, though another Flow had been given its reference meanwhile.
- The id of a Flow whose value came back was used again: the later Flow's value was not kept for who named it once that Flow was gone, and the old one was told instead. This is older than the archive.
- A value that is here and cannot be read was taken from the pack, or from what an earlier Flow of the id had, which is older too: nobody could tell that it was another one. When several values were read at once
  that was so in a second place, which the next review found.
- A reference that named nothing when the Flow was packed, and something now, came back and told it.
- A last run that was deleted was called one that may be in a pack that cannot be read. A lone node that read its log again was to say its level once more.
- The test that no parent hears of a Flow that comes back could not fail: its parent waited for nothing by then.

**Step 1**, 31 Dec 2026, macOS (Apple M4 Max). The tests were drafted with the code and run first against functions that did nothing: 18 of 18 failed. Two more failed on the
code itself: `object_store` deletes many objects by one request that not every store knows, so it is told not to; and a bucket that is not there looked like a missing
object, which for a delete would have meant "done". Two tests over TLS came after the code. With all: 22, and three examples.

Once by hand against a real MinIO, which compares signatures: 64 MB written in 0.25 s and read in 0.29 s, parts read, objects deleted twice, and a missing bucket and
a wrong key each told as what they are.

**Step 2**, 31 Dec 2026, macOS (Apple M4 Max). Tests first where it says so:

- The policy's key, setting aside, the registry, a Flow's body, the archiver and `STATUS`: each test failed on functions that did nothing, or on a node
  without the feature, before the code. Of the archiver's: 13 of 13.
- Written with or after the code: when a pack is due, the names, a new Flow with the id of one that is in a pack, and a leader that lost its group.
- Found while step 3 was written, each with a test that failed first: a value that a Flow refers to was left out of the pack when it was no text, a map or a number,
  or when it was there and could not be read. In both cases the Flow went, and the value with it.
- Found by a test that failed on the code itself: a waiting Flow that went to disk was still counted with no bytes, so a pack was not closed at 64 MiB; and a member's stop waited
  for the call the archiver was in, up to ten minutes. On the way, and older than this: the shards of a follower but the first did not have the policies, so
  `FLOW.ATTRIBUTES` there left Flows out. It is a fix of its own.

Found by the other agent's review of steps 1 and 2, each with a test that failed first:

- A pack whose objects were deleted by a later leader could still be stored by the member that had begun it, once it led again, and its Flows would have gone. Now a pack is given up first.
- A Flow in memory was known by its version alone, so a later Flow with the same id and as many steps was taken for the one in the pack. Values it had by reference in earlier steps were in no pack.
- A `404` of something else than the store, such as a proxy, counted as an object that is not there; a kept connection the store had closed failed a request; the port that a
  scheme has by itself was signed; an empty name was a request about the bucket. A pack's lengths, its index and its filter were believed before they were checked.
- A lone node that had a policy with a class and no pack yet did not say that it writes level 5, nor did a member that learnt of it from another's log.
- While the log had no room on the disk the archiver's own changes were refused, which kept the disk full. A policy that names two classes was checked for one of them.
  `FLOW.RETENTION_CLEANUP` removed nothing while those due first were ones to be kept. The metrics told what waited on a member that led before, said that the archive had stopped for
  one Flow that cannot be read, and said nothing on a node without an archive for the class a type names.

By hand, a release build with 16 shards beside a real MinIO in a container, on a machine that was busy with other work:

| | |
|---|---|
| 200,000 finished Flows of 4.6 KB each | in 14 packs, 26 s after the first was due, 170 MB of 929 MB; the next pack follows a full one at once |
| One full pack: 14,450 such Flows | 0.3 to 0.4 s to read, pack and store, and about as long to remove the Flows |
| 300,000 Flows of 2.5 KB in 12 packs | 0.2 to 0.4 s each |
| Creates by four other clients, before and meanwhile | median 5.3 and 5.3 ms, 99% within 19 and 54 ms, longest 231 and 248 ms |
| The store frozen for 70 s while a pack was sent | the pack was stored once it went on. `last_error` told nothing by then, which is why the alert looks at the wait too |
| The node killed four times at the moment a pack was begun, 60,000 Flows | all 60,000 in packs, none left on the node, two objects for each pack |

**Step 3**, 31 Dec 2026, macOS (Apple M4 Max). Tests first: what a client is told of a body (6), the commands (their tests failed before the parser had them), 15 tests of a node with a store in memory
that fails, waits, freezes and loses objects, all failing with `ERR flow store unavailable` before the code, the capability, and a question that waited too long. With or after the code: the cache, more
than 64 packs, and a login of some types. The examples of the guide run against a node with a small server that speaks as S3 does.

A review of that step found these, each with a failing test before its fix:

- A later run of an id whose object was deleted, with its index still there, was passed over: the run before it was told as the last one, and nothing said so.
- What was kept of a pack stayed when the pack was found gone, and was told again ten minutes later, for ever. Packs that are gone were remembered for ever as well.
- A list that was full read up to 64 more indexes, and failed when the store failed then. A search looked at the time only between 64 packs and the next.
- An empty or cut object counted as a store that is away, so one of them made every search over it fail. No answer about a Flow's object counted as no Flow.
- `why` told a login of one class where the packs of others are.

By hand, the same release build and MinIO as above, 200,000 Flows of 3 KB in 11 packs:

| | |
|---|---|
| The first read, nothing in memory | 14 ms, three reads of the store |
| 300 reads one after the other | median 0.8 ms, 99% within 3.6 ms |
| 16 clients at once | 3,900 reads a second, median 3.4 ms, 99% within 14.7 ms |
| A Flow that is nowhere | 0.2 ms: the filters are in memory |
| The 2,064 Flows of one partition of 97 | 3 answers, 2 ms each; none is missing |

The store was on the same machine; from S3 each of the reads takes tens of milliseconds more.
