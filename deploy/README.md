# Running ferricstore2

A node runs alone or as one member of a replicated group (three members
survive the loss of one). Every setting is a `FERRICSTORE_*` environment
variable, and each has a flag that overrides it: [Settings](../docs/configuration.md)
says what each one is for. To try the node first, see the
[quickstart](../docs/quickstart.md).

## Getting a binary

Each version tag `vX.Y.Z` (matching the workspace version) runs the
`Release binaries` workflow: it builds `ferricstore2` for `linux-x64`,
`linux-arm64` (both on Ubuntu 22.04, so glibc 2.35 or newer), `darwin-arm64`
and `darwin-x64`, starts each native build once (`scripts/release-smoke.sh`),
and publishes the GitHub release with one archive a platform,
`ferricstore2-vX.Y.Z-<platform>.tar.gz`, its `.sha256`, and `SHA256SUMS`.
Releases are marked pre-release while the README says the node is incomplete.

```sh
curl -LO https://github.com/ferricstore/ferricstore2/releases/download/v0.2.20/ferricstore2-v0.2.20-linux-x64.tar.gz
curl -LO https://github.com/ferricstore/ferricstore2/releases/download/v0.2.20/SHA256SUMS
grep linux-x64 SHA256SUMS | shasum -a 256 -c
tar -xzf ferricstore2-v0.2.20-linux-x64.tar.gz
./ferricstore2-v0.2.20-linux-x64/ferricstore2 --version
```

`ferricstore2 --help` lists every flag and the variable it overrides.

To rebuild an existing tag, run the workflow by hand with that tag.

## One node

```sh
ferricstore2 --data-dir /var/lib/ferricstore2 --host 0.0.0.0
```

To run one inside an application, as a child process of it, see
[An embedded node](../docs/embedded.md).

## Memory and disk

A node keeps to the memory and the disk it has. Near the end of either it
answers `busy` to requests that start Flows, which every SDK retries, and goes
on with all that finish them. So a queue that grows faster than its workers
slows the producers down; before, it stopped the node.

- **Memory:** new Flows stop at 88% of the container's limit, or of the
  machine's memory where there is none, a little sooner on a small one, and
  start again 4% lower. `FERRICSTORE_MAX_MEMORY` sets the limit in bytes.
- **Disk:** the node keeps free what finishing the Flows it has takes: about as
  much as the data of those that wait or run, and 512 MiB. So a disk holds about
  half its size in waiting work. `FERRICSTORE_MIN_FREE_DISK` sets the bytes to
  keep free instead.

The less is left after that, the more it answers `busy` to:

| Left of memory (4 GB) | Left of disk, past the Flows' own part | Also `busy` |
|---|---|---|
| 12% | 512 MiB | what starts Flows: creates, `FLOW.REWIND`, `FLOW.FORK`, `FLOW.SCHEDULE.FIRE`. Schedules that are due wait, and fire once there is room |
| 6% | 256 | what only adds: `FLOW.VALUE.PUT`, a `FLOW.SIGNAL` without `TRANSITION_TO`, `FLOW.SCHEDULE.CREATE` |
| 5.4% | 128 | what a Flow may need before it ends, when it brings 1 KiB or more: signals that move it, effects, approvals, budgets, children, and moves with values or a payload. One goes ahead at a time, some 50 a second |
| 4.8% | 64 | the same when it brings less: one at a time. A large one only while what is used does not grow |
| 4.2% | 32 | both only while it does not grow |

What finishes Flows goes on at every level, for that is how the node gets room:
claims, renewals, completions, retries, cancels, and moves that bring nothing. A
Flow that waits for a signal may wait longer while the node is that full.

One thing stops these too, for a moment. The log holds what each change wrote until
a snapshot is taken, and the snapshot needs room of its own. On a disk so full that
the log would take that room, everything that changes a Flow is `busy` until the
snapshot is written: for tenths of a second on a fast disk, longer on a slow one, and
again as long as clients keep filling it. Reads go on.

`0` switches either off. The log says when each kind is first refused and why,
and when it is taken again. On the [metrics page](#metrics) `ferricstore_short_of`
is 1 from the first row on, and `ferricstore_full` from the second.

What a node needs:

- **Memory** for the Flows that wait or run: their payloads and values up to
  64 KiB, and about 650 bytes for each. Values above 64 KiB are on disk. A
  finished Flow keeps some 280 bytes of memory until its retention ends.
- **Disk** for twice the data of the Flows that wait or run, for that of the
  finished ones until their retention ends, and 1 GiB.
- **The same of both for every member of a group.** The next section says what
  happens when one has less.
- **A limit on the container**, or the node takes all of the machine's memory for
  its own.

On macOS the node cannot tell what memory it holds, so only the disk is watched.

### In a group

Every member watches its own memory and disk, and the one that leads asks the
others what they have left. A change needs a majority of the members, so the group
has as much left as that majority:

- **One of three is full:** nothing is refused. That member takes no more changes, says
  so in its log and waits. Once it has room it catches up by itself. Until then the
  group can lose no other member, so free its disk soon.
- **Two of three are full:** the group refuses clients as one node would in the table
  above, until there is room on one of them.
- **The one that leads is full:** the same, and after 10 seconds it hands leadership to a
  member whose disk has room, if there is one. Memory does not do this: the others hold
  the same Flows.

A member too small for the data never catches up. Give it as large a disk as the others
have. `ferricstore_group_member_disk_level`, on the page of the one that leads, is above
0 for a member that is short.

## Backup and restore

A node backs itself up while it runs, on its own or as a member of a group
([below](#backup-of-a-group)):

```sh
ferricstore2 --data-dir /var/lib/ferricstore2 --host 0.0.0.0 --backup-dir /mnt/backup
```

`/mnt/backup` has to be there, so a disk that is not mounted is an error in the
log and not a backup in its mount point. Put it on another disk, or copy it
elsewhere with your own tool (`rsync`, `rclone`, `aws s3 sync`): the node says so
at its start when both are on one disk. Do not copy a live backup directory
directly while the node is writing, even in multiple phases: a concurrent base
write, log sync, or `prune()` can leave the remote copy with a base manifest or
`.synced` index referencing files or log bytes that were written after an
earlier phase scanned them or removed mid-copy. For a consistent off-host copy,
sync from a point-in-time filesystem snapshot (LVM, ZFS, EBS), or stop/quiesce
the node before copying.

| Setting | Default | |
|---|---|---|
| `FERRICSTORE_BACKUP_DIR` (`--backup-dir`) | off | where to |
| `FERRICSTORE_BACKUP_SYNC_MS` (`--backup-sync-ms`) | 5000 | what a lost machine loses, at most |
| `FERRICSTORE_BACKUP_BASE_HOURS` (`--backup-base-hours`) | 24 | how often everything is copied again; what has not changed is not |
| `FERRICSTORE_BACKUP_KEEP_DAYS` (`--backup-keep-days`) | 7 | how far back any moment can be restored |

The backup needs room for the data directory, what the log gains in those days
and what changed in the files since. It holds what the data directory holds,
payloads and password hashes included, and only its owner can read it.

No request waits for a backup. One that is missing, full or slow is a warning in
the log, and the node goes on serving and tries again. It keeps up to 32 log
segments (4 GiB) for it meanwhile; past that the next backup starts with
everything, and the moments between cannot be restored.

To see what can be restored, and to prove that it can:

```sh
ferricstore2 backup list --from /mnt/backup
ferricstore2 backup verify --from /mnt/backup --scratch /var/tmp/verify
```

`verify` restores the newest moment into the scratch directory, checks every
byte (including cold files), opens it, says how many Flows it holds and removes
it again. It exits with status 1 if any of that fails. Run it on a timer: a
backup nobody restores is a hope.

To restore into a new or empty directory:

```sh
ferricstore2 restore --from /mnt/backup --data-dir /var/lib/ferricstore2-new
ferricstore2 restore --from /mnt/backup --data-dir /var/lib/ferricstore2-new --at 2026-01-31T09:30:00Z
ferricstore2 --data-dir /var/lib/ferricstore2-new --hold true
```

Without `--at` it is the newest moment, else the last one not after that time.
Restoring needs the release that wrote the backup or a newer one. **The world
outside is not restored**: what was done after that moment is done again. So
`--hold true` starts a node that hands out no work, fires no schedule, times
nothing out and removes nothing. Look at it, cancel what must not run again, and
start it without `--hold`.

**A copy beside the original** needs a prefix of its own for
[finished Flows in S3](#finished-flows-in-s3): start it with another
`FERRICSTORE_ARCHIVE_URL`, or without an archive. With the same one it deletes packs that
the original was writing when the backup was taken and has stored since. A node
that takes the original's place keeps the original's.

**With finished Flows in S3**, make the bucket fit what the node knows
[while it is on hold](#erased-flows-versions-and-backups).

A restored directory backs itself up under an id of its own, beside the first
one. With several in one directory, `--node <id>` says which is meant; `backup
list` names them.

### Backup of a group

The members of a group are copies of each other, mistakes included, so a group
needs a backup for the same reason a lone node does. Give a member the same
settings; it backs itself up, whether it leads or not. One member's backup
restores the whole group. A second member's, on another machine, is a second
copy. Several members may write to one directory: `backup list` says which
backup is which member's.

A moment is in the backup only once the group agreed to it, so a member that is
cut off adds none: `ferricstore_backup_failing` turns 1 on its metrics page and
its log says why.

To bring a group back:

1. Stop every member.
2. Restore one member's backup, as above. What comes out is the data directory
   of a node on its own, so look at it with `--hold true` as one.
3. Give that directory to **one** member that votes, and **empty** directories to
   the others. Keep the old ones elsewhere: a member that still holds the old
   group's data stops this, and the log names it.
4. Start all of them. The member with the data waits until every other one has
   answered that it holds nothing, then founds the group with it and sends it to
   the others. Until then it answers no client and no probe.

### A lone node becomes a group

The same way: start the lone node's directory as one member of the group, and
the others on empty directories. The shard count may change with it, as long as
every member has the same one. It cannot be undone in place, since the directory
is then that member's: take a backup or a copy first. A node on its own refuses
a member's directory; to go back to one, restore the backup of a member.

## Finished Flows in S3

A finished Flow is removed when its retention ends. To keep the Flows of some
types for longer, give the node a bucket and the names of one or more classes:

```sh
export AWS_REGION=eu-central-1
ferricstore2 --data-dir /var/lib/ferricstore2 --host 0.0.0.0 \
  --archive-url s3://my-flows/production --archive-classes audit,short-term
```

Then name a class in a type's [policy](../docs/commands/policies.md#flowpolicyset):
`FLOW.POLICY.SET invoice ARCHIVE audit`. What happens to the Flows is in
[Keeping finished Flows](../docs/commands/archive.md), and how they are read
back.

**The bucket.** The node needs `s3:PutObject`, `s3:GetObject` and `s3:DeleteObject`
below the prefix. It does not list the bucket. It deletes a pack that is stored
only when somebody [erases a Flow](../docs/commands/archive.md#flowarchiveerase)
in it: the others are written to a new pack first. How long packs stay, and what
they cost, is up to [the rules of the bucket](#rules-of-the-bucket).

**The prefix** belongs to one node or one group, and stays the same as long as its
data does: the node knows its packs by name, not by address. Give a node made
from a backup of another another prefix, or it deletes packs the other is
writing.

**Every member of a group** gets the same settings, since any of them may lead.
A group writes the first class only at format level 5: see
[Upgrading a group](#upgrading-a-group).

**Credentials** come from the usual variables: `AWS_REGION`, `AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN`, or the role of the machine, the
task or the pod. For another store that speaks S3 set `AWS_ENDPOINT_URL`, and
`AWS_ALLOW_HTTP=true` if it has no TLS. `AWS_SERVER_SIDE_ENCRYPTION` and
`AWS_SSE_KMS_KEY_ID` choose how the bucket encrypts. A private certificate authority goes in
`SSL_CERT_FILE`.

**While the store cannot be reached** the node goes on, and says so in the log.
Finished Flows wait on it past their retention and take memory and disk as before,
so watch `ferricstore_archive_failing` and
`ferricstore_archive_waiting_since_timestamp_seconds`
([Metrics](#metrics)); `FLOW.ARCHIVE.STATUS` tells the last error. A store that
takes a call and does not answer counts as failing only after some minutes; how long
the first Flow waits shows it before. Set the alert's 7200 seconds to twice your
`FERRICSTORE_ARCHIVE_MAX_WAIT_MS`.

**Packs.** The Flows of a class are written together once the first has waited
an hour (`FERRICSTORE_ARCHIVE_MAX_WAIT_MS`), or once there are 64 MiB or 100,000 of
them. A pack is two objects, `<class>/flows/<year>/<month>/<day>/<id>.fpk` with
the Flows and `<class>/index/.../<id>.fpi` with what is in it, compressed and
with a checksum for every 64 KiB.

### Rules of the bucket

Every class is a folder below the prefix, so each can have its own rules. These
make `audit` cheaper after 90 days, delete `short-term` after a year, and delete
what a bucket with versioning keeps of deleted packs:

```json
{"Rules": [
  {"ID": "audit-cheaper", "Status": "Enabled",
   "Filter": {"Prefix": "production/audit/flows/"},
   "Transitions": [{"Days": 90, "StorageClass": "GLACIER_IR"}]},
  {"ID": "short-term-ends", "Status": "Enabled",
   "Filter": {"Prefix": "production/short-term/"},
   "Expiration": {"Days": 365}},
  {"ID": "old-versions", "Status": "Enabled",
   "Filter": {"Prefix": "production/"},
   "NoncurrentVersionExpiration": {"NoncurrentDays": 8},
   "Expiration": {"ExpiredObjectDeleteMarker": true}}
]}
```

```sh
aws s3api put-bucket-lifecycle-configuration --bucket my-flows \
  --lifecycle-configuration file://rules.json
```

It takes the place of all rules the bucket has, so add those you want to keep.

- **Days count from when the pack was stored**, not from when a Flow finished. They
  start again for the other Flows of a pack that one was erased from.
- **Move only `flows/`**, never `index/`: every search reads the indexes, and they are
  small.
- **Glacier Instant Retrieval (`GLACIER_IR`) is read as before.** Glacier Flexible
  Retrieval and Deep Archive are not: a Flow there is still listed, but to read it,
  bring it back or erase it you first thaw the object that the error names, with
  `aws s3api restore-object`. Leave them for classes nobody will ask you to erase from.
- **S3 moves no object below 128 KB** unless the rule says so.
- **A rule that deletes is the end** of these Flows. Nothing else has them.

### Erased Flows, versions and backups

A [backup](#backup-and-restore) has the node's list of its packs, not the packs. One
from before an erase still lists the pack that the erase deleted, and not the one
that took its place. A node restored from it does not find the other Flows of that
pack, up to 100,000.

So when you have both, backups and Flows to erase, **turn on versioning** and keep old
versions for a day longer than your backups (`FERRICSTORE_BACKUP_KEEP_DAYS`), as the
rule above does. An erased Flow stays in both until they end:

```sh
aws s3api put-bucket-versioning --bucket my-flows \
  --versioning-configuration Status=Enabled
```

After a [restore](#backup-and-restore) make the bucket fit what the node knows. Start
the node with its archive's settings and `--hold true`, so that it writes no pack, with
no other node on this prefix, and ask it which objects it reads:

```sh
bucket=my-flows prefix=production/
export LC_ALL=C
curl -s -u default: http://127.0.0.1:8080/v1/commands \
  -d '{"commands": [["FLOW.ARCHIVE.STATUS", "OBJECTS", "true"]]}' |
  jq -r '.results[0].value.objects[]' | sort > node.txt
wc -l node.txt
```

**Go on only if `node.txt` has two lines for each pack** that `FLOW.ARCHIVE.STATUS`
counts. With an empty one, from a node that was not reached or has the wrong data, all the
bucket has would look unknown below. Take back those that are deleted, all their delete markers,
since a delete that was sent twice leaves two:

```sh
aws s3api list-object-versions --bucket $bucket --prefix $prefix --output text \
  --query 'DeleteMarkers[].[Key,VersionId]' | sort | join - node.txt |
while read -r key version; do
  aws s3api delete-object --bucket $bucket --key "$key" --version-id "$version"
done
```

And list what the bucket has beyond them:

```sh
aws s3api list-objects-v2 --bucket $bucket --prefix $prefix --output text \
  --query 'Contents[].[Key] || `[]`' | sort | comm -13 node.txt - > unknown.txt
```

The node neither reads nor erases what is in the packs of `unknown.txt`. What it had
itself at the restored moment it packs again. Flows that began and ended after that are
only here: move these objects out of the prefix if you may need them, else delete
them. Then start the node without `--hold`, and **erase again** what was erased since
that moment: it is back. So is a pack that a rule of the bucket deleted a few days ago, until
the rule runs again, within a day or two.

## A group: how members find each other

`FERRICSTORE_DISCOVERY` picks how a node learns its members:

| Value | Members | This node |
|---|---|---|
| `none` (default) | itself only | — |
| `static` | `FERRICSTORE_CLUSTER_NODES=host[:port[:peer_port]],...`, the same list on every member; ids are positions from 1 | `FERRICSTORE_NODE_ID`, or the entry whose host is `FERRICSTORE_ADVERTISE_HOST` (default: `FERRICSTORE_NODE_NAME`, then `HOSTNAME`) |
| `dns` | the `FERRICSTORE_CLUSTER_SIZE` pods of a Kubernetes StatefulSet, `<name>-<ordinal>.<FERRICSTORE_DNS_NAME>` | its own pod name (`HOSTNAME`) |

A cluster has two or more members; a node started with a list of one, or
`FERRICSTORE_CLUSTER_SIZE=1`, refuses to start (its log would never be
trimmed). Run a lone node with `FERRICSTORE_DISCOVERY=none`.

Members reach each other on the peer port (`FERRICSTORE_PEER_PORT`, 7388)
and resolve names on every connection, so a pod that restarts with a new IP
is found again. Clients connect to any member on the native port
(`FERRICSTORE_NATIVE_PORT`, 6388); `SHARDS` sends them to the leader by the
name above, so clients must resolve those names.

The group forms by itself: its lowest-numbered voter creates it once every
other member answers that it holds no data. A member that lost its data
rejoins the group instead. Members must keep their data directory: a member
that loses it may also have forgotten a vote it cast.

## Voters and replicas

Every member votes unless `FERRICSTORE_CLUSTER_ROLE=replica`. A replica
takes every write and answers reads, but never votes or leads, so adding
replicas adds read capacity without making writes wait for more members:
three voters and any number of replicas commit a write on two
acknowledgements. The setting is the role a member joins with; once it is
in the group, change a role from any member with the SDK's
`cluster_promote("ferricstore2-<id>")` and `cluster_demote(...)`
(`CLUSTER.PROMOTE`, `CLUSTER.DEMOTE`), and read one with `cluster_role()`.
A group keeps at least one voter, and a change is refused while too few of
the voters it leaves could vote: with one of three voters down, another
cannot be demoted, but the one that is down can. A Kubernetes StatefulSet gives every pod
the same settings, so set a pod's role from its ordinal in its start
command, or demote members once the group runs.

Health: with `FERRICSTORE_HEALTH_PORT` (6380 in the image), `GET
/health/live` is 200 while the process runs and `GET /health/ready` is 200
once the member knows its leader (followers send clients there).

A member whose leadership ended with a change the group never took stops and
exits with status 75 (fail-stop), printing why the group did not take it
(`a replicated round was lost (...); restart the node`); restart it
(Kubernetes and the compose file do) and it rebuilds from the group.

## Metrics

`GET /metrics` on the health port is the node's metrics page, in the text
format Prometheus reads. It is on when `FERRICSTORE_HEALTH_PORT` is set, asks
for no sign-in, as the probes do not, and names no Flow, type, partition or
user. Keep the health port on a private network all the same.

```yaml
scrape_configs:
  - job_name: ferricstore2
    static_configs:
      - targets: ["fs1:6380", "fs2:6380", "fs3:6380"]
```

Every member of a group holds every Flow, so take the counts of Flows from the
one that leads: `ferricstore_flows_waiting and on(instance)
(ferricstore_group_leads == 1)`. The counters of
`ferricstore_flow_events_total` count what a member decided itself, so add
them up over the members. A counter starts from zero when its node does.

What is worth waking someone for:

```yaml
groups:
  - name: ferricstore2
    rules:
      - alert: FerricStoreNotReady
        expr: up{job="ferricstore2"} == 0 or ferricstore_ready == 0
        for: 1m
      - alert: FerricStoreNoLeader
        expr: sum(ferricstore_group_leads) == 0
        for: 1m
      - alert: FerricStoreMemberSilent
        expr: ferricstore_group_member_silence_seconds > 10
        for: 1m
      - alert: FerricStoreMemberBehind
        expr: ferricstore_group_member_lag_entries > 10000
        for: 5m
      - alert: FerricStoreMemberFull
        expr: ferricstore_group_member_disk_level > 0
        for: 1m
      - alert: FerricStoreLogFailed
        expr: ferricstore_log_failed == 1
      - alert: FerricStoreSlowDisk
        expr: >-
          histogram_quantile(0.99, sum by (instance, le)
          (rate(ferricstore_log_sync_duration_seconds_bucket[5m]))) > 0.1
        for: 5m
      - alert: FerricStoreQueueWaits
        expr: >-
          max by (instance) (ferricstore_oldest_due_age_seconds) > 60
          unless on(instance) (ferricstore_group_leads == 0)
        for: 5m
      - alert: FerricStoreBusy
        expr: rate(ferricstore_busy_refusals_total[5m]) > 0
        for: 5m
      - alert: FerricStoreFull
        expr: max by (instance, resource) (ferricstore_short_of) == 1
        for: 1m
      - alert: FerricStoreNothingLeft
        expr: max by (instance, resource) (ferricstore_full) == 1
        for: 1m
      - alert: FerricStoreConnectionsFull
        expr: ferricstore_connections / ferricstore_connections_limit > 0.9
        for: 5m
      - alert: FerricStoreBackupStopped
        expr: >-
          ferricstore_backup_failing == 1
          or time() - ferricstore_backup_timestamp_seconds > 300
        for: 5m
      - alert: FerricStoreArchiveStopped
        expr: >-
          ferricstore_archive_failing == 1
          or time() - ferricstore_archive_waiting_since_timestamp_seconds > 7200
        for: 30m
      - alert: FerricStoreArchiveUnreadable
        expr: ferricstore_archive_unreadable_flows > 0
```

A node that is `Full` refuses new Flows until some finish, and one with
`NothingLeft` values and plain signals too, and soon more
([Memory and disk](#memory-and-disk)). In a group these say it of each member's own
memory and disk, and with `resource="group"`, on the one that leads, of most of them:
that is what clients are refused for. `process_resident_memory_bytes /
ferricstore_memory_limit_bytes` and `ferricstore_disk_free_bytes` say how near
it is before that.

The page says what each number is in its `HELP` line, and
[ADR-051](../docs/adr/051-metrics-in-prometheus-text.md) lists them, those of the
archive aside: `ferricstore_archive_failing` is 1 too when a type's policy names a
class and the node that leads has no archive. Sixty
seconds of `ferricstore_oldest_due_age_seconds` is a guess: set what your
queues allow. It is the age of the Flow that waits longest whatever its type,
so a type no worker claims shows there. A page looks at every file of the data
directory, so ask every ten seconds or slower.

## Upgrading a group

Replace the binary one member at a time, and wait until `GET /health/ready`
is 200 before the next one. While releases are mixed, the group keeps
writing what the older one reads, so every member can still go back.

Once every member runs the new release, send these to a member as text
commands, over the native protocol (`COMMAND_EXEC`) or HTTP:

- `CLUSTER.UPGRADE STATUS` answers `active`, the format level the group
  writes; `next`, the one it can be raised to; `leader`; and `members`, the
  newest level each one reads. `next` is null while a member runs an older
  release or does not answer; one that does not answer has no level either.
- `CLUSTER.UPGRADE FINALIZE`, sent to the leader, raises the group to `next`
  and answers the level then active. It is refused, naming the members, while
  one runs an older release or does not answer. **After it, no member can go
  back to a release that does not read that level**: such a member stops when
  it starts. Commands new in a release may be refused until then. What a release
  made faster may wait for it too: until a group is raised to level 3, each change of
  a Flow writes all the Flow carries to every member's log. And until it is raised to
  level 6 it keeps every value that its Flows replaced, which
  [otherwise go](../docs/commands/values-and-signals.md#how-long-a-replaced-value-stays).

Both need the permission of `CLUSTER.PROMOTE`.

A new group raises itself, if every member is up within a minute of its
forming. If one is not, or the member that formed the group stops or does not
lead, the group stays at the oldest level and the log says so: send
`FINALIZE` once all members run.

A node without a group has no level to raise and writes a release's new forms
at once. It can go back to an older release until it stores the first of them:

- for 0.2.10 and before, until the first `FLOW.RELEASE`;
- for 0.2.15 and before, until it changes a Flow that carries 1 KiB or more of named
  values, signal keys, effects, children or attributes, or writes the history of one
  that carried less through several events: about 1 KiB of it, all events taken
  together. It writes a history with its next snapshot, or when such a Flow ends;
- for 0.2.16 and before, until the first temporary login, or the first user with a
  rule for `ACL|ISSUE`, be it `+` or `-`;
- for 0.2.17 and before, until the first policy that names a class of the archive, or the
  first `FLOW.ARCHIVE.ERASE` of a finished Flow that is still on the node.

From then on the older release refuses the data when it starts. So keep a copy of
the data directory, taken while the node is stopped, if you may want to go back.

## Stopping workers that hold Flows

A worker that must stop, for a deploy or because its spot machine is taken
away, gives each Flow it holds back with `FLOW.RELEASE <id> <lease token>
FENCING <fence>`, or many at once with `FLOW.RELEASE_MANY`. The Flow goes back
to the state it ran from, due at once or at `RUN_AT <ms>`, with no attempt
spent, and whatever the worker still sends for it is refused. A `REASON` of up
to 64 bytes is kept in the Flow's history. Whoever may run `FLOW.RETRY` may
run `FLOW.RELEASE`. A group takes both once its format level is raised.

A Flow may be released 100 times before it moves on to another state. Past
that a release counts as a failed attempt under the Flow's retry policy, so a
Flow that no worker can run ends. A Flow that stays in one state for days on
machines that come and go needs a higher limit: `FLOW.POLICY.SET <type>
MAX_RELEASES <0 to 1000000>`.

A worker that dies without a word releases nothing: its Flows wait for their
leases to run out, and no limit counts those claims. `MAX_ACTIVE_MS` ends a
Flow that kills every worker that takes it.

## Kubernetes

```sh
docker build -t <registry>/ferricstore2 .
# set the image in deploy/kubernetes/ferricstore2.yaml, then
kubectl apply -f deploy/kubernetes/ferricstore2.yaml
```

The manifest runs a StatefulSet of 3 with `dns` discovery behind a headless
service (`publishNotReadyAddresses: true`, so members resolve each other
before they are ready), starts the pods in parallel, probes the health
endpoints, keeps each member's data on its own volume and allows one pod
down at a time. Clients connect to the `ferricstore2` service.

Keep `FERRICSTORE_CLUSTER_SIZE` equal to `replicas`: changing the size of a
running group is not supported yet.

## Docker Compose

```sh
docker compose -f deploy/docker-compose.cluster.yml up --build
```

Three members with `static` discovery by service name. Clients run on the
compose network (or use `network_mode: host` on Linux), since `SHARDS`
names the members `fs1`, `fs2`, `fs3`.

## Processes on one machine

```sh
for id in 1 2 3; do
  FERRICSTORE_DISCOVERY=static \
  FERRICSTORE_CLUSTER_NODES=127.0.0.1:6491:7491,127.0.0.1:6492:7492,127.0.0.1:6493:7493 \
  FERRICSTORE_NODE_ID=$id FERRICSTORE_NATIVE_PORT=649$id FERRICSTORE_PEER_PORT=749$id \
  FERRICSTORE_HEALTH_PORT=638$id \
  ferricstore2 --data-dir data/n$id &
done
```

## Settings from an Elixir node

A node reads Elixir's names for the settings it shares:
`FERRICSTORE_SHARD_COUNT` (`FERRICSTORE_SHARDS`), `FERRICSTORE_MAXCLIENTS`
(`FERRICSTORE_MAX_CONNECTIONS`) and `FERRICSTORE_NATIVE_ADVERTISE_HOST`
(`FERRICSTORE_ADVERTISE_HOST`); both names with different values refuse to
start. At start it names on standard error the `FERRICSTORE_*` settings it
does not read, such as Elixir's storage and Raft tuning, which this node's
own design replaces. `FERRICSTORE_MAX_MEMORY` means the same to both.

Behind a NAT or a Kubernetes node port, `FERRICSTORE_NATIVE_ADVERTISE_PORT`
is the client port the node tells clients (in the handshake and `SHARDS`)
in place of the one it listens on.

## TLS

`FERRICSTORE_NATIVE_TLS_PORT` with `FERRICSTORE_NATIVE_TLS_CERT_FILE` and
`FERRICSTORE_NATIVE_TLS_KEY_FILE` (PEM) serves the native protocol over TLS
1.3 or 1.2 on a second port; `FERRICSTORE_NATIVE_TLS_CA_CERT_FILE` asks
every client for a certificate that CA signed, and
`FERRICSTORE_REQUIRE_TLS=true` turns plaintext clients away. Clients
connect with `ferrics://`. Give every member of a group the same TLS
settings: each tells clients this node's TLS port (or
`FERRICSTORE_NATIVE_ADVERTISE_TLS_PORT`) for every member. TLS asked for in
part refuses to start. The peer port between members is plaintext: keep
it on a private network.

## HTTP API

`FERRICSTORE_HTTP_ENABLED=true` serves the FerricStore HTTP protocol the
SDKs' HTTP transports speak (`POST /v1/commands`, JSON or MessagePack) on
`FERRICSTORE_HTTP_BIND` (`127.0.0.1`) and `FERRICSTORE_HTTP_PORT` (8080),
for callers that cannot hold a socket open; the `READY` line then ends
with ` http_port=<port>`. Every request signs in with `Authorization:
Basic`, an ACL user and its password, so off the loopback address switch
on `FERRICSTORE_HTTP_TLS_ENABLED` with `FERRICSTORE_HTTP_TLS_CERT_FILE`
and `FERRICSTORE_HTTP_TLS_KEY_FILE`, or end TLS in a proxy.

```sh
curl -u default: http://127.0.0.1:8080/v1/commands -d '{"commands":[["PING"]]}'
```

`GET /health` and `GET /ready` answer on the same port without
credentials. In a group, `GET /leader` is 200 only on the member that
leads: a member that does not lead answers `reroute` rather than
forwarding, so health-check `/leader` in the balancer in front of the
HTTP port. [The HTTP API](../docs/transports/http.md) lists the formats,
answers, error codes, limits and settings.

`FERRICSTORE_HTTP_CONSOLE_ENABLED=true` adds a console at `/console` on
that port: pages for looking at Flows, schedules and governance and for
acting on them (signal, cancel, retry, rewind, fork, pause and resume,
approve and reject), each change asked about first. It is signed in as an
ACL user and held to that user's rules, so a user who may only read gets
a console that only reads. It is off by default, keeps the password in
the page only and stores nothing on the node
([Console](../docs/transports/http.md#console)).

A browser reaches a listener without TLS only by address, as `localhost`,
or under a host name listed in `FERRICSTORE_HTTP_ALLOWED_HOSTS` (names
between commas): the owner of any other name could point it at the node
from a page of their own. With `FERRICSTORE_HTTP_TLS_ENABLED` no list is
needed; behind a proxy that ends TLS, list the name people open
([Browsers](../docs/transports/http.md#browsers)). SDKs and `curl` are
not affected.

## Connections

The native port holds `FERRICSTORE_MAX_CONNECTIONS` (`--max-connections`,
10,000) clients at once and leaves the next in the listener's queue until
one closes. A client that asks for nothing costs the node about 2 KB of
memory, one waiting on a claim about 4 KB, and one over TLS about 11 KB
([ADR-039](../docs/adr/039-what-a-waiting-connection-holds.md)); the
operating system's own memory for the socket comes on top. The HTTP port
holds `FERRICSTORE_HTTP_MAX_CONNECTIONS` (1,024) at about 21 KB each.

Every connection is an open file, and the node opens files for its data
as well, so let it open a few hundred more than the connections it may
hold: `ulimit -n`, `LimitNOFILE=` under systemd, `ulimits` in a compose
file. Where nothing sets it the limit is often 1,024, under the default
`--max-connections`. A node that reaches it keeps the connections it has,
logs `cannot take a connection` as a warning, and takes the next as soon
as one closes.

## Logs

The node logs to standard error, where its supervisor collects it;
`READY` stays on standard output. `FERRICSTORE_LOG_LEVEL` (`--log-level`)
takes Elixir's levels: `debug`, `info` (the default), `notice`, `warning`
and `error`. At `info` a node logs:

- what it opened from and how long that took;
- the port it serves;
- each snapshot;
- each change of leader in its group.

At `warning` and above it logs failures it survives, such as an ACL
auto-save that could not write `acl.conf`. Failed TLS handshakes,
refused clients and failed sign-ins are logged at `debug`, as are
`OpenRaft`'s warnings, which repeat ten times a second while a member is
unreachable.

## Stopping

Stop the node with `SIGTERM` (or `SIGINT`). It answers `/health/ready` with
503; a group's leader hands leadership to another member first (about
0.3 s, no election), and the node then stops taking connections, tells each client to go (`GOAWAY`, which the
SDKs follow by finishing what they sent and reconnecting), waits until they
have gone or `FERRICSTORE_SHUTDOWN_GRACE_MS` (`--shutdown-grace-ms`, 2000)
passed, and exits with status 0. The HTTP listener stops with it: it takes
no new connection, ends the waiting claims and lets the requests under way
finish within the same grace. Nothing acknowledged is lost either way:
a reply leaves only once its change is durable. Give the supervisor a stop
timeout above the grace; Kubernetes' default of 30 s is.

## Users and AUTH

Users are Elixir's ACL users, managed with `ACL SETUSER`, `DELUSER`,
`GETUSER`, `LIST`, `USERS`, `WHOAMI` and `CAT` (the SDKs' `acl_*` calls).
A node starts with only `default`, which may run everything without a
password. Once an enabled user has a password, a connection opened after
it must `AUTH` before anything but the handshake; clients put the user in
the URL (`ferric://alice:secret@host:6388`). To require a password of
everyone, give `default` one or turn it off
(`ACL SETUSER default off`), as `default` without a password signs in
with any. Users are replicated through the group and survive restarts.
`ACL SAVE` writes them to `acl.conf` in the data directory, in Elixir's
format, and `ACL LOAD` replaces them with that file's, all or nothing;
`FERRICSTORE_ACL_AUTO_SAVE=true` saves after every change.
For workers that come and go, `ACL ISSUE` makes a
[temporary login](../docs/commands/server.md#temporary-logins), which ends by
itself and never has more rights than who issued it. Temporary logins are
replicated and in backups as users are, and never in `acl.conf`.
`FERRICSTORE_PROTECTED_MODE=true` turns clients on other hosts away while
no user has a password (off by default, on in Elixir).
Key patterns limit a user to some partitions: `~orders:*` reads and
writes Flows whose partition (or id, without one) starts with `orders:`,
`%R~` grants reads only and `%W~` writes only. A command over every
partition, such as a claim or query that names no partition, needs a
pattern taking `*`. Pair passwords with TLS: `AUTH` sends the password as
the client typed it.
