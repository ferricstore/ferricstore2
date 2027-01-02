# ADR-019: Cluster setup and discovery

Status: accepted (2026-11-21). Solo decision at the user's request ("make it
easy to setup cluster of nodes with discovery support like kubernetes need
or other tools"); no independent review is claimed. Amended by ADR-042
(20 Dec 2026): what a member that lost its data takes, and `Status`'s
answer. Amended by
[ADR-061](061-a-member-that-lost-its-data-does-not-stand.md) (29 Dec 2026):
a member that may have lost its data does not stand for election before it
may vote.

## Context

ADR-018 phase 2 started a member with `--node-id` and one `--member
ID=HOST:PORT/PEER_HOST:PEER_PORT` per member: every node needed every
address, and resolved them once at start. On Kubernetes, pods get stable
names from a StatefulSet but new IPs when they restart, and are configured
through environment variables and probed over HTTP. The Elixir server reads
`FERRICSTORE_*` variables, picks discovery with `FERRICSTORE_DISCOVERY`
(`gossip`, `dns`, `epmd`, `consul`, `etcd`, `none`; `config/runtime.exs`)
and answers `GET /health/live` and `GET /health/ready` on
`FERRICSTORE_HEALTH_PORT`.

## Decision

- **Settings:** every setting is a `FERRICSTORE_*` variable (Elixir's names
  where it has one: `FERRICSTORE_DATA_DIR`, `FERRICSTORE_NATIVE_PORT`,
  `FERRICSTORE_HEALTH_PORT`, `FERRICSTORE_NODE_NAME`, `FERRICSTORE_DISCOVERY`,
  `FERRICSTORE_CLUSTER_NODES`, `FERRICSTORE_DNS_NAME`), each with a flag
  that overrides it. The `--member` flags are gone.
- **Discovery** builds the member table (`wf_node::configuration`):
  `static` lists hosts with optional ports, ids by position; `dns` is a
  Kubernetes StatefulSet behind a headless service, members
  `<name>-<ordinal>.<FERRICSTORE_DNS_NAME>` with ids ordinal + 1. Raft needs
  stable member identities, so `dns` uses pod names, not the A records of
  whatever pods answer now (Elixir's DNS polling) and not IPs. Gossip,
  Consul and etcd wait for changing the size of a running group. A cluster
  needs two or more members (3 Dec): a group's leader drops its log only
  behind another member's snapshot (ADR-018), so a cluster of one would
  keep its whole log forever and cannot grow; it is refused at start,
  naming `FERRICSTORE_DISCOVERY=none`, a single node that snapshots
  itself.
- **Names resolve per connection:** peers are `host:port` strings resolved
  on each connection.
- **Formation:** the lowest member (the lowest voter, with the voters alone,
  since ADR-020) forms the group once every other member
  answers a status request (`Status`, peer kind 6) that it holds no log; if
  one holds a log, the group exists and this member waits to be replicated
  to. This keeps a member that lost its data, with a member list that
  changed meanwhile, from writing a different membership under the first
  entry's log id.
- **A member that lost its data does not vote until it caught up:** Raft's
  safety rests on a voter keeping its log and its vote, so a member that
  may have lost its data (see below) gives no vote until every other member has answered
  it once (`Status` answers the last log index and, since ADR-042, the
  vote; the answers need not come together, since a vote only grows). If
  none holds a log past a forming group's first entry, the group is new.
  Otherwise it waits to apply a commit point that a leader at least as new
  as every vote it heard (term, then member; ADR-042) set in its own term
  (the first such point it heard, from the newest such leader): that
  leader holds every committed entry, so this member then holds every
  entry its lost log had taken. Without this, its vote could elect a member lacking entries that
  only it and a stopped member held (25 Nov). Until it votes it takes
  entries and snapshots only from such a leader, and none before every
  other member answered (ADR-042, 20 Dec): its acknowledgments count
  toward a commit as its vote would, and with its log it lost the vote
  that kept it from an older leader's entries. Nor does it stand for
  election (ADR-061, 29 Dec; until then it did, "since each voter checks a
  candidate's log against its own", but its own vote for itself checks
  nothing). A group with one member down and another that lost its data has
  no majority until one of them is back.
- **Which member may have lost its data** (26 Nov): one whose log lacks the
  mark that it votes (entry log record `W`). The mark is saved once the
  member may vote: it settled into a new group, or caught up after losing
  its log. Its log was first taken to tell: a member that started without
  one asked. That held back a member stopped after the group formed but
  before any entry reached it (it kept its vote and an empty log), so with
  another member down nobody could lead; and it let a member that lost its
  data, then stopped while catching up, vote with part of the log. A lost
  storage loses the mark with it, and the mark outlives purges as the vote
  does.
  The mark is written right after the member may vote, not before, so one
  stopped between the two, within a write of its very first start or of its
  catching up, asks again, and needs every other member for it. Its status and
  `ferricstore_group_votes` say that it does not vote then (2 Jan 2027; they
  said it did). Found as a test that stopped a member that soon: with another
  one down, the group had no leader, and nothing told why.
  To write the mark first would close that gap and open a worse one. A member
  with the mark does not ask, and only one that asked forms a new group: were the
  lowest voter stopped after its mark and before it formed the group, nobody ever
  would.
- **A leader takes back a follower that lost its data:** the leader had
  recorded how far that follower's log matched, and OpenRaft stops it when
  the follower's log goes back (a panic in debug builds; in release builds
  it stops replicating to that follower). Members allow log reversion, so
  the leader starts that follower's progress over. OpenRaft warns that such
  a member may vote unsafely; the rule above keeps it from voting and
  from taking an older leader's entries (ADR-042), and the leader never
  lowers its commit point.
- **A member takes only its own group's traffic** (26 Nov): every peer
  request names its group, the first eight bytes of the SHA-256 of the
  member list (each id and Raft address, `host:peer_port` with defaults
  filled in, in id order), and the member it is for. A member answers a
  request for another group or member with a refusal that names both.
  Without this, a group whose list reached another group's
  member (an address reused after a pod moved, a mistyped list, a node
  started with another's id) made it follow the wrong leader: its lease
  kept it from voting in its own group, and a member without a log took
  the other group's entries. Found by the replica stress run, where tests
  reuse each other's loopback ports. Members must be given the same list;
  changing an address means restarting every member with the new list,
  and until most have restarted, the members on the new list are refused
  by those on the old one.
- **Health:** `GET /health/live` (200) and `GET /health/ready` (200 once
  the member knows its leader and no lost round stopped it, else 503) on
  `FERRICSTORE_HEALTH_PORT`.
- **Packaging:** a Dockerfile, a Kubernetes manifest (headless service with
  `publishNotReadyAddresses`, client service, StatefulSet with parallel pod
  start, probes and volumes, PodDisruptionBudget) and a compose file, with
  `deploy/README.md`.

## Consequences

A group is three pods and one manifest; members find each other again after
restarts. Not decided here: changing a running group's size (adding and
removing members through Raft membership changes), and members reachable
by clients outside the Kubernetes network.
