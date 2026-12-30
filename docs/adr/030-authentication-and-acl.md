# ADR-030: Authentication and ACL users

Status: accepted (2026-12-04). Solo decision on the user's request ("i
want tls and auth"); no independent review is claimed. Amended by
[ADR-062](062-temporary-logins.md) (30 Dec 2026): logins that a user without `ACL SETUSER`
issues, `FLOW.VALUE.MGET` for users of some keys, values attached by reference, and which key an
item without a partition, an unnamed partition and every partition are. Amended by
[ADR-063](063-a-member-lets-no-one-in-before-it-knows-its-users.md) (30 Dec 2026): a group's member
that has not caught up lets no one in without a password.

## Context

Elixir authenticates native clients with `AUTH` (opcode 0x0002, a map of
`username`, default `default`, and `password`) against its ACL
(`FerricstoreServer.Acl`): users with an enabled flag, PBKDF2-SHA256
password hashes (`pbkdf2-sha256$100000$<salt>$<digest>`, base64url),
allowed and denied commands by name and category, and key patterns. Users
are managed with `ACL SETUSER`, `DELUSER`, `GETUSER`, `LIST`, `USERS`,
`WHOAMI`, `SAVE` and `LOAD` (the SDKs' management API sends them through
`COMMAND_EXEC`), kept in a catalog replicated through Raft, and saved to
`acl.conf` on request. Once a user with a password exists, every command
but `HELLO`, `OPTIONS`, `STARTUP`, `AUTH` and `COMMAND_EXEC` (whose inner
command is checked) is refused with `NOAUTH Authentication required.`
until the connection authenticates, frames are capped at 64 KiB until
then (`native_unauthenticated_max_frame_bytes`), failed attempts are
rate limited per client address and user (10 in 60 s), and the
handshake says `auth_required`. Protected mode (default on) refuses
non-loopback clients while no user has a password.

The node had none of this; the test audit of 25 Nov set ACL and AUTH
aside as surfaces it does not serve.

## Decision

The node keeps the users' catalog where it keeps Flow policies: shard 0
decides and logs every change, so the group replicates it and snapshots
hold it, and a node-wide view every connection reads is refreshed once a
change is durable (as policies are copied to the other shards). A user
is a governance record of a new kind on shard 0 (replay routes the kind
there, as it routes policies), so logging, replication and snapshot images
need no new format; storing one refreshes the view on leader and
followers alike. Passwords are hashed and checked on a dedicated thread
(PBKDF2-SHA256, 100,000 rounds, through ring, already linked for TLS),
never on a shard or the async runtime; a shard decides on rules whose
passwords are already hashes. Hashes use Elixir's format
(`pbkdf2-sha256$100000$<salt>$<digest>`, base64url), so an exported
`acl.conf` loads unchanged. In three steps, each gated:

1. **Users, authentication and authorization.** Elixir's user model (on
   or off, one password hash or none, allowed commands as all or a set
   with explicit denials by name and category, keys, an expiry) and its
   rules (`on`, `off`, `>password`, `nopass`, `resetpass`, `reset`,
   `allcommands`, `nocommands`, `+@cat`, `-@cat`, `+cmd`, `-cmd`,
   `allkeys`, `~*`, `resetkeys`, `allchannels`, `&*`, `resetchannels`,
   `expireat:`, `persist`), with Elixir's categories for the commands the
   node serves; `ACL SETUSER`, `DELUSER`, `GETUSER`, `LIST`, `USERS`,
   `WHOAMI`, `CAT`; `AUTH` by opcode and through `COMMAND_EXEC`;
   `NOAUTH` before authentication on a connection opened once an enabled
   user has a password;
   `NOPERM` in Elixir's words; the pre-authentication frame cap; the
   failed-attempt limit; `auth_required` in the handshake; and
   `acl_management` true in `FERRICSTORE.CAPABILITIES`. Keys: a user with
   all keys may run Flow commands as its command rules allow; one with no
   keys runs no keyed command; a key pattern other than `*` is refused at
   `SETUSER` until patterns are matched (step 3), so the node never grants
   more than Elixir would.
2. **Protected mode and the users' file.** `FERRICSTORE_PROTECTED_MODE`
   turns clients on other hosts away, with Elixir's `DENIED` frame, while
   no enabled user has a password. It is off by default: the user decided
   so on 4 Dec ("off by deafult users need to set it up"). Elixir has it on.
   `ACL SAVE` and `ACL LOAD` write and read `<data dir>/acl.conf` in
   Elixir's format. `FERRICSTORE_ACL_AUTO_SAVE`, off as in Elixir, saves
   the file after every change, on every member. Elixir imports no file at
   start, and neither does the node: with protected mode off, the first
   users are made over the network, or loaded from a file with `ACL LOAD`.
3. **Key patterns.** Every SDK's ACL test restricts a user to a prefix
   (`~prefix*`) and expects Flow commands outside it refused with
   `NOPERM`, which step 1 could not express. Elixir's `~glob`, `%R~glob`
   (reads) and `%W~glob` (writes) are kept, up to 4,096 a user of up to
   4,096 bytes each, in Elixir's words. A pattern given while the user has
   every key narrows it to the patterns; `resetkeys` clears them. Once a
   transport has read a Flow command, it checks the keys the command
   touches against them:
   - a Flow's partition, or its id when it has none; a partition named
     `GLOBAL` is every partition, and naming the bucket of a Flow without
     one (`__flow_auto__:239`, as replies do) is naming none (ADR-062);
   - a batch, each of its Flows where it lands: in the batch's partition
     when it names none; a spawn, the parent and each child's partition,
     the parent's when it names none;
   - a claim that spends from a limit, the limit's scope too (ADR-062);
   - a policy command, its type; a governance record, its scope; a new
     approval, its id, Flow and scope; a new schedule, its id and its
     target's partition or id;
   - `*` for a get or history without a partition, a claim naming none, a
     query not pinned to one, and commands over every partition (lists,
     the overview, retention cleanup, `FLOW.QUERY.INDEXES`, schedule and
     approval commands by id). It is no name: only a pattern of every key,
     such as `~*`, covers it (ADR-062);
   - a value read by its reference, the partition it is in, which the shard
     knows (ADR-062); one attached to a Flow, the Flow's own partition or
     one the user may read.

   A command reading its keys needs a pattern granting reads, one writing
   them a pattern granting writes, as Elixir's `KeyDiscovery` lists the
   Flow commands (a command it does not list needs both, and so does
   `FLOW.FORK`: a fork holds what the Flow does, ADR-062). A claim is a
   write, and gives the worker what the Flow carries: who may write a
   partition and claim reads what is claimed there.

## Consequences

Step 1 (4 Dec):

- Whether a connection must authenticate is decided as it opens, as
  Elixir's `require_auth`: a connection opened before the first password
  goes on as `default` (the SDKs' admin flow sets users up and goes on).
  A session closes once its user's credentials (password, on or off,
  expiry) change or the user is removed, as Elixir closes it; each user's
  credentials carry a revision for that. A permission change applies to
  the session's next command and does not close it, where Elixir closes
  the session and the SDK reconnects.
- A user without a password, `default` until changed, signs in with any,
  as Elixir's; requiring a password of everyone takes a password on
  `default` or `default` off. Every sign-in checks a hash (a stand-in for
  a refused or password-less one), so timing does not tell users apart.
- Costs: a node that never stored a user checks each frame with one
  atomic load and each command without a lock. With users, each command
  takes the view's read lock for its check; Elixir checks a per-
  connection cache instead. A sign-in costs one PBKDF2 check (tens of
  milliseconds), one at a time on the password thread.
- An idle session, or one whose claim is waiting, closes within a second
  after its credentials change: a connection waiting for its next frame
  checks its session every second (5 Dec). Elixir pushes the close at
  once. Closing cancels the session's waiting claims, so none answers a
  revoked user.
- A change of a user is known on another member once that applied it,
  mostly milliseconds later. A command is checked when it arrives, so one
  let in just before the change is still answered, as if it had come
  first. A claim that waits is asked again when it is given a Flow
  (ADR-062).
- Users ride shard 0's governance records: no new log, snapshot or
  replication format.

Step 2 (4 Dec):

- Protected mode is checked when a connection opens, after a TLS
  handshake, against the same decision `require_auth` takes, and again
  when a client has signed in: the last password may be gone since
  (ADR-063). A client on
  this host (127.0.0.0/8, `::1`, or an IPv4-mapped loopback address) is
  always served.
- `acl.conf`:
  - It has Elixir's format, and the two read each other's files. A `#`
    line is a comment, so Elixir's auth-epoch lines are skipped.
  - A name that is not one plain token is written `user64 b<base64url>`.
  - Plaintext passwords, duplicate users and a file without `default` are
    refused in Elixir's words.
  - It is written whole: a new file readable only by its owner, synced,
    renamed over the last, then the directory synced. A symbolic link in
    its place is neither read nor replaced, and files over 50 MB are not
    read.
- `ACL LOAD`:
  - The file is read and checked on the password thread. Shard 0 then
    replaces the users as one logged group, so a load is all or nothing on
    every member and across a restart.
  - A user whose credentials the file leaves unchanged keeps its sessions.
- Auto-save:
  - Each member writes its own file once the change is stored in its view.
  - Saves queued together write once; Elixir waits 1 s instead.
  - A failed auto-save is logged as a warning, in Elixir's words, since
    ADR-031; the next change tries again.
- Switches now take Elixir's spellings (`1/true/yes/y/on`,
  `0/false/no/n/off`), `FERRICSTORE_REQUIRE_TLS` included.
- Grouped changes now go to shard 0 when they hold users or policies,
  both on replay and on a replica. Before this, only single changes did.

Step 3 (4 Dec):

- A glob matches as Elixir's compiled expression does: `*` any run, `?`
  one byte, `[...]` a class with `^` and ranges, every other byte itself
  (a backslash too), and a glob Elixir could not compile is matched as
  written. Unlike Elixir's expression, `*` and `?` also take a newline,
  as a Redis glob does.
- Where the node and Elixir differ, the node grants less, never more:
  - A batch is checked per Flow where it lands; Elixir checks only the
    batch partition when one is given.
  - `~*` is `allkeys`, so a pattern after it, in the same or a later
    `SETUSER`, narrows to that pattern; Elixir keeps `*` as a pattern
    beside it.
  - A point query by run id alone touches `*`; Elixir checks the id's
    auto bucket. A get or history without a partition touches `*` in
    both.
- A pattern that is not one plain word is written
  `key64:<mode>:b<base64url>`, as Elixir's formatter writes it, in
  `acl.conf` and in the stored user, and both read it back. `ACL GETUSER`
  shows the keys as Elixir's `format_keys`.
- A user with patterns is stored as its rule line, as before; a node from
  before this step keeps the record but leaves the user out of its view,
  so in a group of mixed versions that user cannot sign in on the older
  members (it fails closed).
- Costs: a command's keys are read only for a user with patterns. Without
  users that is one atomic load; with users, one more read of the view
  per command, and one match per key and pattern.
- Channel patterns other than `&*` stay refused: the node serves no
  Pub/Sub.
