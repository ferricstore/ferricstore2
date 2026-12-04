# ADR-030: Authentication and ACL users

Status: accepted (2026-12-04). Solo decision on the user's request ("i
want tls and auth"); no independent review is claimed.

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
`acl.conf` loads unchanged. In two steps, each gated:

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
   `SETUSER` until patterns are matched, so the node never grants more
   than Elixir would.
2. **Protected mode and bootstrap.** `FERRICSTORE_PROTECTED_MODE` (on by
   default, as Elixir's); `FERRICSTORE_ACL_FILE`, an `acl.conf` imported
   when the catalog is empty (a Kubernetes secret's first users);
   `ACL SAVE` and `ACL LOAD`.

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
- An idle session, or one whose claim is waiting, closes at its next
  frame after its credentials change; Elixir pushes the close at once.
- Users ride shard 0's governance records: no new log, snapshot or
  replication format.
