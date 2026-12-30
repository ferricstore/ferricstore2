# ADR-063: A member lets no one in before it knows its group's users

Status: accepted (2026-12-30). A bug fix; design and review are solo, no independent review is
claimed. Amends [ADR-030](030-authentication-and-acl.md) (who must authenticate).

## Context

A connection must authenticate once some user that is on has a password, and `default` without one
takes any password (ADR-030). Each member asks this of its own view of the users.

A group's member starts with the users of its last snapshot, or with none, and applies the rest of
the log only as the leader tells it what was committed. It serves clients from its start. So until
it caught up it could know no password, and was open to all, as the administrator.

Seen on v0.2.16, a group of three whose `default` has a password (`open_window.py` in the test
rig):

- one member started alone answers `ACL LIST` without a password, and takes any password;
- while the other two start, a program that keeps asking that member `FLOW.GET` without a password
  is **given the Flow**, 8 times in some 4,500: a read waits for the member to catch up, and
  whether the caller may read was asked before;
- the connection is closed once the member heard of the password, and a member leads only after
  that, so nothing could be written.

The time is about a second at a restart, longer for a member that lost its data and installs a
snapshot, and without end for one that does not reach its group, which then has nothing to read.

The same made a member that just restarted refuse a worker with `WRONGPASS`, though its password was
right.

Every release that has groups does this, up to v0.2.16. A node on its own reads all its users before
it serves, so it does not.

## Decision

1. **A member knows its users once it caught up with its group for the first time since it
   started**: the leader said how far the log is committed, as for a read (ADR-018), this member
   applied it, and shard 0 answered a read after that. Nothing asks for this but a client that needs
   it, so a member costs no more than before.
2. **Until then what needs no password is refused.** No connection starts as `default` unless it
   must sign in, and `default` without a password takes none.
3. **A client waits for it** rather than being refused, as nearly always it takes less than a
   second:
   - a new native connection, unless a user with a password is known already, which is enough to
     ask for one;
   - every sign-in, over HTTP too, since the user may be new, or have another password by now.

   One question to the group answers everyone who waits, so a flood of connections does not make
   the others wait longer. If the thread that was to answer it ends, they are told that the member
   cannot say.
4. **When the group does not answer** within the time of a read (5 s to find a leader, 5 s to catch
   up), **no one comes in**:
   - a native connection is told that this member has not reached its group, and closed; over TLS
     it is only closed. What the client sent meanwhile is read, 64 KiB of it at most, for a second,
     so that it sees the answer and not a reset;
   - a sign-in is answered `unavailable`, over HTTP 503, and not that the password is wrong.

   As first built, a sign-in went then by the users of the last snapshot, so that an administrator
   could look at a member that is cut off. But that let in a user deleted since, or one with a
   password changed since; and the longer the member was cut off, the likelier.
5. **Protected mode is asked again once a client signed in**, over HTTP and the native protocol. It
   turns clients of other hosts away while no user has a password. That is known when the
   connection opens; the last password may be taken away before the client signs in, as `default`
   with any password.

## Consequences

- A group whose users have passwords is closed to those without from the first moment of every
  member.
- A worker that signs in at a member that is starting waits, and is let in.
- A native client of a group that has no leader waits up to 5 s for its first answer from a member
  that just started, and is then refused. Before, it was let in and each command refused.
- A member that restarted while cut off from its group lets nobody in, not an administrator
  either. `GET /health/live`, `GET /health/ready` and the metrics page need no user and answer as
  before; they and the log tell its state. A member that was cut off since keeps its users.
- A client that hangs up while it waits is noticed when the question is answered, 10 s at most. It
  holds its slot of `FERRICSTORE_MAX_CONNECTIONS` until then.

## Alternatives

- **Open the ports only once the member caught up.** The health checks share the HTTP port: a member
  that waits for its group would look dead and be restarted.
- **Keep the last committed position on disk, and apply to it before serving.** It shortens the
  time and does not end it: a member that lost its data, or joins, still knows nobody.
- **Refuse at once instead of waiting.** Clients that connect while a group starts would see an
  error where they saw none.

- **Let an administrator in by the last snapshot** when the group does not answer. See decision 4.

## New files

- `wf-application`: `authorization/users/known.rs` (`Users::expect_more`, `complete`, `known`), and
  `AccessService::users_known` and `when_users_known`.
- `wf-node`: `composition/access/sign_in.rs`.
- `wf-api-tcp`: `session/opening.rs`.

## Checked

On 30 Dec 2026, macOS (Apple M4 Max), Rust 1.99.0.

**Tests first**, on processes of three members:

- `a_member_that_has_not_caught_up_lets_no_one_in` failed: `ACL LIST` answered `user default on
  nopass ~* &* +@all` without a password;
- `a_sign_in_at_a_member_that_just_started_waits_for_it` failed: `WRONGPASS` for the right
  password.

- `a_member_that_is_cut_off_signs_in_no_one_by_its_snapshot` failed: 200 for a user of the
  snapshot, where 503 is right;
- a client of another host signed in while protected mode was on and the last password had been
  taken away since it connected: `OK`, over HTTP and the native protocol;
- a client that waits held up a server that stops; one that sent much was read without end; one
  without TLS waited for the users before it was told that it needs TLS;
- a question that no one answers left those who wait waiting.

All pass since. `a_new_group_without_passwords_is_open` passed before and passes still. The test of
a node that ran out of open files asked a member cut off from its group for a `PING` within 2 s; for
the clients' port it uses a node of its own now.

**The program that keeps asking**, with the release build: 4,687 requests without a password while
the members started, and each was refused with `NOAUTH`.
