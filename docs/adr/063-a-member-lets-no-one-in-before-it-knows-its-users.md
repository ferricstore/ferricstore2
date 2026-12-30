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
4. **When the group does not answer** within the time of a read (5 s to find a leader, 5 s to catch
   up):
   - a native connection is told that this member has not reached its group, and closed; over TLS
     it is only closed;
   - a sign-in goes by the users the member has. So an administrator can look at a member that is cut
     off, with the password of its last snapshot. Whom that refuses is told `unavailable`, over HTTP
     503, and not that the password is wrong.

## Consequences

- A group whose users have passwords is closed to those without from the first moment of every
  member.
- A worker that signs in at a member that is starting waits, and is let in.
- A native client of a group that has no leader waits up to 5 s for its first answer from a member
  that just started, and is then refused. Before, it was let in and each command refused.
- `GET /health/live`, `GET /health/ready` and the metrics page need no user and answer as before.

## Alternatives

- **Open the ports only once the member caught up.** The health checks share the HTTP port: a member
  that waits for its group would look dead and be restarted.
- **Keep the last committed position on disk, and apply to it before serving.** It shortens the
  time and does not end it: a member that lost its data, or joins, still knows nobody.
- **Refuse at once instead of waiting.** Clients that connect while a group starts would see an
  error where they saw none.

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

Both pass since. `a_new_group_without_passwords_is_open` passed before and passes still. The test of
a node that ran out of open files asked a member cut off from its group for a `PING` within 2 s; for
the clients' port it uses a node of its own now.

**The program that keeps asking**, with the release build: 4,687 requests without a password while
the members started, and each was refused with `NOAUTH`.
