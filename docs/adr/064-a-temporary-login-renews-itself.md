# ADR-064: A temporary login renews itself up to a last end, and any member takes its commands

Status: accepted (2026-12-30). The user asked how renewals are managed correctly, and approved this
design and that it goes into the release that brings temporary logins. Design and review are solo; the
user has another agent review the code before it is merged. Amends
[ADR-062](062-temporary-logins.md) (who renews, and what a renewal does),
[ADR-018](018-replicated-groups.md) and [ADR-020](020-member-roles.md) (what a member that does not
lead passes on).

## Context

By ADR-062 only the issuer renews a login, or who may run `ACL SETUSER`.

- **Workers then need their issuer to be there.** An autoscaler that is down for longer than a
  login lasts takes every worker with it. So the logins would be made to last long, which is what a
  temporary login is to avoid.
- The issuer has to know which workers still live. A worker knows that itself: one that crashed
  sends nothing.
- A renewal set the end to `TTL` from now, also when that was sooner. Of two who renewed one login, the
  one that asked for less took the other's time away.
- **In a group a member that does not lead answered `REROUTE`.** Four of the five SDKs send a command
  that names no Flow to their first address, and give the refusal to the caller; only the Elixir SDK
  asks for the leader. Seen with each SDK of today on a group of three, its first address a
  member that does not lead: Python, Go, TypeScript and Java failed to issue and to renew. After a
  failover each worker would fail so.

## Decision

### A last end

1. **`ACL ISSUE ... MAX <seconds>` lets the login renew itself until that long after its issue.** `MAX`
   is 1 to 604,800 seconds and at least `TTL`. The login keeps both, its `TTL` and its last end.
2. **It renews itself for its `TTL` at a time, at most**, counted from now: `ACL RENEW <its own name> TTL
   <seconds>`, asked for on its own connection. One that asks for more gets its `TTL`. So a worker
   needs to be told nothing but its name and password, and a crashed one is out within `TTL`.
3. **`MAX` holds for everyone**, its issuer and administrators too. It is when a login is over
   whatever happens, so it must not depend on who asks. Without `MAX` a login does not renew itself,
   and its issuer renews it without a last end, as before.
4. **It is a right of its own, `ACL.RENEW`**, that no rule names: a user has it with `acl|issue`, a
   login with a last end. A login renews no other login and may do nothing else of `ACL`. It
   renews itself only while its issuer may issue: whoever takes `acl|issue` from an autoscaler stops its
   workers from going on for long.
5. **A renewal never shortens a login.** It ends at the later of its end and the one asked for. One that
   moves nothing logs nothing. `ACL REVOKE` ends a login early.
6. **The answers tell the last end**: `max_expires_at_ms` in those of `ISSUE`, `RENEW` and `ISSUED`,
   `null` without one. A worker sees from it when to stop claiming and ask for a new login. Neither
   end is told later than the issuer's own, which counts first. It is only told so: an issuer that
   is given more time gives its logins theirs back.

It is kept in the login's line as `renews:<ttl ms>:<last end ms>`, part of format level 4
(ADR-062, decision 19), which no release has yet. In a later release it would take another level.

### Any member takes the commands

7. **A member that does not lead passes `ACL ISSUE`, `RENEW` and `REVOKE` on to the leader**, as it does a
   change of roles (ADR-020), and gives its answer. The clients of today need no change for it, nor does
   one over HTTP behind a load balancer.
8. **The leader decides, by its users and its clock.** Who asks goes along with the words, and what
   they may do is asked of shard 0 there, as for a command the leader gets itself. The other member
   has asked its own view before, as for every command. That view may be behind, so a digest of how the
   caller signed in goes along too (`SignedIn`: on or off, the kept hash, the end, a login's issuer,
   types and last end). Shard 0 compares it with the user as it is by now and refuses with `NOAUTH session
   credentials changed`, also what the leader was asked itself. A change to a user's rights ends no
   session and neither does a renewal, so both are left out of the digest. Its bytes are fixed by a test:
   members of two releases compare them.

   **A quorum confirms first that it leads**, as before a read (ADR-018). A refusal and a change that
   moves nothing are logged nowhere, so nothing else would tell a leader that is cut off from the others
   that it is not the leader any more. Without a quorum the answer is `REROUTE` after 5 s, and nothing was
   done. It costs a trip to the other members for each of these commands, which are few.
9. **The password does not travel.** The member that was asked makes the name and the secret. It
   passes on the name and the digest, as the log does, and tells the password to the client.
10. **It is asked again only while nothing was done**: no leader is known, the one known cannot be
    reached, or says it does not lead. That goes on for 5 s, as for a read, so a renewal sent while
    the leader dies is made by the next. After that the answer is `REROUTE`. A command that was sent
    and got no answer is not sent again. Its answer is `ERR flow store unavailable`, which says that it
    may have been done. All three may then be sent again: a second issue leaves a login no one
    uses, which ends by itself.
11. **It answers once this member knows of it too.** It waits as a read does until it applied what the
    leader had committed. So `ACL ISSUED` there lists a login just issued, and a connection there
    is not closed at the end its login had before the renewal that was just answered. If the member
    cannot follow just then the answer is given all the same, as the command is done.
12. At most 16 go to the leader at once, each over a connection of its own; the others wait for
    their turn within the 5 s, and then get `BUSY`: nothing was done. So does at once whoever comes when
    16 MiB are on their way or waiting, each counted with 1 KiB more than its words. The limits on
    requests in flight do not bound that: an HTTP client that hangs up frees its place, and one `PIPELINE`
    holds many commands. Whoever asked is answered also when the member stops.
13. The peer request is kind `13`, a command in the node's own words. `wf-consensus` carries it and
    its answer and knows neither. A leader of an earlier release refuses the kind, and the client gets
    `REROUTE` as before. In such a group logins are refused anyway until it is upgraded.

`ACL SETUSER`, `DELUSER` and `LOAD` stay with the leader. An administrator sends them, seldom, and a password
would have to travel or be hashed twice.

### How a worker, or its SDK, renews

14. After half of the time that is left, moved at random by a tenth or more so that workers started
    together do not renew together. On a failure again after a second, then less often, until the end.
    When `expires_at_ms` reaches `max_expires_at_ms` there is no more to get: stop claiming, finish, and ask
    whoever gave the login for another, or exit. An SDK can do all of this from the answers, with no
    setting: it asks for 604,800.

## Consequences

- An autoscaler is needed to start workers and not to keep them.
- **Whoever steals the login of a live worker can renew it until `MAX`.** Before, it ended with its
  `TTL`. The user knows this and chose it: keep `MAX` to about a day, and revoke a login when its worker is
  taken away.
- `ACL RENEW` with a shorter `TTL` no longer brings the end nearer.
- The peer port takes a command in anyone's name. Who reaches that port could always do more: it takes
  the log's entries, a user's among them. It is for the members alone, as before (`deploy/README.md`).
- A command sent to a member that does not lead takes two more trips between members: one to the leader and
  one to learn what it had committed.

## Alternatives

- **Let a login renew itself without a last end.** A stolen one would then last for good.
- **Take `MAX` from the issuer's own settings.** One more thing to set for a user, and wrong for an
  issuer with more than one kind of worker.
- **A second secret for renewals**, as OAuth has a refresh token. Both would be in the same process, so
  whoever takes one takes the other.
- **A new password at each renewal.** A thief would be out at the next one, but so would every
  connection of the worker that signs in again with the old one, and an answer that got lost would
  lock the worker out.
- **Teach the SDKs to follow `REROUTE` for these commands.** It takes a release of each, helps no HTTP
  client, and a client that knows one address behind a balancer cannot do it.
- **Pass every refused command on to the leader.** Commands on Flows go to the leader straight from the
  SDKs, which know the slots. A second trip for each would hide that a client is set up wrong.

## New files

- `wf-consensus`: `group/passing.rs` (`Passing`: a command's way to the leader and back),
  `group/wire/owned.rs` (moved out of `wire.rs`).
- `wf-ports`: `ReplicatedMachine::asked` and `Told`.
- `wf-node`: `composition/access/asked.rs` (`Asked`: a command as it is passed on, decided and
  answered).
- `wf-application`: `Renewals` in `authorization/user.rs`; `authorization/signed_in.rs` (`SignedIn`:
  who asks and how it signed in) and `authorization/user/credentials.rs` (what two sign-ins are
  compared by).

## Design review (solo)

- *Can a login get more than it was given?* It renews itself for at most what its issuer chose, never past
  the last end, and never past its issuer's own end, which counts at every command. The last end is
  set once. No command changes it, and `ACL SETUSER` is refused on a login.
- *Can it renew another?* Its own name is compared with the one it signed in with, on the leader. For any
  other it needs `acl|issue`, which no login can have.
- *Does an old session get a login?* It did, in the first version of this. A member that is behind keeps
  a session whose user has another password by now, and passed its commands on in that user's name. So
  whoever knew the old password could still get a login for a day (`MAX`), after the password was changed
  and the user's logins were revoked. Hence the digest of decision 8. `CLUSTER.PROMOTE` and `DEMOTE`,
  which ADR-020 passes on, are still allowed by the asked member's view alone: they give nobody a way in,
  and that was so before.
- *Is a command done twice?* Only one that said it did not lead, or was never reached, is
  followed by another try. A renewal or a revocation done twice does the same as once.
- *Can it be passed around?* The leader's answer to a command that was passed on is its own or "does not lead".
  It never passes it on.
- *What if the leader is cut off and does not know it?* No quorum confirms that it leads, so it says
  nothing of a login (decision 8). If it is cut off right after that, its change is not committed and its
  answer does not come within 10 s.
- *Can one user take all the turns?* One who may issue, or a login that renews itself, and that sends
  thousands at once makes the others wait, up to 5 s, on the members that do not lead. On the leader
  itself there is no such queue.

## Second review

Another agent read the first two commits, and then the digest of decision 8. What became of each of its
findings:

- *A session that ended got a login through a member that is behind.* Fixed before its answer came (above).
- *A leader cut off from the others said `ok` to a renewal that moved nothing and `0` to a revocation*
  of a login it did not have, though the others may have decided otherwise. Fixed: a quorum confirms
  first (decision 8).
- *A command waited for a turn up to 16 s and not 5, in a queue without a limit.* Both fixed (decision 12).
  The limit came a review later: the first answer to it was that requests in flight are bounded, which
  a client that hangs up gets around.
- *Who waited when the member stopped was never answered.* Fixed.
- *`max_expires_at_ms` was later than the end of an issuer that expires*, and `ACL ISSUED` told both ends
  so. A worker would not have stopped claiming in time. Fixed (decision 6).
- *A connection closed at its issuer's old end when the issuer was given more time in the last 0.2 s.*
  Older than this. Fixed: it looks again before it closes.
- *A user turned off and on again with the same password signs in as before*, so a session from before
  still holds for a member that is behind. Not changed: whoever has the password may come in again, and that
  session ends once its member catches up. To put somebody out, give the user another password.
- *A leader that cannot write any more answers "unavailable", though nothing was done.* Not changed: it is
  the careful one of the two answers, and a client may send the command again after either.
- *The leader takes the name and the digest of a login from the other member as they are.* Not changed: they
  come from members, which write to the log as well.

## Checked

On 30 Dec 2026, macOS (Apple M4 Max), Rust 1.99.0.

**Tests that failed first**, and what they showed:

- `MAX` in the reader of `ACL ISSUE`, in shard 0's decisions and in a queue node: `Syntax error`, and no
  `max_expires_at_ms` in the answers;
- a renewal for 1 s of a login with 10 minutes left: it ended after 1 s;
- `any_member_of_a_group_issues_renews_and_revokes`, on three processes: `REROUTE this member does not
  lead the slot` from the first member that does not lead.

- `whoever_signed_in_before_the_user_changed_is_refused`, on shard 0: a login for a caller who had signed
  in before the user had a password;
- `a_leader_without_a_quorum_says_nothing_of_a_login`: the leader of three, alone, answered a renewal with
  the login's end;
- a command that had waited 4.7 s for its turn: answered after 10 s more; one that waited when the member
  stopped: never answered;
- the last end told of a login whose issuer ends sooner: almost 50 minutes too late.

The tests of the way to the leader (what is asked again and what is not, an earlier release, many at
once, the bytes) and `a_renewal_outlives_the_leader` were written with or after their code.

**On processes**: a worker with `TTL` 3 and `MAX` 8 that renews every half second works past its first
end, idle, waiting and over HTTP, and each of its connections is closed at the last one though it goes on
asking. In a group each member issues, lists what it issued, renews and revokes, and gives the
leader's refusals as they are. With the leader killed, a renewal sent at once to each of the two that are
left is answered `ok`.

**An old session at a member that is behind** (`stale_session.py`): the member is paused, the leader takes
1,500 Flows, a new password for the issuer and `ACL REVOKE ALL`, the member goes on, and the old session
asks for a login at once. Before the digest it got one in 6 of 6 rounds; now it gets `NOAUTH` in 6 of 6
and no login is left.

**The five SDKs of today, unchanged**, each on a group of three with the leader's address last: one user
issues, and a login renews itself three times and reads a Flow. Before, four failed with `REROUTE`; now all five
pass.
