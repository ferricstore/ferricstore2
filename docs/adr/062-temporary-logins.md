# ADR-062: Temporary logins, and an expired one closes its connections

Status: accepted (2026-12-30). The user asked for "an ability to create temporary creds for
workers", chose that the server issues them, and asked two things of it: whoever may issue
cannot give permissions it does not have, and a connection whose login expired is closed.
Design and review are solo; no independent review is claimed. Amends
[ADR-030](030-authentication-and-acl.md) (users), [ADR-037](037-flow-push-delivery.md) and
[ADR-038](038-http-api-and-console.md) (when a claim stops waiting) and
[ADR-047](047-a-format-level-for-rolling-upgrades.md) (a name in the users' rules that the last
release does not know).

## Context

Measured on v0.2.16:

- A user with `expireat:` works until then and gets `NOPERM` for each command after it. Its
  connection stays open. **A claim that waits is still given a Flow after its user expired.**
- The user stays in `ACL USERS` for good. Something has to delete it.
- Making a user takes `ACL SETUSER`, and who has that can make a user with every right. So a
  service that starts workers has to be an administrator.
- Moving `expireat:` closes the user's connections, since it is part of what the user signs in
  with. There is no renewal without a new sign-in.
- A sign-in takes a PBKDF2 hash of 100,000 rounds, 15 ms on this machine: 64 at once took 158 ms.

## Decision

### An expired login

1. **A connection ends when its login does**, also one that is idle or waits for a Flow. A claim
   that waits takes nothing from then on, over TCP, TLS, push and HTTP. This holds for every user
   with an expiry. What the worker still holds goes to another once its lease ends.

### The commands

2. Text commands, as the other `ACL` commands, so an SDK can send them today:

   ```
   ACL ISSUE TTL 3600 NAME mailer TYPE mail ~acme:* +@worker
     -> {username: "mailer.k3Jx...", password: "...", expires_at_ms: 1798650000000}
   ACL RENEW mailer.k3Jx... TTL 3600     -> {username, expires_at_ms}
   ACL REVOKE mailer.k3Jx...             -> how many went
   ACL REVOKE ALL [BY autoscaler]        -> how many went
   ACL ISSUED [ALL | BY autoscaler]      -> a list of {username, issuer, expires_at_ms, rules}
   ```

   - `TTL` is in seconds, from 1 to 604,800 (7 days), and may be sent as a number, as SDKs do.
     `NAME` is a label of `A-Z a-z 0-9 . _ -`, 64 at most; the name is the label, a dot and 120
     random bits. The password is 256 random bits. Both fit in a URL as they are. The password is
     told once and kept as a digest.
   - The rules are key patterns and commands, as in `ACL SETUSER`. There must be one of each.
3. **`+@worker`** names the commands a worker of the SDKs sends: claim, push, complete, fail,
   retry, release, extend, transition, continue, effects, children, the `FLOW.GET` of a push
   worker, the values of a step, and what a connection needs.
4. **One permission, `+acl|issue`**, for the four commands. Who may run `ACL SETUSER` has it, and
   `-acl|issue` takes it away. An autoscaler is
   `ACL SETUSER autoscaler on >secret ~acme:* +@worker +acl|issue`, and needs no other right.
   - A renewal needs the login to be the caller's own, or the right to run `ACL SETUSER`. Another's
     logins are listed with the right to `ACL LIST` and revoked with that to `ACL DELUSER`.

### Never more than its issuer

5. **It is checked twice.** Once when it is issued: each command must be one the issuer may run,
   and each pattern must lie within one of the issuer's. The refusal names what is too much.
   Then **at every command: a login may do what it was given and what its issuer may do now.**
   So a right taken from the issuer is gone from its logins, and a mistake in the first check
   cannot give anything away.
6. **It never lasts longer than its issuer.** Its end is the earlier of its own and its issuer's.
   An issuer that is off has no logins that work. One that is deleted takes them with it.
   A new password for the issuer leaves them, so that changing a password does not stop every
   worker; `ACL REVOKE ALL BY` is for one that leaked.
7. **It cannot make users or logins.** `acl|setuser`, `acl|deluser` and `acl|load` are refused:
   what they make outlives the login. It cannot issue, whatever its rules say.

### `TYPE`

8. With `TYPE` a login names only these types: in a claim, a push subscription, a create and
   `START_AND_CLAIM`. It reads only their Flows and values, and puts named values on no others
   (decision 14). Beyond that it does only what a lease allows: complete, fail, retry,
   release, extend, transition, continue and effects, each with the lease of the Flow. Any other
   Flow command is refused.
   - **It is a limit, not a wall.** A lease token is made of the worker's name, the time and a
     counter: who knows them can finish a Flow of another type in the same partition. The
     partitions are the wall; give each tenant its own.
   - A shared value has no type and is not checked for one.

### How it is kept

9. A login is a user of shard 0's catalog, in the log, the snapshots and every member's view.
   Its line has words of its own: `#sha256$<digest>`, `issuedby:b<name>`, `type:b<type>`.
   - `ACL SETUSER` does not take these words, and is refused on a login.
   - `acl.conf` never holds a login. `ACL LOAD` keeps those whose issuer is in the file.
   - `ACL LIST` and `ACL USERS` tell of users only, `ACL ISSUED` of logins. `ACL GETUSER` and
     `ACL DELUSER` take either.
10. **The leader's shard 0 deletes a login a minute after its end**, 256 at a time. The minute is
    for members whose clocks differ.
11. **Signing in checks a SHA-256 digest**, in constant time, on the connection's own thread. A
    slow hash protects a password someone thought of; this one is 256 random bits.
12. **An issue or a renewal wakes nobody.** A change of a user makes every connection look at the
    users again. A new login is no concern of the others, and a renewed one's end is shared with
    its sessions. A revocation does wake them. An issue does not write `acl.conf` either.
13. At most 10,000 logins of one issuer and 20,000 in all. A node with hardly any memory or disk
    left refuses an issue as it does what only adds (ADR-056), never a renewal or a revocation.

### What only the shard knows

14. **The shard checks what a command does not tell.** `FLOW.GET` and a named `FLOW.VALUE.PUT`
    do not say the Flow's type, and a value's reference holds only a hash of its partition. The
    command of a caller limited to some keys or types carries that caller's rights (`Reader`),
    and the shard asks them where it has the Flow at hand. So `FLOW.VALUE.MGET`, which took a
    user of every key before, is now for everyone who may read each value it names.
    - A value of a Flow is under that Flow's partition, or its id when it has none; a shared
      value under its partition, or `*` when it was put without one.
    - One reference that is not the caller's refuses the read. A partition that is not there is
      refused in the same words as another's, so nobody finds out which there are.
    - A transport that forgets to send the rights along is refused, not let through.
15. **A value attached by its reference must be of the Flow's own partition**, unless the caller
    has every key. Until now a user of `~acme:*` could create a Flow with another tenant's
    reference as its payload and read it there. A reference is no secret: it is made of the
    hash, the Flow's id and a version. It needed a partition in the same slot, one in 1,024. This
    was so since ADR-030.

### Older releases

16. **No format level.** v0.2.16 cannot read a login's line, nor that of a user with
    `+acl|issue`. It keeps and replicates the record and leaves the user out: it cannot sign in
    there. That is what an older member should do with a right it does not know, so nothing has
    to be raised, and a group may still go back. Issue once every member runs this release: until
    then a login does not work on the older ones.
    - One user must not be unreadable: `default` that is missing is open to all. So
      `acl|issue` cannot be named for `default`, and from this release on a stored `default` that
      cannot be read is off.

## Consequences

- A worker whose login expired finds its connection closed and its next sign-in refused with
  `WRONGPASS`, as one whose user was deleted.
- An `expireat:` user's connection is now closed at that time, where it stayed open and refused.
- A login made on the leader may reach another member some milliseconds later. A worker that signs
  in there at once may be refused, and tries again.
- Two checks for a login where a user has one: its own rules and its issuer's.
- A user of some partitions who attached a value from outside them is refused with `NOPERM`.
- A backup holds the logins of its time. One restored brings back a revoked login that had not
  expired by then.

## Alternatives

- **Signed tokens that no one stores.** No replication and no limit on how many, but no
  revocation without a list of the revoked, a key to keep and rotate, and clock trust for all.
  The logins of a fleet are few enough to store.
- **Let `+acl|setuser` holders make users within their rights.** It changes what a right means
  that is in use today, and leaves the deleting and the renewing to the client.
- **Copy the issuer's rights once, at the issue.** Then a right taken from the issuer lives on for
  the login's time.
- **Check the type at the Flow for every command.** The lease holder's type is known there, so
  it would be a wall. It takes the types through every write path to the shard. Decision 14 does
  it for the three commands that carry neither a type nor a lease.
- **A format level for the new words.** It would refuse an issue until `FINALIZE`, and end the way
  back to the last release for a login that lives an hour.

## New files and types

- `wf-application`, in `authorization/`: `issued.rs` (`Issue`: a request read and checked),
  `issued/logins.rs` (`Logins`: those the view keeps), `rights.rs` (`Rights`: a user's own and
  its issuer's), `secret.rs` (the name and the password), `touched.rs` (`Touched`: what a command
  touches, its keys and its Flows), `reader.rs` (`Reader`: the rights a command carries to the
  shard), `keys/attached.rs` (the keys of attached values). Whether a pattern lies in another is
  in `pattern/glob.rs`. `AccessService::key_rules` is gone: every check goes through `Rights`.
- `wf-node`: `composition/access/issue.rs` (the four commands), `state/users/logins.rs` (what
  shard 0 decides and sweeps), `state/readable.rs` (what a `Reader` is asked).

## Found on the way

- **A node on its own lost most of its users when it restarted from a snapshot**, in every release
  up to v0.2.16. The snapshot's users went to the shard their names hash to, not to shard 0. With
  `default` among them any password signed in as the administrator. A group was never affected.
  The users go to shard 0 now, and those an affected node still has in its files come back.
- The attached values of decision 15.
- `expireat:` was said to be in seconds in the docs; it is in milliseconds.

## Design review (solo)

- *Can an issuer gain a right?* It would have to pass both checks. The second uses the issuer's
  own compiled rules, the same ones its commands are checked by, so there is no second reading of
  them. The hostile tests try each way: case, `|` and `.`, categories, `+@all`, wider patterns,
  classes, `%R~` for `~`, a name that is taken, `TYPE` with no type, a login that issues, a
  renewal past the issuer's end, an issuer changed or deleted in between.
- *Can someone else's login be taken over?* The names are random and an existing one is refused.
  `ACL SETUSER` cannot touch a login. A renewal does not tell the password.
- *Does it fail closed?* A login whose issuer is not in the view is refused. An unknown word leaves
  the user out. Without a clock no time passes, and a login's end is wall-clock time, as every
  user's.
- *What does it cost the others?* A session without an expiry takes one branch more where it
  waits. A connection holds eight bytes more. Checked below.

## Checked

On 30 Dec 2026, macOS (Apple M4 Max), Rust 1.99.0.

**Tests that failed first**, and what they showed:

- a claim that waits, an idle connection and a push subscription past the login's end: a Flow
  given to an expired user, and connections that stayed;
- the four commands: `unknown subcommand 'issue'`;
- `users_survive_a_restart_from_a_snapshot`: 7 of 8 users gone;
- a `TTL` sent as a number: `ERR ACL arguments must be binaries`;
- a login's `FLOW.GET` and `FLOW.VALUE.MGET`: `NOPERM` for its own Flows;
- a foreign value attached: the read answered `their-secret`;
- a named value on a Flow of its own type: `NOPERM`, found by the Python SDK's `put_value`.

The tests of the model, of shard 0's decisions, of the attached keys and of each transport passing
the rights along were written with their code, not before it.

**The five SDKs**, from their repositories (Java: the 0.9.0 jar), each with a login of `~acme:* +@worker` and three types, issued
by a user who may only issue: Python, Go, TypeScript, Java and Elixir each ran a queue worker with
a retry, a push subscription, a workflow with children and their results, what is refused, a
renewal and a revocation. They send the commands through the call each has for any command, so
none needs a release for it. After a revocation four of them say `WRONGPASS`, Java that the
connection is closed.

**A group of three**, from v0.2.16 to this version one by one: the login works on the new members
and is refused on the old one, whose administrator keeps the password; then on all. With its
leader killed, an open connection claims on at the next leader within 3 s. Renewed, revoked and
ended there, every member closes its connections; the sweep removes it 64 to 66 s after a login of
2 s was made. A follower answers `ACL ISSUE` with `REROUTE`, as it does `ACL SETUSER`.

**A node of v0.2.16 that lost its users**: 5 of 6 gone and any password let in as the
administrator; this version on the same data has all of them and refuses a wrong password.

**Cost**, in the node's CPU time for each `FLOW.GET`, against v0.2.16: 2.25 us for an
administrator and for a user of some partitions, in both; 2.5 us for a temporary login. An issue
takes 4.6 ms, a write synced to disk. 64 logins sign in at once in 6 ms, where 64 users took 158.
