# ADR-062: Temporary logins, and an expired one closes its connections

Status: accepted (2026-12-30). The user asked for "an ability to create temporary creds for
workers", chose that the server issues them, and asked two things of it: whoever may issue
cannot give permissions it does not have, and a connection whose login expired is closed.
The design is solo. The user had another agent review the code; what it found, and what became of
each finding, is under [Second review](#second-review) and [Third review](#third-review). Amends
[ADR-030](030-authentication-and-acl.md) (users), [ADR-037](037-flow-push-delivery.md) and
[ADR-038](038-http-api-and-console.md) (when a claim stops waiting) and
[ADR-047](047-a-format-level-for-rolling-upgrades.md) (format level 4).
Amended by [ADR-064](064-a-temporary-login-renews-itself.md) (30 Dec 2026): a login may renew itself
up to a last end, a renewal never shortens one, and any member of a group takes the commands.
Amended by [ADR-071](071-a-connection-says-goodbye.md) (2 Jan 2027): a connection closed with its login
is told so, and its client reads every answer written before.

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
   - It ends wherever the connection is: idle, waiting, in the middle of a request that has not all
     come, or while an answer is sent.
   - **What waits for a Flow ends with the right to it.** A claim or a subscription that waits is
     asked again whether its user, and the issuer of a login, still stand as they did when it
     began, when it is given a Flow and when its user changes. Once either changed or is gone, it
     answers with no Flow, and the next command is checked by the rights of now, also the next of
     one HTTP request. A renewal ends nothing, nor does a change that changes nothing, nor a new
     password for the issuer, which leaves its rights as they were.
   - A command that was let in before the change and does not wait is done as if it had come first.
   - A login's end may move, by a renewal or by an end given to its issuer. A connection looks at
     the end its login has now, not at the one it signed in with.
   - A connection that did not sign in has no login to end. It stays when `default` is off or
     over, and may do nothing but sign in; else no one could.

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
   - A user without a name issues nothing: the view keeps no login of one, so nothing would count,
     list or remove them.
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
   Shard 0 compares the patterns, so a comparison has a budget of two million steps, 3.5 ms at
   most. Patterns made to take longer are refused, never taken unread. A pattern the issuer has
   word for word is not compared.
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
   - A shared value has no type and is not checked for one. A value of a Flow that is gone is
     refused, as nobody knows its type: another Flow may have taken the id since.
   - A refusal does not name the type that a Flow has. That a Flow is there cannot be hidden from
     who may write in its partition: `FLOW.CREATE` says so.
   - `FLOW.EFFECT.GET` is in `@worker`, but a login with types is refused it: it carries no lease.
     `FLOW.EFFECT.RESERVE` tells the same.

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
    slow hash protects a password someone thought of; this one is 256 random bits. A wrong secret
    does go through the slow hash, as a name no one has does: refused at once, it told which
    logins live.
12. **An issue or a renewal wakes nobody.** A change of a user makes every connection look at the
    users again. A new login is no concern of the others, and a renewed one's end is shared with
    its sessions. A revocation does wake them. An issue does not write `acl.conf` either.
13. At most 10,000 logins of one issuer and 20,000 in all. At the limit an issue first removes
    those that ended and were not swept yet, 256 at most, and is refused when there is none. A node
    with hardly any memory or disk left refuses an issue as it does what only adds (ADR-056), never
    a renewal or a revocation.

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
15. **To attach a value by its reference is to read it.** Who reads the Flow reads the value
    there. So the value must be of the Flow's own partition, or one the caller may read; the
    right to write is not enough. A login of some types may not attach the value of a Flow of
    another. Until now a user of `~acme:*` could create a Flow with another tenant's reference
    as its payload and read it there. A reference is no secret: it is made of the hash, the
    Flow's id and a version. It needed a partition in the same slot, one in 1,024. This was so
    since ADR-030.
16. **A key is checked where the Flow lands.** An item of a batch, or a child, whose
    `partition_key` is null is in its batch's or its parent's partition; it was checked there, and
    made or changed in another. A partition named with no bytes is one of its own; it was checked
    by the Flow's id.
17. **Every partition is no name.** A command over all of them needs a pattern of every key,
    `~*`. It was matched as if its name were `*`, which patterns such as `~?` and `~[^_]*` take.
    - **Nor is the bucket of a Flow without a partition.** Replies name it, `__flow_auto__:239`,
      and a client may send it back. The key is then the Flow's id, or `*` where a command names
      no Flow. The bucket's name was the key, so `~*:*` or `~_*` took every Flow without a
      partition, whatever its id.
18. **A claim that spends from a limit needs the limit's key**, as the commands on the limit do.
    **A fork needs the right to read** the Flow it is of, and not only to write: the fork gets its
    payload and values.

### Older releases

19. **Logins, and the rule `acl|issue`, are format level 4** (ADR-047). v0.2.16 cannot read
    such a user and leaves it out. A group could so end with a member that knows no user with a
    password, which is open to all; and an older leader deletes an issuer without its logins,
    which would work again for the next user of that name.
    - In a group both are refused until every member reads the level and `CLUSTER.UPGRADE
      FINALIZE` raised it. A new group is there at once.
    - A node of its own writes the level in its log before the first of them, and in its
      snapshots. From then on an older release does not start on its data.
    - From this release on a stored `default` that cannot be read is off.

## Consequences

- A worker whose login expired finds its connection closed and its next sign-in refused with
  `WRONGPASS`, as one whose user was deleted.
- An `expireat:` user's connection is now closed at that time, where it stayed open and refused.
- A login made on the leader may reach another member some milliseconds later. A worker that signs
  in there at once may be refused, and tries again.
- Two checks for a login where a user has one: its own rules and its issuer's.
- A user of some partitions who attached a value from outside them is refused with `NOPERM`. So
  is one whose claim spends from a limit outside them.
- A batch item with a null partition is made in its batch's partition, where it was made in one of
  its id's.
- A user of the pattern `~__flow_auto__:*`, given to work on Flows without a partition, is refused.
  Such a user needs patterns of the ids, and `~*` to claim them.
- With the first login, or the first user with `+acl|issue`, there is no way back to v0.2.16.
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
- **No format level**, as this was first built: an older member leaves the user out, which is what
  it should do with a right it does not know, and the group may still go back. The second review
  showed what else an older member then does (decision 19).
- **Ask `FLOW.PUSH.SUBSCRIBE` and `FLOW.COMPLETE_AND_CLAIM` of the user's rules by their own
  names.** They stand for `FLOW.CLAIM_DUE`, and for that and `FLOW.COMPLETE_MANY` (ADR-036,
  ADR-037), so who has those has these. Users who name only the latter would stop working.

## New files and types

- `wf-application`, in `authorization/`: `issued.rs` (`Issue`: a request read and checked),
  `issued/logins.rs` (`Logins`: those the view keeps), `rights.rs` (`Rights`: a user's own and
  its issuer's), `secret.rs` (the name and the password), `touched.rs` (`Touched`: what a command
  touches, its keys and its Flows), `reader.rs` (`Reader`: the rights a command carries to the
  shard), `keys/attached.rs` (the keys of attached values). Whether a pattern lies in another is
  in `pattern/glob.rs`. `AccessService::key_rules` is gone: every check goes through `Rights`.
  `commands/queue/cancellation.rs`: `Closed` (who waited hung up) and `Cancellation` (that, and
  the `Standing` of its user and the issuer).
- `wf-node`: `composition/access/issue.rs` (the four commands), `state/users/logins.rs` (what
  shard 0 decides and sweeps), `state/readable.rs` (what a `Reader` is asked),
  `composition/snapshot/load/users.rs` (users an older release put in another shard).

## Found on the way

- **A node on its own lost most of its users when it restarted from a snapshot**, in every release
  up to v0.2.16. The snapshot's users went to the shard their names hash to, not to shard 0. With
  `default` among them any password signed in as the administrator. A group was never affected.
  The users go to shard 0 now.
  - Users of an affected node that are still in its snapshot files, in another shard's part, were
    lost to it since: `ACL DELUSER` said there is no such user. So they come back **off**, and the
    log names them at the start: `ACL SETUSER <name> on` or `ACL DELUSER <name>`. `default` comes
    back as it was, since without it the node is open to all.
- **A change of a user made while a node on its own took a snapshot could be lost** at the next
  restart: a password went back, a deleted user was back. Whether the snapshot had the change was
  asked of the shard the name hashes to.
- Decisions 15 to 18, all since key patterns came (ADR-030).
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

## Second review

The user had another agent (Gemini) read the branch at `cbee5578`. It named 18 findings. Each was
confirmed in the code or with a test that failed, and fixed with that test in the same commit;
none was taken on its word.

| Finding | Since | What became of it |
|---|---|---|
| 1. A connection that did not sign in was closed when `default` was over, so nobody could sign in | this branch | Decision 1 |
| 2. A user changed during a snapshot went back at the restart | v0.1.0 | "Found on the way" |
| 3, 9. An older member that left out the only user with a password was open to all; an older leader deleted an issuer without its logins, and left such users out of `acl.conf` | this branch | Decision 19 |
| 4, 5. A null partition of an item or a child passed the check of another | ADR-030 | Decision 16 |
| 6, 7. A value attached with the right to write alone, or from a Flow of another type | ADR-030, this branch | Decision 15 |
| 8. A user found in another shard's part of a snapshot came back on, though deleted since | this branch | Off, and named in the log |
| 10, 13, 14. A claim or subscription that waited went on after a right was taken, the issuer got an end, or, over HTTP, the login was revoked; a renewed HTTP claim stopped at the old end | this branch | Decision 1 |
| 11. A user without a name could issue logins that nothing counts | this branch | Decision 2 |
| 12. Patterns made to be slow to compare held shard 0 for minutes | this branch | Decision 5 |
| 15. A value of a Flow that is gone was read whatever its type | this branch | Decision 8 |
| 16. A claim spent from another's limit; an empty partition was checked by the Flow's id | ADR-030 | Decisions 16, 18 |
| 17. The refusal named the type; a wrong secret told that a login lives | this branch | Decisions 8, 11 |
| 18. `ACL LOAD` could log an issuer's removal before its logins'; ended logins counted at the limits until the sweep | this branch | Logins first; decision 13 |

Not changed, and why:

- That a Flow is there cannot be hidden from who may write in its partition (decision 8).
- `ACL RENEW` and `ACL REVOKE` tell whether a login of that name lives. The name holds 120 random
  bits, so nobody tries them.
- `-flow.push.subscribe` alone takes nothing away (see Alternatives).
- Who may run `ACL DELUSER` may delete a login with it, also without `acl|issue`: it deletes any
  user.
- The comparison of the secret folds over two digests with no early exit, so there is no timing
  to read from it.

## Third review

The same agent read the branch again at `0264450a`. It found 11 of the 18 closed and named 13 more
findings and some notes. The same was done with them; the commits after `0264450a` have the tests.

| Finding | Since | What became of it |
|---|---|---|
| 1. Protected mode was asked before the member knew its users, and not again at the sign-in | this branch; ADR-030 when the last password goes meanwhile | ADR-063, decision 5 |
| 2. A timer gave a Flow to a claim that had ended a moment before | this branch | It goes to the next that waits. Not asked once more inside the shard: see below |
| 3. What waits did not look at the clock, so a shortened login, or a client that signed in as another, was given Flows after the end; nor did a connection in the middle of a request close | this branch | Decision 1 |
| 4. After a renewal and an installed snapshot, a revocation did not reach a claim that waited | this branch | All that stand for one login share its end and that it is over |
| 5. Who may only write a partition attaches a value of that partition and claims it | ADR-030 | Not changed, see below |
| 6. The bucket of a Flow without a partition was a key | ADR-030 | Decision 17 |
| 7. A kept value was read by the id of a Flow that is gone | this branch | Decision 8 |
| 8, 12. A cut-off member signed in by an old snapshot; a flood of connections held up its sign-ins | v0.1.0, ADR-063 | ADR-063, decisions 3 and 4 |
| 9. A user this release cannot read is left out | ADR-030 | Not changed, see below |
| 10. An issuer with some hundreds of patterns was refused its own | this branch | Decision 5 |
| 11. A new password for the issuer ended every claim of its logins; a later claim of an HTTP request had the rights of its start | this branch | Decision 1 |
| 13. A fork asked for the right to write only | ADR-030 | Decision 18 |

Not changed, and why:

- *2, inside the shard.* A claim is decided on the shard and its user is changed on shard 0. Asking
  once more there narrows the time between the two and does not end it. A claim let in before the
  change is concurrent with it, as any other command is.
- *5.* The right to write a partition with that to claim is the right to be given what its Flows
  carry: who has both may claim the Flow whose value it is, before it ends or once rewound. With
  the right to read asked for as well, a producer that may only write could no longer attach the
  value it has just put. To keep a producer from reading, leave out `+flow.claim_due`. With it, such
  a user can be given any value of the partition: also one kept of a Flow that is over, and a shared
  value that no Flow carries.
- *9.* Its user is left out, so it signs in no one, and `default` is off when it cannot be read. What
  is left is a node whose `default` never got a password, and that is open with any password
  whoever else there is (ADR-030). Format levels keep such users from a member that cannot read
  them.
- `ACL SETUSER ""` makes a user without a name, as in v0.2.16. It cannot issue.
- A value of another partition in the same slot is refused where the partition of the reference is
  not known. That is the safe way to be wrong.
- A busy native connection may close up to 240 ms after its login's end, as its timer looks at
  other things first. It is given no Flow in that time.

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

The second review's tests failed first too; the commits say how. A few of them:

- a claim given a Flow after `ACL SETUSER scaler -flow.claim_due`;
- a Flow of another partition cancelled through an item with a null partition;
- a comparison of patterns that ran for more than 8 minutes, now 0.3 s in a debug build;
- a wrong secret refused in 0.06 ms, where an unknown name took 129 ms.

And of the third's:

- a connection with half a request open 15 s after a login of 3 s was made;
- `FLOW.CREATE` in `__flow_auto__:239` asking for that key and not for `f1`;
- the payload `pay-secret` read by a login of type `mail`;
- 32 keys within 400 patterns `~*:tenant-0001:*` refused.

The tests of the model, of shard 0's decisions, of the attached keys and of each transport passing
the rights along were written with their code, not before it.

**The five SDKs**, from their repositories (Java: the 0.9.0 jar), each with a login of
`~acme:* +@worker` and three types, issued by a user who may only issue: Python, Go, TypeScript, Java and Elixir each ran a queue worker with
a retry, a push subscription, a workflow with children and their results, what is refused, a
renewal and a revocation. They send the commands through the call each has for any command, so
none needs a release for it. After a revocation four of them say `WRONGPASS`, Java that the
connection is closed.

**A group of three**, from v0.2.16 to this version one by one: the login works on the new members
and is refused on the old one, whose administrator keeps the password; then on all. With its
leader killed, an open connection claims on at the next leader within 3 s. Renewed, revoked and
ended there, every member closes its connections; the sweep removes it 64 to 66 s after a login of
2 s was made. A follower answered `ACL ISSUE` with `REROUTE`, as it does `ACL SETUSER`; ADR-064
changed that.

**A node of v0.2.16 that lost its users**: 5 of 6 gone and any password let in as the
administrator; this version on the same data has all of them and refuses a wrong password.

**Cost**, in the node's CPU time for each `FLOW.GET`, against v0.2.16: 2.25 us for an
administrator and for a user of some partitions, in both; 2.5 us for a temporary login. An issue
takes 4.6 ms, a write synced to disk. 64 logins sign in at once in 6 ms, where 64 users took 158.
