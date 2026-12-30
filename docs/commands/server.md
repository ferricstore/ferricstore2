# Commands about the server

Commands that are not about Flows: is the node there, who may use it, and which
member of a group does what. [The overview](README.md) says how to send a
command. For running a node, see [the operator's guide](../../deploy/README.md).

| To | Use |
|---|---|
| see that a node answers | [`PING`](#ping) |
| see what it can do | [`FERRICSTORE.CAPABILITIES`](#ferricstorecapabilities) |
| manage users | [`ACL`](#acl) |
| see and change a member's role | [`CLUSTER.ROLE`](#clusterrole), [`CLUSTER.PROMOTE`](#clusterpromote), [`CLUSTER.DEMOTE`](#clusterdemote) |
| finish an upgrade | [`CLUSTER.UPGRADE`](#clusterupgrade) |

## PING

Answers `PONG`, or the word you send. For a health check of a load balancer use
[`GET /ready`](../transports/http.md#routes), which needs no password.

```fs
> ["PING"]
"PONG"
> ["PING", "hello"]
"hello"
```

## FERRICSTORE.CAPABILITIES

Says which optional parts this server has. FerricStore and ferricstore2 speak
the same protocol and do not have all the same parts; an SDK asks this in place
of guessing.

```fs
> ["FERRICSTORE.CAPABILITIES"]
{"acl_management": true, "flow_observability": true, "health": false,
 "namespace_management": false, "quota_management": false, "sdk": true,
 "telemetry": false}
```

## ACL

Manages users: their passwords, the commands they may run and the partitions they
may touch. A new node has one user, `default`, with no password, who may do
everything. Before others can reach a node, give `default` a password or turn it
off, and turn on [TLS](../../deploy/README.md#tls).

**With the first user that is on and has a password, every new connection must
sign in**, or it gets `NOAUTH Authentication required.` That includes programs
that did without a user until then. Give them one first: `default` still takes
any password while it has none, as in `ferric://default:any@host:6388`.
Connections that are open already go on.

```text
ACL SETUSER <name> <rule> [<rule> ...]
ACL GETUSER <name>
ACL DELUSER <name> [<name> ...]
ACL LIST | USERS | WHOAMI | CAT | SAVE | LOAD
ACL ISSUE TTL <seconds> [MAX <seconds>] [NAME <label>] [TYPE <type> ...] <rule> [<rule> ...]
ACL RENEW <username> TTL <seconds>
ACL REVOKE <username> [<username> ...] | ALL [BY <issuer>]
ACL ISSUED [ALL | BY <issuer>]
```

| Command | What it does |
|---|---|
| `ACL SETUSER` | Makes a user, or changes one: rules are applied in order to what is there. |
| `ACL GETUSER` | Reads one user, or `null`. Passwords are shown as hashes. |
| `ACL DELUSER` | Removes users, and answers how many. |
| `ACL LIST` | Every user with their rules. |
| `ACL USERS` | Every user's name. |
| `ACL WHOAMI` | Your name. |
| `ACL CAT` | The categories that rules can name. |
| `ACL SAVE`, `ACL LOAD` | Writes the users to `acl.conf` in the data directory; puts back what is in that file. Users are kept without this. It is for copying them. |
| `ACL ISSUE`, `RENEW`, `REVOKE`, `ISSUED` | Makes, extends, ends and lists [temporary logins](#temporary-logins). |

| Rule | What it does |
|---|---|
| `on`, `off` | Lets the user sign in, or not. A new user is off. |
| `>password`, `nopass`, `resetpass` | Sets the password; lets any do; takes it away. |
| `+FLOW.GET`, `-FLOW.GET` | Allows or denies one command. |
| `+@flow`, `-@flow` | Allows or denies a category. `+@all` is everything. |
| `+@worker` | Allows what the workers of the SDKs send: claim or push, read a Flow and its values, complete, fail, retry, release, extend, transition, continue, effects and children, and what a connection needs. Not creating Flows: add `+FLOW.CREATE`. |
| `+ACL\|ISSUE`, `-ACL\|ISSUE` | May issue [temporary logins](#temporary-logins), or not. Who may run `ACL SETUSER` may, unless you take it away. |
| `~tenant-a*` | May read and write Flows whose partition starts so (or whose id does, when they have none), and limits, budgets and circuits whose name does. `~*` is all, and only it allows a command over all partitions. A partition `__flow_auto__:<n>`, which replies name for a Flow without one, counts as none. |
| `%R~tenant-a*`, `%W~tenant-a*` | May only read, or only write, those. A claim is a write and tells what the Flows carry, so a user who may only create gets no `+FLOW.CLAIM_DUE`. |
| `resetkeys` | Takes the partitions away. |
| `expireat:<ms>`, `persist` | The user stops working at that time, in milliseconds since 1970, and its connections are closed; or never does. |
| `reset` | Back to a new user. |

A worker that may only do its work, for one tenant:

```fs
> ["ACL", "SETUSER", "mailer", "on", ">a-long-secret", "~tenant-a*",
   "+FLOW.CLAIM_DUE", "+FLOW.COMPLETE", "+FLOW.RETRY", "+FLOW.EXTEND_LEASE"]
"OK"
> ["ACL", "USERS"]
["default", "mailer"]
> ["ACL", "GETUSER", "mailer"]
{"enabled": true, "keys": "~tenant-a*", ...}
> ["ACL", "WHOAMI"]
"default"
> ["ACL", "DELUSER", "mailer"]
1
```

Over HTTP, sign in with `curl -u mailer:a-long-secret`. On the native port, put
the user in the client's URL: `ferric://mailer:a-long-secret@host:6388`.

### Temporary logins

A login for a worker that ends by itself. Whatever starts your workers, an
autoscaler for one, asks for a login for each and hands it over; no worker holds a
password that lasts.

First a user that may issue them. It needs no right over users, only what its
workers do and `+ACL|ISSUE`:

```fs
> ["ACL", "SETUSER", "scaler", "on", ">a-long-secret", "~acme:*", "+@worker", "+ACL|ISSUE"]
"OK"
```

Then, signed in as `scaler` (here as `default`), a login for 15 minutes, which its
worker may [renew by itself](#a-worker-renews-its-login) for up to a day:

```fs
> ["ACL", "ISSUE", "TTL", 900, "MAX", 86400, "NAME", "mailer", "TYPE", "email", "~acme:*", "+@worker"]
{"username": "mailer.Zk3vQ9dT1xYbN7sLw0Ra", "password": "q8Xw3mYv7RkZs1TfLd0GhJp5NcBa2EuVtI9oKx4MyWr",
 "expires_at_ms": 1798650900000, "max_expires_at_ms": 1798736400000}
```

The worker signs in with these as any user does:
`ferric://mailer.Zk3v...:q8Xw...@host:6388`. The password is not told again.

```fs
> ["ACL", "RENEW", "mailer.Zk3vQ9dT1xYbN7sLw0Ra", "TTL", 3600]
{"username": "mailer.Zk3vQ9dT1xYbN7sLw0Ra", "expires_at_ms": 1798655400000, "max_expires_at_ms": 1798736400000}
> ["ACL", "ISSUED"]
[{"username": "mailer.Zk3vQ9dT1xYbN7sLw0Ra", "issuer": "default", "expires_at_ms": 1798655400000,
  "max_expires_at_ms": 1798736400000, "rules": "type email ~acme:* +@worker"}]
> ["ACL", "REVOKE", "mailer.Zk3vQ9dT1xYbN7sLw0Ra"]
1
> ["ACL", "DELUSER", "scaler"]
1
```

- **It never has more rights than who issued it.** Each command and each key pattern
  must be one the issuer has, or it is refused with `NOPERM`. The issuer's rights are
  asked again at every command, so what is taken from the issuer is gone from its
  logins too. A login makes no users and no other logins.
- **It ends at `expires_at_ms`,** no later than its issuer does. Its connections are
  closed then, and a claim that waits gets nothing more. What the worker still held
  goes to another once the lease ends. `ACL RENEW` before the end moves it, up to
  7 days from now, and the connections stay open.
- **What waits goes by the rights of now.** When the worker or its issuer loses a right, a claim
  that waits answers with no Flow and a push subscription ends.
- **It ends early** when it is revoked, or when its issuer is turned off or deleted.
  A new password for the issuer does not end its logins: after a leak, send
  `ACL REVOKE ALL` too.
- `TYPE` keeps it to Flows of these types: it claims, creates and reads only them, puts
  named values on no others, and does to any other Flow only what a lease allows. Commands that name no type, such as
  `FLOW.QUERY`, `FLOW.SIGNAL` and `FLOW.EFFECT.GET`, are refused. Name the types of the children that a
  worker starts too. **It keeps an honest worker to its
  work, it does not keep tenants apart**: lease tokens can be guessed. Give each
  tenant partitions of its own and a key pattern for them.
- With a key pattern such as `~acme:*`, a worker claims with `PARTITION` or
  `PARTITIONS`: a claim over all partitions needs `~*`.
- `ACL RENEW` and `ACL REVOKE` of another user's logins take the right to run
  `ACL SETUSER` and `ACL DELUSER`; to list them, `ACL LIST`.
- A user has 10,000 logins at most at a time, and there are 20,000 at most in all.
- In a group, send `ACL ISSUE`, `RENEW` and `REVOKE` to any member: one that does not
  lead passes them on to the one that does. The other changes of users go to the
  leader.
- In a group that was upgraded from 0.2.16 or before, `ACL ISSUE` and `+ACL|ISSUE` are
  refused until every member runs the new release and you sent
  [`CLUSTER.UPGRADE FINALIZE`](#clusterupgrade).

#### A worker renews its login

A login issued with `MAX` can renew itself, so nobody else has to be there for it. The
worker sends, signed in with that login:

```text
ACL RENEW <its own username> TTL <seconds>
```

- **It gets the `TTL` it was issued with at most**, from now. So a worker that does not know
  its `TTL` may ask for 604800. The answer's `expires_at_ms` is the new end.
- **Renew when about half of the time is over**, not all workers at the same moment, and try
  again when it fails. A worker that crashed renews nothing, and its login ends by itself.
- **Nothing moves the end past `max_expires_at_ms`**, neither the worker nor its issuer nor an
  administrator. If the issuer itself ends before that, you see the issuer's end there. Once `expires_at_ms` comes near it, stop claiming, finish what you hold, and
  ask whoever started the worker for a new login, or exit and be started again.
- It renews no other login, and gets no other right by it. It can renew only while its issuer
  may issue.
- **Whoever steals a login can renew it as well, until `MAX`.** So keep that to about a day, and
  have your autoscaler send `ACL REVOKE` when it takes a worker away.

Without `MAX`, `max_expires_at_ms` is `null` and only the issuer renews it, or who may run
`ACL SETUSER`, as often as they like. A renewal never makes a login end sooner, whoever asks:
use `ACL REVOKE` for that.

## CLUSTER.ROLE

Says what this member is: `voter`, which takes part in every decision and can
lead, or `replica`, which copies everything and answers reads. A node on its own
is a `voter`.

```fs
> ["CLUSTER.ROLE"]
"voter"
```

## CLUSTER.PROMOTE

Makes a replica a voter. Send it to any member, with the node's name:
`["CLUSTER.PROMOTE", "ferricstore2-3"]`. **Answer:** `OK` once the group has
taken it. On a node that is on its own it is refused:

```fs
> ["CLUSTER.PROMOTE", "ferricstore2-3"]
{"error": {"code": "error", "message": "ERR this node is not in a group", ...}}
```

## CLUSTER.DEMOTE

Makes a voter a replica: `["CLUSTER.DEMOTE", "ferricstore2-3"]`. It is refused
when too few of the voters that are left could vote. See
[Voters and replicas](../../deploy/README.md#voters-and-replicas).

## CLUSTER.UPGRADE

Finishes an upgrade of a group. While members run different releases, the group
writes only what the older one can read, and commands that are new may be
refused.

```text
CLUSTER.UPGRADE STATUS
CLUSTER.UPGRADE FINALIZE
```

- `STATUS` answers `active`, the format the group writes now; `next`, the one it
  can go to, or `null`; the `leader`; and what each of the `members` can read.
- `FINALIZE`, sent to the leader once every member runs the new release, goes to
  `next`. After it no member can go back to the old release.

[Upgrading a group](../../deploy/README.md#upgrading-a-group) has the steps.

## Signing in and connecting

`AUTH`, the handshake (`HELLO`, `OPTIONS`, `STARTUP`), `SHARDS` and `PIPELINE`
belong to a native connection. An SDK sends them for you, and over HTTP they are
not there: each request signs in with its own `Authorization` header.
