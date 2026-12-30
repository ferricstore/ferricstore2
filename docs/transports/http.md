# HTTP API

Status: built (ADR-038, 18 Dec 2026). The node serves the FerricStore HTTP
protocol: the one the Elixir server's HTTP app serves (`ferricstore-http`
below, read at server v0.12.18) and every SDK's HTTP transport speaks. An
SDK pointed at `http://` or `https://` needs no change. The design proposed
on 9 Oct 2026 was never built; it is kept at the end of this file as the
record of the earlier decision.

This page is about the requests themselves. What to put in them is in
[Commands](../commands/README.md).

## Turning it on

```sh
FERRICSTORE_HTTP_ENABLED=true ferricstore2 --data-dir /var/lib/ferricstore2
```

The listener is off by default. On, it binds `127.0.0.1:8080`
(`FERRICSTORE_HTTP_BIND`, `FERRICSTORE_HTTP_PORT`; port 0 picks one) and the
node's `READY` line names the port it serves:

```text
READY port=6388 shards=8 http_port=8080
```

Every request carries a password. Off the loopback address, give the
listener TLS ([below](#tls)) or put it behind a proxy that ends TLS.

## Routes

| Route | Answer |
|---|---|
| `POST /v1/commands` | Runs a batch of commands for the user the request signs in. |
| `GET /health` | 200 `{"status":"ok"}` while the node runs. |
| `GET /ready` | 200 `{"status":"ready"}` while the node takes work, as the health port's `/health/ready`; 503 `{"status":"not_ready"}` otherwise, and once the node is told to stop. |
| `GET /leader` | 200 `{"status":"leader"}` on the member that leads its group, and on a node on its own; 503 `{"status":"not_leader"}` on every other member, and on a node that is not ready. |
| `GET /console` | The [console](#console)'s page, and its files under `/console/`, when the console is switched on; 404 otherwise. |

The probes take `GET` and `HEAD`, need no credentials and are never cached
(`cache-control: no-store`). A node at its limit of running batches still
answers them. Any other path answers 404 `{"error":{"code":"not_found"}}`.

## A request

```sh
curl -u default: http://127.0.0.1:8080/v1/commands \
  -d '{"commands":[["FLOW.CREATE","order-1","TYPE","order","STATE","new","PAYLOAD","hello"],["FLOW.GET","order-1"]]}'
```

```json
{"results":[{"status":"ok","value":"OK"},{"status":"ok","value":{"id":"order-1","priority":0,"type":"order","version":1,"state":"new", ...}}]}
```

The body is one map: `commands`, an ordered list, and for the two named
envelopes `encoding`. An `encoding` the node does not know is read as the
plain envelope, as `ferricstore-http` reads it.

### Envelopes

| Envelope | `Content-Type` | `encoding` | Values |
|---|---|---|---|
| Plain JSON | anything but the MessagePack type | none | A binary is a JSON string and a map a JSON object, so only UTF-8 text fits. |
| `ferricstore-json-v1` | anything but the MessagePack type | `"ferricstore-json-v1"` | Every binary is `{"$ferricstore_bytes": "<base64>"}` and every map is `{"$ferricstore_map": [[key, value], ...]}`, in answers always and in requests where the client needs bytes. |
| `ferricstore-msgpack-v1` | `application/vnd.ferricstore.commands+msgpack` | `"ferricstore-msgpack-v1"` | MessagePack: bytes travel as they are. |

The answer comes back in the request's envelope, errors included, with
`content-type: application/json; charset=utf-8` or the MessagePack type.
SDKs send `ferricstore-json-v1` or, in their compact mode,
`ferricstore-msgpack-v1`; the plain envelope is for a shell.

```sh
curl -u default: http://127.0.0.1:8080/v1/commands \
  -d '{"encoding":"ferricstore-json-v1","commands":[["FLOW.CREATE","order-2","TYPE","order","STATE","new","PAYLOAD",{"$ferricstore_bytes":"AAH/"}]]}'
```

```json
{"encoding":"ferricstore-json-v1","results":[{"status":"ok","value":{"$ferricstore_bytes":"T0s="}}]}
```

How values are read:

- **JSON.** A string is a binary. A number is an integer when it fits 64
  signed bits and has no fraction or exponent, and a float otherwise. A
  repeated key keeps its last value. Base64 is the standard alphabet with
  padding (RFC 4648 section 4). An object whose one key is
  `$ferricstore_bytes` or `$ferricstore_map` is that marker; any other
  object is a map by its text keys. A marked map's keys are strings or
  marked binaries.
- **MessagePack.** Nil, booleans, integers that fit 64 signed bits,
  floats, strings and binaries (both a binary), lists, and maps whose keys
  are strings or binaries. Extension types are refused. Answers write every
  integer in its smallest form and a binary that is UTF-8 as a string, as
  Elixir's Msgpax does.
- **Depth.** A value nests no deeper than a native frame lets it: 32
  levels for a descriptor's payload, 30 for a text command's argument.

### Commands

A command is one of two shapes:

- **A list**: its name, then its arguments, as a client types it:
  `["FLOW.CLAIM_DUE","order","WORKER","w1","LEASE_MS","30000","LIMIT","1"]`.
  It runs as `COMMAND_EXEC` runs it on the native port, so every command
  the native port takes as text works here: the Flow commands, FQL
  ([`FLOW.QUERY`](../flow-query.md)), `ACL`, `PING`, `FERRICSTORE.CAPABILITIES` and the member
  role commands. A Flow command's argument may be a JSON number or boolean:
  it reads as its text, so `30000` and `"30000"` say the same.
- **A descriptor**: a map of exactly `command`, `opcode` and `payload`,
  where `opcode` is the command's native opcode and `payload` is the option
  map its typed frame carries:
  `{"command":"FLOW.GET","opcode":514,"payload":{"$ferricstore_map":[["id","order-1"]]}}`.
  The SDKs send their structured Flow calls this way. The payload is the
  option map, not frame bytes; the native port's compact codecs stay
  there.

The whole batch is checked before any of it runs. Its commands then run
one after another, each after the one before it answered. A command that
fails answers in its place and the rest still run. A request has no
transaction: for many changes at once use the `_MANY` commands.

Commands that need a connection of their own are refused before the batch
runs (`unsupported_command`): `AUTH`, `CLIENT`, `HELLO`, `QUIT`, `SELECT`,
`SUBSCRIBE`, `UNSUBSCRIBE`, `PSUBSCRIBE`, `PUNSUBSCRIBE`, `MULTI`, `EXEC`,
`DISCARD`, `WATCH` and `UNWATCH`. `FLOW.COMPLETE_AND_CLAIM` and the push
opcodes (ADR-036, ADR-037) have compact frames only: a descriptor that
names one answers an error in its place.

## An answer

A batch that ran answers 200 with one result per command, in order:

```json
{"results":[{"status":"ok","value":"PONG"}]}
```

A 200 says the batch ran, not that every command worked: read each
result's `status`.

### A command that failed

```sh
curl -u default: http://127.0.0.1:8080/v1/commands -d '{"commands":[["FLOW.GET"],["PING"]]}'
```

```json
{"results":[{"error":{"code":"error","message":"ERR wrong number of arguments for 'flow.get' command","retry_after_ms":0,"retryable":false,"safe_to_retry":false},"status":"error"},{"status":"ok","value":"PONG"}]}
```

The error object is the error map the native port sends for the command:
`code` and `message` always, and `retryable`, `safe_to_retry`,
`retry_after_ms`, and a query's `detail`, `hint`, `position` and `context`
when the failure has them. Texts are bounded as `ferricstore-http` bounds
them (a `message` is cut at 1,024 bytes).

| `code` | When |
|---|---|
| `error` | The command's own refusal; `message` is the native error text (`ERR ...`, `NOPERM ...`). A command this node does not serve, a key-value one included, answers `ERR command <name> is not supported by this server`. |
| `bad_request` | The command's arguments could not be read. Also a value that would take the answer past the node's response limit (`FERRICSTORE_NATIVE_MAX_RESPONSE_BYTES`, 64 MiB), with the message `ERR reply exceeds the response limit`: that command ran. |
| `busy` | The node is at its backlog limit; retry after `retry_after_ms`. |
| `reroute` | This member does not lead its group; send the request to the leader ([clusters](#clusters)). |
| `deadline_exceeded` | The request's time passed before the command started; it did not run. |
| `binary_reply` | The plain envelope cannot carry the value, which is not UTF-8; the command ran. Ask in `ferricstore-json-v1` or MessagePack. |
| a query's code | The query is refused; `detail`, `hint` and `position` say why and where ([every code](../flow-query.md#errors)). |
| a governance code | As on the native port. |

### A request refused whole

A refused request ran nothing. It answers its status with
`{"error":{"code":"..."}}` in the request's wire form and
`cache-control: no-store`. The one exception is `internal_error`: the node
failed, and it may have failed after commands ran, so a client takes it
as it takes no answer at all.

| Status | `code` | When |
|---|---|---|
| 400 | `malformed_json`, `malformed_msgpack` | The body is not a JSON or MessagePack map. |
| 400 | `malformed_envelope` | The map has no `commands` list. |
| 400 | `malformed_binary_envelope` | A `$ferricstore_bytes` or `$ferricstore_map` marker is malformed. |
| 400 | `malformed_command` (`index`) | The command at `index` is neither shape, or nests too deep. |
| 400 | `unsupported_command` (`index`, `command`) | The command needs a connection of its own. |
| 401 | `unauthenticated` | No usable `Authorization: Basic`, or no active user has that password. Carries `www-authenticate: Basic realm="FerricStore"`. |
| 403 | `forbidden` (`message`) | The request comes from another site, or from a page opened under a name the listener was not told ([browsers](#browsers)), or the node turns the client away (protected mode, required TLS). |
| 404 | `not_found` | No such path. |
| 405 | `method_not_allowed` | Carries `allow`. |
| 408 | `request_timeout` | The body did not arrive within the request's time. |
| 413 | `body_too_large`, `too_many_commands` (`max`) | Past `FERRICSTORE_HTTP_MAX_BODY_BYTES` or `FERRICSTORE_HTTP_MAX_BATCH_COMMANDS`. |
| 429 | `rate_limited` | Too many failed sign-ins from this address as this user, or 64 sign-ins from this address already under way ([signing in](#signing-in)). Carries `retry-after`. |
| 500 | `internal_error` | The node failed to answer. |
| 503 | `authentication_unavailable` | The node cannot check a password now: as many checks wait for its password threads as it takes (not counted as an attempt), or this one was not checked within the request's time. |
| 503 | `server_overloaded` | `FERRICSTORE_HTTP_MAX_IN_FLIGHT_REQUESTS` batches already run. Carries `retry-after: 1`. |

A request line or a header block past the parser's limits (100 headers,
64 KiB of head) answers 414 or 431 with an empty body.

A request can be refused before all of it has arrived: a head past those
limits, or a body whose declared length is past the limit. The node
answers, leaves the rest unread and closes the connection. A client still
sending finds its write failing; the answer was sent first, and a client
that reads after its write failed gets it. The node does not wait for a
client to stop sending, so one that gives up at the failed write sees
only a closed connection.

## Signing in

Every request to `/v1/commands` carries `Authorization: Basic`: an ACL
user and its password (`deploy/README.md`, "Users and AUTH"). A request
without it answers 401, also on a node whose `default` user has no
password; there `curl -u default:` signs in, as `default` without a
password signs in with any. What the user may run and which partitions it
may touch are its ACL rules, checked for every command as on the native
port.

Failed sign-ins are limited by client address and user: ten in a minute,
and a sign-in that succeeds clears them. The node counts them in one place
for this listener and the native port, so an attempt through one counts
through the other. A sign-in told to come back (429) or one the node could
not check (503) is not an attempt.

A password check runs on the node's password threads, and it outlasts a
request whose client hung up. Two bounds keep sign-ins from piling up
there:

- One client address has at most 64 sign-ins under way on this listener;
  one more answers 429 with `retry-after: 1`. Requests that arrive together
  with the same credentials share one check, so they count once.
- The node keeps at most 4,096 checks, or 8 MiB of passwords, waiting for
  its password threads, whichever port they came through. Past that a
  sign-in answers 503 `authentication_unavailable` here, and on the native
  port `ERR too many authentication attempts; retry after 1000 ms`.

A sign-in checks a PBKDF2 hash, so the listener keeps a signed-in session
for `FERRICSTORE_HTTP_AUTH_CACHE_TTL_MS` (5 minutes), by an HMAC of the
credentials under a key made at start, never the credentials themselves.
A kept session is used only while the node says it still holds: a changed
password or rule, a removed user and an expired one take effect on the
next request. `FERRICSTORE_HTTP_AUTH_CACHE_ENABLED=false` checks the
password on every request.

## Time

A request has `FERRICSTORE_HTTP_REQUEST_TIMEOUT_MS` (30 s) from the moment
it is admitted. Its sign-in must be checked within it (503
`authentication_unavailable`) and its body must arrive within it (408). A
command that would start after it answers `deadline_exceeded` in its place
and does not run; a command that started is waited for, since its change
may already be durable.

`FLOW.CLAIM_DUE ... BLOCK <ms>` waits as on the native port. The wait
ends early, and the claim answers what it has (an empty list when nothing
was due), when the request's time passes, when the node stops, and when
the client closes the connection. With `PARTITION ANY PREFER_PARTITIONS 2
model-a model-b` it takes work of those two first, in that order, and any
other when they have none ([ADR-050](../adr/050-a-claim-names-partitions-it-prefers.md)).
`PREFER_STATES 1 draw` does the same for a state
([ADR-066](../adr/066-a-claim-names-the-states-it-prefers.md)).
Which partitions to name, a worker learns from
[`FLOW.WORKER_HEARTBEAT`](../commands/claiming.md#flowworker_heartbeat).
Keep `BLOCK` below the request's time and below the timeout of any proxy in
between.

## Limits

| Setting | Default | What it bounds |
|---|---|---|
| `FERRICSTORE_HTTP_MAX_BODY_BYTES` | 1 MiB | A request's body. |
| `FERRICSTORE_HTTP_MAX_BATCH_COMMANDS` | 1,000 | Commands in one request. |
| `FERRICSTORE_HTTP_REQUEST_TIMEOUT_MS` | 30,000 | A request's time. |
| `FERRICSTORE_HTTP_MAX_CONNECTIONS` | 1,024 | Open connections; at the limit the listener takes the next one when one closes. |
| `FERRICSTORE_HTTP_MAX_IN_FLIGHT_REQUESTS` | 1,024 | Batches running at once; one more answers 503. |
| `FERRICSTORE_HTTP_HEADER_TIMEOUT_MS` | 5,000 | How long a request's head, or a TLS handshake, may take, and how long a kept-alive connection waits for its next request. |
| `FERRICSTORE_HTTP_IDLE_TIMEOUT_MS` | 60,000 | How long an answer may wait for its client to read it; then the connection closes. |
| `FERRICSTORE_HTTP_MAX_KEEPALIVE_REQUESTS` | 1,000 | Requests one connection serves; the last answer carries `connection: close`. |
| `FERRICSTORE_HTTP_AUTH_CACHE_ENABLED`, `_TTL_MS`, `_MAX_ENTRIES` | `true`, 300,000, 10,000 | Kept sessions. |
| `FERRICSTORE_HTTP_ALLOWED_HOSTS` | none | The host names a browser's page may reach a listener without TLS under ([browsers](#browsers)). |

Each has a flag (`ferricstore2 --help`). The listener serves HTTP/1.1 with
keep-alive. A connection's next request is read only once the one before
it has answered: a client that pipelines is held back by its socket, and
the node does not buffer the requests behind.

## Browsers

A request whose `Origin` header names another site than its `Host` answers
403 `forbidden`. A browser attaches Basic credentials it has kept to a
form that another site posts, and a JSON body passes as `text/plain`, so
without this rule a page on another site could run commands as a
signed-in user. SDKs and scripts send no `Origin`. The listener sends no
CORS header: a page on another origin cannot call it.

A page of another site can also point its own name at the listener (DNS
rebinding): the browser then sends that name as both `Origin` and `Host`,
as it does for the console, and on a node whose `default` user has no
password the page would need nothing else. So a listener without TLS takes
a request that carries `Origin` only when its `Host` is an address,
`localhost`, or a name in `FERRICSTORE_HTTP_ALLOWED_HOSTS`
(`--http-allowed-hosts`): host names between commas, without ports,
compared whatever their case. Under any other name the request answers
403 `forbidden`, and the message names the setting.

```sh
FERRICSTORE_HTTP_ALLOWED_HOSTS=ferricstore.internal,console.example.com
```

A listener with TLS needs no list: no other site holds the certificate of
its name. Behind a proxy that ends TLS the listener itself has none, so
pass the request's `Host` through and list the name people open. Requests
without `Origin` are not asked their name: an SDK reaches the listener
under whatever name resolves to it.

## Console

```sh
FERRICSTORE_HTTP_ENABLED=true FERRICSTORE_HTTP_CONSOLE_ENABLED=true \
  ferricstore2 --data-dir /var/lib/ferricstore2
```

Then open `http://127.0.0.1:8080/console`. The console is off by default
(`FERRICSTORE_HTTP_CONSOLE_ENABLED`, `--http-console-enabled`) and is
served by the HTTP listener only. Opened under a host name on a listener
without TLS, it signs in only when that name is in
`FERRICSTORE_HTTP_ALLOWED_HOSTS` ([browsers](#browsers)). It is a page the node serves from files
built into its binary: it loads nothing from anywhere else and needs
nothing installed.

**Signing in.** The form takes an ACL user and its password and keeps
them in the page's memory: no cookie, nothing in the browser's storage,
and loading the page again signs out. Every call the page makes is
`POST /v1/commands` on the same listener as that user, so the console
shows what that user's rules allow and no more; what the user may not
read is said in its place and the rest is shown. Off the loopback
address the password needs TLS, as with every request.

| Page | Shows |
|---|---|
| Overview | Counts of the Flow types you watch (queued, running, completed, failed, cancelled, leased, and any other state you name), each count leading to its records; what governance holds; the schedules by state and the next run. |
| Query | An FQL query with its parameters, one `name = value` a line. Records come as a table, a page at a time; a count as a number; anything else, such as a plan, as it came. A refused query shows its code, the hint and the line and column. The query is in the page's address, so it can be bookmarked or sent to someone. |
| Flow | One Flow by its id, and its partition when it was given one: the record, its payload, result and error (JSON laid out, other bytes in hex, a value too large for a read named with its size), and its history, newest first, with what each event changed. |
| Schedules | Every schedule in every state: when it runs next, how often, how many times it fired and what it starts; one of them in full. |
| Governance | Approvals, budgets, limits and circuits, and counts of what needs a look. |

The node keeps no list of Flow types and has no command that lists them.
The overview counts the types you name (`FLOW.INFO`, and `FLOW.STATS` for
a state of your own) and remembers that list in the browser, in
`localStorage` under `ferricstore.console.watch`: the only thing the
console stores. A count is of one partition, as `FLOW.INFO` counts: name
the partition, or leave it empty for the Flows that were given none.

**Changing things.** Every change is asked about first. A button opens a
question that says what will happen and shows the command as it will be
sent; nothing goes to the node before you confirm, and then that one
command goes, as the signed-in user. What that user's rules do not allow
the node refuses, and the question says so. When the node has run the
command, the page is read again and says what was done.

| Where | What can be done | What is sent |
|---|---|---|
| Flow | **Signal** a Flow that has not ended. The signal is written to its history; name a state as well and the Flow moves there, which takes it from a worker that holds it. | `FLOW.SIGNAL` under an idempotency key of the question's own, with `IF_STATE` the state the page saw when the Flow is to move |
| Flow | **Cancel** a Flow that has not ended. | `FLOW.CANCEL` with the Flow's fence and, when a worker holds it, that worker's lease |
| Flow | **Retry** a Flow that failed or was cancelled: it goes back to the last event at which it waited and runs again from there. | `FLOW.REWIND` to that event |
| An event of a Flow's history | **Rewind to here**: the Flow goes back to how it stood at that event. | `FLOW.REWIND` with `EXPECT_STATE` the state the page saw |
| An event of a Flow's history | **Fork from here**: the Flow as it stood at that event is copied into 1 to 100 runs of an arm in a group. The Flow is not changed, and the answer leads to the runs. | `FLOW.FORK` |
| Schedules | **Pause** a schedule that is active, **resume** one that is paused. | `FLOW.SCHEDULE.PAUSE`, `FLOW.SCHEDULE.RESUME` |
| Governance | **Approve** or **reject** an approval that waits. The approver is the signed-in user, and a decision is final. | `FLOW.APPROVAL.APPROVE`, `FLOW.APPROVAL.REJECT` |

The console offers a change only where the node takes it. A rewind is
not offered to a claim (only a worker enters `running`), to the newest
event (the Flow is there already), for a Flow a worker holds, or for one
with a parent or children; a fork is offered at an event where the Flow
waited, and not for a run that is itself a fork. The page says why a Flow
cannot be rewound.

A command names what the page saw: the fence, the lease, the state. One
made from a page that is out of date is therefore refused and not applied
to a Flow that has moved on; read the page again and decide again. If the
node does not answer a change, or the answer does not say whether it was
made (`internal_error`, a server error from something in between such as
a proxy's 502, the command's `ERR flow store unavailable`), the page says
that the change may have been made. Confirming again then does nothing
twice: a second cancel,
decision, pause or resume is refused by what the first one changed; a
second rewind is refused the same way, or restores the same event once
more; a fork makes only the runs that are missing; and a signal sent
twice under its key is taken as one.

"Retry" is the operator's retry. `FLOW.RETRY` is the command a worker
sends for a Flow it holds, and the console does not send it. A worker that
stops gives its Flows back with `FLOW.RELEASE` instead, which spends no
attempt ([Stopping workers](../../deploy/README.md#stopping-workers-that-hold-flows)).

To give someone a console that only reads, sign them in as a user whose
rules allow the reads and not the commands above.

The bar shows whether the node is ready and whether it leads (`/ready`,
`/leader`). On a member that does not lead, what only the leader runs
answers `reroute`: open the console on the leader, or through the
balancer that checks `/leader`.

`GET` or `HEAD` on `/console` is the page, `/console/<file>` its scripts
and styles, and `/console/operations.json` the opcode of each typed
command, written from the node's own table. They take no credentials and
hold none of the node's data. Each carries `cache-control: no-cache` and
the headers that keep the page to its own origin:

```text
content-security-policy: default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'
x-frame-options: DENY
x-content-type-options: nosniff
referrer-policy: no-referrer
cross-origin-opener-policy: same-origin
cross-origin-resource-policy: same-origin
```

The page runs no inline script, loads nothing from another site and
cannot be framed. It writes everything the node holds as text: an id, a
payload or an error that contains markup is shown as its characters, and
a link leads only to another page of the console.

The console's calls are requests like any other: the [limits](#limits)
bound them, and the `Origin` rule above passes them because they come
from the listener's own origin.

## Clusters

Every member serves the listener. A member that does not lead answers
`reroute` in place for what only the leader runs, as on the native port;
it does not forward, except `ACL ISSUE`, `ACL RENEW` and `ACL REVOKE`, and
`CLUSTER.PROMOTE` and `CLUSTER.DEMOTE`. An HTTP
client has no member table, so point it at the leader: a balancer that
health-checks `GET /leader` sends requests to the one member that answers
200, and follows a change of leader on its next check. A request that
raced a change of leader sees `reroute` with `retryable: true` and may be
sent again.

## TLS

`FERRICSTORE_HTTP_TLS_ENABLED=true` with `FERRICSTORE_HTTP_TLS_CERT_FILE`
and `FERRICSTORE_HTTP_TLS_KEY_FILE` (PEM) serves HTTPS on the same port
instead of plain HTTP: TLS 1.3 and 1.2 through rustls, as the native TLS
port. The switch without both files refuses to start, and so does a file
without the switch; an explicit `false` ignores the files.

The node's own rules hold here as well. With `FERRICSTORE_REQUIRE_TLS=true`
a client on another host is refused (403) on a listener without TLS, and
with `FERRICSTORE_PROTECTED_MODE=true` it is refused while no user has a
password. Clients on the loopback address always pass, so a proxy on the
same host works.

## Stopping

A node sent `SIGTERM` (`deploy/README.md`, "Stopping") answers `/ready`
and `/leader` with 503, takes no new HTTP connection, ends the waiting
claims so they answer what they have, lets the requests under way finish
within `FERRICSTORE_SHUTDOWN_GRACE_MS`, and closes idle connections.
Nothing acknowledged is lost: a result leaves only once its change is
durable.

## What differs from `ferricstore-http`

- A member that does not lead answers `reroute`, but for the few commands
  it passes on ([Clusters](#clusters)); Elixir forwards all. `GET /leader`
  exists for that reason.
- A request from another site is refused (the `Origin` rule).
- The probes take `GET` and `HEAD` only and answer `cache-control:
  no-store`; an unknown path answers a JSON 404.
- A kept session is keyed by the credentials alone, where Elixir adds the
  client's address, and is checked against the node's users on every
  request.
- A request line or header block past the parser's limits answers 414 or
  431 with an empty body, where Elixir names a code. The four
  `FERRICSTORE_HTTP_MAX_HEADER*` and `_MAX_REQUEST_LINE_BYTES` settings are
  not read.
- A failed command's error object always carries `retry_after_ms` (0 when
  there is nothing to wait for), as the native port's error map does.
- Not served: the invocation routes and the runner that calls
  `http_endpoint` targets (they need stored definitions), `/metrics`,
  HTTP/2, request batching across connections, and the trusted
  `x-ferricstore-*` identity headers. The node names their settings at
  start as not read. Key-value commands are out of this node's scope on
  every transport.

Checked against the Python SDK (0.14.1) on 18 Dec 2026: of its HTTP
integration tests 36 pass over this listener, as 36 do over the native
port, and each of the 9 that fail here also fails there, on a key-value or
admin command this node does not serve (`SET`, `COMMAND`, `XADD`, `ECHO`,
`FERRICSTORE.DOCTOR`). Its JSON and MessagePack modes both ran create,
claim, complete, get and history over HTTPS.

## The proposal of October 2026 (superseded)

Superseded by [ADR-038](../adr/038-http-api-and-console.md) on 2026-12-18: the node serves the existing FerricStore HTTP protocol, described above, so the SDKs connect unchanged. Nothing below was built. It is kept as the record of the earlier decision; its routes, encodings and limits do not describe the node.

Status: proposed design only, authored by HTTP agent `01a12041-6519-7c42-8bb8-462619dea045` on 2026-10-09. No Rust, Cargo, executable CI, test implementation or commit is authorized. Initial draft preceded bounded primary-documentation research; actual reciprocal reviews are recorded in [HTTP review](../reviews/transport-http-review.md). No performance, production readiness or executed parity is claimed.

### Scope and ownership

The [workflow parity contract](../workflow-test-parity.md), [architecture](../architecture.md), [workflow analysis](../notes/workflow-analysis.md) and [implementation plan](../implementation-plan.md) remain controlling requirements. Full scoped workflow parity is wider than create/claim/complete. Deferred governance, approvals, budgets, effects and durable steps remain incomplete parity, never silently green or excluded.

Parent owns [shared transport design](../transport-design.md) and the architecture ADR. This file proposes the HTTP mapping of one normalized contract. `wf-wire` owns pure validated DTO contracts using approved types/domain values; `wf-api-http` owns HTTP decoding and presentation and depends only on types/domain/wire/application. `wf-api-tcp` is its sibling. `wf-node` gives both ONE application service for tenant authorization, admission, routing, deduplication, deadlines and workflow rules. Neither adapter gets raw ports, storage or consensus capabilities. No transport-specific Raft or quota authority is introduced. Framework, TLS and client types remain outside the functional core.

### Proposed routes and operation mapping

Proposed prefix is `/v1/tenants/{tenant_id}`. Tenant IDs are bounded ASCII identifiers whose URL encoding is canonical; workflow IDs and opaque partition components are carried in JSON rather than embedded in paths. This avoids treating workflow IDs containing `/` as route structure. Required body `tenant_id` must equal the URL tenant after validated decoding; mismatch rejects before proposal. Equality supplies asserted scope, not authority: shared authorization binds the principal to that tenant. This is a new API proposal, not compatibility with `/dashboard` or Redis/native command framing.

| Endpoint | Contract |
|---|---|
| `GET /v1/capabilities` | Authenticated schema/operation/limit discovery; no tenant existence enumeration |
| `POST /v1/tenants/{tenant_id}/commands` | Exactly one typed normalized mutation, including explicitly bounded batch commands |
| `POST /v1/tenants/{tenant_id}/queries` | Typed read with scope, consistency, pagination and projection watermark; no mutation despite POST |
| `GET /v1/tenants/{tenant_id}/requests/{request_id}?group_id=...&recovery_id=...` | Maps to `workflow.outcome`: authorized lookup requiring BOTH group and recovery identities; no silent current-recovery substitution |

The two POST routes return discriminated typed replies rather than accepting a general KV language. A command operation tag is a closed `workflow.*` enum with snake_case names. Query tags use the same vocabulary. Outcome lookup is also available as `workflow.outcome` on `/queries`, with args request_id/group_id/recovery_id; its request_id is a lookup argument, not a new mutation ID. At M4, authenticated single-group discovery supplies the authorized stable group/recovery scope for a tenant; it does not expose Raft membership or dial authority. A future placement resolver is an authorized query with a frozen typed registry entry, not client-selected cluster control. The table describes coverage obligations; final enum names and source case identities freeze at M0/M4. An absent advertised capability is explicit `unsupported_operation` before submission, never silent success. Routes do not establish a feature disposition.

| Scoped workflow operation | Proposed tag / endpoint | Required behavior and evidence family |
|---|---|---|
| Create / bulk create | `workflow.create`, `workflow.create_many` / commands | Fixed type/defaults, caller item order, per-item partition placement, supplied identity and payload metadata; SDK and flow create tests |
| Get / multi-get / list / locate | `workflow.get`, `workflow.get_many`, `workflow.list`, `workflow.locate` / queries | Exact partition scope, absent vs omitted fields, ordering and bounded cursor; read/locator/shared-scope suites |
| Claim due / blocking claim / priority and multi-state claim | `workflow.claim_due` / commands | Authoritative lane-head selection, earliest-due/multi-state and priority semantics; fencing, FIFO, claim and waiter suites |
| Transition / advance / bulk transition | `workflow.transition`, `workflow.transition_many` / commands | Expected logical state, revision and lease/fence guards; running and run_state remain distinct |
| Complete / fail / cancel and corresponding many operations | `workflow.complete`, `workflow.fail`, `workflow.cancel`, `workflow.complete_many`, `workflow.fail_many`, `workflow.cancel_many` / commands | Central terminal hooks, lineage accounting, history and batch rollback; terminal/child tests |
| Retry / retry-many / retry exhaustion | `workflow.retry`, `workflow.retry_many` / commands | Attempt/backoff policy, cleared lease, preserved run_state, exact active/terminal exhaustion target |
| Extend / release / reclaim lease | `workflow.extend_lease`, `workflow.release_lease`, `workflow.reclaim` / commands | Current ownership/fence, expiry boundary and authoritative group time; source-name mapping must confirm release capability |
| Set/delete/install/patch/read policies and state metadata | `workflow.policy_set`, `workflow.policy_delete`, `workflow.policy_get`, `workflow.policy_list`, `workflow.state_meta` / commands or queries by effect | Replace vs patch, generations, state/type defaults and leased-job policy behavior |
| Schedule creation/update/pause/resume/delete and get/list/summary | `workflow.schedule_*` / commands or queries by effect | Target IDs, deadlines, dispatch count, cancel/timeout races and recovery; schedule suites |
| Signal publish/wait/consume and signal reads | `workflow.signal`, `workflow.wait_signal`, `workflow.signal_*` / commands or queries by effect | Durable signal-versus-timeout ordering, scope and ownership; signal tests |
| Spawn children / wait group / child-group reads / lineage | `workflow.spawn_children`, `workflow.children`, `workflow.lineage` / commands or queries by effect | Same-group atomic parent/child changes, wait:any/all, sibling policy, idempotent resolution; cross-group reject |
| Rewind | `workflow.rewind` / commands | Selected history event, original payload/state and explicit guards; destructive action authorization |
| History / history values / payload and result value reads | `workflow.history`, `workflow.history_values`, `workflow.value_get`, `workflow.value_get_many` / queries | Range/reverse/event/worker filters, lazy hydration, metadata preservation, missing vs unavailable bytes |
| Value put/delete, if selected by compatibility gate | `workflow.value_put`, `workflow.value_delete` / commands | Workflow-scoped references only; initial replicated inline limit, no unproven large-blob availability |
| State/type/worker/due/statistics/retention reads | `workflow.states`, `workflow.types`, `workflow.workers`, `workflow.due`, `workflow.stats`, `workflow.retention_get` / queries | Authorized scopes and freshness; no general KV access |
| Retention policy and bounded cleanup | `workflow.retention_set`, `workflow.retention_run` / commands | Reachability, retained outcomes/history/snapshots, exact counts and safe cleanup assertions |
| Governance / approvals / budgets / durable effects / durable steps | `workflow.governance_*`, `workflow.approval_*`, `workflow.budget_*`, `workflow.effect_*`, `workflow.step_*` / commands or queries by effect | Explicit supported/deferred/dropped decision per source case at M0/M5; no wildcard execution or invented green parity |
| Worker convenience / handler outcome | Claim + extend + transition/retry/terminal operations above | Handler outside Raft; uncertain reporting never becomes an automatic second fail/retry command |

Wildcard rows are inventory families, not accepted arbitrary tags. The M0 source mapping must enumerate each actual operation before capability advertising. Group membership, snapshots and cluster administration use a separately authorized operational plane and do not masquerade as workflow commands.

#### Bounded pinned-source observations

Pinned source is `66586c596e271408d9184af32eb31cd7218c126e`; the preserved files below were read as immutable references. These are observations about required workflow semantics, not a claim of exhaustive source audit or ported tests. The broad operation table is derived from [workflow analysis](../notes/workflow-analysis.md) and [the mandatory parity contract](../workflow-test-parity.md); its unenumerated scope families remain explicit gates.

- [flow_paths_test.exs](../../tests/reference/elixir-baseline/apps/ferricstore_server/test/ferricstore_server/health/endpoint/flow_paths_test.exs) establishes IDs containing slash, explicit partition scope and rejection of percent-decoded invalid UTF-8. Proposed JSON IDs preserve the logical ID; obsolete dashboard/form syntax needs a case-level compatibility disposition.
- [route_requirements_test.exs](../../tests/reference/elixir-baseline/apps/ferricstore_server/test/ferricstore_server/health/endpoint/route_requirements_test.exs), scoped detail/value and destructive-form cases, binds partition/action permissions for reads, reclaim, retention, policy and rewind. Mapping a route without shared operation/scope authorization is insufficient.
- [http_flow_routes.exs](../../tests/reference/elixir-baseline/apps/ferricstore_server/test/ferricstore_server/health/dashboard_test/sections/http_flow_routes.exs), lazy-value case, asserts detail/refresh performs no value fetch before an explicitly scoped value request. Its reclaim case preserves supplied type, partition list, worker, limit and lease_ms. Its rewind case restores the selected history event/state using expected state/revision. New routes must preserve those included workflow assertions; 302 HTML redirects and UI text receive separate scope decisions.
- [claim_waiters_test.exs](../../tests/reference/elixir-baseline/apps/ferricstore/test/ferricstore/flow/claim_waiters_test.exs) was boundedly navigated by test declarations: row/key capacity, atomic broad registration, no unrelated scope wakeup and delayed-timer cleanup are explicit future conformance obligations. No claim that its full implementation or suite was executed is made.

### Encoding, version and identity

Proposed media type is `application/json`; URL major `v1` and envelope `schema_version: "1"` must agree. Common request fields are schema_version, operation, tenant_id, args, mutation request_id AND request_scope, optional consistency and attempt. `request_scope:{group_id,recovery_id}` is REQUIRED for each individual mutation and the outer atomic_group batch; an independent-batch envelope has neither durable outer ID nor scope, and each item has both. Queries retain their explicit consistency/lookup scopes rather than inheriting a mutation scope. `command`, `type`/`state` create aliases and flat attempt_timeout_ms are rejected in v1. TCP's negotiated `wf.v1` label maps explicitly to this same schema_version 1. Unsupported major/schema or requested required capability is rejected before proposal. A capability response lists enabled tags and bounded effective limits; every voting replica must understand the chosen committed command version. HTTP protocol negotiation (HTTP/1.1 or HTTP/2 over TLS) is separate from workflow schema negotiation. HTTP/3 is not selected by this design.

Opaque workflow payload/result bytes are tagged base64, never assumed UTF-8 or parsed as user JSON: `{"encoding":"base64","data":"AAH/"}`. Use RFC4648 standard alphabet, required padding when needed, no whitespace and zero pad bits; our rejecting noncanonical decoder policy is stricter than permissive decoding. Decoded bytes, not textual spelling, enter normalized intent. Reject invalid/noncanonical base64, duplicate JSON fields, trailing data, unknown command fields and ambiguous numeric values. Unsigned 64-bit revisions, fences, attempts, indexes, epoch counters and unsigned millisecond values use decimal strings with canonical grammar `0|[1-9][0-9]*`, checked to `u64`; clients must not convert them to JavaScript Number. Signed timestamp fields, if selected, require a separately declared signed decimal type. Small structural lengths/limits can be bounded JSON integers. Null, absent, empty bytes and unavailable payload are distinct tagged states. No silent Unicode or partition-key normalization is permitted. Standards basis: [RFC4648 §§3.5/4](https://www.rfc-editor.org/rfc/rfc4648.html#section-3.5) and [RFC8259 §§4/6](https://www.rfc-editor.org/rfc/rfc8259.html#section-6); string-u64 and strict field policies are our proposed contract.

Every individual new public mutation and whole atomic-group batch requires stable request_id AND request_scope; an independent-batch envelope has no durable outer ID/scope and every item requires both. TCP call_id is attempt correlation only and workflow correlation_id remains business lineage. HTTP has no connection-local call_id requirement. The application checks tenant + server-verified request_scope.group_id + request_scope.recovery_id + request_id with a versioned canonical decoded-intent digest. Client obtains an authorized stable scope before first submission and stores it with ID/original intent, preserving all three on every HTTP/TCP retry. Authoritative placement verifies the asserted scope at admission and immediately before consensus handoff after any queue/poll/forwarding; old/incompatible recovery rejects before proposal. The server never fills in the latest recovery, and pending work cannot transfer to a newly restored namespace.

Scope is identity KEY context, not membership authority, a route hint or a digest field. Semantic partition/workflow values remain hashed in args. Operation, command version, explicit guards, payload bytes, meaningful atomic item order and normalized semantic defaults are included. Credentials, trace/call IDs, raw HTTP bytes, advisory routing hints and per-attempt wait/deadline are excluded. Explicit scheduling time is semantic and included; server prepared time/IDs have separate committed-entry identity. V1 accepts NO client-supplied intent_digest field: the application computes the digest and compares it with retained version/intent, rejecting reuse for different input. Replies echo request_scope with durable results and not_submitted/unknown when known; they expose intent_digest normalization_version/algorithm/value and outcome_retained_until_ms where applicable. An incompatible-scope denial is this-attempt non-submission and does not settle the original outcome in its old namespace. SDK never replaces scope or creates a fresh ID automatically after unknown; starting new intent requires reconciliation/operator decision. Parent selected SHA-256 over [typed TLV normalized intent v1](intent-digest.md); that common document owns the prefix/tags/default rules, schema-registry dependency, retained-version support and future golden vectors. No adapter independently hashes raw JSON or defines a competing canonical algorithm. Float/partition type and lossless wire semantics remain case-level parity gates; a string-u64 profile does not authorize converting source float fields or treating all numeric-looking strings as numbers.

Deduplication precedes re-evaluating changed workflow guards and persists original accepted/rejected outcomes with application state. Current tenant authorization precedes outcome disclosure. Retention bounds the original-outcome promise and advertises `outcome_retained_until_ms`; after expiry clients must not assume replay is safe. Legacy no-ID lease/fence tests remain a separate compatibility surface with original guard/history no-op rules. The harness must not manufacture common request IDs to pass them.

Illustrative typed create (values and limits are proposed, not measurements):

```json
{
  "schema_version": "1",
  "tenant_id": "tenant-a",
  "request_id": "req-create-01",
  "request_scope": {"group_id": "g1", "recovery_id": "r1"},
  "operation": "workflow.create",
  "args": {
    "workflow_id": "mail/2026-10-09/17",
    "partition_key": "tenant-a",
    "workflow_type": "send_mail",
    "initial_state": "queued",
    "run_at_ms": "1791540000000",
    "payload": {"encoding": "base64", "data": "AAH/"},
    "correlation_id": "campaign-17"
  },
  "attempt": {"timeout_ms": 5000}
}
```

Illustrative committed reply:

```json
{
  "schema_version": "1",
  "request_id": "req-create-01",
  "request_scope": {"group_id": "g1", "recovery_id": "r1"},
  "outcome": "applied",
  "submission": "durable_outcome",
  "intent_digest": {"normalization_version": "1", "algorithm": "sha256", "value": "<64 lowercase hex characters>"},
  "data": {"workflow_id": "mail/2026-10-09/17", "revision": "1", "state": "queued"},
  "position": {"group_id": "g1", "recovery_id": "r1", "index": "42"},
  "outcome_retained_until_ms": "1791626400000"
}
```

The parent owns the common field names and canonical digest. Placeholder digest and timestamp are shape examples, not an actual computed vector or selected retention duration. A complete call requires Authorization and a URL tenant equal to tenant_id; the HTTP body above is identical to the TCP REQUEST JSON for the same intent.

Illustrative leased completion request:

```json
{
  "schema_version": "1",
  "tenant_id": "tenant-a",
  "operation": "workflow.complete",
  "request_id": "req-complete-17",
  "request_scope": {"group_id": "g1", "recovery_id": "r1"},
  "args": {
    "workflow_id": "mail/2026-10-09/17",
    "partition_key": "tenant-a",
    "expected_state": "running",
    "expected_revision": "8",
    "lease_token": "<opaque-secret>",
    "fence": "18446744073709551614",
    "result": {"encoding": "base64", "data": "b2s="}
  },
  "attempt": {"timeout_ms": 5000}
}
```

### Authentication and tenant scope

Proposed production profile is TLS1.3 with verified server name/trust roots; ALPN negotiates h2 or http/1.1 separately from the TCP wf-tcp/1 listener. Disable TLS early data for all public workflow requests. Authenticate bearer credentials in `Authorization: Bearer ...` or deployment-selected mTLS identity mapped by one application auth service; never put credentials in query parameters. Header bearer usage is grounded in [RFC6750 §2.1](https://www.rfc-editor.org/rfc/rfc6750.html#section-2.1); the selected credential format, audience and revocation policy are deployment gates. Never treat routing/tenant headers or a client-supplied worker ID as authority. Identity resolution supplies principal and authorized tenant/operation/scope; both adapters call the same policy. Outcome lookup and replay require current permissions even when original submitter permissions changed. Requests cannot select another principal by body field. Workflow claims additionally bind authorized worker identity; lease tokens are secrets and fence counters do not replace authorization. A parked wait rechecks expiry, revocation and scope on wake before proposal.

Proposed v1 has no cookie authentication. A future browser session boundary needs explicit origin/CSRF policy. CORS is deny by default; allow configured origins only, never wildcard with credentials. Validate HTTP authority/Host through the deployment boundary; forwarded identity and routing fields are trusted only from configured proxies. TLS to a proxy does not authenticate its arbitrary forwarded headers. Cross-tenant missing/denied records must not leak existence. Queries with broad/auto-partition scopes must still authorize every selected scope. Redact credentials, tokens, payloads and private IDs from logs as the operational policy requires.

### Replies and errors

Success follows committed application and required durable persistence, never socket receipt or leader acceptance. Proposed command success is `200` with a typed durable outcome; empty claims also have an explicit result, not `204` with missing ownership information. Query success is `200` with read metadata. No `202` asynchronous command handle is selected without an explicit durable submission protocol.

Use a common typed error enum with HTTP presentation `application/problem+json`: standard problem fields plus shared `error.code`, `request_id`, validated `request_scope` when authorized/known, `outcome`, `submission`, `retry`, structured field errors, optional position/retention/reconciliation metadata. Never infer/fill current scope after failed validation or reveal unauthorized topology. [RFC9457 §3.2](https://www.rfc-editor.org/rfc/rfc9457.html#section-3.2) allows problem-specific extensions; these particular fields and semantics are our application contract. Human detail is redacted and never parsed by clients. A deterministic rejection may carry an applied position/outcome record; transport validation/admission failures do not invent one. Use exactly the parent outcome/submission pairs: applied/durable_outcome, rejected/durable_outcome, not_submitted/not_submitted, unknown/may_have_been_submitted and read/not_applicable. Rejected/durable_outcome means a persisted deterministic rejection, not successful workflow mutation. Non-submission is evidence about THIS attempt only; it does not undo or disprove an earlier attempt with the same request ID.

| HTTP status | Typed categories / meaning |
|---|---|
| 400 | Malformed envelope, ambiguous/duplicate input, invalid encoding or bound/field shape; not submitted |
| 401 / 403 | Authentication / tenant-operation denial; not submitted by this attempt |
| 404 | Unknown route or authorized resource missing; outcome lookup uses its explicit state contract rather than conflating absence with rejection |
| 406 / 415 | Unsupported accepted representation / request media type; not submitted |
| 408 | Header/body receipt watchdog expired before proposal; not submitted by this attempt |
| 409 | Request ID reused for different intent, stale fence/revision/state, unsupported group atomicity; typed reason distinguishes cases |
| 413 | Encoded or decoded payload/body bound exceeded; not submitted |
| 422 | Recognized semantic input violates a pure domain rule; recorded rejection if submitted |
| 429 | Shared tenant/worker admission exhausted; not submitted when the server can prove that; bounded Retry-After hint |
| 501 | Known operation deferred/unsupported at this rollout; not submitted and visible in capabilities |
| 503 | No safe leader/quorum/read path or draining; not submitted only with proof, otherwise unknown |
| 504 | Attempt deadline elapsed; submission state explicit, generally unknown after submission |
| 500 | Internal/storage failure; never pretend a business rejection or empty read; may be unknown |

Unknown-outcome example:

```json
{
  "type": "urn:ferricstore:problem:outcome-unknown",
  "title": "Command outcome is unknown",
  "status": 504,
  "schema_version": "1",
  "error": {"code": "outcome_unknown"},
  "request_id": "req-complete-17",
  "request_scope": {"group_id": "g1", "recovery_id": "r1"},
  "outcome": "unknown",
  "submission": "may_have_been_submitted",
  "retry": {"action": "lookup_or_retry_same_request", "after_ms": 100},
  "reconcile": {"operation": "workflow.outcome", "request_id": "req-complete-17", "group_id": "g1", "recovery_id": "r1"}
}
```

A timeout, stream reset, partial response or disconnected socket is client-local unknown unless a validated response proves this attempt not-submitted or gives a durable outcome. An HTTP gateway's own status/body is not a trusted application outcome. A lookup itself returns read/not_applicable, with a `data.state` of applied, rejected, not_observed, expired, incompatible_recovery or unavailable; a found record nests the original retained mutation outcome/position. `not_observed` is not proof that an in-flight original cannot commit. `expired` requires retained expiry metadata proving the original guarantee expired: a missing row alone is insufficient. Without that evidence use not_observed with retention_guarantee unknown. A bounded tombstone/expiry-frontier policy and its limits must be selected at M7; after that evidence is itself removed, do not invent historical existence. Missing/expired records do not permit an automatic fresh-ID mutation. Replays beyond the advertised original-outcome window have no once-only promise. An uncommitted in-memory pending hint, if exposed, has no durability promise. Same-ID replay uses the original intent, never a new complete/fail/retry mutation to mask uncertainty. Exactly-once external effects are not promised. Query/lookup failures may carry error/status with read/not_applicable because the query has no mutation proposal; they do not settle the original mutation. The status table's submission rules apply to mutation attempts, while read freshness/unavailability remains explicit.

### Reads and watermarks

Each query requests `consistency:{"mode":"strong"|"projected","after":position}` with optional per-group minimum stable applied position. Strong workflow/ownership/outcome reads require the consensus-approved barrier and authoritative state. Projected reads return checkpoint/freshness and either wait to the supplied minimum within the attempt deadline, use an explicitly supported authoritative fallback, or fail `watermark_unavailable`; no silent downgrade. The requested consistency and actual path are returned. Projected mode is rejected for correctness-critical ownership/outcome queries rather than silently used for reconciliation.

Positions identify group and recovery namespace plus durable log index. Local projection generations and cursor versions are separate and cannot invalidate valid durable read-your-write positions after normal restart/snapshot. Different groups/recovery identities are incomparable. Cross-group queries return a vector and `snapshot_scope: "per_group"`; no global snapshot claim. Pagination cursor binds tenant, query shape/order, consistency, group/checkpoint/retention scope; tampering and incompatible/expired cursors reject, never restart silently.

Workflow detail defaults to payload metadata, preserving lazy hydration. Explicit include/value queries return tagged `present`, `omitted`, `absent` or `unavailable` plus metadata and decoded-byte budget. A missing durable payload is not an empty base64 string. History ranges/reverse/filters, exact cardinality/order and hidden internal fields remain parity obligations.

Illustrative read after a write:

```json
{
  "schema_version": "1",
  "tenant_id": "tenant-a",
  "operation": "workflow.get",
  "args": {"workflow_id": "mail/2026-10-09/17", "partition_key": "tenant-a", "include_values": false},
  "consistency": {"mode": "strong", "after": {"group_id": "g1", "recovery_id": "r1", "index": "42"}},
  "attempt": {"timeout_ms": 5000}
}
```

```json
{
  "schema_version": "1",
  "outcome": "read",
  "submission": "not_applicable",
  "data": {"workflow_id": "mail/2026-10-09/17", "revision": "1", "state": "queued", "payload": {"state": "omitted", "size_bytes": "3"}},
  "consistency": {"mode": "strong", "position": {"group_id": "g1", "recovery_id": "r1", "index": "42"}, "snapshot_scope": "per_group"}
}
```

### Batches and atomicity

Require explicit mode: `independent` or `atomic_group`. Independent batches return caller-ordered per-item applied/rejected/unknown/not_submitted results using the shared submission states. Each item has its own stable request ID/scope/digest; NO durable outer request ID or request_scope is accepted. Optional batch attempt correlation is transport context only. There is no durable batch orchestrator or global outcome lookup. Already processed items are not rolled back if another item fails. Retries reconcile individual outcomes under each original scope. A lost whole response makes each unobserved item potentially unknown; an explicit not_submitted item applies only to that item's current attempt. A pre-dispatch invalid whole envelope submits no items. Authorization/admission changes during independent dispatch can yield mixed per-item outcomes without retroactively revoking committed members.

Atomic-group batches use one outer durable request ID and required request_scope for the ordered whole intent and one Raft-group transaction. Server-authoritative placement verifies every touched workflow/partition and parent/child record belongs to that requested group/recovery; reject cross-group or incompatible recovery before proposing. Validate all items before any mutation, including terminal hooks/history/outcomes. Domain rejection records whole-group rejection; timeout means whole-group outcome unknown, never a fabricated per-item committed prefix. Reply identifies scope and one applied position. Atomicity does not span an HTTP connection, separate calls or multiple groups. Bounds include item count, decoded bytes, touched records and application work, not just encoded request size.

### Claim waiting, deadlines, cancellation and drain

`workflow.claim_due` may include an attempt-only bounded `attempt.wait_ms`, capped by remaining attempt budget and advertised wait capability. HTTP/TCP advertise the same supported modes at a rollout; a disabled wait capability rejects before proposal. Notifications/timers are eligibility hints; each actual claim is committed and selected from authoritative lane-head indexes. Before parking a replay, consult retained outcome/deduplication through the application so an already-completed ID cannot wait for another lease. Register/check/wake/recheck must close missed-wakeup races. Waiter budgets are shared by TCP/HTTP and bounded by tenant, worker, node and key footprint; cap broad scopes atomically. Do not scan every waiter or every FIFO follower on the hot path. Hints may coalesce but may not strand ready work or cross tenant/scope.

Only one actual claim proposal completes one request ID. If it commits empty after a contention race, that empty outcome is final for that ID; continued polling uses a fresh claim identity. While waiting with no proposal, disconnect/cancel removes local waiter/timers. A waiting deadline can return a provably not_submitted/not_submitted empty wait result; it is not a durable claim outcome and says nothing about another concurrent attempt. If submission races cancellation/timeout, return unknown and reconcile SAME identity. Lease expiry is a committed domain-time rule, not the HTTP timeout or local wait clock. Claim reply includes lease token, fencing/recovery identity, durable deadline, running and run_state. Worker capacity includes submitted-but-unknown claims. A replayed retained claim is historical evidence, not current ownership: before resuming it, require a strong check of current worker/lease/fence/recovery identity and expiration or equivalent current-authority evidence. A check cannot prevent a later cancellation race; state guards remain authoritative for subsequent commands and external receivers still need effect idempotency/fencing. Never handle an already-expired/superseded replayed claim merely because its original applied reply exists.

Adapter parsing/header/body watchdogs bound slow clients. The local monotonic attempt deadline starts on bounded header acceptance and includes body/authentication/admission/routing/apply/persistence/delivery; each watchdog is further bounded by remaining time. A timeout decoded from the body applies to that original start, not decode completion; already-expired requests cannot propose. Partial headers have an assembly watchdog before header acceptance; handshake has a separate watchdog. Dropping a handler future, HTTP/2 reset or connection close cannot revoke a committed/potentially committed command. Workflow cancellation is an explicit authorized workflow.cancel command with its own ID/guards. Shutdown refuses new ordinary/claim admission and cancels unsubmitted claim waiters, but bounded authorized maintenance/reconciliation for existing ownership may use the shared reserve until full stop. Let submitted commands/replies drain within configured bounds and preserve unknown outcomes for reconciliation. Worker shutdown stops polling first, drains/heartbeats owned work, and applies a selected domain release/retry policy only with valid ownership; disconnect itself does not release. Exact lifecycle phases are owned by the shared conformance design.

### Routing and retries

Prefer one trusted HTTPS cluster origin with server-side application routing. Redirects are optional, never a correctness assumption. A provably pre-submission leader referral can use 307 with a validated HTTPS Location and typed not_submitted/not_submitted routing body; 308 is unsuitable for changing leadership and 301/302/303 must not rewrite command POST intent. Method preservation for 307 is specified in [RFC9110 §15.4.8](https://www.rfc-editor.org/rfc/rfc9110.html#section-15.4.8); trusted-target and submission requirements are our policy. A referral after possible submission is unknown, not proof the target should re-execute with a new ID. Automatic blind retry of POST is not established by HTTP method semantics; request-ID replay is the explicit application protocol.

Clients disable automatic redirects and permit only configured trusted cluster origins/certificate identities, bounded hops, no TLS downgrade, no credential forwarding to arbitrary hosts and no body replay until redirect policy validates the target. Preserve request ID AND request_scope, normalized digest and exact semantic command across a TCP-to-HTTP or HTTP-to-TCP retry. Route hints carry no authority; placement/group/recovery compatibility is rechecked without rewriting scope. Reads and explicitly not-submitted attempts can retry with bounded jitter; potentially submitted commands reconcile/replay SAME identity within retention. Retry-After is a scheduling hint, not quorum/commit evidence. Gateway timeout configuration must permit the advertised long-poll duration plus request/reply overhead.

### Effective HTTP resource profile

All numbers are unvalidated proposed initial policy. The [shared operations design](operations-and-conformance.md) owns node/tenant/group resources; the [parent common contract](../transport-design.md) owns the public profile. Effective limits are the minimum of shared/node, authenticated tenant, operation, HTTP edge and selected client receive limits. HTTP and TCP consume the same backend allowance on a node. Local caps do not establish a cluster-wide tenant entitlement.

| HTTP edge or shared resource | Proposed limit / interpretation |
|---|---|
| Header block / field count / request-target | 16 KiB / 64 / 8 KiB; native HTTP/TLS parser and HTTP2 decompression/read-ahead buffers require separate accounting |
| Encoded JSON request and ordinary serialized reply | 1 MiB each, including envelope/base64; decoded inline command also <=1 MiB and all temporary capacity is charged |
| Individual / aggregate decoded opaque values per call | 256 KiB / 512 KiB, matching TCP; smaller serialized envelope/receive limits bind first |
| JSON nesting / total fields and collection elements | 16 / 4,096; bounded structural preflight before allocating typed strings/collections/base64 |
| Active / ordinary queued / unresolved data requests per connection | 16 / 8 / 24; unresolved includes active, queued and parked requests, never 24 additional queued calls |
| Resident ingress / egress ceiling per connection | 4 MiB / 4 MiB, lazily acquired within the shared pools; no preallocation entitlement |
| Fixed error/control allowance | 16 KiB per connection, lazily charged plus separately bounded node control/TLS/header overhead; no promise to write through a blocked socket |
| Parked claim waiters | 128/node, 64/group, 16/tenant, 8/worker, 8/connection, <=16 registered scope keys/waiter; aggregate pending<=24 still applies |
| Parked metadata / wake work | System's 8 MiB slice inside shared request-state pool, <=8 KiB/waiter and <=256 bytes/scope key; <=8 wake tasks/node, <=32 ready waiters/batch, one coalesced token/waiter |
| TLS/authentication / header receipt / absolute body assembly watchdog | 5 s / 5 s / 5 s; body/auth work also bounded by remaining monotonic attempt time |
| Attempt default / maximum | 5 s / 30 s, including receipt through delivery; a caller timeout can reduce this |
| Response progress watchdog / absolute write deadline | min(5 s, remaining attempt); no new 30-second delivery allowance after apply |
| Graceful drain | 30 s proposed node budget; submitted ownership follows the shared durable shutdown contract |

Counts are upper bounds, not promised capacity. For example, a 64 MiB shared response partition cannot reserve 256 simultaneous 1 MiB replies; each phase uses the tighter atomic count+byte+work admission. Ordinary queued work (<=10 ms) owns bounded input/state/queue resources only; fair dispatch atomically acquires active execution/cost/worst-case output before proposal. Parked waiters use their finite independent ledger, also without active/output permits; wake reauthorizes and reacquires full submission admission. Transferred buffers keep one accounting owner, while physically overlapping copies count separately. No unbounded tasks may wait for any phase's permit. The maintenance allowance is a slice of total resources, not another unaccounted pool. Do not pin 1 MiB output for each 30-second waiter.

Reject oversized declared Content-Length before body acquisition; for unknown/chunked lengths acquire byte permits incrementally before buffer growth and stop at the encoded cap. Early rejection closes HTTP1 if unread framing cannot be safely bounded/drained; HTTP2 resets the affected stream under bounded connection resources. Use the maintained HTTP stack's parser and explicit limits, not a custom request-smuggling parser. Malformed/duplicate Content-Length, conflicting transfer framing and invalid authority are reject/close conformance cases. Request Content-Encoding other than identity is initially unsupported (415): enabling decompression later requires post-expansion reservations and a separate bounded profile. No body/extractor limit by itself proves these parser/TLS/aggregate bounds.

Reserve worst-case COMPLETE serialized mutation outcome under minimum(node/per-call/client-receive cap) before proposal, including JSON/base64/history metadata overhead. Indivisible incompatible mutation rejects before submission; no commit-then-truncate result. Claims choose a supported bounded count/hydration mode, retaining exact included source cardinality and metadata. If a source case needs a larger shape, select a reviewed case-specific profile or report incomplete parity; never rewrite its assertion to fit a smaller cap. Queries paginate under an explicit cursor contract and never silently omit asserted data.

HTTP2 streams and HTTP1 request/pipeline order grant no application commit order. HTTP reply framing order is distinct from mutation order. Client causal sequences wait for an outcome and carry guards/positions; ordered atomic batches are explicit. TLS session/ticket-resumption stores and verifier/client-auth policies are isolated between client HTTP, client TCP and Raft/admin identities; a reused store must not bypass a different audience or auth policy. This is an accepted proposed deployment requirement, not a measured TLS integration guarantee.

### Current library evidence and remaining gates

Primary documentation was inspected on 2026-10-09 in a bounded pass. Observed current pages identified Axum0.8.9, Tower0.5.3, rustls0.23.45 and reqwest0.13.5. These are evidence-page versions, not selected dependencies, security clearances or MSRV recommendations. Pin reviewed releases/features/transitives only at the future adapter gate.

| Candidate / primary evidence | Observed documented API behavior | Proposed use and required validation |
|---|---|---|
| [Axum DefaultBodyLimit](https://docs.rs/axum/0.8.9/axum/extract/struct.DefaultBodyLimit.html), [Serve](https://docs.rs/axum/0.8.9/axum/serve/struct.Serve.html) | DefaultBodyLimit is extractor-local; direct body consumption can bypass it. Json/Bytes use the documented 2 MB default. Serve offers with_graceful_shutdown and HTTP1/HTTP2 feature support. | Set an explicit smaller common cap and globally limited body path; map extractor rejections to the typed problem envelope. Verify HTTP/TLS accept integration, header/stream/read-ahead limits and graceful signal behavior. Graceful shutdown alone does not prove submitted commands or buffers drained. |
| [tower-http RequestBodyLimitLayer](https://docs.rs/tower-http/latest/tower_http/limit/struct.RequestBodyLimitLayer.html), linked from Axum documentation | Layer configures a request-body cap across body consumers; this complements extractor-local limits. | Candidate effect-only dependency; validate feature/release and errors. It does not reserve decoded/base64/aggregate memory or limit native header/TLS buffers. |
| [Tower ServiceBuilder](https://docs.rs/tower/0.5.3/tower/struct.ServiceBuilder.html) | Layer order changes buffer/concurrency behavior; buffer-before-limit can admit queued work in addition to inner concurrency. Concurrency counts response-future lifetime; load_shed rejects lack of readiness and timeout bounds a future's response wait. | Explicit reviewed middleware order and bounded/no buffer for mutations. A Tower permit cannot stand in for shared submission-lifetime ownership after timeout/disconnect; supervised application operation owns that permit. Convert layer errors with known submission state, never generic timeout => rejected. |
| [rustls overview](https://docs.rs/rustls/0.23.45/rustls/), [protocol features](https://docs.rs/rustls/0.23.45/rustls/manual/_04_features/index.html) | TLS1.2/TLS1.3 and ALPN are documented; crypto provider is explicit/customizable, with aws-lc-rs default and ring alternative features. | Select TLS1.3 production config, verified identity, no early data and separate auth/resumption policies. Audit selected provider/target/transitive code; a safe public API does not imply all dependencies contain no unsafe. HTTP TLS listener wiring is a separate spike. |
| [reqwest ClientBuilder](https://docs.rs/reqwest/0.13.5/reqwest/struct.ClientBuilder.html) | Default redirect policy follows up to ten; total timeout defaults to none and includes body completion; read_timeout resets on each successful read. Builder exposes redirect, retry, https_only, tls_version_min and tls_backend_rustls. | Reuse a bounded client/pool; disable automatic redirects, configure total/connect/read and response-byte budgets, verify cert/name, select rustls explicitly and review built-in retry policy before mutation use. Application replay must preserve original ID/digest within retention. No client timeout proves non-submission. |

These facts support using existing safe APIs; they do not prove bounded RSS, p99, durable Raft semantics or safe automatic workflow retries. No dependency/tool was installed. No custom HTTP/TLS/serialization parser or first-party unsafe optimization is justified by this design.

### Required future HTTP conformance

Preserve every included original workflow assertion and source identity through the selected compatibility surface. Adapter additions supplement them: split/trickled headers/bodies, base64/u64 extremes and absent-vs-zero, duplicate/unknown fields, malformed framing/authority, encoded/decoded/structural boundaries, shared HTTP+TCP quotas, slow HTTP2 streams/readers, partial response/stream reset at acknowledged submission/apply hooks, parked-wait expiry/wakeup/cancellation, current auth on replay, routing credential leakage/downgrade, cursor lag/restore incompatibility, and drain maintenance. Verify one final response per target operation; a transport cancellation receipt is not a durable outcome. Byte permits must follow retained capacity and submitted task ownership until completion/explicit failed-state transfer. Cross-transport digest/replay/conflict, replayed-claim stale ownership and required request_scope cases are mandatory: missing/mismatched scope rejects, cross-group atomic rejects without prefix, old-scope retry after disaster restore cannot enter the new namespace, forwarding/SDK journal preserves original scope, queue/wake revalidation prevents scope transfer, and no-ID legacy cases remain untouched.

All conformance, architecture, source collection/porting and load/fault tests are future gates. No tests were implemented or run. The small-healthy-workload latency target in the system design is an unvalidated goal, not an HTTP guarantee; report offered/rejected/unknown traffic and client scheduling delay alongside successful p99. Raft/disk stalls, failover and external handler time have separate measured envelopes.

### Review coordination

Direct `send_input` is not exposed in the inspected tool inventory. Communication uses [the owned review file](../reviews/transport-http-review.md) and parent relay. Both peer designs, both peer review files, current parent transport contract, architecture and ADR were actually read. The review file records individual responses/resolutions and remaining gates; direct messaging or peer endorsement is never inferred.
