# ADR-038: The HTTP API and the console

Status: accepted (2026-12-18). Solo decision on the user's request ("lets
do the http and console"); no independent review is claimed. It replaces
the HTTP design proposed on 9 Oct 2026 (`docs/transports/http.md`), which
predates the node's shape (ADR-011) and was never built. Amended by
[ADR-062](062-temporary-logins.md) (30 Dec 2026): a claim stops waiting when its user ends.

Built in four steps, all landed: the shared command runner and the
opcode table (no change in behaviour), the listener, the console's pages,
and the console's actions. `docs/transports/http.md` describes the
listener and the console as built.

## Context

The node speaks one protocol, FSNP on a TCP port. A caller that cannot
hold a socket open (a function, a browser, a shell script) has no way in,
and there is no page to look at Flows with.

FerricStore already has an HTTP protocol. The Elixir server's HTTP app
(`apps/ferricstore_http`, called `ferricstore-http` here and read at server
v0.12.18, the image the SDKs test against) serves `POST /v1/commands`, and
all five SDKs carry an HTTP transport for it: one ordered batch of commands in, one result per
command out, as JSON (`ferricstore-json-v1`, or the older plain form) or
MessagePack (`ferricstore-msgpack-v1`), with HTTP Basic credentials
checked against the ACL users. The Python SDK's HTTP integration script
runs its integration tests through that route.

## Decision

### The protocol is the existing one

The node serves `POST /v1/commands` as `ferricstore-http` does, so an SDK
pointed at `http://` or `https://` needs no change:

- **Formats.** `Content-Type: application/vnd.ferricstore.commands+msgpack`
  is MessagePack; anything else is JSON. The answer, errors included,
  comes back in the request's format. Three envelopes: `ferricstore-json-v1`
  (every binary is `{"$ferricstore_bytes": "<base64>"}`, every map is
  `{"$ferricstore_map": [[key, value], ...]}`), `ferricstore-msgpack-v1`,
  and the plain `{"commands": [["PING"]]}`. No new format.
- **Commands.** A command is a list (its name, then its arguments), which
  runs as `COMMAND_EXEC` runs it on the native port, or a descriptor of
  exactly `command`, `opcode` and `payload`, which runs as that opcode's
  typed-map frame does. The payload is the options map, not frame bytes;
  the compact codecs stay on the native port.
- **Order.** The whole batch is checked before any of it runs. Commands
  then run one after another, each after the one before it answered, as
  the Elixir gateway runs them. A failed command answers in its place and
  the rest still run.
- **Stateless.** `AUTH`, `CLIENT`, `HELLO`, `QUIT`, `SELECT`, the
  subscribe commands and the transaction commands are refused before the
  batch runs (`unsupported_command`). `FLOW.COMPLETE_AND_CLAIM` and the
  push opcodes (ADR-036, ADR-037) have compact frames only, so a
  descriptor naming one answers an error in its place.
- **Waiting claims.** `FLOW.CLAIM_DUE ... BLOCK` waits as on the native
  port. The wait ends when the request's deadline passes, the client goes
  or the listener stops, and the claim then answers what it has, as a
  waiting claim on a closed connection does.
- **Deadline.** A request has its time from the moment it is admitted. A
  command that would start after it answers `deadline_exceeded` in its
  place, as the Elixir gateway answers it, and does not run; one that
  started is waited for, since its change may already be durable.
- **Sign-in.** Every request carries `Authorization: Basic`, the ACL user
  and its password (ADR-030); without it the answer is 401, also on a node
  whose `default` user has no password (`-u default:` signs in there).
  Attempts are limited by client address and user in the one limiter the
  node keeps for both ports (below).
- **Errors.** The fixed codes and statuses of `ferricstore-http`: 400
  (`malformed_json`, `malformed_msgpack`, `malformed_envelope`,
  `malformed_binary_envelope`, `malformed_command`, `unsupported_command`),
  401 (`unauthenticated`), 405, 408 (`request_timeout`), 413
  (`body_too_large`, `too_many_commands`), 429 (`rate_limited`), 503
  (`authentication_unavailable`, `server_overloaded`) and 500
  (`internal_error`), each with `Cache-Control: no-store`. A command's own
  failure is the error map the native port sends for it (`code`,
  `message`, `retryable`, `safe_to_retry`, `retry_after_ms`, and a query's
  `detail`, `hint`, `position` and `context`), bounded as
  `ferricstore-http` bounds it.

`GET /health` and `GET /ready` answer on the same port, as they do there.
The plain JSON envelope cannot carry a value that is not UTF-8: such a
result answers `binary_reply` in its place, with Elixir's message, and the
rest of the batch answers as it ran.

Left out: the invocation routes and the runner that calls `http_endpoint`
targets (they need stored definitions), `/metrics`, request batching
across connections, and the trusted `x-ferricstore-*` identity headers.

### What differs from `ferricstore-http`, and why

- **A member that does not lead answers `reroute`** for the commands it
  cannot run, as it does on the native port; Elixir forwards them. An HTTP
  client has no slot table, so `GET /leader` answers 200 on the member
  that leads (and on a node on its own) and 503 elsewhere: a balancer
  that checks it sends requests to the leader. It does so from the moment the
  member takes commands: one just elected first applies what was decided before
  it, and answered 200 meanwhile until 24 Dec 2026, refusing what it was sent.
- **A request from another site is refused** (403 `forbidden`) when its
  `Origin` names another host than its `Host`. A browser sends cached
  Basic credentials with a cross-site form post, and a JSON body passes as
  `text/plain`; SDKs send no `Origin`. No CORS header is ever sent.
- **A page under a name the listener was not told is refused** (403
  `forbidden`) by a listener without TLS. The owner of a name can point
  it at the listener (DNS rebinding), and the browser then sends that
  name as both `Origin` and `Host`, as it does for the console; on a node
  whose `default` user has no password such a page would need nothing
  more. A request that carries `Origin` is taken only when its `Host` is
  an address, `localhost`, or a name in `FERRICSTORE_HTTP_ALLOWED_HOSTS`.
  With TLS the certificate has named the listener, and requests without
  `Origin` (SDKs, scripts) are not asked. Vite's `allowedHosts` and
  Geth's `--http.vhosts` are the same rule.
- **A request line or header block past the parser's limits** (100
  headers, 64 KiB of head) answers 414 or 431 with an empty body, where
  `ferricstore-http` names a code and reads four settings for the sizes.
- **The probes** take `GET` and `HEAD` only, answer `Cache-Control:
  no-store`, and are answered by a node at its limit of running batches.
  An unknown path answers 404 with a JSON `not_found`.
- **A kept session** is keyed by the credentials alone, where Elixir adds
  the client's address, and is checked against the node's users on every
  request (below).
- **A failed command's error object** always carries `retry_after_ms`, as
  the native port's error map does.
- **An answer a client does not read** is given up after the idle time
  (`FERRICSTORE_HTTP_IDLE_TIMEOUT_MS`) and its connection closed; hyper
  bounds how long a request's head may take, not how long an answer may
  wait.
- **A reply that would take the answer past the native response limit**
  (`FERRICSTORE_NATIVE_MAX_RESPONSE_BYTES`, 64 MiB) answers an error in its
  place.
- **Protected mode and required TLS** (ADR-028, ADR-030) hold here too: a
  client on another host is refused while no user has a password, and
  when TLS is required and the HTTP listener has none.

### HTTP/1.1 first

The listener serves HTTP/1.1 with keep-alive. `ferricstore-http` does the
same by default and keeps HTTP/2 an opt-in switch for deployments that
measured a gain; functions, ingresses and balancers all speak 1.1.
HTTP/2 is one hyper feature and an ALPN entry away, not built here.

### Libraries

- **hyper 1.13.0** (features `http1`, `server`) parses and writes
  HTTP/1.1, and **hyper-util 0.1.21** (`http1`, `server-graceful`,
  `tokio`) gives it Tokio's sockets and timers and a clean stop. `library-decisions.md`
  named Axum and Tower; they add a router, extractors and about twenty
  crates for a table of seven fixed paths whose error bodies the protocol
  fixes byte for byte, so the adapter routes by hand. Request parsing is
  not written by hand: request smuggling, chunked bodies and slow clients
  are hyper's audited ground, and HTTP/2 later needs it anyway. hyper
  1.13.1 (7 Dec) and hyper-util 0.1.22 (9 Dec) are under two weeks old
  (ADR-028's rule); 1.13.1 fixes the order of a `100 Continue` behind a
  buffered pipelined answer and is the next bump.
- **serde_json 1.0.157** (`float_roundtrip`, so a float reads back
  exactly) reads request JSON into a value tree, as
  `library-decisions.md` chose; it was a test-only dependency before and
  is pinned by RUSTSEC-2026-0649/0650. Answers are written by hand
  straight from the node's terms. With serde_json in the node's graph an
  untyped `[]` compared with bytes no longer infers its type
  (`u8: PartialEq<serde_json::Value>`), so five test assertions name it
  (`[0_u8; 0]`).
- **MessagePack and base64 are written by hand**: the eleven value kinds
  the envelopes use, bounded in depth and length, with no extension
  types. The workspace had no crate for either. A map's keys are strings
  or binaries, an integer fits 64 signed bits, and a value nests no deeper
  than a native frame lets it (32 levels for a descriptor's payload, 30
  for a text command's argument).
- Seven crates join the lock: hyper, hyper-util, http, http-body,
  httparse, httpdate and atomic-waker, all MIT or Apache-2.0.
- **Tokio's `test-util`** is a feature of `wf-api-http`'s dev-dependency
  only. The guard that gives up a write its client does not read is a
  timer, and its unit tests run on a paused clock, where time moves only
  when every task waits: a slow machine cannot fail them. The first gate
  run of the listener failed on macOS on such a test with a 40 ms margin
  on the real clock. The integration tests that must use the real clock
  hold a read open and release it themselves, or leave a second of
  margin.

### One command runner for both transports

The text command runner (`COMMAND_EXEC`: the ACL check, `ACL`, `PING`,
`FERRICSTORE.CAPABILITIES`, the member role commands, the Flow commands
and waiting claims) moves from `wf-api-tcp` to
`wf_application::commands::gateway`, beside a runner for typed option
maps and the error map of a failed command as a term. Both adapters call
it; `wf-api-tcp` keeps its frames, codecs and compact paths. The opcode
table moves to `wf_wire::operation`, where both adapters read it. The
clock stays at the edge: the gateway takes the time from its caller.

### Sign-in costs one hash, once

A sign-in checks a PBKDF2 hash on the password thread (ADR-030), which
the native port pays once a connection and HTTP would pay every request.
The adapter keeps signed-in sessions by an HMAC-SHA256 of the credentials
under a key made at start (never the credentials), for
`FERRICSTORE_HTTP_AUTH_CACHE_TTL_MS` (5 minutes) and at most
`FERRICSTORE_HTTP_AUTH_CACHE_MAX_ENTRIES` (10,000), `ferricstore-http`'s
defaults. A kept session is used only while the node says it still holds
(`AccessService::current`: the user unchanged, not removed, not expired),
so a changed password or rule takes effect on the next request. Requests
that arrive together with the same credentials share one check and count
as one attempt.

### Sign-ins are bounded (review of 18 Dec 2026)

A full review of the listener found that a client without a password
could cost the node more than a request should, in the ways below. This
amends ADR-030 where it touches the limiter both ports use:

- **What the limiter keeps.** It kept each user name a client sent, with
  no bound inside a window: 3,000 failed sign-ins with 47 KB names held
  183 MB. It keeps a 64-bit digest of the name under a key made at start
  (`RandomState`), and at most 10,000 windows: at that count ended windows
  go first, then the older half. A forgotten window gives its address and
  user ten attempts again, which is the cost of a bound.
- **One limiter.** Each adapter made its own, so a user had ten attempts
  a minute through each port. The node owns one
  (`AccessService::attempts`) and both adapters count in it.
- **Checks that wait.** A check outlasts a client that hangs up, and
  nothing bounded how many waited for the password threads: 6,000 sign-ins
  sent and dropped in 3.3 s left a sign-in from another address waiting
  46 s, past its request's time. The password threads take at most 4,096
  waiting checks, or 8 MiB of their passwords, from every port (past
  that: 503 `authentication_unavailable` here, `ERR too many
  authentication attempts; retry after 1000 ms` on the native port), and
  the HTTP adapter lets one client address have 64 sign-ins under way
  (past that: 429, `retry-after: 1`). An address's place is given back
  before its answer is told, so a client at the limit can send its next
  at once.
- **An unchecked sign-in is not an attempt.** One the node could not
  check, or told to come back, said nothing about the password; both
  adapters take the attempt back, so an overload locks nobody out.
- **The wait is within the request's time.** A sign-in waited for the
  password threads without end, its request holding a place among the
  running batches. Past the request's time it answers 503
  `authentication_unavailable`, as `ferricstore-http`'s cache does at its
  fetch timeout; the check itself still runs and counts.

Before v0.2.12 (review of 23 Dec 2026), two ways a kept session or a
check under way let an address try passwords past its attempts are closed:

- **An address out of attempts is refused before its credentials are looked
  up.** A session kept for alice, whoever signed in, answered any address
  that sent her password, also one refused for its attempts: it could go on
  guessing, and was told when it was right. The cost is that such an address
  is refused for that user until its window ends (at most a minute) though
  its own session is kept, so one client that sends a wrong password again
  and again keeps the others behind its address out as that user.
- **Requests share a check only with others from their address.** One could
  join a check another address had under way and hear its answer without an
  attempt, and an address at its limit gave the others its 429. The cost is
  a check for each address, where one served all, when a session's time ends
  and several addresses ask before it is kept again.

A `MessagePack` body is read up to 100,000 values, and past that while they
take three bytes each on average, as those of any batch do: 1 MiB of empty
values took 32 MiB once read.

Not changed: attempts are counted for an address and user together, so
one address is not slowed by trying many user names. Elixir counts an
address and a user each on its own. That is a change of policy on the
native port as well, with a cost (one client can use up the attempts of
everyone behind its address), and is left for the user to decide.

### Settings

The Elixir server's names and defaults, each with a flag, off by default
and bound to `127.0.0.1`: `FERRICSTORE_HTTP_ENABLED`, `_HTTP_BIND`,
`_HTTP_PORT` (8080), `_HTTP_MAX_BODY_BYTES` (1 MiB),
`_HTTP_MAX_BATCH_COMMANDS` (1,000), `_HTTP_REQUEST_TIMEOUT_MS` (30 s),
`_HTTP_MAX_CONNECTIONS` (1,024), `_HTTP_MAX_IN_FLIGHT_REQUESTS` (1,024),
`_HTTP_IDLE_TIMEOUT_MS` (60 s), `_HTTP_HEADER_TIMEOUT_MS` (5 s, which also
bounds the wait for a kept-alive connection's next request, as Cowboy's
`request_timeout` does there), `_HTTP_MAX_KEEPALIVE_REQUESTS` (1,000), the
auth cache's three, and `_HTTP_TLS_ENABLED` with `_HTTP_TLS_CERT_FILE` and
`_HTTP_TLS_KEY_FILE` (rustls, as ADR-028). TLS asked for in part refuses to
start: the switch without both files, or a file without the switch; an
explicit `false` ignores the files. One setting is the node's own:
`FERRICSTORE_HTTP_ALLOWED_HOSTS`, the host names a browser's page may
reach a listener without TLS under (above); an entry with a port, a
scheme or a pattern refuses to start. The largest answer is the native
port's response limit. Elixir's other HTTP settings (the header sizes, the
acceptor count, HTTP/2, metrics, batching and the invocation runner) are
not read, and the node names them at start as it names every setting it
does not read.

The node prints ` http_port=<port>` on its `READY` line. A stopping node
(ADR-033) takes no new HTTP connection, ends the waiting claims, and lets
the requests in flight finish within the grace.

### The console

`FERRICSTORE_HTTP_CONSOLE_ENABLED` (off by default, and like the
listener's other settings not read while the listener is off) serves a
console at `/console` from the same listener: static HTML, CSS and
JavaScript built into the binary, with no build step and no third-party
script. It calls `POST /v1/commands` and the two probes and nothing else,
so it can do exactly what its signed-in ACL user may do and adds no
stored state and no second API.

- **Sign-in is the console's own form.** It keeps the user and password
  in the page's memory and sends them as `Authorization: Basic` with
  `credentials: "omit"`, so the browser neither stores them nor attaches
  them to another site's request. Reloading the page signs out. A request
  the node answers with 200 has signed in, even when the answer is that
  this user may not run `ACL WHOAMI` (the console then shows the name as
  typed); a 401 later, after a changed password, returns to the form.
- **Pages.** An overview (counts of the Flow types a person watches, and
  what governance and the schedules hold), a query box (FQL with its
  parameters; records by the page, a count, or the answer as it came),
  one Flow (its record, its payload, result and error, and its history
  with what each event changed), the schedules in every state, and
  governance (approvals, budgets, limits, circuits). What the user may
  not read is said in its place and the rest is shown.
- **No list of Flow types.** The node has no command that lists them and
  this decision adds none. The overview counts the types and partitions
  a person names and keeps that list in the browser (`localStorage`,
  `ferricstore.console.watch`), the one thing the console stores. Counts
  are of a type in a partition, as `FLOW.INFO` gives them.
- **Paging is the query's own.** The next page runs the same query with a
  `CURSOR` clause after its `LIMIT` and the cursor the last page gave; a
  query that names its cursor keeps the name.
- **Typed commands go by the node's table.** `/console/operations.json`
  is every typed command's opcode, written from `wf_wire::operation`; the
  page carries no table of its own to fall behind.
- **Actions**, each one command the user could send by hand: signal and
  cancel a Flow, retry one that failed or was cancelled, rewind a Flow to
  an event of its history, fork it from one, pause and resume a schedule,
  approve and reject an approval. Each asks first: the question says what
  will happen and shows the command as it will be sent, and nothing goes
  to the node before the answer is yes. The node's answer is then shown
  over the page read again.
- **An action names what the page saw.** A cancel carries the Flow's
  fence and, for a Flow a worker holds, that worker's lease, as the node
  asks of whoever cancels; a rewind carries `EXPECT_STATE` and a signal
  that moves the Flow carries `IF_STATE`. A command made from a page that
  is out of date is refused by the node and applied to nothing. The
  console does not read the Flow again behind the person's back and send
  the fresher fence: what was confirmed is what was shown.
- **Retry is a rewind.** `FLOW.RETRY` is a worker's command and needs
  the lease of the Flow it retries. An operator's retry of a Flow that
  ended is `FLOW.REWIND` to the newest event at which the Flow waited (a
  state that is neither `running` nor an end); the question names that
  event. The console offers a rewind and a fork only where the node takes
  them (`rewind.rs`, `fork.rs`): not to a claim, not for a Flow a worker
  holds or one with a parent or children, and no fork of a fork.
- **Who approved is who is signed in.** An approval is decided with
  `approver` set to the signed-in user's name and no field to type
  another, so the name the node keeps is one the node checked.
- **A change that got no answer is not called undone.** When the request
  left and no answer came, or the one that came does not say (the node's
  `internal_error`, a server error that is not the node's refusal, as a
  proxy's 502, an answer that cannot be read, or `ERR flow store
  unavailable` for the command), the question says the change may have
  been made. A second yes must then not do the thing twice. A cancel, a
  decision and a pause are their own guard (the fence or the status no
  longer match). So is a rewind by its expected state, except one to an
  event of the state the Flow is already in, where a second restores the
  same event again. A fork makes only the runs that are missing. A
  signal has no such guard, so the console sends it with `IDEMPOTENCY`,
  a random key the question keeps for what was typed: the same answer
  confirmed again is the same command, which the node takes once. The
  key is the node's existing option and is kept on the Flow as any
  client's is.
- **A refusal is shown in the node's words**, with a note to read the
  page again when the words are those of a stale fence, lease or state.
- **Headers.** Every file carries `Content-Security-Policy: default-src
  'none'; script-src 'self'; style-src 'self'; connect-src 'self';
  img-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors
  'none'`, `X-Frame-Options: DENY`, `X-Content-Type-Options: nosniff`,
  `Referrer-Policy: no-referrer`, `Cross-Origin-Opener-Policy` and
  `Cross-Origin-Resource-Policy: same-origin`, and `Cache-Control:
  no-cache`, so a new binary's files are fetched again.
- **Nothing the node holds is read as markup.** The page builds every
  element through one function that sets text and a short list of
  attributes: no `innerHTML`, no inline handler or style, and a link
  leads only to an address inside the console. An id, a payload or an
  error that holds markup is shown as its characters.
- **Embedding.** The files live beside their module
  (`crates/wf-api-http/src/console/assets/`) and are included with
  `include_str!` in one module, `wf_api_http::console::assets`.
  `include_str!` is a production macro only in the modules
  `architecture/policy.toml` lists under `embedded_file_modules`, and
  only with a literal path under that module's own directory; the
  architecture check refuses it anywhere else.
- **Tests without a browser.** The scripts are ES modules (`.mjs`), so
  Node.js runs the files the browser runs: `node --test`, Node's own
  runner with nothing installed beside it, runs them against a small
  hand-written document as a step of `scripts/check.sh`. Node.js 22 or
  newer becomes a check tool, as Python is; no part of it reaches the
  binary. The listener's tests walk every file the page names and hold
  the headers.

## Consequences

- A batch's commands wait for one another. A hundred writes in one
  request take a hundred commits one after another, where a native
  pipeline sends them together; bulk work belongs in the `_MANY`
  commands, as with `ferricstore-http`. Running independent commands
  together is left for a measured need.
- JSON costs base64 for every binary (a third more bytes) and a value
  tree per request; MessagePack carries bytes as they are.
- Basic credentials cross the wire on every request. Off the loopback
  address the listener needs its TLS switch or a TLS-ending proxy.
- The plain JSON envelope cannot carry a value that is not UTF-8; such a
  result is an error in its place (`binary_reply`), as with
  `ferricstore-http`. SDKs send `ferricstore-json-v1`.
- A connection's next request is read only once the one before it has
  answered, so a client that pipelines is held back by its socket and the
  node buffers nothing behind a request in progress (the failure Cowboy
  had as EEF-CVE-2026-115701; a test holds it).
- A request refused before all of it arrived (a head past the parser's
  limits, a body whose declared length is past the limit) is answered and
  its connection closed with the rest unread. The answer goes out first,
  and a client that reads after its write failed gets it (a test holds it
  on both systems). The listener does not wait for a client to stop
  sending, so one that gives up at the failed write sees only the closed
  connection; waiting on such a client is left for a measured need.
- An answer is built whole in memory before it is sent. It is bounded for
  each request by the response limit and across requests by
  `FERRICSTORE_HTTP_MAX_IN_FLIGHT_REQUESTS`; the listener has no node-wide
  byte budget as the native port has, and neither has `ferricstore-http`.
  A node with little memory that serves large values over HTTP lowers the
  in-flight limit.
- `wf-api-http` gains Tokio, hyper and serde_json; the node binary grows
  by their code. The native port's hot paths are untouched: only the text
  runner moved.

## Checked

On 18 Dec 2026, against the Python SDK (0.14.1) and a node with the client
clock on: of the SDK's HTTP integration tests 36 pass over the listener
(9 fail, 3 are skipped, 1 errors) and 36 pass over the native port (11
fail, 1 is skipped, 1 errors). Each test that fails over HTTP also fails
over the native port, on a key-value or admin command this node does not
serve (`SET`, `COMMAND`, `XADD`, `ECHO`, `FERRICSTORE.DOCTOR`); the error
is a cluster test that wants three seeds. The SDK's JSON and MessagePack
modes both ran create, claim (record, payload, values), complete, get and
history over HTTPS. The other four SDKs speak the same protocol and were
not run.

The console was walked in headless Chrome against a node on 18 Dec 2026:
sign-in refused and taken, each page in light, dark and a narrow window,
a query paged and a query refused, a Flow that completed and one that
failed, and sign-out. The page stored only its watch list, set no cookie,
asked nothing of any other origin and raised no policy complaint.

The console's actions were walked the same way, the same day: a signal
and a signal that moves the Flow, a cancel of a waiting Flow and of one a
worker held (with its lease), a retry of a cancelled and of a failed
Flow, a rewind to an event, a fork of two runs opened from the notice and
listed, a fork the node refused, a cancel from a page made out of date by
a claim behind it (refused: `ERR stale flow lease`), a schedule paused
and one resumed, an approval approved and one rejected. After each the
node was asked beside the browser and held what the page said; Escape
and "Never mind" sent nothing.

The review of 18 Dec 2026 read everything between v0.2.8 and step 4 and
tried each suspicion against a running node or a failing test before
calling it a fault. Measured on release builds on one machine (about 95
password checks a second), before and after: 3,000 failed sign-ins with
47 KB user names grew the node by 183 MB, then by 29 MB (32 MB after
9,000: the open connections' buffers, not the count); 6,000 sign-ins sent
and dropped in 3.3 s grew it by 316 MB and kept a sign-in from another
address waiting 46 s, then by 21 MB with that sign-in answered in 0.7 s;
a page under a name pointed at the listener ran `PING` as `default`, then
answered 403. The MessagePack reader made room
for as many values as a list said it held, at every depth (64 levels of
32 MB for a 1 MiB document); it makes room for 256 and grows as values
come.

Not decided here: HTTP/2, a metrics route, the invocation routes, a
leader redirect or forwarding for clusters, a command that lists Flow
types, console sign-in other than an ACL user's password, and actions on
many Flows at once, on budgets, limits and circuits, and on a fork group
(`FLOW.FORK.CANCEL`).
