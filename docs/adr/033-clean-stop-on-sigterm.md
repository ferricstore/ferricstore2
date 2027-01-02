# ADR-033: A node sent SIGTERM tells its clients to go, then stops

Status: accepted (2026-12-05). Solo decision; the user asked for it ("Yes",
5 Dec) when told the node exited with status 143 on `SIGTERM`. No
independent review is claimed.

## Context

The node installed no signal handler. `SIGTERM`, which a service manager
and Kubernetes send to stop it, and `SIGINT` from a terminal, ended the
process where it stood:

- the exit status was 143 (130 for `SIGINT`), which some supervisors count
  as a failure;
- each client lost its connection with requests in flight; a client could
  not tell whether a create or a completion it had sent was decided;
- `/health/ready` kept answering 200 until the process was gone, so a
  balancer kept sending it clients.

No acknowledged change was lost: a reply leaves only once its change is
durable (ADR-011, ADR-017), and opening replays the log.

Elixir stops in its applications' `prep_stop`:

- `Ferricstore.Application` marks the node not ready first;
- `FerricstoreServer.Application` suspends the native listeners (plain and
  TLS);
- it sends every native connection `GOAWAY` (opcode `0x000A`, lane 0,
  request 0, status ok) carrying
  `%{reason: "server_shutdown", grace_ms: grace_ms, reconnect: true}`;
- if any connection is open, it sleeps `shutdown_grace_ms` (application
  setting, 2,000 by default; no environment variable);
- then it flushes its writers and stops WARaft.

The SDKs honour `GOAWAY`. The Go and TypeScript SDKs stop writing to that
connection, let the requests already sent finish, close it once none is
pending, and send new work on a new connection.

## Decision

- **`SIGTERM` and `SIGINT` stop the node as Elixir's `prep_stop` does.**
  `supervision::lifeline::watch_signals` keeps the first of them;
  `lifeline::stopped` waits for it, or for a lost round, or for standard
  input to close. On a signal the node:
  1. answers `/health/ready` with 503;
  2. closes its listeners, plain and TLS;
  3. sends each open connection `GOAWAY` with Elixir's map;
  4. waits until every connection has closed, or until the grace passed;
  5. exits with status 0.

  Each connection still answers what its client sends after `GOAWAY`.
  It watches for them before it listens (2 Jan 2027). It did so only after its
  `READY` line, so one stopped as soon as it said that was ended by the signal,
  with its clients told nothing. Found as the test of this stop on a busy runner.
- **The wait ends when the last client goes, not when the grace ends.**
  Elixir sleeps the whole grace once any connection is open. Here each
  connection holds a slot of the listener's connection limit until it
  ends, and the stop waits to take every slot. A node whose SDK clients
  drain at once stops at once.
- **`--shutdown-grace-ms` (`FERRICSTORE_SHUTDOWN_GRACE_MS`)**, 2,000 by
  default as Elixir's `shutdown_grace_ms`. Elixir reads it from its
  application configuration only. The node reads every setting from the
  environment (ADR-019), so it gets a variable.
- **Nothing to flush.** A reply already waited for its change to be
  durable. The node drops as it does when standard input closes: cold
  writes still queued and a snapshot being written are taken up again at
  the next open.
- **`wf-api-tcp::session::Server`** starts the listeners and owns the stop
  (`Server::drain`). `serve` and `serve_listeners` are kept for servers that
  never stop, such as the tests'.
- **A second signal during the wait changes nothing.** The wait is
  bounded by the grace, and a supervisor's `SIGKILL` still ends the
  process.
- **The embedded node keeps its stop.** A node started with
  `--stop-with-stdin` still stops at once when its standard input closes:
  its application has gone, and its clients with it.
- **Tokio's `signal` feature, for `wf-node` only** (policy). It brings in
  `signal-hook-registry` (MIT or Apache-2.0; cargo-deny passes). A negative
  architecture test refuses the feature in another runtime package.

## Alternatives

- **Elixir's fixed sleep.** It is simpler, but every stop with a client
  connected would take the full grace.
- **Closing the connections at once after `GOAWAY`.** That would cut off
  requests in flight, which is the failure this ADR removes.
- **Handing a replicated group's leadership to a follower first.** Elixir
  does not do this. It would shorten the election a stopping leader leaves
  behind, from the election timeout to a round trip. Not done here; it
  waits for a measurement of that gap.

## Consequences

- A node stopped by its supervisor exits with status 0. Its SDK clients
  move to a new connection without failing a request. A balancer stops
  routing to it once `/health/ready` answers 503.
- A stop takes at most the grace (2 s by default) longer than before.
  Kubernetes' default `terminationGracePeriodSeconds` (30 s) covers it.
- Clients that ignore `GOAWAY` are closed when the grace ends, as before
  when the process died.
