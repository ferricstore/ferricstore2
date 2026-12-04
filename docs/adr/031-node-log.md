# ADR-031: The node's log

Status: accepted (2026-12-04). Solo decision; the user approved the plan
that put it second ("k do it", 4 Dec), after the SDK suites. No
independent review is claimed.

## Context

The node printed `READY` on standard output and, when it stopped, why, on
standard error, and nothing else. Failures it survives went unreported:

- an ACL auto-save that could not write `acl.conf` (ADR-030);
- a snapshot that failed (the next check tries again);
- a Flow on disk that could not be read.

It also logged nothing on what it did:

- how long opening and replay took;
- which member leads a group, and when that changes.

`OpenRaft`'s events went nowhere, as no subscriber was installed outside
tests. Elixir logs through `Logger` at the level `FERRICSTORE_LOG_LEVEL`
names (`debug`, `info`, `notice`, `warning` or `warn`, `error`; `info` by
default, and an unknown level is taken as `info`), and warns on a failed
ACL auto-save in these words: `ACL auto-save failed: <reason>`.

Writing a line can wait on a terminal, a pipe or a full disk. Under stress,
test members that wrote their own event lines fell behind and lost their
leases (ADR-018). Test events have been written by a thread of their own
since then.

## Decision

- **Events:** the node emits `tracing` events. `wf-node`, `wf-consensus`
  and `wf-api-tcp` take `tracing`, the version the workspace already
  locks for `OpenRaft` and the test recorder. `wf-node` also takes
  `tracing-subscriber`, with the features the recorder uses.
- **Review gate:** the architecture checker approves `tracing::trace!`
  through `tracing::error!`, named in full, as reviewed runtime macros.
  It parses their settings, fields and format arguments and inspects
  every expression in them, as it does `format!`'s, so an event cannot hide
  an effect. A bare or other crate's `info!`, `tracing::event!` and a
  malformed event are refused, with negative tests.
- **Writing:** `wf-node::supervision::log` installs the process's
  subscriber at start.
  - Each event is formatted on the thread that emits it: a UTC time, the
    level, the module, the message.
  - It is queued for a `wf-log` thread that writes it to standard error.
  - The queue holds 16,384 lines and never makes a thread wait. A line that
    finds it full is dropped and counted, and once the writer catches up
    it writes `ferricstore2: <n> log lines were dropped: the log fell
    behind`.
- **Level:** `FERRICSTORE_LOG_LEVEL` (`--log-level`) takes Elixir's
  spellings; `notice` is `info`, as `tracing` has no notice. An unknown
  level refuses the start, as the node's other settings do, where Elixir
  takes it as `info`.
- **OpenRaft:** its events are kept to errors except under `debug`. A
  member that cannot reach another warns at every heartbeat, ten times a
  second for each unreachable member, and its `info` events include one
  per vote request.
- **First events:**
  - `info`: the snapshot and the number of logged records the node opened
    from, and how long that took (a lone node); the port, TLS port and
    shard count it serves; each member's leader and term as they change;
    each snapshot taken.
  - `warn`: a failed ACL auto-save, in Elixir's words; a failed snapshot;
    a Flow on disk that could not be read.
  - `error`: a lost replicated round, before the node stops.
  - `debug`: a failed or timed-out TLS handshake; a plaintext client
    refused when TLS is required; a client refused by protected mode; a
    failed sign-in, or one refused after too many attempts (the user's
    name escaped as a string).

## Consequences

- The log is on standard error, as the process's supervisor takes it
  (systemd, Docker, Kubernetes). `READY` stays on standard output.
- A thread that logs pays the formatting and a non-blocking send. A node
  logs a few lines an hour at `info` in normal running, more during
  elections. Without a subscriber (tests), an event costs one check of the
  global level.
- Lines queued when the process exits may be lost. A failure that stops
  the node is still written directly by `main`, as before.
- Sign-in failures are not logged at `info`, as Elixir's `Logger` does not
  log them (Elixir keeps an ACL audit log the node does not have). Turn on
  `debug` to see them.
- No log file, rotation or JSON format: the supervisor's collector does
  that.
