# ADR-039: What a waiting connection holds

Status: accepted (2026-12-18). Solo decision on the user's request
("elixir can handle ... 2M of connections by doing 2k per connection ...
lets get close if possible"); no independent review is claimed. A second
step on 2026-12-19, on "can we reach 1kb? (Without hurting performance and
correct features)": the task's size, in the Decision, and a connection
that rests, refused under Alternatives.

## Context

A worker keeps its native connection open for as long as it runs. Between
two jobs the connection asks for nothing, or waits on a claim. A node with
many workers holds that many connections, up to `--max-connections`
(10,000 by default), and what one of them holds while it waits is paid for
every one of them.

Measured on release builds, as the memory the operating system counts for
the node, an idle native connection cost 9.6 KB on macOS and 9.1 KB on
Linux (the tables under Checked have every state). An allocation census of
a node holding 2,000 of them showed where it went, for each connection:

| Held | Bytes |
| --- | --- |
| Tokio's channel for replies: its first block of 32 slots, and the channel | 4,096 + 640 |
| The connection's task: its future held the connection's state twice | 2,048 |
| The byte limits (ADR-017), and a watch channel for "set closing" | 448 + 448 |
| The read buffer, and the idle timer's state | 512 + 240 |
| Tokio's registration of the socket | 512 |
| Two futures waiting for the server's stop (ADR-033) | 256 |
| Two futures waiting for "set closing" | 240 |
| One future waiting for a change of users (ADR-030) | 192 |
| The idle timer | 128 |

Nearly all of it was set aside when the connection opened and never used
while it waited.

The comparison the request makes: a new Erlang process takes about 330
words, 2.6 KB ([Erlang efficiency guide, processes](https://www.erlang.org/doc/system/eff_guide_processes)).
That is the process alone. Phoenix's two million WebSocket connections ran
on a machine with 128 GB and used tens of gigabytes, tens of kilobytes for
each ([The road to 2 million WebSocket connections](https://phoenixframework.org/blog/the-road-to-2-million-websocket-connections)).
So the aim taken here is that a waiting native connection costs the node
about what a bare Erlang process does.

Holding that many showed a second thing. Every connection is an open file,
and the operating system's limit on those is often 1,024 where nothing
sets it, under the default `--max-connections`. A listener whose `accept`
failed ended: the clients' listener, the peers' (which dropped every
peer's connection with it) and the health probes'. The node ran on with
the connections it had and took no other on that port, so a member of a
group heard from no other member, until it was restarted. With those
defaults about a thousand idle clients were enough.

## Decision

A connection that waits holds its state once, a task of a few words to
drive it, and what the runtime keeps for its socket and its timer. Six
changes, all in `wf-api-tcp`'s session:

- **Replies queue in the connection's own queue** (`connection/outbox.rs`),
  in place of Tokio's unbounded channel. Senders on any thread push into
  one `VecDeque` behind a lock and wake the connection's task; the task
  takes everything queued at once by swapping in the queue it emptied the
  time before. It holds nothing while nothing is queued, a busy
  connection allocates nothing in it, and the task takes the lock once for
  a burst of replies. A send fails once the connection takes no more
  replies, and the task learns that no sender is left, as with the
  channel.
- **"Set closing" wakes the task through a waker kept in its limits**
  (`budget/closing.rs`), in place of a watch channel and two futures.
- **The connection's state is made before its task starts and boxed once.**
  An `async fn` keeps each argument twice, so the task used to hold the
  state twice. The listener's slot moved into the connection's context,
  and a TLS connection's task starts after the handshake, so it holds
  nothing of the handshake.
- **The task's future is the pointer to that state**
  (`connection/tls/drive.rs`, the second step). Tokio keeps a task in 128
  bytes while its future is at most 24, and in 256 past that. An
  `async fn` over the boxed state still came to 40 bytes, for the two
  waits of a sign-in that most connections are never in. A sign-in under
  way is now kept with the connection, boxed while it lasts, and the
  connection polls the password thread's check itself.
- **A waiting connection holds no read buffer and no writer buffers.** The
  first bytes of a request are read onto the stack and the 512-byte buffer
  is made when they arrive. After the idle delay (15 ms without a byte)
  the connection gives back every buffer; it used to keep the small ones.
- **The server wakes every connection when something they all watch
  changes** (`watchers.rs`): when it tells clients to go, and when the
  users change. A connection leaves its waker there once. Woken, it looks
  at the server's stop and at the users' generation, one atomic load each,
  whatever woke it. It used to keep three futures for this.

What a waiting connection still holds, by the release allocator's size
classes: its state (768 bytes), its task (128), Tokio's registration of
its socket (256), its byte limits (320), its idle timer (128), its reply
queue (112), its idle state (80), its place among the watchers (about 48)
and its session's flag (32): about 1.9 KB. macOS adds about 300 bytes: its
limits take 384 there, and its mutexes are boxed when first locked (240).

### A listener that cannot take a connection

A listener that could not take a connection waits 100 ms and tries again,
and warns of it at most every 10 s (`cannot take a connection: ...`). The
node keeps the connections it has and takes the next as soon as it can
open a file again.

- The clients' listener (`session/untaken.rs`) tries again at once after a
  client that left before it was taken, and its wait ends when the server
  stops taking connections.
- The peers' listener (`wf-consensus`, `group/peer/server.rs`) and the
  health probes' (`wf-node`, `supervision/health.rs`) wait the same way.
  The peers' no longer drops the connections it holds.
- The HTTP listener already waited (ADR-038).

### New files and types

Reviewed here, as AGENTS.md asks of a solo change. Each is private to its
crate, depends on the standard library and Tokio only, and has its tests
beside it; no dependency was added.

| File | Types | Owns |
| --- | --- | --- |
| `session/connection/outbox.rs` | `Sender`, `Receiver`, `Empty` | the reply queue |
| `session/budget/closing.rs` | `Closing` | the closing flag and its waker |
| `session/watchers.rs` | `Watchers`, `Watching` | the tasks to wake at a change |
| `session/untaken.rs` | `Untaken` | what a listener does after a failed `accept` |
| `session/connection/tls/drive.rs` | `Drive`, `SignIn` | the task's future, and a sign-in under way |
| `session/auth.rs` (not new) | `Checking` | an `AUTH` the password thread is checking |
| `wf-node/tests/process/connections.rs` | | the memory test, on the binary |
| `wf-node/tests/process/open_files.rs` | | the open-file tests, on the binary |

### Not changed

- **The HTTP port** (ADR-038). An open connection there costs about 21 KB,
  hyper's two buffers. The listener takes 1,024 at once and closes an idle
  one after 60 s; it is for callers that do not hold a socket open.
- **TLS.** An idle TLS connection costs 11 KB, of which about 9 KB is the
  TLS library's own: a record buffer of 5 KB that it keeps between
  records, the two ciphers and the connection's state.
- **The operating system's memory for a socket**, which the node's memory
  does not count: about 3.7 KB on Linux (under Checked).
- **The open-file limit.** The node takes what its supervisor gives it;
  `deploy/README.md` says what to give.

## Alternatives

- **Tokio's `Notify` for the watchers.** Polling a registered waiter takes
  the notifier's lock, on every poll of every connection. Skipping the
  poll while a cached waker stands would miss the moment the waiter fired,
  and with it every later wake. A list the task joins once, and a look at
  what changed on every wake, has no such moment.
- **A connection that rests.** With nothing in flight and nothing sent
  for a second, a connection gave back its state, its limits and its reply
  queue, kept 256 bytes to wait with, and made the rest anew at its
  client's next bytes. Built and measured as the second step, then taken
  out. It did what it was for: a silent connection cost the node 889 bytes
  on Linux, a million of them 911 MB, and 1,051 bytes on macOS, and a
  connection that never went a second without a request ran as before
  (10.3 µs of the node's processor time for a `PING` either way). It cost
  two things.
  - The request that found a connection resting cost more processor time.
    On Linux, 20,000 connections each sending a `PING` every 1.5 s: 13.7 µs
    a `PING` against 10.5, three rounds each in turn. Sent one at a time,
    27.3 against 22.8, and a round trip of 36.6 µs against 35.3 (medians).
    On macOS, one run each over 14,000 connections, 30.5 against 20.6. It
    is one more timer for each quiet spell, and state made and dropped in
    memory gone cold.
  - The memory did not stay given back. After 200,000 resting connections
    each sent a `PING` within the same second, three times, the node held
    2,261 bytes for each and held them still two minutes later: more than
    the 2,086 it holds without the change, since the allocator keeps what
    a burst took. Clients that reconnect together, or whose heartbeats
    fall together, are such a burst.

  Refused on the user's word ("I prefer the 2 kb is that hit that much").
- **A state under 640 bytes**, the next size class down. It would save
  128 bytes of a state of 760: the three timeouts read from the server's
  settings at each use (64), the writer's copy of the stop (16), the last
  session check kept beside the idle timer (16) and the server's four
  shared parts behind one pointer (32). Left: small, and it spreads
  through the reader, the writer and every command's context.
- **One sweep for idle connections** in place of a timer each (128 bytes).
  It would close idle connections late by up to the sweep's period. Left.
- **A reactor of our own**, to drop the cache-line padding of Tokio's task
  and socket registration (half a kilobyte together). It would give up
  Tokio's scheduler for a quarter of what a connection costs. Refused.
- **The TLS library's unbuffered interface**, where the caller owns the
  record buffer and may give it back while idle. Left for a measured need:
  it replaces `tokio-rustls` on the native port.
- **Raising the open-file limit at start**, as Redis does (to its client
  limit and a few more, lowering the client limit when it may not). Safe
  Rust cannot read or set the limit, so it takes a dependency. Not decided
  here.
- **Ending the node when a listener fails**, for its supervisor to restart
  it. It would drop every client the node serves because one more could
  not be taken. Refused.

## Consequences

- A million idle workers cost the node 1.9 GB, where they would have cost
  about 9 GB, and the operating system about 3.7 GB more for their
  sockets. The node takes that many only with a higher `--max-connections`
  and open-file limit (`deploy/README.md`).
- A reply now passes a lock, held for a push or a swap, where the channel
  was lock-free. Throughput did not move (below).
- A connection's first request after a quiet spell allocates its read
  buffer again, once.
- A stop, or a change of users, wakes every connection once, as the watch
  channels did. The list is walked 256 tasks at a time with no lock held
  while they are woken, so a connection that opens or ends meanwhile does
  not wait for the walk.
- A connection is told to go only when its task wakes and looks. On a
  server that watches its users nothing else wakes a quiet connection
  before its idle timeout, so the wake at a stop is what gets `GOAWAY` out;
  a test holds it.
- The writer's idle rule changed from "keep the small buffers" to "keep
  none"; the test that held the old rule holds the new one.
- A node out of open files warns and serves on. Clients over the limit
  wait in the listener's queue, as they do past `--max-connections`. Its
  storage opens files too, and what it does when it cannot was not looked
  at here: the limit belongs above what the node may hold.
- A listener's task no longer ends by itself; it ends with the server or
  the runtime, as before.

## Checked

On 18 Dec 2026. Memory is what the operating system counts for the node;
release builds.

Linux (arm64, kernel 7.0, in a container), connections that sent nothing,
opened in steps. A connection's bytes are a step's growth over its
connections:

| Held | Before: node, a connection | After: node, a connection |
| --- | --- | --- |
| 10,000 | 114 MB, 9,453 | 40 MB, 2,109 |
| 100,000 | 934 MB, 9,102 | 223 MB, 2,013 |
| 250,000 | 2.31 GB, 9,172 | 525 MB, 2,013 |
| 500,000 | | 1.03 GB, 2,005 |
| 1,000,000 | | 2.03 GB, 1,991 |

Accepting and holding the million took the node 12 s of processor time in
all. Sent `SIGTERM` while it held them, it told each to go, waited its 2 s
of grace and exited with status 0 after 5.3 s. The kernel's own memory
grew by 7.5 KB a connection for both ends, which were in one container:
about 3.7 KB for the node's.

macOS (arm64), 6,000 connections (4,000 over TLS); bytes for each:

| Connection | Before | After |
| --- | --- | --- |
| Native, connected and silent | 9,567 | 2,414 |
| Native, idle after a request | 10,208 | 2,796 |
| Native, waiting on a claim | 11,526 | 4,148 |
| Native over TLS, idle after a request | 23,372 | 11,362 |
| HTTP, silent / idle after a request | 20,655 / 22,168 | not changed |

A connection idle after a request holds what a silent one holds, by the
census; the 0.4 KB between their rows is memory the allocator keeps from
the request's buffers and uses again.

The census after the change is the list in the Decision. It was taken as
the first one: a build with the system allocator, `MallocStackLogging`,
and `malloc_history` on a node holding 2,000 connections.

Throughput, old binary against new on the SDK queue benchmark (400,000
Flows, four clients), ten rounds each in turn on a machine other work was
loading: 290,870 Flows a second before (279,929 to 308,472) and 292,999
after (280,091 to 303,745), at 2.62 and 2.60 ms of the node's processor
time for a thousand Flows. Four rounds each just before gave 286,193 and
270,919: one round of the new binary ran at 205,570 as another project's
tests started, and its other three averaged 292,702.

Tests, each seen to fail before its change:

- `wf-node` `tests/process/connections.rs`: the node's binary holds two
  rounds of 1,500 idle connections, and the second round may cost it at
  most 4,500 bytes each. It measured 10,223 before the changes, and
  measures about 2,800 on macOS and 1,500 to 2,900 on Linux.
- `wf-node` `tests/process/open_files.rs`: a node that may hold 48 open
  files is sent 64 connections on a listener, which are then closed; the
  listener must take a connection within 5 s. One test each for the
  clients' port (a `PING` answered), the health port (a probe answered)
  and the peer port (a peer heard). All three failed before, on macOS, and
  pass on macOS and Linux.
- `session/untaken/tests.rs`: no wait after a client that left; a wait
  after any other failure; a warning at most every 10 s; the wait ends
  with the server.
- `connection/outbox/tests.rs`: order, a burst taken in one swap, wake on
  send and on the last sender leaving, a send after the receiver left,
  memory given back.
- `budget/tests.rs`: closing wakes the watching task once; the limits stay
  within five cache lines.
- `connection/tests/sizes.rs` and `reader/tests/users.rs`: the state fits
  768 bytes (it is 760), the task's future 24 (it is 8, and measured 40
  before the second step), and neither the stop nor the users cost a
  future.
- `connection/reader/tests.rs` and `tls/tests/idle.rs`: no read buffer
  before the first byte and none again once quiet; every byte of a first
  read kept; a writer with nothing to write gives its memory back.
- `watchers/tests.rs`: every task woken once at each change, however many
  watch; a task that ended is not woken and leaves nothing; a task may
  stop watching as it is woken.
- `stop.rs`: a connection is told once, with the grace; one that starts as
  clients are told is told at its first look; one whose server is gone is
  never told.
- `auth_watch_tests.rs`: on a server that watches its users, a client
  quiet for 300 ms and one that never sent a byte get `GOAWAY` within 2 s
  of the stop, and a connection whose user is revoked closes within
  750 ms. Both failed while the server did not yet wake its connections.
- `reader/tests/users.rs`: a change of users is seen whatever woke the
  reader; with the server's watcher gone the session is checked on a
  timer.

### The second step

On 19 Dec 2026: the task's future a pointer, against the first step's
build. The size test failed first (`connection::run_plain = 40`).

Linux, the same container and steps:

| Held | Node, a connection |
| --- | --- |
| 10,000 | 40 MB, 2,110 |
| 100,000 | 208 MB, 1,864 |
| 250,000 | 491 MB, 1,887 |
| 500,000 | 959 MB, 1,870 |
| 1,000,000 | 1.90 GB, 1,879 |

The million took the node 9.6 s of processor time, and it stopped as
before, in 5.0 s. With a `PING` answered on each connection first, the
million cost 1.91 GB.

macOS, as above, bytes for each, with the first step's in brackets:
silent 2,277 (2,414), idle after a request 2,611 (2,796), waiting on a
claim 4,025 (4,148), over TLS idle after a request 11,219 (11,362).

What a request costs did not move:

- Linux, 20,000 connections each sending a `PING`, the node's processor
  time for one, three rounds each in turn: 11.2 µs before and 11.0 after
  at a `PING` every 1.5 s; 10.8 and 10.9 at one every 0.4 s. Sent one at a
  time over 10,000 connections: 24.9 and 24.5 µs, with a median round trip
  of 37.6 and 37.5 µs.
- macOS, the SDK queue benchmark as above, ten rounds each in turn:
  292,791 Flows a second before (278,938 to 301,644) and 295,931 after
  (264,602 to 316,169), at 2.46 ms of the node's processor time for a
  thousand Flows both.

The process test's reading did not move either (2,796 to 2,916 bytes on
macOS, three runs): what the allocator takes from the system at a time is
more than the 128 bytes.

The connection that rests (Alternatives) was measured with the same tools,
on its own build, before it was taken out. Its tests are not in the tree.

Not decided here: the TLS record buffer, the HTTP port's buffers, what a
parked claim holds in its shard (about 1.7 KB of the 4.0 KB above), and
whether the node sets its own open-file limit.
