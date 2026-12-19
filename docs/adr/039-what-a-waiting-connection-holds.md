# ADR-039: What a waiting connection holds

Status: accepted (2026-12-18). Solo decision on the user's request
("elixir can handle ... 2M of connections by doing 2k per connection ...
lets get close if possible"); no independent review is claimed. A second
step on 2026-12-19, on "can we reach 1kb? (Without hurting performance and
correct features)": the task's size, in the Decision, and a connection
that rests, refused under Alternatives. A third step the same day, on "We
were at 10 k did we pay in something to move to this size now": the first
step had cost a request that came after a quiet spell about 3 µs, and the
Decision's fifth point now gives the buffers back with no timer. A fourth
step followed from the third's measurements: the tables of lane orders
that a worker's connection keeps, in the Decision's last point. A fifth
step, on "Why we want timer ?" and the user's "K" to the change proposed
in answer: the timer a busy connection keeps fires about four times a
second, where it fired every 15 ms, in the Decision's fifth point.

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
drive it, and what the runtime keeps for its socket and its timer. Seven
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
  is made when they arrive. A connection gives back every buffer, and the
  bytes it set aside from the node's limits, as soon as it has read all its
  client sent and written what it had to write. It sets no timer for that
  (the third step; the first step set one, and it cost each such request
  about 3 µs). What a reply leaves when its request was still with a shard
  is given back the same way once the reply is written.

  Only a busy connection keeps its buffers between requests: one whose
  last eight requests each came within the idle delay (15 ms) of the one
  before (`BUSY_AFTER` in `reader/idle.rs`). Requests read together count
  as one. A busy connection sets a timer for what a burst grew and for
  bytes set aside from the node's limits, as the code did before the first
  step, and none for less: with neither, it gives back what it kept at its
  first wake after 15 ms without a byte.

  That timer is set sixteen delays ahead, 240 ms (`BUSY_TIMER_DELAYS`, the
  fifth step). Set one delay ahead, it fired and was set again every 15 ms
  for as long as the connection stayed busy. When it fires, the connection
  is busy still if its requests came at least once a delay since the timer
  was set, and the timer is set again. What is counted is the times bytes
  came to the waiting connection since the timer was set, and one more, so
  that a connection whose requests come exactly once a delay stays busy: a
  request read in pieces comes once, and so do requests read together, as
  for `BUSY_AFTER`. If they came less often, the connection gives
  everything back there and is busy no more. So a busy connection that
  falls silent gives back what it holds within two periods of its last
  byte, 480 ms, where it was two delays, 30 ms. The timer is never set past
  the connection's idle timeout, nor past the next check of its session
  where a timer checks that. A busy connection reads no clock at a
  request, though, so the time it last heard from its client is the last
  firing that found it busy, and its idle timeout counts from there
  (Consequences).
- **The server wakes every connection when something they all watch
  changes** (`watchers.rs`): when it tells clients to go, and when the
  users change. A connection leaves its waker there once. Woken, it looks
  at the server's stop and at the users' generation, one atomic load each,
  whatever woke it. It used to keep three futures for this.
- **The order of the lanes past 0 takes two tables of 160 bytes** (the
  fourth step). A connection that has sent on a lane other than 0 keeps,
  to its end, what each such lane sends next: for its requests
  (`ExtraOrders` in `session/connection.rs`) and for its replies
  (`ExtraLanes` in `connection/writer/lanes.rs`). The node's topology
  names lane `shard + 1` for each shard's route, so a worker's connection
  is such a one. Each table had a hash map for lanes past the sixteenth,
  and the replies' table a map of held replies for each of its sixteen
  lanes: 192 and 640 bytes by the allocator's classes. Now the replies
  held back on any lane share one map, kept in the connection's state
  where lane 0's was, and the map for lanes past the sixteenth is one
  that takes no memory until used.

What a waiting connection still holds, by the release allocator's size
classes: its state (768 bytes), its task (128), Tokio's registration of
its socket (256), its byte limits (320), its idle timer (128), its reply
queue (112), its idle state (64), its place among the watchers (about 48)
and its session's flag (32): about 1.9 KB. One that has sent on a lane
other than 0 holds the two tables too: about 2.2 KB. macOS adds about 300
bytes: its limits take 384 there, and its mutexes are boxed when first
locked (240).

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
| `session/connection/reader/idle.rs` (not new) | `Spare`, `Given`, `Timer` | what a writer could give back; what a connection gave back since its last request; the shrink timer as a wait finds it (the third step) |
| `session/connection/reader/tests/quiet.rs`, `tls/tests/quiet.rs` | | the third step's tests |
| `session/connection/tests/lanes.rs` | | the fourth step's tests |
| `session/connection/reader/tests/timer.rs` | | the fifth step's tests |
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
- **A timer for every buffer held** (the first step, replaced by the
  third). A request after a quiet spell paid for a timer set, a wake 15 ms
  later and the timer set again: about 3 µs of the node's processor time
  (under Checked). The code before the first step paid the same wherever
  the node sets bytes aside for a connection: up to 262,144 connections
  with the default byte limits (`budget/node.rs`, a share under 1 KiB is
  not set aside). Above that it set no timer, and the first step added
  one.
- **Keep the small buffers**, the rule before the first step: no timer and
  nothing made anew, at about 3.3 KB a connection in place of 1.9. Not
  taken, on the user's choice of 2 KB above. It is the way back if the
  tenth of a microsecond under Consequences ever matters.
- **Give back at once only after a quiet spell.** Built and measured as the
  third step's first form. A worker's result and its next claim, one right
  behind the other, left 1.4 KB on the connection until it next woke:
  20,000 such connections rested at 89 MB against 61. Replaced by the
  busy rule, under which they rest at 58.
- **A timer where a busy connection sets none**, a second or five ahead,
  for the 2 KB it keeps where the node sets no bytes aside for it. About
  3 µs for each burst of eight requests or more. Not taken: speed comes
  before idle memory here.
- **A busy connection's timer set one delay ahead** (the code before the
  fifth step, and before the first). A firing that found a request since
  took the connection as active then and set the timer again, so a busy
  connection that had set bytes aside woke for its timer every 15 ms. For
  one that sends every 8 ms that is a firing for every two requests
  (under Checked).
- **No timer for a busy connection.** What it holds would go at its next
  wake only. One that grew its buffers in a burst and then fell silent
  would keep up to 320 KB, and its share of the node's byte limits, until
  its idle timeout: 90 s by default, and 10,000 such connections hold
  3 GB. Refused.
- **A period timer that keeps a connection busy while any request came in
  the period**, the fifth step's first form. A connection that was busy
  once and then sent every 20 to 240 ms would stay busy for good: it
  would keep its buffers and its share of the limits, and pay a firing
  every period where it paid nothing before. The test for it failed on
  that form. Replaced by the count.
- **A count of every read**, the step's second form. A request of 300 KiB
  is read in some twenty pieces, so one such request a period kept a busy
  connection busy, and its buffers with it. The test for it failed on that
  form. Replaced by the count of the times bytes came to a waiting
  connection, which is what `BUSY_AFTER` counts.
- **A timer that backs off**, from one delay to sixteen. A burst of a
  dozen requests would give back after two delays, as before the step,
  for one more firing a burst; a connection that stays busy would pay four
  more firings as it starts. Not taken: the firing is the cost the step
  is there to take away, and the user agreed to half a second.
- **The time of each request kept**, to tell at a firing how long the
  connection has been quiet. A busy connection reads no clock while its
  timer stands, and this would read one at every request. Not taken: the
  count is an add.
- **Lane tables given back with the buffers.** Once no request is in
  flight, a lane's two counters are equal and nothing is held back, so
  both tables could go and start again from zero. Not taken: a connection
  that is not busy would make both anew at each request, and a count that
  started again while a reply was still on its way would hold that lane's
  replies back for good.
- **Lane counters of 32 bits that wrap**, for tables of 80 and 96 bytes.
  Left: 144 bytes, against a change of every order's type and a wrap to
  prove right.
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
- A request to a connection that is not busy makes its read buffer, its
  writer's vectors and its reply queue anew, and gives them back once
  answered. Timed in one process that is about 0.09 µs a request (under
  Checked), which the measurements on a running node do not tell from
  none. A busy connection allocates nothing, as before.
- A connection that was busy and then falls silent keeps its buffers,
  about 2 KB, until it next wakes: its next request, a reply, or its idle
  timeout. That is so only where the node sets no bytes aside for a
  connection: with `--max-connections` above 262,144 and the default byte
  limits. Under it the timer gives them back within 480 ms of the last
  byte (the fifth step; within 30 ms before it). What a burst grew, up to
  64 KiB to read with and 256 KiB of scratch, stays that long too, and so
  does the connection's share of the node's byte limits: 13 KiB to read
  and 26 KiB to write with the defaults. All the shares together are at
  most half of each limit, as before.
- A busy connection that falls silent is closed by its idle timeout up to
  one period late, counted from its last byte: up to 240 ms after the
  90 s default, where it was up to one delay, 15 ms, before the fifth
  step. With an idle timeout under 240 ms the period is the timeout, so
  such a connection may live up to twice it. Seen with a probe in the
  session's tests (not kept): an idle timeout of 40 ms, ten requests 1 ms
  apart on a busy connection, closed 71 ms after the last.
- What a push leaves in the writer of a connection that subscribes stays
  until that connection's next request, as since the first step.
- A reply sent in its turn looks in the map of held replies only while
  one is held back, as before. The map is now one for all lanes, so while
  any lane holds a reply back, a reply on another lane looks in it once
  and finds nothing. A lane past the sixteenth finds its counter in an
  ordered map where it was a hash map.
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

### The third step

On 19 Dec 2026, on the user's question whether the smaller connection had
cost anything. It had, in one case, and the first step's checks had not
looked there: they measured connections that were never quiet.

The first step set the shrink timer for every buffer a connection held.
The code before it set the timer only for what a burst had grown and for
bytes set aside from the node's limits. So a request that came after a
quiet spell paid for a timer set, a wake 15 ms later and the timer set
again, wherever the code before had set none: with `--max-connections`
above 262,144 (Alternatives). The third step sets no timer there and gives
the buffers back at once.

Three builds: before the first step (`2babf068`), the second step
(`c52c2c6b`) and the third. Linux (arm64, in a container on eight
processors), `--max-connections 2000000`, the node's processor time for
one request in µs, the mean of three rounds. In the first two rows the
builds ran in turn. In the others the order of the builds was rotated from
round to round, because other work on the machine moved single readings of
those by several µs.

| Requests | Before the first step | Second step | Third step |
| --- | --- | --- | --- |
| 20,000 connections, a `PING` each every 1.5 s | 7.5 | 10.6 | 7.6 |
| 20,000 connections, a claim that waits 40 ms each every 1.5 s | 13.5 | 15.9 | 13.3 |
| 20,000 connections, two `PING`s back to back each every 1.5 s | 22.4 | 22.1 | 20.6 |
| 20,000 connections, twelve back to back each every 1.5 s | 17.3 | 19.5 | 17.0 |
| 500 connections, a `PING` each every 8 ms | 7.6 | 7.9 | 7.4 |
| One at a time over 50 connections, never quiet | 20.1 | 18.7 | 18.4 |

The first two rows held in every round: 7.4 to 7.6, 10.6 to 10.8 and 7.4
to 7.8; 13.2 to 13.9, 15.2 to 16.7 and 13.0 to 13.5. In the other rows
the three builds are not told apart: single readings ran from 13.9 to
24.8 with the machine's other work. The median round trip of the last row
was 32 to 35 µs for the first two builds and 28 to 34 for the third.

With `--max-connections 30000`, where the node sets bytes aside for a
connection and the code before the first step set the timer too; three
rounds, the order rotated:

| Requests | Before the first step | Second step | Third step |
| --- | --- | --- | --- |
| 20,000 connections, a `PING` each every 1.5 s | 9.7 | 10.4 | 7.7 |
| 20,000 connections, a claim that waits 40 ms each every 1.5 s | 15.3 | 15.4 | 13.6 |
| 20,000 connections, two `PING`s back to back each every 1.5 s | 22.4 | 22.2 | 20.7 |
| 500 connections, a `PING` each every 8 ms | 8.0 | 8.5 | 8.4 |

The first row held in every round (9.6 to 9.8, 9.9 to 10.8 and 7.5 to
8.0), and so did the second for the third step (13.1 to 14.0 against 15.1
to 15.9 for both others). The last row's readings ran from 6.4 to 9.7 for
every build. So below 262,144 connections the third step takes about 2 µs
off a request after a quiet spell, against the code before the first step
too: that code set the timer there.

What 20,000 connections cost the node at rest after each, in MB, with
`--max-connections 2000000`:

| After | Before the first step | Second step | Third step |
| --- | --- | --- | --- |
| A `PING` each every 1.5 s | 211 to 212 | 71 to 72 | 60 to 62 |
| A claim that waits each | 251 to 253 | 123 to 125 | 98 to 102 |
| Two `PING`s back to back each | 211 to 214 | 61 to 63 | 58 |
| Twelve back to back each | 293 | 60 to 62 | 98 |

The last row is the busy connection that fell silent (Consequences): the
twelfth request found each connection busy, so each kept about 2 KB until
its next request. With `--max-connections 30000` the timer gives that
back: twelve back to back left the 20,000 at 60 MB with the third step, 60
to 61 with the second and 295 before the first. The second row's rest is
what a claim that waited leaves in the node besides the connection, and
what the allocator keeps of it.

What one idle connection costs the node after a short history, in bytes:
110,000 connections opened in steps as in the tables above, each sending
what the row says once, `--max-connections 2000000`:

| After | Before the first step | Second step | Third step |
| --- | --- | --- | --- |
| Nothing sent | 9,144 | 1,888 | 1,887 |
| A `PING` | 9,522 | 1,887 | 1,887 |
| Two `PING`s back to back | 9,522 | 1,843 to 1,889 | 1,887 |
| Twelve back to back | 9,522 | 1,852 to 1,923 | 3,775 to 3,817 |
| A claim on lane 0 | 9,522 | 1,887 | 1,887 |
| A claim on lane 1 | 10,361 to 10,403 | 2,726 | 2,684 to 2,726 |

The last row is not the third step's: a connection that has used a lane
other than 0 keeps its two tables of lane orders from then on, 839 bytes
in every build (`ExtraOrders` in `session/connection.rs`, 176 bytes, and
`ExtraLanes` in `connection/writer/lanes.rs`, 560). The node's topology
names lane `shard + 1` for each shard's route (`response/topology.rs`),
and the Go SDK sends Flow commands on lane 1, so a worker's connection is
such a one: it rested at 2.7 KB, not at the 1.9 KB that holds for a
connection that used lane 0 only. The fourth step cuts the tables.

The give-back alone, in one process with time stopped (macOS arm64, a
release build of the session's tests with the node's allocator, two
million requests): a request to a connection that gives everything back
and makes it anew took 288 ns, and one to a connection that keeps
everything 200 ns. That is the 0.09 µs under Consequences.

Tests, each seen to fail on the second step's code first (with the
`Spare` type in place of the flag it replaces, a change of no effect):

- `reader/tests/quiet.rs`: a request after a quiet spell leaves no buffer
  and sets no timer (it kept 512 bytes); bytes set aside from the node's
  limits go back at once; what a reply leaves is given back once its
  request is answered, and on a connection that subscribes too; a
  connection that is not busy gives back after each request; a busy one
  keeps its buffer and sets no timer for it (a timer was set). One more
  holds what did not change: the bytes a busy connection set aside go back
  by the timer (in `reader/tests/timer.rs` since the fifth step, which
  changed when that timer fires).
- `tls/tests/quiet.rs`, on the whole connection with time stopped: after
  each of three answered `PING`s it holds nothing (it held 1,344 bytes),
  and it holds nothing while a shard has its request, nor after the reply
  (it held 512).

### The fourth step

On 19 Dec 2026, from the table above: the lane tables, against the third
step's build (`5d9e67d3`).

The size test failed first: `ExtraOrders = 176, ExtraLanes = 560`
(`connection/tests/lanes.rs`), 192 and 640 bytes by the allocator's
classes. Each is 152 bytes now. Two more tests hold what did not change,
and passed before the change too: a reply held back on one lane neither
delays another lane's replies nor goes out with them, in the table and
past it; and each of twenty lanes counts its own replies.

Linux, as in the third step. One idle connection's bytes after one
request, 110,000 connections opened in steps:

| After | Third step | Fourth step |
| --- | --- | --- |
| A claim on lane 1 | 2,684 to 2,727 | 2,181 to 2,223 |
| A claim on lane 0 | 1,887 | 1,845 to 1,887 |
| A `PING` | 1,887 to 1,888 | 1,887 |

What a request on lane 1 costs did not move. The node's processor time
for one in µs, `--max-connections 2000000`, the order of the two builds
rotated from round to round, the mean and the range of the rounds:

| Requests on lane 1 | Rounds | Third step | Fourth step |
| --- | --- | --- | --- |
| 20,000 connections, a claim each every 1.5 s | 10 | 8.14 (7.42 to 8.65) | 8.06 (7.40 to 8.82) |
| 20,000 connections, a claim that waits 40 ms each every 1.5 s | 4 | 13.44 (12.97 to 13.88) | 13.31 (12.95 to 13.78) |
| 500 connections, a claim each every 8 ms | 4 | 7.53 (6.82 to 8.20) | 7.39 (6.99 to 8.21) |
| Claims one at a time over 50 connections | 4 | 20.10 (17.43 to 23.15) | 20.05 (18.49 to 21.33) |

The median round trip of the last row ran from 25.8 to 35.8 µs with the
third step and from 29.5 to 35.5 with the fourth. After the first row the
20,000 connections rested at 77 MB with the third step and at 66 to 69
with the fourth.

macOS (arm64), 6,000 connections as in the tables above, bytes for each,
two runs of each build:

| Connection | Third step | Fourth step |
| --- | --- | --- |
| Idle after an answered claim on lane 1 | 3,206 and 3,255 | 2,758 and 2,750 |
| Idle after a `PING` | 2,316 | 2,294 and 2,316 |
| Waiting on its first claim, on lane 1 | 3,826 | 3,812 and 3,730 |

A claim that still waits has made the requests' table only, so the last
row moves by the 32 bytes of that table's class and no more.

### The fifth step

On 19 Dec 2026, against the fourth step's build (`b185185d`).

Source observation, that build's `reader/idle.rs`: `next_deadline` set a
busy connection's timer at `last_activity + shrink_wait`, 15 ms after the
request that set it. A firing that found a request since took that moment
as the connection's last activity and set the timer again. So while
requests came less than 15 ms apart the timer fired and was set again
every 15 ms: about once for every two requests at a gap of 8 ms. With
`--max-connections` below 262,144 every busy connection has that timer,
for the bytes it set aside from the node's limits.

Tests, in `reader/tests/timer.rs`. Two failed on the fourth step's code,
with only the constant added:

- A busy connection sends for two periods and stops: `its timer fired 20
  times in two periods`. It fires twice at most now, and the bytes set
  aside go back at the next firing.
- A busy connection goes quiet, and its timer fires once, when its period
  is over: `the timer fired before its period was over`. This is the
  third step's test of the timer, with the new timing.

Three hold what must not change, and passed before the change too: a
connection that slows to a request every two delays is busy no more at the
first firing, and from then on each request leaves nothing and sets no
timer; a busy connection that nothing tells of a change of users checks
its session on time; a busy connection is closed at its idle timeout.

The rule had two earlier forms, both under Alternatives, and a test
stopped each:

- The period alone, a connection being busy still if any request came
  since the timer was set. The slow-down test failed (`kept by a slower
  connection`), and the second test above (`kept once quiet`): one
  request in a period kept the connection busy.
- A count of every read. A sixth test, written first, failed on it
  (`its pieces counted as requests`): a request of 300 KiB that the
  reader takes in some twenty pieces kept a connection busy by itself.

One older test waits longer: `active_depth1_frames_keep_budget_reserves_and_buffer_warm_until_quiet`
(`reader/tests.rs`) waited 25 ms for the give-back and now waits two
periods. Its asserts are as they were.

Linux (arm64, in a container on eight processors), release builds of the
fourth step and the fifth. The two nodes ran at the same time, each with
its own load tool, and which of the two started first alternated from
round to round. With one build after the other, single readings moved by
2 to 3 µs with the machine's other work that day, more than what was to
be measured. The node's processor time for one request in µs: the mean
and the range of the rounds, then the fourth step's reading less the
fifth's, by round. `--max-connections 30000`:

| Requests | Rounds | Fourth step | Fifth step | Fourth less fifth |
| --- | --- | --- | --- | --- |
| 500 connections, a `PING` each every 4 ms | 8 | 6.04 (5.76 to 6.26) | 5.75 (5.51 to 6.02) | 0.29 (0.25 to 0.36) |
| 500 connections, a `PING` each every 8 ms | 8 | 6.88 (6.42 to 7.29) | 6.31 (5.78 to 6.72) | 0.56 (0.44 to 0.65) |
| 500 connections, a `PING` each every 12 ms | 8 | 8.13 (7.09 to 8.66) | 7.25 (6.31 to 7.72) | 0.87 (0.76 to 0.94) |
| 20,000 connections, twelve back to back each every 1.5 s | 4 | 25.84 (25.49 to 26.60) | 25.68 (25.29 to 26.37) | 0.16 (0.04 to 0.24) |
| 20,000 connections, a `PING` each every 1.5 s | 12 | 8.53 (8.05 to 9.05) | 8.54 (8.03 to 8.97) | -0.01 (-0.32 to 0.38) |
| 20,000 connections, a claim that waits 40 ms each every 1.5 s | 6 | 14.10 (13.47 to 14.80) | 14.14 (13.50 to 14.72) | -0.04 (-0.20 to 0.12) |
| 20,000 connections, two `PING`s back to back each every 1.5 s | 12 | 26.17 (25.40 to 29.75) | 26.21 (25.46 to 30.00) | -0.04 (-0.27 to 0.19) |
| 1,000 connections, busy at first, then a `PING` each every 100 ms | 14 | 10.26 (8.34 to 11.80) | 10.43 (8.34 to 11.90) | -0.18 (-0.60 to 0.48) |

The first four rows are what the step is for, and the fifth step read
lower in every round of them. The next three are what it must not move,
and they are not told apart. In the last row the fifth step read higher
in 11 rounds of 14, with readings that ran from 8.3 to 11.9 from round to
round (Not settled, below).

`--max-connections 2000000`, where a busy connection sets no bytes aside
and has no timer in either build:

| Requests | Rounds | Fourth step | Fifth step | Fourth less fifth |
| --- | --- | --- | --- | --- |
| 500 connections, a `PING` each every 8 ms | 6 | 6.78 (6.31 to 6.98) | 6.78 (6.34 to 6.96) | 0.00 (-0.05 to 0.05) |
| 20,000 connections, a `PING` each every 1.5 s | 4 | 8.78 (7.97 to 9.12) | 8.85 (8.25 to 9.10) | -0.07 (-0.28 to 0.10) |
| 20,000 connections, two `PING`s back to back each every 1.5 s | 4 | 25.70 (25.29 to 26.10) | 25.59 (25.33 to 25.81) | 0.11 (-0.04 to 0.29) |
| 20,000 connections, twelve back to back each every 1.5 s | 4 | 24.60 (24.07 to 25.26) | 24.61 (24.06 to 25.27) | 0.00 (-0.04 to 0.02) |

What the node holds at rest, Linux. One idle connection's bytes, 110,000
connections opened in steps as in the third step's table:

| After | `--max-connections` | Fourth step | Fifth step |
| --- | --- | --- | --- |
| A `PING` | 2,000,000 | 1,887 | 1,887 |
| Twelve back to back | 2,000,000 | 3,775 to 3,817 | 3,775 to 3,817 |
| A claim on lane 1 | 2,000,000 | 2,181 to 2,223 | 2,181 to 2,223 |
| A `PING` | 200,000 | 1,887 | 1,887 |
| Twelve back to back | 200,000 | 1,846 to 1,886 | 1,871 to 1,903 |

After twelve back to back each, 20,000 connections under
`--max-connections 30000` rested at 59.5 to 60.1 MB with the fourth step
and at 59.2 to 61.8 with the fifth, seven runs of each. Single readings
step by about 2 MB in either build: after two back to back they ran from
57.8 to 60.0 for both. Four of the fifth step's seven readings were on the
upper step (61.1 to 61.8) and none of the fourth's. The reading is taken
3 s after the load, well past the give-back, so if that is the step and
not chance, it is what the allocator keeps, about 100 bytes a connection.

macOS (arm64), the two nodes side by side as on Linux,
`--max-connections 30000`. The node's processor time is read in
hundredths of a second there, which is 0.08 µs a request in the second
row:

| Requests | Rounds | Fourth step | Fifth step | Fourth less fifth |
| --- | --- | --- | --- | --- |
| 500 connections, a `PING` each every 8 ms | 4 | 22.63 (21.22 to 23.88) | 21.08 (19.64 to 22.35) | 1.55 (1.50 to 1.61) |
| 6,000 connections, a `PING` each every 1.5 s | 6 | 14.90 (13.75 to 15.92) | 15.17 (14.50 to 16.08) | -0.26 (-0.83 to -0.08) |

After each row both nodes rested at the same size: 10.6 to 10.8 MB, and
21.6 to 21.8 MB.

Not settled: the second macOS row read higher with the fifth step in all
six rounds, by one to three hundredths of a second of processor time in a
run and once by ten; and the Linux row of connections that slow down read
0.18 µs higher. Both rows are requests to a connection that is not busy:
one that slowed down is busy no more after its first firing. On that path
the step adds a few instructions: a saturating add for each arrival in
`poll_first_byte`, and `settle_activity` reordered. The readings differ by
hundreds of nanoseconds, and on Linux the same path did not move in the
twelve rounds of the fifth row. So chance, or the layout of the two
binaries, is the likelier cause than the rule. Which of them was not
looked into: a second build of the fourth step that differs from the
first only in layout, run side by side with it, would tell.

A review on 19 Dec 2026, at the user's request and in the same session
(not independent), corrected this paragraph, which had said such a
request runs the same code in both builds, and added the idle timeout's
lateness under Consequences.

Not decided here: the TLS record buffer, the HTTP port's buffers, what a
parked claim holds in its shard (about 1.7 KB of the 4.0 KB above), and
whether the node sets its own open-file limit.
