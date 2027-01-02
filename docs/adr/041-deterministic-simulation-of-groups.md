# ADR-041: Deterministic simulation of replicated groups

Status: accepted (2026-12-20). Solo decision on the user's "yes lets work
on this", given in answer to the plan proposed after the Verus pilot
(ADR-040): every member in one process, with a simulated network, clock and
disk, crashes and wiped disks injected, running the real code. No
independent review is claimed. It is idea 9 of the 18 Dec idea notes, its
second layer only (a simulated group); its first layer (one shard's
invariants) and third (histories of real processes) are not decided here.
Step 2 (snapshots) was decided on the same day under the same answer; it
corrects one claim of step 1 and fixes a fault the simulation found in
production code ([Step 2](#step-2-snapshots)). Step 3 (roles and reads)
followed on the same day ([Step 3](#step-3-roles-and-reads)), and step 4
(long runs) after it ([Step 4](#step-4-long-runs)); step 4 corrects step
1's check of who leads and found a fault in production code that it does
not fix. ADR-042 fixes it, and step 5 records what that changed here and
what the next long run found ([Step 5](#step-5-after-the-fix)). ADR-043
fixes the fault in production code that long run found, and step 6 the
scenario's role changes and the wipe's condition
([Step 6](#step-6-role-changes-and-wipes)). ADR-044 fixes the fault the
next long run found, in `OpenRaft`, by taking its release 0.10.2, and step
7 records its seeds and the long runs after it, which pass
([Step 7](#step-7-openraft-0102)). Step 8 adds the daily long run that
step 4 waited for ([Step 8](#step-8-a-daily-long-run)).

## Context

The faults this layer has had were mostly asynchronous ones: a wiped
member that voted, a snapshot store written after its member stopped, a
starved permit pool, a lagging idle timeout. ADR-040's proofs cover two
synchronous rules; the vote proof trusts that the join task opens a ballot
only in a new group, which depends on replies gathered at different times.
The group gate (`crates/wf-consensus/tests/group`, ADR-018 phase 1) runs
OpenRaft with a test state machine on a four-thread runtime in real time.
It drops messages with a seed but cannot replay a run, and it does not run
the member: its join, ballot, peer protocol, roles or bridge.

Source observations, from `crates/wf-consensus/src` at `b7cd63d6`:

- **Network.** TCP appears in four files only: `MemberConfig.listener` is
  a `std::net::TcpListener` (`group/member.rs`), which the member turns into
  Tokio's; `group/join.rs` and `group/peer/server.rs` accept on it; and
  `group/peer/link.rs` dials with `TcpStream::connect`. Frames are read and
  written through `AsyncRead`/`AsyncWrite` already (`group/peer/frame.rs`).
- **Randomness.** OpenRaft's only random draw is the election timeout,
  from its runtime's generator (`openraft-0.10.1` `config/config.rs`
  `new_rand_election_timeout`, `engine/engine_config.rs`). Its Tokio
  runtime's generator is `rand::rng()`, seeded by the operating system,
  which nothing can seed (`openraft-rt-tokio-0.10.1` `lib.rs`). The
  member's code draws nothing.
- **Clock.** OpenRaft's clock is Tokio's (`TokioInstant`), as are the
  proposer's and the read coalescer's. `group/roles.rs` (role changes and
  hand-over), `group/reads.rs` (`read_point`) and the peer server's warning
  throttle use `std::time::Instant`. The member's epoch is the wall clock
  at start (`group/member.rs` `epoch`).
- **Threads.** The member spawns Tokio tasks; it runs work on blocking
  threads only on snapshot paths: `snapshot::aside`, the bridge's
  `install` (`group/machine.rs`), and `frame::send_source`/`receive_into`.
- **Blocking calls.** `Member::start` blocks on its runtime twice;
  `Member::shutdown` waits on a channel for up to ten seconds;
  `Member::hand_over` sleeps its thread while it waits.
- **Storage.** The member reaches storage only through the ports
  `ConsensusLog`, `SnapshotStore` and `ReplicatedMachine`
  (`wf-ports/src/consensus/log.rs`); `wf-consensus` has no normal
  dependency on `wf-storage`.

## Decision

1. **Our own harness, in a new test binary of `wf-consensus`**
   (`crates/wf-consensus/tests/simulation`). It adds no dependency: it
   uses Tokio's `test-util` feature, for tests only, to pause the clock.
   It is a target of its own, as `group` is: the crate has no combined
   test root (ADR-012 combined five others), and the panic hook the
   simulation installs stays out of the `group` tests' process.
2. **One thread, one runtime, a paused clock.** Every member, the
   simulated network and disks, and the scenario run as tasks on one
   current-thread runtime started paused. Time moves only when every task
   waits, straight to the next timer, so a run is a function of its seed
   and seconds of group time take milliseconds. (Step 2 found that one
   thread is not enough: Tokio draws at random too, and the simulation
   seeds it, [Step 2](#step-2-snapshots), Decision 2.)
3. **Seams in production code, each free at run time:**
   - *Transport.* The peer network is a type parameter: `Transport`
     (dial an address, accept on a listener, the stream type) and
     `Listening` (a bound listener, readied on the member's runtime into
     its transport and listener), in `group/transport.rs`. `Tcp` is the
     node's. `MemberConfig`, `Member`, `Peers` and `Link` take the
     parameter with TCP as the default, so the node's code is unchanged and
     the compiled code is TCP's alone.
   - *Start.* `Member::starting` is the start as a future, awaited on the
     runtime the member runs on, and it takes the process epoch.
     `Member::start` blocks on it with the wall clock's epoch, as before.
     The listener is readied first, so a listener that cannot join the
     runtime now fails the start before the bridge restores or the Raft
     starts, not after.
   - *Elections.* `MemberConfig.election_timeout` is the range OpenRaft
     draws a follower's wait from. A node gives `ELECTION_TIMEOUT`, the
     500 to 1,000 ms it used. A simulation gives each member a range one
     millisecond wide that its seed picks, so the draw is fixed and needs
     no generator a test could seed.
4. **What the simulation models.**
   - *Network.* Each connection keeps its order; each write arrives after
     a delay the seed draws. A partition is a black hole: bytes and dials
     wait until it heals, so timeouts fire as they would. A crash resets
     the member's connections and closes its address until it restarts.
   - *Disk.* The log follows the port's contract: appended entries are
     read at once and durable after a delay the seed draws; truncation,
     the vote and the voter mark are durable when the call returns; a
     purge becomes durable later. A crash keeps a prefix the seed draws of
     what was not durable yet, which may cut an append short. A wipe loses
     everything. To test the checks themselves, a disk can instead break
     the contract: it acknowledges appends at once and never keeps them
     (`Appends::Lost`).
   - *Crash.* The crashed start is fenced: its log refuses every change
     and its connections are reset, so its tasks, OpenRaft's included,
     change nothing more as they wind down. A restart starts the member
     again on the same disk, with a new epoch and a new machine.
5. **What it checks.**
   - The same seed runs the same history.
   - No two members lead in the same term, and no task panicked (a panic
     hook keeps each thread's panics, which the runtime would swallow).
     (Step 4 found the first wrong: the group's leader id lets two
     members lead one term, one after the other; who leads is now noted,
     not checked, [Step 4](#step-4-long-runs), Decision 3.)
   - After the faults stop, every member restarts and the group settles:
     every member's log is the same; every acknowledged write is in it
     once, in the order acknowledged; no write is in it twice; and every
     machine applied the same sequence. Restarting every member matters:
     a leader does not hand its own proposals to `apply` (its shards ran
     them already), so only a fresh machine replays the whole log.
   - The checks catch a broken disk: on disks that lose what they
     acknowledged, they report acknowledged writes lost.
6. **Steps.** Each is gated and merged on its own.
   1. The seams and the harness: network, disk, machine, a seeded
      schedule of partitions, crashes and one wiped member at a time,
      and the checks above, over a fixed list of seeds.
   2. Snapshots: snapshot work runs on the runtime thread in a
      simulation instead of a blocking thread; the snapshot store keeps
      what is durable across a crash; checks that a member restored from
      a snapshot and the log holds what one that replayed the log holds.
   3. Roles and reads: replicas, role changes, hand-over and reads; the
      `std::time::Instant` deadlines in `roles.rs`, `reads.rs` and the peer
      server move to Tokio's clock; checks that a read never sees an
      older state than one before it.
   4. Long runs: many more seeds than a gate runs, with the seed of any
      failure printed for replay.

### New files and types (step 1)

Production (`wf-consensus`):

- `src/group/transport.rs`: the traits `Transport` and `Listening`, and
  `Tcp`, the node's transport (a unit struct; it sets `TCP_NODELAY` on
  every stream it dials or accepts, as the member did). `group` exports
  all three.
- `src/group/member/snapshots.rs`: the member's snapshot task and its
  `due` rule, moved out of `member.rs`, which was at 399 of its 400 lines;
  unchanged but for the transport parameter.
- `ELECTION_TIMEOUT` and `MemberConfig.election_timeout` (`member.rs`),
  `Member::starting`, `Peers::over`, and the type parameters above.

The harness (`tests/simulation`, each file's module doc says what it
keeps):

- `main.rs`: the target root and `TestResult`.
- `draws.rs`: `Draws`, the seeded generator (SplitMix64) every draw comes
  from.
- `network.rs`: `Network` (connections, ports, cuts and crashed starts);
  `Start`, one start of one member; `Endpoint` and `Listener`, a start's
  `Transport` and listener; `Bound`, its `Listening`; `Stream`, one end of
  a connection. Private: `Segment`, `Pipe`, `End`, `Connection`, `Port`,
  `State`, `Reading`.
- `disk.rs`: `Disk`, one member's disk across its starts; `Log`, one
  start's `ConsensusLog` on it; `Image`, what a log holds; `Appends`, how a
  disk keeps appends (`Kept`, or `Lost` for the test of the checks);
  `Shelf`, a `SnapshotStore` that holds none. Private: `Change`, `Pending`,
  `State`.
- `machine.rs`: `Recorder`, a `ReplicatedMachine` that records what it
  applied.
- `world.rs`: `World`, the group and its history; `Outcome`, what a write
  came to. Private: `Running`, `Slot`, `Starting`.
- `checks.rs`: `hold`, the checks.
- `scenarios.rs`: the tests and the fault schedule (`Pending`).

### Not changed

- What runs in a node: its types are the TCP ones the defaults name, its
  election timeout range is the one it had, and its start takes the wall
  clock's epoch as before.
- OpenRaft's runtime: still `openraft::impls::TokioRuntime`.
- The group gate of ADR-018 and the proven twins of ADR-040.

## Alternatives

- **turmoil** 0.7.2 (simulated TCP and clock, one runtime per host). The
  member would still need the transport seam, since code under turmoil
  dials with its own `TcpStream`. It adds `turmoil`, `rand_distr`,
  `scoped-tls` and `tokio-macros` to the test graph and turns on Tokio's
  `fs`, `process`, `signal`, `io-std` and `macros` features in every test
  build. Its disk is a file system (`unstable-fs`), while the member
  reaches storage through ports, which an in-memory implementation models
  by their contract. It would save the simulated network: 513 of the
  harness's 1,735 lines.
- **madsim.** It replaces Tokio for the whole build under a `cfg`: a
  second build of everything, and a Tokio stand-in in the production
  graph.
- **A seeded OpenRaft runtime.** `openraft-rt`'s `DeterministicRng` reads
  a task-local seed and panics outside its scope, so every call into
  OpenRaft would have to run inside one. A runtime of our own with a
  thread-local seed needs `thread_local!`, which runtime code may not call
  (`APPROVED_MACROS`). One-millisecond ranges need neither.
- **Loopback TCP with a paused clock.** The clock jumps while the kernel
  holds bytes, so timeouts fire at random.
- **One runtime per member, stepped in turn** (turmoil's way). Dropping a
  runtime is a true crash, but time between members then moves in steps;
  the fences give a crash its effect with exact time.

## Consequences

- The peer network's types name their transport; code that names them
  without one gets TCP.
- A failing seed replays exactly: the test reports the seed and the
  history it ran.
- Limits: one thread finds no data races; the simulated TCP has no
  buffers or back-pressure; the simulated disk follows the port, not
  `wf-storage`'s files (their own crash tests cover those); a member that
  stops after it handed over stops as a crash does, without `OpenRaft`'s
  own shutdown (step 3).

## Design review (solo)

Done by the implementer; no independent review is claimed.

- *A node runs what it ran.* Its types are `Member<Tcp>`, `Peers<Tcp>`
  and `Link<Tcp>`, named by the defaults. `Tcp` dials and accepts as the
  member did: `TCP_NODELAY` on every stream, an accepted stream whose
  option fails dropped, and an accept error returned to the server's
  existing back-off. The election range and the wall-clock epoch are the
  old values. One order changed: the listener is readied first (Decision
  3, *Start*).
- *Cost.* The seams are type parameters, monomorphized: no trait object,
  allocation or indirection is added. `Tcp` is zero-sized, so the field
  it adds to `Member`, `Peers`, `Link` and the read task's `Asking` takes
  no bytes.
- *Ownership.* The seams belong to `group`, which owns the peer network;
  the harness is test code in its own target; Tokio's `test-util` is a
  dev feature of `wf-consensus` only, which `cargo arch` holds to its
  policy entry.
- *Why a run is a function of its seed.* One thread polls every task in an
  order fixed by the wake-ups; OpenRaft waits on several futures with its
  runtime's `select2`/`select3`/`select4`, which poll in argument order
  (`openraft-rt-0.10.1` `async_runtime.rs`), not with Tokio's randomized
  `select!`; the member's runtime code may call no `select!`
  (`APPROVED_MACROS`); its hash maps (`proposer/responder.rs` lanes,
  `peer/parted.rs` mirrors) are looked up by key, never iterated; OpenRaft
  draws from its generator only for election timeouts, fixed by the 1 ms
  ranges. Its `std::time::Instant` deadlines (roles, reads, the server's
  warning) are not reached in step 1: no role changes, no reads, no
  failing accepts. The test that runs seed 7 twice holds this, and fails
  when the ranges are the node's (Checked).
  *Corrected in step 2:* the first claim is wrong. The order of wake-ups
  is itself drawn: a Tokio watch channel parks its waiters in slots Tokio
  picks at random, and `OpenRaft`'s replication streams all wait on one.
  Step 1's two runs of seed 7 matched, but with snapshots two runs of one
  seed parted; the simulation now seeds Tokio ([Step 2](#step-2-snapshots)).

## Checked

Step 1, on 20 Dec 2026. macOS: Apple M4 Max, Rust 1.99.0. Linux results
are those of the CI gate.

Tests first:

- Before the seams existed the simulation did not build:
  `error[E0432]: unresolved imports wf_consensus::group::Listening,
  wf_consensus::group::Transport`, and `error[E0107]: struct takes 0
  generic arguments but 1 generic argument was supplied` for
  `Member<Endpoint>` and `MemberConfig<Bound>`.
- The test of the checks did not build before `Appends` existed
  (`error[E0432]: unresolved import super::disk::Appends`). With the
  option in place but the disk still keeping its appends, it failed:
  `the checks found nothing wrong` (seed 1). With disks that acknowledge
  appends at once and never keep them, the checks report acknowledged
  writes 18 to 21 lost, and it passes. That run also showed what a lost
  log does to a member that led: m1, restarted with its vote for itself in
  term 1 but no log, so no membership, reported itself leader of term 1
  for three seconds, until it crashed again (`Member::leads` follows
  OpenRaft's `current_leader`, which a member reads from its committed
  vote), while its core refused every write sent to it, 22 to 72, as not
  the leader's. Only a disk that breaks the port's contract gets there;
  step 3 checks `leads` against the roles a member can lose.
- With the node's range (500 to 1,000 ms) given to every simulated member
  instead of the 1 ms ranges, the two runs of seed 7 part at the eighth
  write, acknowledged at 5,150 ms in one and 5,149 ms in the other; from
  there they run different histories (term 2 began at 12,589 ms in one and
  13,259 ms in the other; 128 writes against 220). With the 1 ms ranges
  the two runs are equal line for line.

Then, on macOS:

- The four simulation tests pass in 4.4 s: sixteen faulty runs of about
  44 s of group time each (3 s to start, 20 s of faults, 20 s of
  settling) and one of about 23 s, some twelve minutes of group time.
  Seed 7 alone runs in 0.37 s: 81 writes acknowledged; six crashes, a
  wiped disk and six cuts during the faults; terms 1 to 4, the fourth
  after every member restarted.
- `cargo fmt --check`; Clippy on all targets with warnings denied; the
  panic ratchet; `cargo arch` (70 + 4 + 3 + 1 tests); rustdoc with
  warnings denied; `cargo-deny` (advisories, bans, licenses, sources).
- `cargo test --workspace --all-targets`: 3,748 passed, 0 failed, 0
  ignored (before the test of the checks was added; the gate runs all
  four).
- The replica stress run (`stress-replica.sh`: 16 copies, 10 rounds each,
  of the `queue_node` replica tests and the `group` cluster and peer
  tests, on one overloaded machine), on the change twice and on main
  (`b7cd63d6`) between them. A liveness failure is a wait that ran out;
  a look failure is anything else.

  | Run | Look | Liveness, replica tests | Liveness, cluster and peer |
  |---|---|---|---|
  | change, first | 0 | 467 | 48 (34 in round 1) |
  | main | 0 | 467 | 10 |
  | change, second | 1 | 563 | 31 |

  The one look failure is
  `peer::a_member_that_lost_its_log_settles_from_answers_given_at_different_times`:
  its last wait, 5 s, ran out 49.7 s into a test that takes seconds
  unloaded. The same assertion failed the same way in 11 earlier stress
  runs since 2 Dec, of commits without this change. The replica tests,
  which the stress run is judged by, failed as often on the change's first
  run as on main. The cluster and peer counts move with the load from run
  to run (from 7 to 78 in the four runs before these); on the first run
  most came in round 1, where the replica tests also failed twice as often
  as on main (65 against 31).

## Step 2: snapshots

Decided on 20 Dec 2026, under the same answer; solo, no independent review
claimed.

### Source observations (step 2)

From `crates/wf-consensus/src` at `81d4b7a0`, Tokio 1.54.1 and OpenRaft
0.10.1:

- **Blocking threads.** Snapshot work runs on Tokio's blocking threads:
  the store's calls (`snapshot::aside`), the machine's install
  (`Bridge::install`), and the file's reads and writes as its frames go
  out or come in (`frame::send_source`, `frame::receive_into`). A paused
  clock holds while such a task runs (`tokio` `runtime/blocking/schedule.rs`),
  but the thread runs beside the runtime's: when its work ends, against the
  tasks the runtime polls meanwhile, is the operating system's choice.
- **Tokio's own draws.** A watch channel parks each task that waits on it
  in one of eight `Notify` slots drawn from the runtime's generator, and a
  send wakes the slots in turn (`tokio` `sync/watch.rs:422`). `OpenRaft`'s
  replication streams all wait on one watch of the committed position
  (`openraft` `core/raft_core.rs:1276`, `replication/mod.rs:549`), so when
  it moves they wake, and draw their sends' delays from the seed, in an
  order Tokio drew. Tokio seeds its generator from the standard library's
  `RandomState`, anew in each process (`tokio` `loom/std/mod.rs`), unless
  the runtime is given a seed with `Builder::rng_seed`, which exists only
  when Tokio is built with `--cfg tokio_unstable`.
- **A leader's machine runs ahead of its log.** A leader's shards apply a
  round as they decide it and hand it to the proposer at the end of the
  step (`Proposer::propose_prepared`). A node's machine refuses a snapshot
  only while it serves (`wf-node` `composition/replica/machine.rs`,
  `Replicas::snapshot`); once demoted, its export holds whatever its
  shards hold. `GroupResponder::on_commit` answers a round when its entry
  commits, before it is applied. `OpenRaft` keeps a demoted leader's
  responders, and fails a round whose entry is truncated or superseded by
  an installed snapshot (`LogEntryDiscarded`: `run_truncate_log`,
  `discard_client_responders_upto`), which stops the node (ADR-018); a
  round whose entry is neither, before a crash, is never reported lost.

### Decision (step 2)

1. **Snapshot work where the store says.** `SnapshotStore::blocks()`
   (`wf-ports`), true unless a store says otherwise: a store whose calls
   may block on I/O, as the file store's do, has its work run on a blocking
   thread, as before. A store that never blocks answers false, and the
   member then runs that work on the task that asks for it: `aside` runs it
   in place, `hand_over` has the machine install in place, and a snapshot's
   frames are read and written a chunk at a time on the task that moves
   them (`send_here`, `receive_here`). The node's store is the file store,
   which keeps the default.
2. **Tokio seeded, in a build of its own.** The simulation's runtime takes
   its scenario's seed (`rng_seed`). `scripts/simulate.sh` builds the
   simulation's target with `--cfg tokio_unstable`, in `target/simulation`,
   and `scripts/check.sh` runs it after the workspace's tests. Built
   without the flag, the five scenarios are ignored, with a note to run the
   script. The script names itself in `WF_SIMULATION_SCRIPT`, and a test
   fails when the script's build was not seeded (`CARGO_ENCODED_RUSTFLAGS`
   overrides `RUSTFLAGS`; the script unsets it), so a flag lost on the way
   cannot turn the scenarios into ignored passes. The workspace's
   `unexpected_cfgs` lint names the cfg as expected. No other build sees
   the flag.
3. **The simulated snapshot store** (`Shelf`, `tests/simulation/shelf.rs`)
   keeps a member's snapshots to the port's contract as the file store
   keeps them: written and finished, then adopted, which drops the older
   ones. A crash keeps the adopted snapshot (the file store's synced
   rename) and drops the finished ones (the file store removes them as it
   opens); a wipe keeps nothing. Each start works through its own handle,
   which a crash fences, its reads included. Members take a snapshot every
   10 applied entries and keep 5 entries behind it (`SNAPSHOT_EVERY`,
   `KEEP_LOGS`), so a member that falls behind installs one, and restarts
   restore them.
4. **The simulated machine is a node's.** The `Recorder` takes a write as
   the world's leader decides it, before it is proposed, and refuses a
   snapshot while it serves; demoted, its snapshot holds every write it
   holds, as a node's export does.
5. **What step 2 checks**, beyond step 1: two members' logs hold the same
   entry at every index both still hold (each drops its log behind its
   snapshots); every machine holds the same writes, and a mismatch names
   the first place they part; a member that fell behind installs a
   snapshot and then holds what the others hold (a scenario of its own).
   A crashed start's tasks run on until they wind down, but read nothing
   from its disk or its snapshots: a crashed process acts on nothing a
   later start wrote.
6. **A snapshot holds no round past its position.** A demoted leader's
   could, the simulation found (below). Two checks in the bridge:
   - *At capture.* The proposer counts the rounds with changes it is
     handed, before each is sent (`Handed`); the bridge counts this
     start's own entries as it applies them. The machine is captured only
     while the two are equal, that is while every round this start decided
     is in the applied position. Otherwise the member builds from a
     snapshot offered, if newer than its own, or builds none: the builder
     is refused, which `OpenRaft` takes as a refusal, not a fault.
   - *While written.* A shard step that began while the machine served
     can hand a round on after the capture began, and the export may hold
     it. The capture keeps the count it began at (`Unchanged`); a write
     that ends with another count is dropped before it is finished, and
     its parts are forgotten (ADR-022). The build then returns the
     snapshot already held; with none held it fails, which stops the
     member's Raft. That takes a round handed to a member that no longer
     leads; `OpenRaft` refuses it as not the leader's, so the round is
     lost and the node stops anyway (ADR-018).

### The fault the simulation found

With snapshots and a seeded Tokio, seeds 2 and 34 failed the checks; with
the two checks above, every seed passes.

- *Seed 34.* m1, leading term 1, was cut off at 7,970 ms. At 7,987 ms its
  shards decided write 34 (its quorum still looked fresh) and handed it on;
  the entry never reached a quorum, and at 10,987 ms the client gave up on
  the write (unknown). m1 was demoted at 10,424 ms, and at 11,410 ms built
  a snapshot whose machine held write 34, at a position below it. m1's
  later starts restored that snapshot, and m2 installed it from m1 at
  22,510 ms; m3 never held 34. The checks: `m2 applied 82 writes, m1 81;
  they part at the 34th: Some(34) and Some(35)`.
- *Seed 2.* m3 decided write 190 at 22,121 ms, was demoted at 25,169 ms,
  and at 26,006 ms snapshotted a machine holding 190. The world stopped it
  for the lost write 62 ms later, as a node stops, but its restart restored
  190: `m3 applied 166 writes, m1 165; they part at the 166th: Some(190)
  and None`.

A node does the same: its machine refuses a snapshot only while it
serves, and its export holds what its shards hold. An unknown outcome lets
a write either hold or not, but not hold on some members only; a snapshot
installed on a follower, or restored after a restart, made it so. The
times above are from a trace kept for the diagnosis and then removed.

### New files and types (step 2)

Production, `wf-ports`: `SnapshotStore::blocks`, a provided method.

Production, `wf-consensus`:

- `src/group/machine/snapshots.rs`: the bridge's snapshot methods
  (`restore`, `install`, `offer`, `newer`, `capture`), moved out of
  `machine.rs`, which would have passed 400 lines, and `hand_over`, the
  machine's install on a blocking thread or in place.
- `src/group/proposer.rs`: `Handed`, the count of rounds handed on, per
  lane; its private `Lane`, one count on a 128-byte line of its own;
  `COUNTED_LANES` (64). `Proposer` holds the count and `start` takes it.
- `src/group/machine.rs`: the bridge's `handed` and `own_applied` counts,
  and `Bridge::handed`, which gives the proposer its count.
- `src/group/snapshot.rs`: `aside` takes whether the store blocks;
  `Unchanged`, the count a capture began at; `Capturing`, the channel the
  machine's capture comes on; `Capture::written` and `Capture::held`.
- `src/group/peer/frame.rs`: `send_here`, `receive_here`, and
  `left_after`, the length check that `forward` and `skip` repeated.
- `src/group/peer/link.rs`: `Follows` carries whether the store blocks.

Tests in `wf-consensus`'s `src`: `group/testing.rs` gains `Nonblocking`, a
store in memory that refuses any work on another thread than its own
(private: `Files`, `Sink`, `Source`, `on`, `missing`);
`group/machine/tests/inline.rs` and `group/peer/tests/inline.rs` (snapshot
work done in place); `group/machine/tests/decided.rs` (the two checks); a
counting test in `group/proposer/tests.rs`.

The harness: `shelf.rs` (`Shelf`, a member's snapshots across its starts;
`Snapshots`, one start's `SnapshotStore`; private `State`, `Sink`,
`Source`); in `machine.rs` the `Recorder` gains its decided writes and
snapshots (private `Held`, `Copy`); in `world.rs` private `Serving`, the
member a write goes to. `disk.rs` loses the step-1 `Shelf`.

Tooling: `scripts/simulate.sh`; `unexpected_cfgs` in the workspace's
`Cargo.toml`.

### Alternatives (step 2)

- **Tokio left unseeded.** A failing seed would not replay, and the test
  that runs one seed twice fails. No stable Tokio API seeds the generator.
- **Snapshot work on blocking threads in the simulation too.** Their
  completions interleave with the runtime's tasks as the operating system
  schedules them.
- **The check in the node's machine.** `Replicas` could refuse a snapshot
  while a shard holds a round not yet applied, but it does not know which
  rounds have been applied in the log's order; the bridge sees both counts,
  and covers every machine.
- **Stopping a demoted leader with rounds outstanding.** Its rounds may
  still commit under the next leader; every change of leader under load
  would restart a node. The checks refuse only the snapshot.
- **One shared count.** Every shard thread would add to one cache line;
  a line per lane keeps each shard on its own.

### Design review, step 2 (solo)

Done by the implementer; no independent review is claimed.

- *A node runs what it ran.* The file store keeps `blocks()` true, so every
  snapshot path takes its blocking thread as before; the choice is one
  branch per snapshot call or stream, not per chunk. `left_after` is the
  check `forward` and `skip` made inline, unchanged.
- *Cost on the request path.* Per round with changes, one `fetch_add`
  (release) on the shard's own line before the round is sent; per own
  entry applied, one `fetch_add` on the bridge's count, from `OpenRaft`'s
  one state machine task. Per snapshot built, 64 loads. Memory: 8 KiB per
  member start (64 lines of 128 bytes). Measured below.
- *Why equal counts mean nothing undecided is held.* Every round counted
  is one entry: the proposer writes each proposal as an entry of its own
  (`write_many`), and a batch refused for the lease is refused before it
  is appended (`openraft` `RaftCore::write_entries`), so offering it again
  writes each entry once. The bridge counts only this start's own entries,
  and each is applied once. So the applied count never passes the handed
  one, and meets it once every round's entry is applied. An own entry
  never applied is one `OpenRaft` discarded, and that fails its round and
  stops the node; so a start that goes on is one whose counts meet again,
  and its snapshots resume.
- *Ordering.* The proposer adds before it sends; the bridge adds as it
  takes the entry; `capture` reads both before it asks the machine. A
  round handed in a step that began while the machine served but ended
  after `capture` read the count is the one race, and *While written*
  covers it: a shard handles the export in a later step, after that
  step's round was counted.
- *Ownership.* The count belongs to the proposer, which is handed the
  rounds, and is read by the bridge, which captures the machine; both
  live in `group`. `Nonblocking` is test code in `src/group/testing.rs`,
  compiled for tests only.
- *The unstable flag.* It reaches only the simulation's build, in its own
  target directory. Of the 188 packages the workspace takes from
  crates.io, only Tokio reads it; it adds no package (the dependencies
  Tokio adds under it are optional, behind features nothing enables:
  `io-uring`, `taskdump`, `tracing`), and Tokio's current-thread scheduler
  gains poll hooks that
  stay empty unless set (`runtime/scheduler/current_thread/mod.rs`). The
  simulation sets only the seed.

Open, not fixed here:

- A rare race of re-promotion with an install: a member that installs a
  snapshot while its own rounds are outstanding, and leads again before
  `OpenRaft` discards them, could apply a later own entry the install took
  out of its machine. Not seen in the simulation; step 3's roles and
  reads may reach it.
- `take_group_round` returning none (an encoding failure not seen in
  practice) fails its shard (`wf-node` `supervision/shard/driver.rs`): from
  then on the rounds it decides are answered unavailable, and neither
  proposed nor counted, so a demoted machine's snapshot could still hold
  them.
- The lifeline (`wf-node` `supervision/lifeline.rs`) watches lost rounds,
  signals and its input, not a Raft that stopped; a failed build leaves
  the node up without its group member. This predates the change; the
  build fails only when the node stops for a lost round anyway.

### Checked (step 2)

On 20 Dec 2026. macOS: Apple M4 Max, Rust 1.99.0. Linux results are those
of the CI gate.

Tests first:

- The tests of snapshot work done in place (`machine/tests/inline.rs`,
  `peer/tests/inline.rs`) did not build before the seam: `error[E0407]:
  method blocks is not a member of trait SnapshotStore`, and
  `error[E0061]` for `send_source` and `receive_into`, which took one
  argument fewer. With `blocks` in place but the work still on blocking
  threads, both failed: `work for a store that never blocks ran on another
  thread`.
- With step 1's store, which holds no snapshot, the scenario of a member
  that fell behind failed: `m3 installed no snapshot`.
- Unseeded, with snapshots, the test that runs seed 7 twice failed. Three
  processes ran three histories, which parted at write 147 (19,640 ms in
  one of them), and three traces of every send, which first differ at
  10,653 ms, in the order of two sends on one connection. Seeded, the
  three processes ran one history and one trace, byte for byte.
- Seeded, seeds 2 and 34 failed the checks as told above, three runs in
  a row, the same way each time.
- The tests of the two checks (`machine/tests/decided.rs`) did not build
  before the count existed (`error[E0599]: no method named handed`, eight
  times). With the count but not the checks, three of the four failed;
  the fourth, which sums the lanes, passed. With the checks, all four
  pass, and so do seeds 2 and 34.
- The test that the proposer counts what it is handed was written after
  the line that counts, not before it. Without that line it fails (`left:
  0, right: 2`); it is not claimed as test-first.
- The guard of the script: with `CARGO_ENCODED_RUSTFLAGS` set, the script's
  build lost the flag, the five scenarios were ignored, and the guard
  failed (`scripts/simulate.sh built the simulation without --cfg
  tokio_unstable, so every scenario was ignored`). With the script
  unsetting it: eight passed, none ignored.

Then, on macOS:

- `bash scripts/simulate.sh`: the eight tests pass in 4.3 s. A cold build
  of the seeded target takes 12 s on this machine.
- `cargo fmt --check`; Clippy on all targets with warnings denied, in the
  normal build and in the seeded one; the panic ratchet; `cargo arch`;
  rustdoc with warnings denied; `cargo-deny` (advisories, bans, licenses,
  sources); doc tests; `cargo reference`; `cargo progress`; the parity and
  lint tests.
- `cargo test --workspace --all-targets`: 3,754 passed, 0 failed, 5
  ignored (the scenarios, built without the flag; the guard came after
  this run, and passes without the flag too).
- Cost, the target case and one check against regressions: the replica
  A/B (`ab_replica.py`: three members on fresh data, the SDK queue
  benchmark's four clients sending 200,000 flows to the leader), main
  (`81d4b7a0`) against the change, release builds, alternating, six runs
  each, in two sets of three. Medians:

  | | Flows/s | Leader CPU, ms per 1k flows | Followers' CPU, ms per 1k flows |
  |---|---|---|---|
  | main | 241,897 | 3.05 | 1.8 |
  | change | 242,516 | 3.05 | 1.8 |

  Runs moved from 233,900 to 260,653 flows/s within an arm, with the
  machine's load at 2.4 to 8.7.
- The replica stress run, as in step 1, in three pairs of the change and
  main (`81d4b7a0`). No look failure in any of the six runs; in the
  snapshot tests (`replica_parts`) every failure was a member that took no
  snapshot within 60 s, its node still up.

  | Pair | Copies | `replica_parts` failures, change | main |
  |---|---|---|---|
  | Every replica test, main run after the change | 16 each | 192 | 108 |
  | `replica_parts` only, main run after the change | 16 each | 224 | 152 |
  | `replica_parts` only, both at once | 8 each | 68 | 58 |

  Run one after the other, the change failed more often, by 78% and 47%
  (479 against 347 over every replica test in the first pair). Main's own
  code moves as much from run to run: the same code at `8f2cd699` (step 1
  before its ADR's checks were written) and `81d4b7a0` gave 184, 237 and
  108 `replica_parts` failures in three runs of every replica test. Run at
  once, under one load, the two came within 10. Of the four tests, one has
  a member capture its machine after it led
  (`a_member_that_led_writes_every_finished_flow_once_it_follows`), where
  the checks can refuse: 14 against 11. In
  `a_leader_fetches_only_the_parts_it_does_not_hold` the leader's machine
  serves, and refuses a capture with the checks or without them: 22
  against 23. The rest of the gap, 32 against 24, is member 2's, in the two
  tests where it never leads, so both its counts stay 0 and neither check
  can refuse it. Traced in the second pair, the bridge's refusals were one
  round apart, while a member led, and none repeated, where a refusal that
  held would come again every 200 ms. The stress run is taken as showing
  no change.

## Step 3: roles and reads

Decided on 20 Dec 2026, under the same answer; solo, no independent review
claimed.

### Source observations (step 3)

From `crates/wf-consensus/src` at `ca98d9ba`, and `crates/wf-node/src`:

- **Waits on the standard clock.** `roles::change` and `roles::asked` try
  a change refused for now again for up to `TRY_FOR` (5 s), and
  `roles::keep` hands leadership on once every entry was committed for
  `SETTLED` (200 ms; gone since 2 Jan 2027, ADR-020) and asks again after
  `HAND_AGAIN` (500 ms), all
  measured with `std::time::Instant`; so are `reads::read_point`'s `LEADER`
  (5 s) and the peer server's warning. Their sleeps are Tokio's. On a
  paused clock the sleeps move group time and the standard clock hardly
  moves, so a wait meant for 5 s lasts until the process itself has spent
  5 s: a read on a member cut off had no answer after 60 s of group time
  (Checked).
- **Hand-over blocks its thread.** `Member::hand_over` waits for another
  leader with `std::thread::sleep` (`roles::handed`). The binary calls it
  on a blocking thread of its own runtime (`wf-node` `main.rs`), not the
  member's; tests call it on their own threads.
- **What a node's read waits for.** A read is answered once its member
  applied what the leader had committed when it arrived
  (`Reader::when_current`). The shard then answers it in a round without
  changes: at once while every round the shard proposed has finished its
  commit and the node is not poisoned (`wf-node` `release_group`,
  `group_read_caught_up`), otherwise behind those rounds on their lane,
  which fails it once one of them was lost (`proposer/responder.rs`,
  `LaneQueue::lost`).
- **`Member::leads`** is read by no code in a node, only by tests and the
  simulation's look at who leads. A leader demoted to a replica leads on
  until it has handed over (ADR-034), so a replica that leads is, for a
  while, expected.

### Decision (step 3)

1. **Tokio's clock for the member's waits.** `roles` and `reads` measure
   with `tokio::time::Instant`, as does the peer server's warning. In a
   node it reads the standard clock: the feature that lets a test pause it
   (`test-util`) is a dev-dependency feature only, in four crates. In a
   simulation it is the group's paused clock, as `OpenRaft`'s, the
   proposer's and the read coalescer's are already.
2. **Hand-over as a future.** `Member::handing_over(wait)` sets the
   stopping flag and waits on the runtime's clock for another member to
   lead (`roles::handed`, now async). `Member::hand_over` blocks on it on
   the member's runtime (`Handle::block_on`), so a node runs the same
   wait. It is called from a thread no runtime polls tasks on, as the
   binary's blocking thread and the tests' threads are.
3. **Roles, hand-overs and reads in the simulation.**
   - *Replicas and role changes.* A world may start members that join as
     replicas. A change is asked of any member (`Member::change`), which
     asks the leader it knows.
   - *Hand-over.* A member stops as a node does: its machine takes no
     more writes (`Recorder::stop_serving`, as `Replicas::stop_serving`),
     it hands over (`Member::handing_over`), then it stops as a crash
     does: the node's shutdown closes its log and its snapshot store, which
     the fences do. `OpenRaft`'s own shutdown is not run.
   - *Reads,* as a node answers them: `when_current`, then the writes the
     machine holds, then, unless every write the start proposed is
     committed, a round without changes on their lane
     (`Proposer::propose` with no body), which fails once one was lost. A
     read whose start stops gets no answer, at once, as a client of a
     stopped node sees its connection drop; so does a role change.
   - *The scenario.* Three voters and a replica; step 1's faults; a client
     writing; two clients reading on members the seed draws; every second
     or two a replica made a voter and then a voter made a replica, each
     asked of a member the seed draws, or the leader stopping with a
     hand-over and starting again. Over the gate's twelve seeds, settled as
     before.
4. **What step 3 checks**, beyond steps 1 and 2: a read answers only with
   writes the group took, in the order it took them; it holds every write
   acknowledged before it began; and no read saw fewer writes than one that
   ended before it began. Three waits end in group time: a read on a member
   cut off is refused after 5 s, a role change asked of one after its one
   ask (10 s), and a leader that stops hands over within 2 s. One seed of
   the scenario runs one history.

### What the checks found

Nothing in production code. They first failed on seeds 1 and 13 because
the simulation's reads did not follow the node's rule: a read was answered
at once once every write of its start had been answered, a lost one
counted, so a read on a member whose write had just been lost saw it (seed
13: m4's write 110 was refused at 10,492 ms, and a read on m4 in the same
millisecond saw 110). A shard answers at once only while every round it
proposed finished its commit, which a lost one never does; with that rule
every seed passes. The runs also showed a stopped start's reader answering
up to 10 s after its member stopped; the simulation now ends such a read
at once.

### New files and types (step 3)

Production, `wf-consensus`: `Member::handing_over`; `roles::handed` is
async. No new type.

The harness:

- `tests/simulation/world/reads.rs`: `Seen`, what a read saw; `Read`, one
  read, for the checks; `read`, `values`, and `unless_stopped`, the wait a
  client of a stopped member gives up; private `Reaching`.
- `tests/simulation/world/roles.rs`: `change`, `handing_over`, and the
  world's `leading`, `roles`, `start_of` and `retire`.
- `tests/simulation/scenarios/reads_and_roles.rs`: step 3's tests and their
  tasks (`reader`, `swap`, `hand_over_and_stop`, `roles`, `served`).
- In `world.rs`, `World::new` takes voters and replicas, a slot keeps
  whether it joins as a voter, a start's writes not committed are counted,
  reads are kept, and starting a member that runs is a fault of the
  scenario; `Recorder::stop_serving` in `machine.rs`; `reads_kept` in
  `checks.rs`.

Tests in `wf-node`: `replica_handover.rs` gains
`a_leader_asked_from_another_runtime_s_blocking_thread_hands_over`.

### Alternatives (step 3)

- **A clock passed in**, a trait the member's waits read and the
  simulation stands in. Its other waits are Tokio's already; one clock is
  simpler, and Tokio's is the standard one in a node.
- **`hand_over`'s own loop beside an async one.** Two copies of one wait,
  and the simulation would run the copy.
- **An async `shutdown`.** `Member::shutdown` waits on a channel for
  `OpenRaft`'s shutdown on the member's runtime, which one thread cannot
  do. The fences do what its first step does (the log and the store
  closed); `OpenRaft`'s shutdown is left out.
- **`leads` checked against roles,** as step 1 proposed: a leader demoted
  to a replica leads on by design until it has handed over, and no node
  code reads `leads`. The checks look at what clients see instead.
- **Linearizability searched over the whole history** (as Knossos does):
  for writes of single values and reads of the whole state, the three read
  checks cover what such a search would find, at a cost linear in the
  writes and quadratic in the reads.

### Design review, step 3 (solo)

Done by the implementer; no independent review is claimed.

- *A node runs what it ran.* Each wait is as long as before. Tokio's
  `Instant` without `test-util` reads the standard clock (`tokio`
  `time/clock.rs`). `hand_over` now waits on the member's runtime rather
  than sleeping its own thread: the same 10 ms looks, on a runtime with
  threads to run them. `Handle::block_on` panics on a thread that polls a
  runtime's tasks; a blocking thread of another runtime is not one
  (`tokio` `runtime/context/runtime.rs`, `enter_runtime`), and the new
  `wf-node` test calls it from one, as the binary does.
- *Cost.* No wait on a request's path changed its work: `read_point` runs
  once per batch of reads that asks the leader and reads its clock once
  per ask, the same clock as before in a node.
- *Ownership.* Roles and reads stay `group`'s; the reads' model, role
  changes and hand-overs are the simulation's, in `world`'s children.
- *The read model is the node's rule,* not a stricter one: a read that is
  answered at once in a node is answered at once in the simulation, and
  one that waits behind its lane waits there.

Open, not fixed here:

- `Member::shutdown`'s wait for `OpenRaft` is not simulated (above).
- Step 2's re-promotion race was not seen in step 3's runs either.
- Step 2's lifeline gap stands.

### Checked (step 3)

On 20 Dec 2026. macOS: Apple M4 Max, Rust 1.99.0. Linux results are those
of the CI gate.

Tests first:

- The hand-over test did not build before the future existed:
  `error[E0599]: no method named handing_over found for struct
  Rc<Member<Endpoint>>`. With `handing_over` and `roles::handed` on Tokio's
  clock, but `keep`, `change`, `asked` and `read_point` still on the
  standard one, the three tests failed: `m1 handed over to None after 5s`,
  and `Err(Elapsed(())) after 60s` for the read and for the role change,
  in group time. With the clocks moved, all three pass.
- The read checks were written before the scenario first ran; their first
  failures were the model's, as told above.
- The `wf-node` test of the binary's call was written after `hand_over`
  changed, and passes; it is not claimed as test-first.

Then, on macOS:

- `bash scripts/simulate.sh`: the thirteen tests pass in 6.8 s, four runs
  in a row. In the step-3 scenario each of the twelve seeds acknowledged 74
  to 262 writes and answered 62 to 196 reads (0 to 4 refused, 18 to 83 on
  a member down), through 9 to 16 crashes, 2 to 7 cuts and up to two wiped
  disks; in all, 26 role changes were made and 22 leaders handed over. Six
  hand-overs found no other leader within 5 s, each while its leader, or
  every other voter, was crashed, wiped or cut off. Seed 7 of the scenario
  ran one history (586 lines) in two processes, byte for byte.
- `cargo fmt --check`; Clippy on all targets with warnings denied, in the
  normal build and in the seeded one; the panic ratchet; `cargo arch`;
  rustdoc with warnings denied; `cargo-deny`; doc tests; `cargo
  reference`; `cargo progress`; the parity and lint tests.
- `cargo test --workspace --all-targets`: 3,756 passed, 0 failed, 10
  ignored (the scenarios, built without the flag).
- Cost: no A/B. No code on a request's path does more work: `read_point`
  reads, as often, the clock it read before (Tokio's `Instant` is the
  standard one in a node), and the hand-over runs once, as a node stops.
- The replica stress run as a concurrent pair with main `ca98d9ba`: eight
  copies of each, ten rounds, both started at once, over the `replica`
  tests and those of `_trim`, `_frames`, `_lease`, `_reads`, `_parts`,
  `_roles`, `_handover` and `_stop`. The change failed 284 times, main
  258, every failure a wait that ran out or a refusal after one. Six
  asserts failed against main's three, all refusals: reads answered
  `Err(Reroute)` (two against three in `replica_reads`, two in
  `replica_roles`); a role change was still refused as under way after its
  5 s (`replica_roles`); and the new hand-over test once saw no other
  leader within its 10 s (main's own hand-over test ran out once too). No
  read saw an older state and no acknowledged write was lost. The roles
  tests run no code this step changed: in a test process where no clock
  was ever paused, Tokio's `Instant::now()` is the standard library's
  (`tokio` 1.54.1, `time/clock.rs`), and they never hand over.

## Step 4: long runs

Decided on 20 Dec 2026, under the same answer; solo, no independent review
claimed.

### Source observations (step 4)

From the harness and `crates/wf-consensus/src` at `28b2beb3`:

- **A run had no bound.** `simulate` blocked on its scenario. With the
  clock paused, a scenario whose tasks all wait on each other, and on no
  timer, parks the runtime for good: Tokio has no timer to move time to. A
  long run would stop at that seed and print nothing.
- **Seeds can run on threads of one process.** Each run builds its own
  runtime on its own thread, and the panic hook keeps each thread's panics
  apart. `wf-consensus` keeps no state for the whole process on the
  simulation's path (its one `static` numbers the in-crate tests' paths,
  under `#[cfg(test)]`), and `OpenRaft` draws at random only for an
  election timeout, from the member's one-millisecond range. libtest
  already runs the gate's scenarios on threads of one process.
- **Leader ids.** The group's `LeaderId` is `OpenRaft`'s `leader_id_adv`
  (`group.rs`), its default, which no ADR chose. A vote is a term and a
  member, ordered by both, so after one member led a term a voter may
  still vote for a higher member in the same term: two members may lead
  one term, one after the other. Step 1's check that no two do holds only
  under `leader_id_std`. ADR-019's ballot compares terms (`ballot.rs`),
  and `Member::term`'s doc says the term changes whenever leadership does.
- **What a member that lost its data answers.** ADR-019's ballot holds
  back its vote: the peer server refuses votes, pre-votes and leadership
  transfers while the ballot does not vote, but answers appends and
  snapshots whatever it says (`peer/server.rs`, `handle`). A member that
  lost its log lost its vote with it, so it takes any leader's entries,
  an old term's included.
- **A client's waits.** In the simulation, a read or a role change waited
  for its answer as long as its member took. A read on a leader cut off
  waits for its round without changes (step 3), which commits only once
  the network heals; a role change asked of the leader itself waits for
  `OpenRaft` to commit it (`roles::change` sets no bound). A node's client
  gives up on either.

### Decision (step 4)

1. **A long run, in the simulation's test binary**
   (`scenarios/long_runs.rs`). It runs step 1's and step 3's scenarios on
   each seed of a range, a seed at a time on each of a number of threads
   (the host's CPUs unless `WF_SIMULATION_THREADS` says), and checks each
   run as the gate does. A run that broke is told as soon as it ends: its
   seed, what broke, whether a second run of the seed ran the same history
   and broke the same way, and the command that runs the seed alone. A long
   run of one seed prints the history of each of its runs, broken or not.
   Its test is ignored unless asked for, and refuses to run on an unseeded
   Tokio, where seeds do not replay. `bash scripts/simulate-seeds.sh
   FIRST..END` (or `SEED`) runs one through `scripts/simulate.sh`'s seeded
   build.
2. **A bound on each run, and on the long run.** `simulate` fails a
   scenario still running after 600 s of group time (`HUNG`, ten times step
   3's scenario), naming its seed. A scenario that stopped, on an error, a
   panic or the bound, is a run that broke, told with its tasks' panics and
   its history (a world keeps its history in a thread-local as well, since
   the world goes with the scenario); the long run goes on. A task that
   never yields stops group time too, and nothing on the runtime can end
   it: if no run ended for five minutes of the host's clock (`STUCK`), the
   long run fails and names the runs still going.
3. **Who leads is noted, not checked.** The world notes each member seen
   leading each term, once (`m3 leads term 4`). Two leaders of one term
   break nothing by themselves under `leader_id_adv`; the log, machine and
   read checks hold what they could break.
4. **Clients give up.** A read waits 10 s for its answer (`READ_WAIT`,
   past the 5 s a member takes to refuse one it cannot answer) and a role
   change 30 s (`CHANGE_WAIT`, twice what a member asking the leader takes
   to give up); then its client gives up, as a node's does, and the history
   says so. A read given up on saw nothing, and the checks pass over it.
5. **A seed fixed is tested by the gate.** A seed a long run found broken
   gets a test that holds what it found, once fixed: 1043 (two leaders of
   term 4, every check held), 1149 (a read given up on) and 1771 (a role
   change given up on). The gate's twelve seeds stay as they are.
6. **No daily job yet.** Long runs still break on seeds with a wiped disk
   (below), so a job each morning would fail each morning. A daily job,
   trying a new block of seeds each day, comes once long runs pass.

### What the long runs found

Seeds 1000 to 2999 of both scenarios: 4,000 runs on 16 threads. Every run
that broke broke the same way on its second run.

- First, 72 runs broke. 45 were the harness's: 30 saw two leaders of one
  term (Decision 3) and 15 hung (Decision 4).
- With those fixed, 27 broke, in three ways (seeds of step 1's scenario,
  F, and of step 3's, S):
  - 22 failed `OpenRaft`'s debug assertion that a replication request's
    entries follow its previous log id (`replication/stream_state.rs:116`):
    S 1029, 1410, 1426, 1623, 1711, 1988, 2008, 2040, 2109, 2444, 2556,
    2971; F 1074, 1233, 1731, 1811, 2165, 2243, 2321, 2722, 2756, 2833.
  - 2 failed `OpenRaft`'s debug assertion that an entry at or below a
    member's commit point is the one it committed
    (`raft_state/log_state_reader.rs:25`), and the machines parted: F 1859,
    2991.
  - 3 settled with a member or two that had applied fewer writes than the
    others: S 1766, 2142, 2915 (in 2142, m3, wiped while it led, and the
    replica m4 applied none; m1 applied 53).
- All three kinds need a wiped disk, as far as these seeds tell: with
  wipes taken out of the schedule (a change made for that run, not kept),
  the same seeds broke only in the harness's two ways (49 runs).

**A fault in production code: a member that lost its data takes an old
leader's entries** (seeds 1859 and 2991). ADR-019 keeps such a member's
vote back until it caught up, so that "a group with one member down and
another that lost its data has no majority until one of them is back".
It does not keep back the member's acknowledgments, and an acknowledgment
counts toward a commit as a vote counts toward an election. Seed 1859,
step 1's scenario: m1 led term 2 and was cut off at 12,708 ms. m3 was
elected in term 3 at 14,629 ms with m2's vote, so a majority had voted in
term 3 and no leader of term 2 could commit again. m2's disk was wiped at
15,070 ms. At 16,343 ms the network healed and m3 crashed. m1, which never
heard of term 3, replicated to m2, which had lost its vote with its log
and took term 2's entries; with m2's acknowledgments m1 committed writes
146 to 161, and its client was told so. m3's log, whose last entry is of
term 3, wins an election against m1's, whose last is of term 2: m3 led
term 5 from 24,298 ms. A leader's log replaces a follower's where they
differ, so in a release build, where the assertion is not compiled, the
group's log would lose those sixteen acknowledged writes; in the
simulation's debug build the assertion fails first, on a member sent an
entry other than the one it committed. Seed 2991 fails the same
assertion. Not fixed here: the ballot has to hold back what such a member
acknowledges, not only its vote, and under `leader_id_adv` it has to
compare leader ids where it compares terms, which `Status` answers do not
carry. A following step fixes it, with these seeds as its tests (ADR-042,
and [step 5](#step-5-after-the-fix)).

**A replication stream to a member whose log went back** (the 22 runs of
the first kind). Seed 1074, step 1's scenario: m1 led term 1 throughout;
m3's disk was wiped at 3,000 ms, and m3 started again at 4,991 ms. m1's
stream to m3 asked for the entries after index 25 and got them from index
27. A log's read starts after a purged prefix (the node's log and the
simulated disk read the entries they keep, as `OpenRaft`'s reader allows),
so the leader seems to have purged index 26 while its stream to m3, set
back when m3's log went back (members allow log reversion, ADR-019), read
from there. In a release build the assertion is not compiled, and the
member's log refuses an append that leaves a gap (`EntryLogError::Gap`):
that member stops on a storage error until it starts again, a stall, not
a loss. Open: looked at again once the fault above is fixed, since that
fix changes what a member that lost its data takes.

**Members behind once settled** (the 3 runs of the third kind): not looked
into yet. Whether a member that lost its data was left with no leader it
could catch up from, or the fault above caused them, is open; the next
long run after the fix tells (step 5: a group of two voters that lost one
voter's data).

### New files and types (step 4)

No production code changes.

- `tests/simulation/scenarios/long_runs.rs`: `Scenario` (`Faults`,
  `Served`, and `Lossy`, which must break, to test the long run), `Ran`,
  `Broke`, `News`, `Heard`; `long_run` and its helpers; `STUCK` and
  `PROGRESS_EVERY`; the long run's test, ignored, and the test of the long
  run itself.
- `scripts/simulate-seeds.sh`.
- `scenarios.rs`: `HUNG` and `simulate`'s bound; tests of the bound, of a
  stopped run's history, and of seed 1043. `reads_and_roles.rs`: `served`
  is its parent's to use; tests of seeds 1149 and 1771.
- `world.rs`: `World::notes` and the thread-local `NOTES`; who leads is a
  set of terms and members, and `World::violations` is gone.
- `world/reads.rs`: `Seen::Unanswered` and `READ_WAIT`. `world/roles.rs`:
  `CHANGE_WAIT`.

### Alternatives (step 4)

- **More seeds in the gate.** Each adds its time to every push; the gate
  keeps twelve, and the long runs go wide.
- **A binary of its own** (a `[[bin]]` or an example): the simulation's
  modules and its seeded build live in the test binary; a second target
  would build them twice.
- **A process for each seed**, so an abort (a panic while a panic unwinds,
  a stack overflow) ends one run, not the long run: a process for each
  costs more than most runs. The watchdog covers a hang; an abort has not
  been seen.
- **`leader_id_std`**, one leader a term, so step 1's check would hold:
  it changes the log ids every member stores, a decision of its own, not
  the harness's.
- **A daily job now:** it would fail every day until the wiped-disk seeds
  pass (Decision 6).
- **Shrinking a failed run** (as `proptest` does): a new dependency, and a
  seed's history is not a value that shrinks; the history a seed prints
  is what replays it.

### Design review, step 4 (solo)

Done by the implementer; no independent review is claimed.

- *A node runs what it ran.* No production code changed.
- *Runs on threads.* What a run shares with its thread outlives it only
  in the thread-locals: its panics, which the checks or the report take,
  and its history, which the next world clears. The scenario is run under
  `catch_unwind` with `AssertUnwindSafe`: the runtime and the world unwind
  with it, and nothing else holds their state. That a seed replays on any
  thread is what each report checks: all 222 runs that broke over the
  five long runs of seeds 1000 to 2999 broke the same way a second time,
  on whichever thread took them.
- *The client's waits* are the simulation's, not the node's: a node's own
  waits are unchanged. Each is longer than the member's own refusal, so a
  read or change the member would refuse is still seen refused. (Step 5
  corrects this for reads: a read that came while the member looked for a
  leader for another may wait for both looks.)
- *Cost.* The gate runs six more tests, all of them quick (Checked).

Open, not fixed here:

- The fault of seeds 1859 and 2991, and the two other kinds above.
- A role change asked of the leader itself waits for its commit with no
  bound, while one asked of another member ends within about 15 s
  (`ASK_FOR`, then `TRY_FOR`): a leader cut off holds its caller until the
  network heals. A client of a node gives up; no task is left behind,
  since the wait ends with the partition.
- An abort ends a long run without naming its seed.

### Checked (step 4)

On 20 Dec 2026. macOS: Apple M4 Max (16 cores), Rust 1.99.0. Linux
results are those of the CI gate.

Tests first:

- The bound's test was written before the bound: the scenario that never
  ends ran until an alarm stopped it after 30 s of the host's clock (exit
  142). With `HUNG` it passes at once.
- The long run's own test was written before the long run, and did not
  build: `error[E0433]: cannot find type Scenario` and `error[E0425]:
  cannot find function long_run`. With them it passes in 1.26 s.
- Seed 1043's test failed on step 1's check: `m3 and m1 both lead term
  4`. With who leads noted, it passes and every check holds. The stopped
  run's test did not build before `World::notes` (`error[E0599]`).
- Seed 1149 hung in a long run (`the scenario stopped: seed 1149 still ran
  after 600s of group time`); its test did not build before
  `Seen::Unanswered` (`error[E0599]`), and passes with `READ_WAIT`.
- Seed 1771's test, with reads bounded and role changes not, failed:
  `seed 1771 still ran after 600s of group time`. It passes with
  `CHANGE_WAIT`.

Then, on macOS:

- Long runs. Seeds 1000 to 1049 on one thread: 53 s, about half a second
  a run. Seeds 1000 to 2999 on 16 threads: 169 to 187 s for each of five
  long runs, in which 72, 42, 32 and then 27 runs broke as the harness
  was fixed, and 49 with wipes out of the schedule.
- `bash scripts/check.sh` passes: `cargo fmt --check`; the parity, lint
  and console tests; Clippy on all targets with warnings denied; the panic
  ratchet; `cargo test --workspace --all-targets`, 3,758 passed, 0
  failed, 15 ignored (the scenarios, built without the flag);
  `scripts/simulate.sh`, 19 passed and 1 ignored (the long run) in 7.2 s;
  89 doc tests; rustdoc with warnings denied; `cargo arch`; Verus; `cargo
  reference`; `cargo progress`; `cargo-deny`; the release build. Clippy
  passes on the seeded build too.
- No stress run: no production code changed.

## Step 5: after the fix

ADR-042 fixes the fault of seeds 1859 and 2991 in production code. This
step records what that changed in the simulation, and what the long run
after it found, on the same day and under the same answer.

### Source observations (step 5)

- **The fix moved seeds' histories.** A seed's history follows every
  message the members send, and a member that lost its data now refuses
  appends. Seed 1149 then gave up on no read, and its test failed. A test
  of a seed holds only until production code moves the seed.
- **A round without changes is no entry.** The proposer completes it once
  the earlier rounds of its lane completed, at once if none is under way
  (`proposer.rs`, `run`). So a read waits for a round that cannot commit
  only when a write of its start is under way on a leader cut off after
  the read was current. Cut off before, the leader cannot confirm its read
  index, and refuses the read after its 5 s look for a leader (ADR-018):
  staged so, the read was refused after 6.4 s.
- **Reads that come during a look wait for it.** A member asks for one read
  index at a time, and reads that arrive while it asks share the next ask
  (`reads.rs`, ADR-018). With no leader answering, a read can wait for the
  look under way and then its own, about twice the 5 s. Seeds 1095 and
  1106 of step 3's scenario gave up on such reads, on a replica that found
  no leader for 10 s. Step 4's review said each client wait is longer than
  the member's own refusal; for a read the refusal may take twice as long.
  The checks pass over a read given up on as over a refused one, so
  nothing they check is lost.

### Decision (step 5)

1. **Where a long run found a seed, a staged test holds what it found.**
   The tests of seeds 1149 and 1771 are replaced by scenarios on seed 1
   that stage the same thing, so a change that moves a seed's history does
   not move them:
   - `a_client_gives_up_on_a_read_whose_round_cannot_commit`: once a read
     on a leader is current, the leader proposes a write no client waits
     for and is cut off; the read waits for a round after that write, and
     its client gives up after 10 s.
   - `a_client_gives_up_on_a_role_change_a_leader_cut_off_cannot_commit`:
     a leader is cut off, then asked to make another member a replica; the
     change waits for a commit the leader cannot make, and its client gives
     up after 30 s.
   Seed 1043's test stays: its history still has two leaders of term 4.
   ADR-042's own tests are one staged scenario and one of seeds 1859 and
   2991 (`scenarios/lost_data.rs`).
2. **The world stages that cut** (`World::cut_once_current`, a member and
   a value): a cut any earlier refuses the read, and any later the round
   commits. Nothing changes unless a test sets it; it is taken once.
3. **A write's proposal is a function of its own** (`World::proposed`),
   which a client's write and the staged cut share.

### What the long run after the fix found

Seeds 1000 to 2999 of both scenarios, 4,000 runs on 16 threads, 169 s: 16
broke, each the same way on its second run, where 27 broke before the fix.

- None failed the fault's assertion (`log_state_reader.rs:25`).
- 13 failed `OpenRaft`'s assertion that a replication request's entries
  follow its previous log id (`stream_state.rs:116`): S 1029, 1335, 2291,
  2444, 2971; F 1449, 1657, 1811, 2165, 2321, 2351, 2722, 2756. The fix
  moved histories, so some seeds left this kind and others came. A stall
  in a release build, as step 4 found; open.
- 3 settled with members behind: S 2142, 2915, 2979. In each, a group of
  two voters lost one voter's data. No majority can form then (ADR-019),
  so no member leads, and the members that learn the commit point from a
  leader apply nothing. The scenario's role changes made the group of
  two: each makes a replica a voter and then a voter a replica, and it
  demoted after a promotion that did not happen.
  - 2979: the promotion was refused (`no leader is known; try again`).
  - 2142: it was not answered within 30 s.
  - 2915: m1 answered it OK while cut off. m1 still saw itself leading
    term 1, with m3 a voter in the membership it knew; m4 led term 3, in
    which m3 was a replica. A leader answers OK to a change its membership
    already holds without confirming that it still leads (`roles::change`,
    ADR-020): a wrong answer, from production code.

  And the world wipes a member when every other member runs and votes,
  not only when the voters without it are a majority.

Open, for the steps that follow: the answer of a leader that no longer
leads (production code, ADR-020), then the scenario's role changes and the
wipe's condition, and the stall above.

### New files and types (step 5)

- `world.rs`: `World::cut_once_current`; `World::proposed`, which `write`
  uses.
- `world/reads.rs`: `World::stage_cut`, which a read calls once current.
- `scenarios/reads_and_roles.rs`: the two staged tests replace the tests
  of seeds 1149 and 1771; `leading_after_a_write`.
- `scenarios/lost_data.rs` and `mod lost_data`: ADR-042's.

### Design review, step 5 (solo)

Done by the implementer; no independent review is claimed.

- *A node runs what ADR-042 decides*; the rest is the simulation's.
- *The staged cut* proposes its write as a client's write is proposed,
  and the world counts it under way, so the read waits for it as for any
  write of its start. The write has no client: whether it committed is
  not checked, as for a write whose client gave up.
- *Seed tests*: seed 1043's stays, since its history still shows what it
  tests; a test whose seed moved becomes a staged one.

### Checked (step 5)

On 20 Dec 2026, macOS (Apple M4 Max). Linux results are those of the CI
gate.

- Step 4 passed the CI gate on both hosts (run 50588935473) before it was
  pushed to main as `c615ed0f`.
- The staged read test did not build before the world could stage the
  cut (`error[E0609]: no field cut_once_current`). With a write counted
  under way but none proposed, the read was answered at once
  (`Values([1])`): a round without changes waits only for real ones. With
  the write proposed it passes: write 2 proposed at 3,010 ms, m1 cut off,
  the read given up on at 13,008 ms, and once the network healed m1 lost
  write 2, stopped and started again, and every check holds.
- The staged role-change test passed as written: it tests what seed
  1771's test tested.
- `bash scripts/simulate.sh`: 21 passed, 1 ignored (the long run), 7.7 s.
- The long run above, and its seeds 2142, 2915 and 2979 run alone.

## Step 6: role changes and wipes

ADR-043 fixes the fault in production code that step 5's long run found
in seed 2915. This step fixes what the same seeds and 2142 and 2979 found
in the scenario, on the same day and under the same answer.

### Source observations (step 6)

- **The swap demoted whatever the promotion's answer.** The scenario's
  swap (`scenarios/reads_and_roles.rs`) asked that a replica be made a
  voter and then that a voter be made a replica. A promotion refused
  (2979), not answered within 30 s (2142) or answered made by a leader cut
  off (2915) left a voter fewer, and the three voters two.
- **The world wiped one of two voters.** It wiped a member while every
  other member ran and held its mark (`World::others_vote`), which a group
  of two voters passes too. The voter left is then no majority: no leader
  is elected for the wiped one to catch up from (ADR-019). Raft keeps a
  group through the loss of a minority of its voters, not one of two.
- **A member's role as it knows it may be stale**: a member cut off keeps
  the membership it last knew. So the voters cannot be counted from the
  roles members report. The membership each member knows holds its voter
  sets: one, or two in a joint configuration (`OpenRaft` 0.10.1 skips the
  joint configuration when every majority before a change meets every
  majority after it, as when one member changes at a time, ADR-020).

### Decision (step 6)

1. **A swap demotes a voter only once its promotion was answered made**
   (`swapped`), as an operator swapping roles would. Since ADR-043, an
   answer that a change was made is true.
2. **A member is wiped only while, in every voter set a running member
   knows, the voters other than it are a majority** (`World::may_wipe`,
   which replaces `World::others_vote`), besides every other member
   running and holding its mark. A stale voter set only makes the world
   skip a wipe. `Member::voters` reads the sets (ADR-043's table).
3. **Each cause has a staged test on seed 1**, and the seeds one test, as
   step 5 decided:
   - `a_leader_cut_off_answers_no_role_change_from_a_membership_changed_since`
     (ADR-043).
   - `a_swap_whose_promotion_was_refused_demotes_no_voter`: a member cut
     off asks for a swap; its promotion is refused, and it asks for no
     demotion.
   - `a_voter_of_two_never_loses_its_disk`: in a group of two voters and
     a replica, the world may wipe the replica, not either voter.
   - `the_seeds_a_long_run_found_two_voters_in_settle_every_member`:
     seeds 2142, 2915 and 2979 of the scenario with reads and role
     changes.

   `replaced` (`scenarios.rs`), which cuts the leader off and waits for
   another member to lead, is shared with `lost_data.rs`.

### What the long run after step 6 found

Seeds 1000 to 2999 of both scenarios, 4,000 runs on 16 threads, 162 s: 13
broke, each the same way on its second run, all `OpenRaft`'s
`stream_state.rs:116` assertion, on the same 13 seeds as after step 5.
None settled with members behind. That stall, in a release build, is open,
and keeps long runs out of the gate.

### New files and types (step 6)

- `scenarios.rs`: `replaced` and `ELECTED_WITHIN`, moved from
  `lost_data.rs`; `a_voter_of_two_never_loses_its_disk`.
- `scenarios/reads_and_roles.rs`: `swapped`, which `swap` calls; three
  tests.
- `world.rs`: `World::may_wipe` replaces `World::others_vote`.
- ADR-043's production files.

### Design review, step 6 (solo)

Done by the implementer; no independent review is claimed.

- *The guard* reads the voter sets of every running member, so it wipes
  no more than before, and less only where a voter set it sees would be
  left without a majority.
- *The swap* still asks both changes of a member the seed draws, and
  still asks for promotions a leader cut off cannot make; only the
  demotion waits. The gate's tally of answered changes and hand-overs
  still holds.
- *Seed tests*: the seeds' test failed with this step's fixes reverted,
  and a staged test holds each cause however a later change moves the
  seeds.

### Checked (step 6)

On 20 Dec 2026, macOS (Apple M4 Max). Linux results are those of the CI
gate.

- Step 5 passed the CI gate on both hosts (run 50594281407) before it was
  pushed to main as `7817bc84`. Its replica stress run, a concurrent pair
  with main `c615ed0f` (eight copies of each, ten rounds): main failed one
  assert and 269 waits, step 5 two asserts and 297 waits. Both asserts are
  kinds seen before ADR-042: a follower read refused (`Err(Reroute)`,
  `replica_reads.rs:109`), and `no vote after catching up`
  (`peer.rs:327`, also on 14 Dec). Every other failure was a wait that ran
  out (`no leader`, `no member serves`, `write not committed`). No read saw
  an older state and no acknowledged write was lost.
- The swap's test failed before its fix: the cut-off member's promotion
  was refused at 8,208 ms (`the leader did not answer`), and it then asked
  that m3 be a replica. The guard's test failed before its fix: the world
  would have wiped either voter of two.
- The seeds' test failed with this step's fixes reverted (production code
  and both scenario changes): seed 2142 left m3 and m4 at 0 writes
  applied and m1 at 53, as in step 5's long run.
- With the fixes: `bash scripts/simulate.sh`, 25 passed and 1 ignored (the
  long run); the long run above; seeded clippy; `bash scripts/check.sh`
  (ADR-043).

## Step 7: OpenRaft 0.10.2

ADR-044 fixes the fault that the long run after step 6 found, which lies
in `OpenRaft`, by taking its release 0.10.2. This step records its seeds
and what the long runs after it found, on the same day and under the same
answer.

### Source observations (step 7)

- **The 13 seeds** of the long run after step 6 broke on `OpenRaft`
  0.10.1's assertion that a request's entries follow its `prev_log_id`
  (ADR-044).
- **0.10.2 moves histories.** Its replication stream checks its plan
  before every request and reads the log under a lock, so a member's tasks
  interleave differently on the same seed. Seed 1043, which elected m1 and
  then m3 in term 4, now elects one member a term (m1 in terms 1 to 3, m3
  in term 4, m2 after it), and every check still holds on it.
- **Two members leading one term cannot be staged.** It takes a member
  that won a pre-vote and a vote to be followed, in the same term, by one
  winning both before the first one's first entry reaches the member that
  voted for both. The world sets crashes, wipes and cuts, not the order of
  deliveries drawn 0.1 to 2 ms apart (`network.rs`).
- **A role test hung** in step 6's stress run
  (`replica_roles::a_leader_demoted_under_writes_loses_no_round`): it
  asserted the demotion's answer between starting a writer and setting the
  flag that stops it, so a refusal left the writer running and the test
  waiting for it.

### Decision (step 7)

1. **The 13 seeds are one test**
   (`the_seeds_a_long_run_found_a_stale_read_of_the_log_in_hold`, ADR-044).
2. **Seed 1043's test holds seeds that still show what it tests.** Step 5
   decided that a test whose seed moved becomes a staged one; this one
   cannot be staged (above). It runs seeds 1063 and 1200, which under 0.10.2
   elect m1 and then m2, and m1 and then m3, in term 2. Every check must
   hold on each, and one of them at least must elect two members in one
   term, so the move of one seed does not fail it. A run of seeds 1000 to
   1299 found the two; a change that moves both needs another such run.
3. **The role test checks the demotion's answer without a panic**, so a
   refusal stops the writer and fails the test with the refusal's text
   (`replica_roles.rs`, in a commit of its own).

### What the long runs after step 7 found

Seeds 1000 to 2999 of both scenarios, 4,000 runs on 16 threads, 160 s:
none broke. Seeds 3000 to 5999, 6,000 runs, 233 s: none broke. Long runs
now pass, which step 4's decision 6 waited for before a daily job.

### New files and types (step 7)

- `scenarios/lost_data.rs`: the seeds' test.
- `scenarios.rs`: `two_members_may_lead_one_term_and_the_group_keeps_its_writes`
  on seeds 1063 and 1200.
- `wf-node`, `tests/queue_node/replica_roles.rs`: the demotion's answer
  checked without a panic.
- ADR-044's version change.

### Design review, step 7 (solo)

Done by the implementer; no independent review is claimed.

- *The seeds' test* failed on 0.10.1 and passes on 0.10.2; it fails again
  if any of the 13 breaks.
- *The two-leader test* still fails unless a run elects two members in one
  term and every check holds on each seed it runs; it accepts either of
  two such seeds, never neither.
- *The role test* still fails on a refused demotion, now with the
  refusal's text instead of a hang.

### Checked (step 7)

On 20 Dec 2026, macOS (Apple M4 Max). Linux results are those of the CI
gate.

- Step 6 passed the CI gate on both hosts (run 50598126345) before it was
  pushed to main as `212df258`. Its replica stress run, a concurrent pair
  with main `7817bc84` (eight copies of each, ten rounds, with the role,
  hand-over and stop tests this time): main failed three asserts, 230
  waits and two harness runs; step 6 one assert, 205 waits and one harness
  run, and one test hung. Main's asserts: a read refused (`Err(Reroute)`,
  `replica_reads.rs:109` and `replica_roles.rs:99`) and `member 2 did not
  take the log through 21` (`peer.rs`, the settle test). Step 6's:
  `answers_votes_within` five seconds (`peer.rs:551`), a vote window of a
  kind seen before. The test that hung waited 47 minutes on a demotion
  refused with `ERR the leader did not answer; try again (deadline has
  elapsed)`, a refusal under load of a kind these role tests met before
  (`the group's membership is changing` on 20 Dec, `the group's leader
  changed` on 8 Dec); step 6 did not change how a leader makes a
  demotion. That copy of step 6 ran two of its ten rounds: nextest ends a
  copy once one of its tests is killed. No read saw an older state and no
  acknowledged write was lost.
- The seeds' test and the long runs: ADR-044.
- The role test, made to see a refusal, fails in 0.24 s with `the
  demotion was refused: Unavailable`; the role tests pass (5).

## Step 8: a daily long run

Long runs pass since step 7 (none of 10,000 broke), which step 4's
decision 6 waited for before a daily job. This step adds that job, on the
same day and under the same answer.

### Decision (step 8)

1. **A job runs a long run on main each morning**
   (`.github/workflows/simulation.yml`, at 04:47 UTC, or by hand with the
   seeds to run): both scenarios on 2,000 seeds, a new block each day, the
   day's number since 1970 times 2,000 onward (41,614,000 to 41,615,999 on
   20 Dec 2026). A seed that breaks fails the job, whose log names it, says
   whether a second run of the seed ran the same history and broke the
   same way, and gives the command that runs it alone
   (`bash scripts/simulate-seeds.sh SEED`), as every long run does
   (step 4).
2. **On Linux only**, as the advisory audit. The gate's two-leader test
   rests on what two seeds' histories hold and passes on both hosts, as
   seed 1043's did before it (steps 4 to 6), so a seed's history has not
   differed between them where a test looked. A seed the job finds broken
   is run again by hand, on the job (its `seeds`) or on a Mac. A block is
   not run on both.
3. **The gate is unchanged**: each push still runs the twelve seeds and the
   seeds' tests, on both hosts.

### Alternatives (step 8)

- **Long runs in the per-push gate**: 4,000 runs take 160 s on 16 of
  this Mac's threads and 526 s on four (below), on each host, for every
  push.
- **The same seeds each day**: they would only check what changed since
  the day before; a new block each day also tries histories no run has
  tried.
- **Both hosts each day**: twice the runners for the same seeds
  (decision 2).
- **More seeds a day**: the job's time grows with them on a runner of four
  cores; 2,000 a day keep it inside its hour (below).

### Consequences (step 8)

- A failed morning run is reported by GitHub as the advisory audit's is,
  and fails nothing else.
- GitHub turns off a schedule after 60 days with no activity in a public
  repository; the advisory audit has the same limit.

### New files and types (step 8)

- `.github/workflows/simulation.yml`: the job, beside the daily advisory
  audit (`advisories.yml`), whose form it follows: pinned actions, read
  permission only, one run at a time.

### Design review, step 8 (solo)

Done by the implementer; no independent review is claimed.

- *Inputs*: the seeds given by hand reach the script through an
  environment variable, never the shell's text, and the script refuses
  anything but `FIRST..END` or `SEED`. A scheduled run has no input and
  runs the day's block.
- *Permissions*: read only; the checkout keeps no credentials; the
  checkout action is pinned to the commit the gate pins.
- *Blocks*: the day comes from the runner's clock in UTC, so two days'
  blocks never overlap, and none meets the gate's seeds (1 to 233) or the
  long runs' so far (1000 to 5999). A second run on one day, by hand
  without seeds, repeats that day's block.
- *One run at a time*: a run by hand waits for the morning's instead of
  cancelling it, so a block is not cut short (`advisories.yml` cancels;
  its run takes minutes).
- *A run that hangs* is ended by the long run's own bound (no run ended
  for five minutes, step 4), and the job's hour bounds the rest.
- *Cost*: one Linux runner a day; the repository is public.

### Checked (step 8)

On 20 Dec 2026, macOS (Apple M4 Max). The job itself first runs on
GitHub once it is on main.

- Step 7 passed the CI gate on both hosts (run 50606222641) before it was
  pushed to main as `31ed2e2e`. Its replica stress run, a concurrent pair
  with main `212df258` (eight copies of each, ten rounds, the tests of
  step 6's run): main failed four asserts and 188 waits, and one test
  hung; step 7 three asserts and 197 waits; no harness run failed on
  either. Step 7's: two hand-overs in which no member took over within
  the wait (`replica_handover.rs`), each after its check that no round it
  decided was refused, a kind main showed in this run and before it on
  20 Dec; and a demotion refused with `ERR the leader did not answer; try
  again (deadline has elapsed)`, which now fails the role test with that
  text, where main's copy hung on the same refusal until it was ended.
  Main's other asserts: a follower's read refused (`Err(Reroute)`,
  `replica_reads.rs:109`, twice) and a promotion refused because `the
  group's membership is changing` (`replica_roles.rs:151`), kinds seen
  before. No check of what a read saw or of acknowledged writes failed.
- `actionlint` passes on the job (and on `advisories.yml`).
- The day's block (41,614,000 to 41,615,999), both scenarios, run as the
  job runs it, on four threads as the runner has: 4,000 runs in 526 s,
  none broke. The runner builds first, on slower cores.
- `bash scripts/check.sh` passes: 3,875 tests passed, none failed, 23
  ignored; Verus 22 verified.
- Step 8 passed the CI gate on both hosts (run 50610550874) before it was
  pushed to main as `d3e3f81c`. The job's first run on GitHub, started by
  hand that day (run 50612340047), passed in 21 minutes: the build took
  29 s and the long run 1,209 s on the runner's four threads, about 2.3
  times as long as on four of the Mac's; it ran the day's block,
  41,614,000 to 41,615,999, as the job computes it.
