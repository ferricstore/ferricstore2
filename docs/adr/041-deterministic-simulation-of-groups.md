# ADR-041: Deterministic simulation of replicated groups

Status: accepted (2026-12-20). Solo decision on the user's "yes lets work
on this", given in answer to the plan proposed after the Verus pilot
(ADR-040): every member in one process, with a simulated network, clock and
disk, crashes and wiped disks injected, running the real code. No
independent review is claimed. It is idea 9 of the 18 Dec idea notes, its
second layer only (a simulated group); its first layer (one shard's
invariants) and third (histories of real processes) are not decided here.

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
   and seconds of group time take milliseconds.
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
  `wf-storage`'s files (their own crash tests cover those); snapshots,
  roles, reads and the blocking `shutdown`/`hand_over` wait for steps 2
  and 3.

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
