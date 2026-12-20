# ADR-045: Histories of real groups under faults

Status: accepted (2026-12-20). Solo decision on the user's "yes lets do
it", given in answer to "Should I plan the real-process layer next?" after
ADR-041's step 8: the third layer of idea 9 of the 18 Dec idea notes,
histories recorded from real processes and checked against a small model of
a Flow's leases and fences. No independent review is claimed. Later steps
are decided when taken, as ADR-041's were.

## Context

ADR-041's simulation runs a group's members, their network, disks and
clock in one thread, from a seed. Its machine is a test one that records
writes (`tests/simulation/machine.rs`): no shard, Flow, lease or fence is
in it, and neither is the node around the members. What the simulation
cannot reach:

- **The node.** Its router and shard drivers, which decide a Flow's lease
  before the round that carries it commits, and its completer, which stops
  the node when a round it decided is lost (ADR-018).
- **The workflow under replication.** Claims, leases that expire and are
  taken again, fences, and stale leases refused, decided on one member and
  applied on the others.
- **Real effects.** Files synced on a real disk, TCP between processes,
  timers on real clocks, the HTTP adapter, and a process killed or paused
  by the operating system.

Source observations, at `d3e3f81c`:

- **The HTTP API** (ADR-038, `docs/transports/http.md`) runs Flow commands
  given as text (`FLOW.CREATE`, `FLOW.CLAIM_DUE`, `FLOW.COMPLETE`,
  `FLOW.GET`), one ordered batch a request; `GET /leader` names the leader.
  A member that does not lead answers `reroute` for what only the leader
  runs, and answers reads itself: a follower's read waits until it applied
  what the leader had committed when the read came (`router.rs`,
  `when_readable`).
- **What an error says ran.** `ServiceError::Reroute` and `Busy` are
  answered before anything is decided (`router.rs` `serving`, the shard
  driver), with `safe_to_retry: true`; `Unavailable` (`ERR flow store
  unavailable`) is the answer of a node that could not make a decision
  durable or has stopped, which may or may not have run; the command's own
  refusals (`ERR stale flow lease`, `ERR flow already exists`) change
  nothing (`commands/queue/error.rs`).
- **Child processes.** `crates/wf-node/tests/process` already runs the
  node binary (`CARGO_BIN_EXE_ferricstore2`) and speaks HTTP to it, and
  `wf_test_support::ports::loopback` gives ports a member can be started
  on again.
- **Partitions need hosts of their own.** A group's id hashes its member
  list, each member's address included (`group/wire/recipient.rs`), so
  every member must be given the same addresses: one cannot be pointed at
  a proxy for its peers, and on one loopback address a member's
  connections cannot be told apart by their source.

Observed with three members of `31ed2e2e`'s release build (the node code of
`d3e3f81c`), HTTP on, on 20 Dec 2026:

- A create sent to a follower answers `reroute` with `safe_to_retry: true`.
- A leader paused with `SIGSTOP` is replaced within about two seconds. Sent
  a create while paused, it decides it once resumed, learns of the new
  leader, and stops: `a replicated round was lost (the round's entry was
  not committed ...); the node stops`. The create never took effect.
  Started again, it follows.
- A member killed, its data directory emptied and started again rejoins
  and answers reads with every Flow.
- A claim answers each Flow with its `fencing_token` and a text
  `lease_token`. A lease past its deadline that no one took again still
  extends and completes; another claim takes the Flow with the next fence,
  and the old lease is then refused (`ERR stale flow lease`). Completing
  with the same lease again answers `OK`. A Flow that does not exist reads
  as `null`.

## Decision (step 1)

1. **A test target, `crates/wf-node/tests/histories`**, beside `process`:
   it starts three members of the node binary as child processes, on
   loopback ports from `wf_test_support::ports`, each with a data
   directory of its own and HTTP on, and runs clients and faults against
   them for a set time. Then it brings every member back, reads every Flow
   on every member (500 reads a request, each request sent again until
   every read in it is done), and checks the history. Members run with
   `--stop-with-stdin`, so none outlives the test process, and with
   `--snapshot-every 300 --keep-logs 100`, so a member that is behind or
   was wiped installs a snapshot.
2. **Every operation is recorded** with the time its client sent it and
   the time the answer came, on the test process's clock, and its outcome:
   *done*, with what it answered; *refused*, when the answer says nothing
   ran (`reroute`, `busy`, `deadline_exceeded`, a `bad_request` other than
   `ERR reply exceeds the response limit`, a command's own refusal other
   than `ERR flow store unavailable`, a request refused whole with a status
   other than 500, or no connection); or *unknown* (no answer within the
   client's five seconds, a connection lost after the request was sent,
   `ERR flow store unavailable`, a reply too large to send, `binary_reply`,
   a 500, or any other code). One command goes in each request, on a
   connection of its own. A done answer the model cannot read (a state it
   lacks, a claim without a lease token) counts as unknown and fails the
   run.
3. **The clients.** Four workers each create a Flow (an id of their own,
   in one of four partitions), then claim up to four due Flows of a
   partition with a lease of two seconds. Of the leases a worker gets, it
   completes seven in ten (three in ten of those after extending the
   lease); abandons one, for another claim to take once the lease runs
   out; and completes one between 2.5 and 4 seconds later, when another
   claim may have taken the Flow. A complete gets three tries while its
   answers are not done. A worker sends to the member it last found
   leading and moves on to the next member, 50 ms later, after an answer
   other than done: while no member leads, every member refuses at once.
   Two readers read Flows on any member, a recent one half the time.
4. **The faults**, one member at a time, every half a second to two and a
   half seconds, drawn from the run's seed: a member (the leader half of
   the time) is killed with `SIGKILL` and started again after up to two
   and a half seconds (two faults in five); paused with `SIGSTOP` for up
   to five seconds and resumed (two in five); or killed, its data directory
   emptied, and started again after up to two and a half seconds (one in
   five). A wiped member stays faulty until it votes again, which it does
   once it caught up (ADR-019, ADR-042), so the next fault waits until it
   answers a read, up to a minute, and the run fails if it does not: a read
   waits until its member applied what the leader had committed when the
   read came, a commit point the leader set in its own term. Two members
   that lost their data at once leave the group without a leader for good,
   by design, since neither may vote until a leader caught it up. A member
   that stops by itself, as one does on a lost round (exit status 75), is
   started again, as a service manager starts it, between faults, while a
   wiped member catches up and while the last reads are tried; the run
   notes it, and fails on any other stop.
5. **The checker** holds a small model of a Flow: absent, queued, leased
   with a fence, completed with its fence; its states in time go up by
   fence, then from leased to completed. Times compare only where one
   operation ended before another started. Its rules:
   - *Kept*: a create done leaves the Flow in every member's last read; a
     complete done leaves it completed, with that fence.
   - *Refused means not run*: a Flow whose every create was refused is
     absent from every read and claim; a fence a read shows was given by a
     claim done or unknown, and a completion with a fence by a complete
     done or unknown with that fence.
   - *Fences rise*: claims done of a Flow give it different fences, rising
     in the order the claims ran.
   - *Stale leases refused*: a complete or extension done never comes after
     a claim done that gave the Flow a newer fence.
   - *Done is final*: no claim done after a complete done returns the Flow,
     and completes done of a Flow carry one fence.
   - *Reads are current*: a read shows the Flow at least as far on as every
     change done before the read started (created, claimed with that fence,
     completed), no further on than the changes started before it ended
     could take it, and never behind a read that ended before it started,
     version included.
   - *Members agree*: every member's last read of a Flow shows the same
     state, fence and version.
6. **Where it runs.** The checker's own tests and a run of 30 seconds go
   in the gate, on both hosts, in the debug build the gate makes. Such a
   run fails on a broken rule, on a done answer the model cannot read, on
   a member that stops other than by a lost round, and when fewer than ten
   completes were done or a member cannot answer its last reads within two
   minutes (the group then did not work at all). `bash scripts/histories.sh` runs longer
   runs, one after another, in a release build.
7. **`serde_json` becomes a dev dependency of `wf-node`**, at the version
   and features the HTTP adapter has, for writing requests and reading
   answers.

## Alternatives

- **A harness outside the repository** (the parity rig's scripts): it is
  not in the gate, and its results cannot be read with the code.
- **Jepsen**: a Clojure toolchain driving hosts over SSH, whose checkers
  know registers and queues, not leases and fences; the model here is
  small.
- **The native protocol for the clients**: a client of the binary frames
  of our own, for no gain in what is checked; HTTP runs the same commands
  through the same path after parsing, and the native port's codecs have
  tests of their own.
- **A linearizability search per Flow**: a search over the orders unknown
  outcomes allow; the rules check what the model needs without one. A
  search may come if a fault escapes the rules.
- **Partitions now, through a proxy**: not possible without changing the
  group id rule or the node (above). Hosts of their own, in containers
  whose firewall the test sets, are a later step.
- **More than one member faulted at once**: a group without a quorum
  stops, and the rules do not judge availability; a later step.

## Consequences

- The gate takes about 40 seconds more on each host (35 seconds on the
  macOS machine below).
- A failed run prints each rule broken with the operations it rests on, and
  keeps the run's directory: the members' logs and the history, one
  operation a line.
- A run does not replay: its seed fixes the draws of the faults and the
  clients' first choices, but what the clients choose next follows what
  the members answered, and when.

## New files and types (step 1)

- `crates/wf-node/tests/histories/main.rs`: the runs.
- `history.rs`: `Span`, `Outcome`, `Lease`, `Seen`, `Act`, `Op`,
  `History`.
- `checker.rs`: `check`, `Broken`, the rules; `checker_tests.rs`, its
  tests.
- `client.rs`: one command to a member over HTTP and its outcome;
  `client_tests.rs`, its tests.
- `commands.rs`: the Flow commands and what their answers say in the
  model's terms; `commands_tests.rs`, its tests.
- `group.rs`: `Group`, the members as child processes.
- `workload.rs`: `Shared`, the workers and readers.
- `faults.rs`: the faults and `Notes`.
- `run.rs`: `Plan`, one run and its report.
- `draws.rs`: `Draws`, the seeded draws.
- `scripts/histories.sh`: longer runs.

## Design review (solo)

Done by the implementer; no independent review is claimed.

- *A node runs what it ran.* No production code changes; the target only
  starts the binary.
- *Refused is trusted, and checked.* Taking `reroute` and the command's
  refusals as not run is what the node promises its clients; the
  *refused means not run* rule fails a run where one of them ran.
- *Unknown outcomes* never break a rule by themselves: a rule asks for a
  change done, or allows one done or unknown.
- *Real time.* Clients and checker share one process's monotonic clock; a
  rule compares two operations only when one ended before the other
  started, so a slow client or a paused member cannot make it fail.
- *Leases in time* (two leases of one Flow live at once) are not checked:
  a lease's deadline is in the group's time, which the clients cannot see;
  fences and the stale-lease rule check what fencing promises.
- *Unknown claims* weaken two checks: a fence a read shows needs a claim
  done that gave it, or any claim of unknown outcome (in *refused means
  not run*, any at all; in *reads are current*, one started before the
  read ended). A claim's partition would narrow that; a later step may
  add it.
- *No orphans*: members run with `--stop-with-stdin`, and the group kills
  them when dropped. A member paused when the test process is killed
  outright stays stopped until something kills it, since a stopped process
  cannot read the end of its input; on CI the runner goes with it.
- *What a passing run shows*: that its history broke no rule, not that no
  history can; and the history is the run's own, not one a seed repeats.

## Checked

On macOS (Apple M4 Max), Rust 1.99.0, 20 Dec 2026. The gate's run of
this step on both hosts, Linux included, is recorded with the next step,
as ADR-041 did with its steps.

- **Test first: the checker, the classifier and the reading of answers.**
  Each was written against its tests, which failed first:
  - the checker's 14 tests, against a stub that broke nothing: 13 failed
    (the history that keeps every rule passed); with the rules, all 14
    passed;
  - the classifier's 3 tests, against a stub that called every answer
    unknown: 2 failed; then all passed. A later case, a `bad_request` that
    says the reply exceeds the response limit and a `binary_reply` (both
    of commands that ran: `docs/transports/http.md`), failed first, the
    first taken as refused, then passed;
  - the 3 tests of how answers are read (a read's phase, fence and
    version, a claim's leases, a Flow's partition), on answers a node gave,
    against stubs: all 3 failed; then all 20 of the target's tests passed.
- **The harness** (`group.rs`, `workload.rs`, `faults.rs`, `run.rs`) was not
  written test first; its runs test it, and two of them changed it:
  - The first run failed. m1, the leader, paused by the last fault, lost
    its round once resumed and stopped after the heal had looked for
    stopped members, so nothing started it again, and its last reads went
    unanswered for two minutes. Members that stop are now started again
    while the last reads are tried.
  - The next passed with nine creates in ten refused (7,994 of 8,903). A
    count of the reasons, which the summary now prints, showed `reroute`
    and refused connections: while no member led (a leader killed while
    the other follower, just wiped, could not vote yet: ADR-042), every
    member refused at once, and the workers asked again at once. A worker
    now waits 50 ms after an answer that is not done: 663 creates done and
    61 refused in the next run.
- **The gate, before the wait after a wipe.** This step without that wait
  (below) passed the gate on both hosts, Linux and macOS (run
  50627623028).
- **The first long runs** (`scripts/histories.sh`, release build, two runs
  of 300 seconds). The first passed: 58,354 operations on 8,018 Flows, 91
  faults, 20 members stopped by a lost round and started again. The second
  failed: no member led in the two minutes after its faults. Its logs show
  why: m1 started again from an empty directory at 13:03:21, and m2, the
  leader, at 13:03:23. Neither had caught up, so neither voted, and m3
  could not be elected; neither could catch up without a leader. That is
  ADR-019 and ADR-042 refusing to guess after two members lost their data,
  not a fault of the node: the faults had broken the one-member-at-a-time
  rule, since a wiped member is faulty until it votes again. The next
  fault now waits for a wiped member to answer a read (decision 4). The
  failure also returned before writing `history.txt`, so a run now writes
  it whatever fails after its faults.
- **A run that must fail fails.** With refused creates taken as done, a
  classifier fault made for this check and then reverted, a run broke
  *kept* and *reads are current* 1,509 times, each with its Flow and the
  operations' times, and kept its directory with `history.txt`.
- **Runs, debug build.** Before the wait after a wipe, nine runs of 30
  seconds passed after the last change to the clients: 3,895 to 7,457
  operations on 673 to 1,074 Flows (the eight whose summaries were
  printed), 6 to 11 faults, up to two members stopped by a lost round and
  started again. With it, seven more passed, each about 35 seconds in
  all: 4,342 to 6,973 operations on 664 to 988 Flows, 8 to 10 faults, 0
  to 4 wipes (each wiped member answered reads within 1.5 seconds), up to
  three members stopped by a lost round. No rule broke.
- **Long runs, release build, with the wait after a wipe**, on the two
  seeds above: both passed. 1568060245: 55,180 operations on 7,714 Flows,
  89 faults, 10 wipes, each wiped member answering reads within 1.4
  seconds, 21 members stopped by a lost round. 1568060246, the seed that
  had stalled: 64,524 operations on 8,712 Flows, 84 faults, 25 wipes,
  each answering within 1.6 seconds, 7 stopped by a lost round. The pair
  took 10 minutes 18 seconds.
- `bash scripts/check.sh`, before the wait after a wipe: exit 0 in 8
  minutes 11 seconds; 3,896 tests passed (this target's 21 among them),
  none failed, and 24 ignored (its long run among them); Verus verified
  22. The wait changed only this target, whose tests, clippy and rustfmt
  pass with it.
