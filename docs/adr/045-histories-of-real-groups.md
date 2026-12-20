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

## Step 2: members in containers, cut off from their peers

Decided on 20 Dec 2026, under the same answer; solo, no independent review
claimed.

### Source observations (step 2)

From Docker Desktop 29.7.2 (aarch64, 16 CPUs, 32 GB), checked by hand
before the code:

- `docker start --attach --interactive` returns the container's exit
  status (75 for 75), after a restart too. Closing that client's standard
  input closes the container's, which stops a node run with
  `--stop-with-stdin`; killing the client with `SIGKILL` does not stop the
  container (it still ran 12 seconds later).
- A container on two networks, one of them `--internal`, that leaves the
  internal one reaches no member on it, and no member reaches it: a
  connection either way hangs until its timeout (`/dev/tcp` under
  `timeout`: status 124), while the host still reaches the container
  through the port it publishes on the other network. Joining the internal
  network again with `--ip` gives it its address back, and both ways
  connect again.
- A stopped container's published port refuses connections (refused, in
  the model's terms); a paused one's takes them and answers nothing
  (unknown). `docker kill` and `docker rm --force` work on a paused
  container.
- The node's Linux build needs only `libgcc_s`, `libm` and `libc`, all in
  Ubuntu 24.04's base image, whose C library (2.39) is the one CI's Linux
  host builds against. Built in a `rust:1.99.0-slim-bookworm` container it
  runs there (`ferricstore2 0.2.8`).
- No member's address may change: `--cluster-nodes` names each by address,
  and the group's id hashes that list (`group/wire/recipient.rs`, above).
  Hence an address of its own per member, fixed for the run.

### Decision (step 2)

1. **Members can run in containers.** `Group` drives a `Runtime`:
   `Processes`, step 1's child processes (`processes.rs`), or `Containers`
   (`containers.rs`). Each container runs the host's node binary,
   bind-mounted read-only, in Ubuntu 24.04 pinned by digest, as the host's
   user, with its data directory mounted from the host and 1 GB of memory,
   swap included. It is on two networks: its peers' network, internal, on
   which it has the address the members' list names (`10.x.y.11` to `.13`,
   in a /24 between `10.200` and `10.249` that no other network holds), and
   its clients' network, on which its HTTP port is published on a loopback
   port of the host. The test attaches to it (`docker start --attach
   --interactive`), so the client ends with the node's exit status and the
   node stops once the test process ends. A node also stops by itself at
   the latest ten minutes after the run's faults end (`timeout`), the
   group's containers and networks go when it is dropped, and the next
   group removes those of a test process that no longer runs (a label
   names the process).
2. **A new fault: cut off.** In containers, a fault may cut a member (the
   leader half of the time) off from its peers for up to five seconds: it
   leaves its peers' network and joins it again with its address. Its
   clients still reach it. Faults are drawn as before, with cuts added:
   two in eight kill, two pause, one wipes, three cut off; child processes
   draw as in step 1 (they cannot be cut off: one loopback carries every
   connection).
3. **A test that the cut holds** (ignored, run with the others in
   containers): a member cut off reaches no peer and none reaches it while
   its clients still do, another member leads, and joined again every pair
   connects again.
4. **Where it runs.** Containers need Docker, which CI has on Linux only:
   the Linux job runs `scripts/histories-containers.sh` after its checks
   (the cut's test and one run of 30 seconds). On macOS the script builds
   the node for Linux in a container (12 GB of memory at most; a cache
   volume keeps the build) unless `WF_HISTORY_NODE_BIN` names one.
5. **A run kept on request**: with `WF_HISTORY_KEEP=1` a run that passed
   keeps its directory, history included, as a failed one always does.

### What the runs found

A run's member stopped for good with its process running: its Raft core
stopped on a snapshot that named a part its store had deleted while it led,
and nothing stopped the node. ADR-046 fixes both. A run now fails at once
on such a member (status 1) rather than after two minutes of reads.

### New files and types (step 2)

- `crates/wf-node/tests/histories/group.rs`: `Member`, `Runtime`, `Kind`
  (processes or containers), `Group` over a runtime.
- `processes.rs`: `Processes`, step 1's runtime, moved out of `group.rs`.
- `containers.rs`: `Containers`, the containers runtime, its networks and
  their cleanup; `containers_tests.rs`, its tests.
- `faults.rs`: the cut; `Notes` counts each kind of fault.
- `scripts/histories-containers.sh`; a step of `.github/workflows/check.yml`.

### Alternatives (step 2)

- **A firewall in each container** (`iptables`): needs `NET_ADMIN` and a
  firewall in the image, and rules per peer; leaving a network cuts every
  peer at once, with nothing in the image.
- **Members by container name** through Docker's DNS: a name that does not
  resolve refuses a connection at once, where a cut network makes it hang,
  and the members' list would name what the test does not control.
- **Containers on macOS in CI**: GitHub's macOS runners have no Docker.
- **A probe at every cut**: two seconds a pair at every fault; the cut's
  test checks the mechanism once instead.
- **A registry mirror**: Docker Hub serves the pinned image; the pull tries
  three times. Its limits for GitHub's runners were not confirmed.

### Design review, step 2 (solo)

Done by the implementer; no independent review is claimed.

- *Cleanup*: a group's containers and networks carry the test process's id
  and go when the group is dropped; the next group removes those of
  processes that no longer run; a node stops by itself in the end.
- *Resources*: three containers of 1 GB, the build container 12 GB at most
  (the machine's rule for containers).
- *What a cut tests*: a member that leads on without its quorum, and
  rounds in flight across the cut; one that heals hands leadership on or
  takes it back (ADR-018's lost rounds, which the history notes).
- *What it does not*: one-way cuts and cuts between two members while a
  third reaches both; a later step.

### Checked (step 2)

On 20 Dec 2026. macOS: Apple M4 Max, Rust 1.99.0, Docker Desktop 29.7.2.
Linux results are those of the CI gate.

- **Step 1's gate**: run 50631576093 at `79fb2f18` passed on both hosts;
  the histories target took 34.5 seconds on macOS and 40.4 on Linux.
- **Tests first.** The test of which containers and networks are a dead
  process's failed against a stub that named none (`[]` for `["c1",
  "c4"]`); then passed. The cut's test, with a cut and a join that did
  nothing, failed: "m1 and m2 reached each other across the cut" (1.28 s);
  with them, it passes (10.32 s).
- **The harness's first runs** (debug build, in containers). A run of 30
  seconds passed (seed 1118326681): 11,080 operations on 1,977 Flows, 8
  faults (1 killed, 3 paused, 2 wiped, 2 cut off), 1 member stopped by a
  lost round. The first runs of 120 seconds failed: "m3 did not stop
  within 30s of its kill". `docker start --attach` returns before the
  container runs, and a kill sent then finds nothing to stop, after which
  the container runs. A container is now started only once Docker says it
  runs (or its client ended). The same three seeds then passed, in 415
  seconds in all, none broken: 1346373632, 36,341 operations on 6,244
  Flows, 31 faults (7 killed, 4 paused, 5 wiped, 15 cut off, 13 of them
  the leader), 10 members stopped by a lost round; 1346373633, 38,016 on
  7,454, 29 faults (5, 8, 4 and 12; 7 leaders cut off), 11 stopped;
  1346373634, 39,334 on 6,545, 31 faults (5, 6, 6 and 14; 9 leaders cut
  off), 6 stopped. Reads sent to a leader cut off mostly came back "ERR
  flow store unavailable" (unknown), and leaders cut off stopped with
  status 75 once the cut healed.
- **Step 1's runs after the move to `processes.rs`**: the target's tests
  passed (22, 3 ignored); a run of 30 seconds (seed 1848322744): 7,739
  operations on 1,058 Flows, 10 faults (6 killed, 1 paused, 3 wiped).
- **The script, end to end**, before ADR-046: the cut's test passed, and
  the run (seed 1992019667) failed: "m3 did not answer its last reads
  within 120s" (ADR-046).
- **After ADR-046**, the script passed end to end, and so did that seed's
  run of 30 seconds and three runs of 120 seconds from it (ADR-046's
  Checked).

## Step 3: a daily long run of both kinds

Decided on 20 Dec 2026, on the user's "yes" to "Step 3 would be a daily job
with long runs of both kinds (processes and containers), like the
simulation's daily run. Should I build it, and is about 40 minutes of Linux
runner time a day acceptable?"; solo, no independent review claimed.

### Source observations (step 3)

- Each push runs one history of 30 seconds of each kind: the processes' in
  `cargo test` on both hosts, the containers' in `check.yml`'s Linux step
  after `scripts/check.sh` (step 2). Longer runs, which found ADR-046's
  faults, ran only by hand.
- A run does not replay from its seed (`main.rs`): what its clients choose
  also follows what the members answered, and when. A failed run's
  evidence is its directory, each member's log and `history.txt`, which
  the run keeps in the temporary directory (`run.rs`; `std::env::temp_dir`
  is `TMPDIR` when it is set). On a GitHub runner it goes with the runner.
  `wf_test_support` keeps its test ports' locks there too (`wf-test-ports`).
- The gate's run for step 2 and ADR-046 (below), on Linux: a release build
  of the workspace took 3 min 14 s (in `scripts/check.sh`), and the
  containers' step 92 seconds, its build included (the cut's test and one
  30-second run took 61). On this Mac a run of 120 seconds took about 140
  (step 2, ADR-046).
- `simulation.yml` (ADR-041, step 8) gives the form: a schedule and a start
  by hand, a new block of seeds each day, read permission only, actions
  pinned to commits, one run at a time.

### Decision (step 3)

1. **A job runs long histories of both kinds on main each morning**
   (`.github/workflows/histories.yml`, at 05:37 UTC, or by hand from a
   given first seed): for each kind, five runs with faults for 120 seconds
   each, as the scripts run them, each kind on a Linux runner of its own at
   the same time. The processes run a release build (`scripts/histories.sh`)
   and the containers a debug one (`scripts/histories-containers.sh`, which
   first runs the cut's test), so a day tries a release build's timing,
   which no push does.
2. **Seeds**: a new block each day, the day's number since 1970 times five
   onward (104,035 to 104,039 on 20 Dec 2026), the same for both kinds. A
   seed given by hand reaches the step through an environment variable, and
   the step refuses anything but a number of at most 18 digits.
3. **A failed run's directory is kept**: the step sets `TMPDIR` to a
   directory of the runner's, where the run keeps it, and a step that runs
   once the run step failed or was cancelled uploads that directory as the
   job's artifact, kept for 14 days (`actions/upload-artifact` v7.0.2,
   pinned to the commit its tag names). The run step stops after 30
   minutes, about twice what it takes, so that a run that hangs still
   leaves time for the upload; the job stops after 40.
4. **The gate is unchanged**: each push still runs one history of 30
   seconds of each kind.
5. **A fault that finds its member stopped by itself notes the stop as the
   member's own** (below). A kill, and so a wipe, reports the node's status
   when it had stopped by itself, which it tells by that status: a kill
   ends a process with `SIGKILL`, and a container's only when `docker kill`
   succeeded (`Runtime::kill`); the group notes it at its next check
   between faults. A pause that fails on a node that stopped by itself
   passes over the member, and that check notes it (`Group::pause`).

### What the runs found (step 3)

The day's block, run as the job runs it on this Mac, failed in its third
run of containers (seed 104,037): `docker pause wfh-23240-2-m3: … container
… is not running`. A lost round had stopped m3 with status 75 between the
check for stopped members and the next fault, a pause, which Docker refuses
for a stopped container; the harness then failed the run. The `kill`
command still signals a process that exited until it is reaped, so a group
of processes passed over such a stop. The same window held a second fault
of the harness: a kill reaped a node that had stopped by itself and dropped
its status, so the stop went unnoted, and one with status 1 would not have
failed the run. A stopped container leaves its peers' network and joins it
again (checked by hand), so a cut in that window does no harm. Decision 5
fixes both; neither is the node's.

### Alternatives (step 3)

- **Long runs in the per-push gate**: ten runs of 120 seconds would add
  about 25 minutes to every push.
- **One job for both kinds**: the same runner time and twice the wall
  time; with one debug build for both, no release build's timing.
- **A directory setting of the harness's own** instead of `TMPDIR`: one
  more setting where the platform's variable already places the run.
- **The failed run's files in the job's log**: a history holds tens of
  thousands of lines, and the members' data directories are files; the
  artifact keeps them whole.
- **macOS runners**: GitHub's have no Docker, and the processes' runs pass
  on this Mac by hand.
- **More runs a day**: each adds about two and a half minutes on a runner;
  five a kind keep the job within what was agreed.
- **A check that the member runs right before each fault**: a lost round
  can still stop it between that check and the fault; the fault's own
  outcome tells.

### Consequences (step 3)

- A failed morning run is reported by GitHub as the simulation's is, and
  fails nothing else; its artifact holds the failed run's directory.
- GitHub turns off a schedule after 60 days with no activity in a public
  repository, as it would the simulation's.
- About 35 minutes of Linux runner time a day: two runners for about 17
  minutes each.

### New files (step 3)

- `.github/workflows/histories.yml`: the job, in `simulation.yml`'s form.
- `crates/wf-node/tests/histories/group_tests.rs`: four tests of decision 5,
  two of them in containers; `Group::stop_unnoted` stops a member's node as
  it stops by itself, for them.

### Design review, step 3 (solo)

Done by the implementer; no independent review is claimed.

- *Inputs*: a seed given by hand reaches the step through an environment
  variable, never the shell's text, and the step refuses anything but a
  number of at most 18 digits. A scheduled run has no input and runs the
  day's block.
- *Permissions*: read only, and the checkout keeps no credentials. The
  upload uses the runner's own token for artifacts, not the repository's.
  Both actions are pinned to commits checked against their tags upstream.
- *What an artifact holds*: the failed run's directory, the members' logs
  and data directories and `history.txt`, all made by the test (11 MB for
  step 2's failed run of 30 seconds), and the test ports' locks. The
  repository is public, and so are its artifacts.
- *Blocks*: the day comes from the runner's clock in UTC, so two days'
  blocks never overlap. A second run on one day, by hand without a seed,
  draws that day's faults again, in histories of their own.
- *One run at a time*: a run by hand waits for the morning's.
- *A run that hangs*: each run's waits are bounded (a leader within two
  minutes, the last reads within two, a container's node the faults' time
  and ten minutes more), and the step's 30 minutes and the job's 40 bound
  the rest.
- *Cost*: two Linux runners a day; the repository is public.
- *The harness's faults*: a kill tells a node's own stop by its status, so
  a node the system killed with `SIGKILL` in that window (out of memory)
  still passes for the kill's, as it did before.

### Checked (step 3)

On 20 Dec 2026, macOS (Apple M4 Max), Rust 1.99.0, Docker Desktop 29.7.2,
except the last two entries, on GitHub's runners.

- **Step 2's gate, and ADR-046's.** The first run (50646008287) failed on
  Linux in an upkeep test's race (ADR-046's Checked); with that test fixed,
  run 50647547162 passed on both hosts, macOS in 21 minutes and Linux in
  18. Its containers' step took 92 seconds: the cut's test, and a run
  (seed 1664565078) of 8,782 operations on 1,732 Flows, 8 faults (2
  killed, 3 paused, 3 cut off) and 3 stops after a lost round. Pushed to
  main as `82d7c37f`.
- `actionlint`, with `shellcheck`, passes on the job, and on
  `simulation.yml` and `check.yml`.
- **The step's seed logic, run alone**: no seed gives the day's block,
  104,035 to 104,039 on 20 Dec; 123 gives 123 to 127; `12a`, `$(id)` and a
  number of 19 digits are refused.
- **`TMPDIR`**: a run with it set and `WF_HISTORY_KEEP` (seed 2064541949)
  kept its directory there, beside the test ports' locks.
- **Tests first** (decision 5). With a member's node stopped as it stops
  once its standard input closes (status 0), and the stop unnoted, a kill
  left nothing noted (`[]` where `[(1, Some(0))]` was due), in a group of
  processes and in containers alike, and a pause failed the test: `kill
  -STOP failed: exit status: 1` for a process, and for a container the
  run's `docker pause … is not running` (1.12 s and 3.14 s). With decision
  5 all four pass (0.99 s and 3.32 s), and so do the target's other tests
  (25 passed, 5 ignored, 33.9 s).
- **The day's block, both kinds, as the job runs them**, on this Mac, the
  containers in Docker Desktop's Linux machine. Before decision 5 the five
  runs of processes passed, and the containers failed at their third
  (above). With it both passed. The processes took 10 min 24 s, their
  release build included, and their runs 617 s: 104,035, 23,707 operations
  on 3,604 Flows, 37 faults; 104,036, 24,817 on 3,449, 38; 104,037, 21,867
  on 3,181, 36; 104,038, 22,682 on 3,171, 33; 104,039, 23,794 on 3,324, 34;
  2 to 8 stops after a lost round each. Four of the seeds drew the same
  faults as in the run before, and one a kill fewer. The containers took
  11 min 53 s with their four tests first, and their runs 707 s: 43,853
  operations on 7,254 Flows, 34 faults; 40,988 on 6,948, 36; 36,653 on
  6,827, 31; 34,301 on 5,631, 30; 39,787 on 7,250, 30; 5 to 12 stops after a
  lost round each.
- **Step 3's gate.** Run 50656077551 passed on both hosts, macOS in 17 min
  19 s and Linux in 18 min 31 s; its containers' step took 95 seconds.
  Pushed to main as `7b39b3b3`.
- **The job's first run on GitHub** (50658122315), started by hand on main
  at `7b39b3b3` at 17:40 UTC on 20 Dec, with no seed, so for each kind the
  day's block, 104,035 to 104,039, on `ubuntu-24.04`. Both jobs passed, and
  neither kept an artifact. The processes took 14 min 36 s: a release build
  of 3 min 23 s, then the runs, 651 s: 104,035, 56,926 operations on 9,195
  Flows, 39 faults; 104,036, 58,492 on 9,705, 39; 104,037, 52,724 on 8,892,
  36; 104,038, 56,092 on 9,787, 35; 104,039, 52,467 on 8,938, 34; 2 to 7
  stops after a lost round each. The same seeds gave fewer than half as many
  operations on this Mac (above). The containers took 13 min 27 s: a debug
  build of 40 s, then the cut's test, decision 5's two tests in containers
  and the runs, 749 s: 38,427 operations on 6,323 Flows, 32 faults (13 cut
  off); 36,550 on 6,045, 36 (13); 34,829 on 6,023, 31 (11); 30,628 on
  5,113, 30 (7); 36,287 on 6,461, 30 (13); 7 to 10 stops after a lost round
  each. In every run of both kinds each wiped member answered reads within
  1.7 s. The two jobs took 28 minutes of runner time.
