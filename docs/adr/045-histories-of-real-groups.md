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

## Step 4: members' wall clocks shifted

Decided on 20 Dec 2026, on the user's "Go continue with adr", given in
answer to "Should I go on to ADR-045's next step (faults on the clock, then
faults that hit a majority of members at once), or stop here?"; solo, no
independent review claimed.

### Source observations (step 4)

At `5c4ac063`, where the node reads the wall clock (`SystemTime::now`):

- **A shard's rounds.** A round's time is "the wall clock, never earlier
  than the previous round" (`supervision/shard/driver.rs`,
  `committed_now`); a lease's deadline, a Flow's next run and the sweeps of
  timeouts and finished Flows go by it. Followers apply what the leader
  decided. Each shard keeps the time its own rounds reached, not the
  group's, so a new leader whose clock is behind decides by its own.
- **A process's epoch**, its wall clock in nanoseconds when it starts
  (`wf-consensus`, `group/member.rs`, `epoch`). A member's proposals carry
  it, and a member skips applying an entry only when the entry is of its own
  node and of this epoch (`group/machine.rs`, `take_entry`; `log_store.rs`,
  `for_member`). Only an equal epoch counts: a restart on a clock that went
  back takes no earlier process's entries for its own.
- **Elsewhere**: a claim that reclaims by a ratio looks for expired leases
  (`composition/claim/phased.rs`); the cold writer seals the files of hours
  past (`wf-storage`, `cold/queue/round.rs`, `wall_hour`); value ids are
  seeded with it (`composition/flow.rs`, `entropy`); and schedules,
  sign-ins and query indexes, which the histories do not use, read it.
- **Not the wall clock**: a read is answered once the leader confirmed with
  a quorum that it still leads (`ReadPolicy::ReadIndex`, `group/reads.rs`),
  not on a lease of time, and OpenRaft's elections and heartbeats run on
  Tokio's monotonic clock.
- A finished Flow is kept for seven days (`retention_ttl_ms`, 604,800,000,
  in a claim's answer).
- **Docker gives a container no clock of its own**: a clock set in one
  (with `CAP_SYS_TIME`) is the host's, and Linux's time namespaces move the
  monotonic and boot clocks only. libfaketime, preloaded into a process,
  changes the time it gets from the C library, which the node reads the
  clock through (Rust's `std` calls `clock_gettime`). Ubuntu 24.04 packages
  version 0.9.10-2.1 (universe); it can read its offset from a file, again
  once its cache runs out.

Observed on 20 Dec 2026, in the members' Ubuntu 24.04 image with that
package, on this Mac:

- **A probe** printed `Instant`'s elapsed time and `SystemTime` each second
  while its offset went from +0 to +3600 at 3.5 seconds: the wall clock
  jumped an hour, and the elapsed time went on 3.0, 4.0, 5.0 seconds, with
  `FAKETIME_DONT_FAKE_MONOTONIC=1` and without it.
- **One node** (the node code of `5c4ac063`), its clock an hour ahead: its
  claims gave leases ending an hour and two seconds after the host's clock.
  Moved from there to two hours behind, its rounds kept the time they had
  reached and stood still at it: two Flows created and claimed two seconds
  apart got the same time, and leases ending two seconds after it.

### Decision (step 4)

1. **A fault shifts a member's wall clock**, when members run in containers:
   the clock its node reads becomes the host's plus an offset. A quarter of
   the shifts set it on the host's again; the others move it ahead or behind,
   half each, by 1 to 10 seconds (a lease is two), by 1 to 10 minutes, or by
   1 to 2 hours, which takes it into another of the hours the cold files are
   sealed by and stays far short of the seven days a finished Flow is kept.
   A shift lasts until the member's next one or the end of the faults, which
   sets every clock on the host's again. It outlives a kill or a wipe, so a
   member started again takes its epoch from its shifted clock. Of ten
   faults in containers two are shifts, then two kills, two pauses, a wipe
   and three cuts; the member is the leader half the time, as for the
   others. An offset is drawn only for a shift, so a group of processes
   draws its faults as before.
2. **How**: the members' image becomes Ubuntu 24.04's, still pinned by
   digest, with libfaketime 0.9.10-2.1 installed and linked at a fixed path,
   built on first use (`docker build`, three tries; the tag names the base's
   digest and the package's version). Each node runs under `env
   LD_PRELOAD=… FAKETIME_TIMESTAMP_FILE=/clock/offset
   FAKETIME_CACHE_DURATION=1 FAKETIME_DONT_FAKE_MONOTONIC=1`, after
   `timeout`, which is not preloaded. `/clock` is a directory of the
   member's beside its data directory, mounted read-only; the harness writes
   the new offset beside the file and renames it into place.
3. **The checker is unchanged**: its rules rest on fences, versions and the
   test's own monotonic clock, none on a member's clock; a lease's deadline
   in time stays unchecked (step 1's design review).
4. **Processes keep the host's clock**: a group of processes runs on both
   hosts, which would each need libfaketime installed, macOS another port of
   it; the containers, on Linux, reach every clock a shift moves.

### What the runs found (step 4)

Nothing broke: in every run with shifts no rule broke, and no member
stopped but by a lost round. The shifts did what the source says they do.
A member's log shows the clock its node read: in one run m1's went from
19:15 to 21:14, 17:32 and 20:53 as it was shifted, and back to 19:16 once
the faults ended. Completes refused for stale leases, 715 to 1,286 a run in
the day's block, were about as many as on the same seeds without shifts in
step 3 (972 to 1,461).

### Alternatives (step 4)

- **A clock seam in the node**, an offset it reads from a setting: every
  kind of member on both hosts, with no library preloaded, but a hook for
  tests in the binary production runs, where the histories run the binary
  as built (step 1's design review).
- **Setting the clock in a container** (`date -s` with `CAP_SYS_TIME`): it
  sets the host's clock, so every member and the test move at once.
- **Time namespaces**: Linux's move only the monotonic and boot clocks, and
  Docker makes none.
- **A monotonic clock that runs fast or slow** (libfaketime's speed): only a
  lease read would rest on its rate, and reads take a quorum's word; Raft's
  safety rests on no timing. Lease reads are held; their step would bring
  it.
- **libfaketime for processes on Linux**: a second way to set clocks, which
  reaches nothing the containers do not.
- **The offset in the environment, fixed at start**: a node would change its
  clock only when started again; the file moves a running node's.

### Consequences (step 4)

- The members' image is built once on each machine, from Ubuntu's archive.
  On a GitHub runner the Linux step of the gate and the daily job build it
  each run.
- A member's log shows the time its node read: a shifted member's lines can
  be hours from its peers'.
- The containers' runs in the gate and in the daily job include shifts; a
  run's summary counts them as "clock shifted", and its events give each
  offset.

### New files (step 4)

- `crates/wf-node/tests/histories/clocks.rs`: the members' clocks: the
  offsets a shift draws, the image's name and recipe, and each member's
  clock directory, mount and preload.
- `clocks_tests.rs`: the offsets drawn, and a shifted leader's leases and
  role in containers.

### Design review, step 4 (solo)

Done by the implementer; no independent review is claimed.

- *A node runs what it ran*: no production code changes. The binary is the
  one built; only what the C library answers it for the wall clock moves.
- *What a shift can break*: by reading, nothing safe rests on the wall
  clock. Fences refuse stale leases, a follower applies what the leader
  decided, and a process's epoch need only differ from the last. A shift can
  end leases early (a leader ahead) or late (a leader behind, or one whose
  rounds stand still after its clock went back), and keep Flows from coming
  due: availability, which the rules do not judge. The runs check what the
  reading says.
- *A shift ahead outlasts itself* on the member that made it: its shards
  keep the time they reached until the host's clock passes it, two hours at
  most.
- *The monotonic clock*: OpenRaft's timers, Tokio's, the reads' waits and the
  test's own run on it, and libfaketime leaves it alone (the probe above).
  The second half of the test in containers, a leader that still leads
  three seconds after its peers' clocks moved two hours apart, shows that
  elections and heartbeats do not go by the members' wall clocks; it would
  not tell a monotonic clock that moved, which the probe rules out.
- *Supply*: the package comes from Ubuntu's signed archive, at a version
  pinned in the recipe that the release's archive keeps, so a newer one
  cannot slip in. It runs only in the members' containers, in tests; it is
  not shipped.
- *Equal epochs*, a note and not a fault drawn: a member started again on a
  clock that gives, to the nanosecond, the time its last process started on
  would take that process's entries for its own and skip them. Clocks that
  tick do not; a clock that stood still across restarts could. No change
  here.

### Checked (step 4)

On 20 Dec 2026, macOS (Apple M4 Max), Rust 1.99.0, Docker Desktop 29.7.2;
the containers ran in Docker Desktop's Linux machine, on arm64.

- **Step 3's record, gated.** Run 50659855184 passed on both hosts; pushed
  to main as `5c4ac063`.
- **Tests first.** The test of the offsets, against a stub that drew nought,
  failed (`none of 1 x 1 to 10 s in [0, 0, …]`); with the draw it passed.
  The test in containers, with the offset's file written and no library
  preloaded, failed: `a lease of 2000 ms on a clock an hour ahead ends 1998
  ms after the host's clock, not about 3600000` (5.15 s). With the image and
  the preload it passed (13.05 s, the image's first build included).
- **What its second half tells.** With `FAKETIME_DONT_FAKE_MONOTONIC` set
  to 0, and then left out, the test in containers still passed; the probe
  above shows why, as the monotonic clock did not move either way. The
  setting stays, as intent.
- **The image** built from the pinned digest here, on arm64; for amd64,
  GitHub's runners', the image's archive has the same version
  (`apt-cache policy` in it as amd64: 0.9.10-2.1, noble/universe).
- **The target's tests**: 26 passed and 6 ignored, in 35.4 s, the
  processes' run of 30 seconds among them; a group of processes draws its
  faults as before, since an offset is drawn only for a shift.
- **The script, three times**: its 5 tests passed each time. Its runs of 30
  seconds: seed 1733583054, 18,605 operations on 3,996 Flows, 9 faults, 2 of
  them shifts; seed 2002937965, 13,531 on 2,701, 10 faults, 4 of them
  shifts: m1, leading, to −219 s; m3, leading, to +121 s, then +0, then to
  −6,545 s and killed, so it started again on a clock an hour and 49
  minutes behind, as its log shows (19:06, then 17:17); seed 1280317819,
  8,843 on 1,611, 9 faults, no shift. The last took 67 seconds, exit 0.
- **The day's block, as the daily job runs the containers** (seeds 104,035
  to 104,039, 120 seconds each): all five passed, the script's tests in 12
  minutes 48 seconds: 43,495 operations on 8,630 Flows, 32 faults, 5 of them
  shifts; 48,181 on 9,655, 40 (10); 46,935 on 9,606, 38 (10); 45,448 on
  8,384, 38 (9); 49,151 on 10,630, 31 (5). Offsets from −6,200 to +7,150
  seconds; 3 to 10 stops after a lost round each. The script then failed on
  a syntax error, since bash read on in its file, which had been edited
  while it ran; it ran clean after (above).


## Step 5: faults on a majority

Decided on 20 Dec 2026, on the same "Go continue with adr" as step 4; solo,
no independent review claimed.

### Source observations (step 5)

At `d15f107f`, whose node code is `5c4ac063`'s:

- **A round commits once two of the three members hold it**: a member
  acknowledges an append once its entry log synced it (`group/log_store.rs`
  reports `OpenRaft`'s flush; `wf-storage`, `log/group/storage.rs`,
  `sync_data`). A shard decides a round, and applies it, before the round
  commits, and a node whose decided round is lost stops with status 75
  (ADR-018).
- **A leader without a quorum holds its rounds**: `OpenRaft` refuses a
  leader's writes once no quorum acknowledged it within its lease, the
  election timeout's top of one second, so a round waits until a quorum
  acknowledged the leader within half a second, up to 30 seconds, and a
  batch refused for the lease alone is offered again once the quorum is
  heard (`group/proposer.rs`, `FRESH`, `HOLD`). Its client meanwhile gets no
  answer within its five seconds: unknown.
- **One member alone neither stands nor reads**: a member that heard no
  leader asks the others before it stands (`enable_pre_vote`,
  `group/member.rs`), and alone it gets no majority's yes; a read takes a
  quorum's word (step 4).
- **A member votes when it starts if its log has the mark** that it votes,
  which a wiped member saves once it caught up; one without asks the others
  first and catches up again (`group/ballot.rs`, `group/join.rs`). Two
  members that lost their data at once leave the group without a leader for
  good, by design (step 1).
- **A kill keeps what was written**: what a process wrote before `SIGKILL`
  stays in the operating system's cache, synced or not, so killing every
  member checks a group started again from what it wrote, not from what it
  synced.
- Step 1 left faults on more than one member at once to a later step: a
  group without a quorum stops, and the rules do not judge availability.

### Decision (step 5)

1. **Faults on a majority**, drawn among the others: *two killed*, two
   members killed one right after the other (a kill waits until its member
   stopped) and started again within two and a half seconds; *two paused*,
   two paused for up to five seconds and resumed; in containers, *two cut
   off*, two leaving the peers' network for up to five seconds, so that no
   two members reach each other, and joining it again; and *all killed*, the
   three killed, one right after another, and started again within two and
   a half seconds. A fault's members come back one right after another once
   its hold is over. Never two wiped, which leaves the group without a
   leader for good; a shift stays a fault on one member, as shifts last
   until the next and so already overlap.
2. **Who**: a fault on two strikes the leader and another member half the
   time, both followers the other half, and while none leads all but a
   member drawn. A fault on one strikes the leader half the time, as before.
3. **How often**: of eight faults in a group of processes three strike a
   majority, one of each kind, beside two kills, two pauses and a wipe; in
   containers four of fourteen, beside two kills, two pauses, a wipe, three
   cuts and two shifts. Each fault draws what it drew before, in the same
   order: the wait before it, whether it chases the leader, a member, which
   fault, how long it holds and a shift's offset; the longer lists change
   which fault a seed's draws pick.
4. **The checker is unchanged**: a majority's absence stops the group for a
   while, which the rules do not judge, and what was done stays done; a run
   fails as before.
5. **A run's notes** count each fault on a majority by its kind and name
   every member it struck, with its role: `m1 (leader) and m3 (follower)
   two killed`.

### What the runs found (step 5)

Nothing broke: in the day's block of both kinds no rule broke, and no member
stopped but by a lost round. The faults on a majority took the quorum away
and gave it back:

- Among processes, across 66 such faults, no operation that started more
  than 58 ms after one struck was done before its members were all back.
  The 58 ms were a kill's: in that run the second member killed answered
  reads, and acknowledged a claim, until the first had stopped; the leader's
  reads and writes after that waited for the members' return.
- In containers each Docker command takes a fraction of a second, so a
  fault's members are struck, and brought back, that far apart or more.
  With a second's margin at each end, none of the 33 faults on a majority
  long enough to check had an operation done in between.
- Once the members were back, the first write sent after them was done
  within 0.22 s after all three had been killed (23 faults among processes)
  and within 2.4 s after two were killed or paused; in containers, within
  1.6 s after all were killed and 2.7 s after two were cut off. A member
  started again stood at once: in one run's log m1 led again 15 ms after its
  start.
- Stops after a lost round: 1 to 9 a run among processes, 0 to 11 in
  containers. Each wiped member answered reads within 2.0 s.
- Operations: among processes about as many as on the same seeds in step 3
  (124,346 in all, against 116,867); in containers a sixth fewer than in
  step 4 (194,016, against 233,210).

### Alternatives (step 5)

- **Two wiped at once**: the group has no leader for good, by design (step
  1).
- **Any pair at random**, which holds the leader two times in three: the
  rule above draws the two cases that differ, with the leader and without
  it, half each.
- **Partial cuts**, a member that reaches both others while they do not
  reach each other, or traffic cut one way: they meet pre-vote and the
  leader's lease differently, and need a cut of their own in the
  containers; a later step.
- **A power cut**: dropping what each member wrote but did not sync, in a
  file system that keeps unsynced writes apart or a virtual machine's disk
  cache, would test the syncs, which no kill reaches; a later step, with
  tools of its own.
- **Kills sent to every member before any is reaped**, so that they die
  within microseconds: a kill split in two on both kinds of members, where
  among processes they already go within tens of milliseconds of each
  other, and in containers an election between them makes one more history.
- **A rule on how soon a group serves again**: the rules check what a
  history may hold; how long a group took is in the numbers above.

### Consequences (step 5)

- While a majority is away, writes wait or end unknown and reads are
  refused or wait; the rules allow unknown outcomes either way.
- The same seed draws other faults than in step 4: a day's block runs other
  histories than before.
- The gate's runs of 30 seconds, of both kinds, and the daily job's include
  faults on a majority.

### New files and types (step 5)

- `crates/wf-node/tests/histories/faults_tests.rs`: the members a fault
  strikes, and what each kind of group draws from.
- `faults::Fault`, the faults as named cases, replaces step 4's numbered
  kinds; `faults::table` and `faults::struck` are what the tests call.

### Design review, step 5 (solo)

Done by the implementer; no independent review is claimed.

- *A node runs what it ran*: no production code changes.
- *What a majority's absence can break*, by reading: a commit needs a
  majority, not a majority up, so the risk is in rounds a node decided but
  could not commit. A leader holds them while it hears no quorum; if another
  member leads once the majority is back, they are lost and the node stops
  with status 75, which the harness starts again as a service manager
  would. The runs' stops after a lost round are those.
- *Holds against the clients' wait*: a fault holds up to five seconds, the
  clients' timeout, so a write held across it ends unknown, which the rules
  allow done or not; no round waits the proposer's 30 seconds.
- *Struck one after another*: a kill waits until its member stopped. Among
  processes the second member went within 58 ms in these runs, by the
  operations it still answered, well within an election timeout; in
  containers an election may fall between, which makes a history like any
  other. Either way the leader may commit with a member not yet struck.
- *A wipe, then a fault on a majority*: the next fault waits until the wiped
  member answers a read, by which time it may vote, and it saves the mark
  that it votes once it may. If a kill of all comes before the mark is
  saved, the member asks again when it starts and catches up from a leader
  the other two elect.
- *A kill is not a power cut*: unsynced writes survive a kill, so a kill of
  all checks what the logs hold, not their syncs (Alternatives).
- *The draws*: every fault draws the same values in the same order as in
  step 4; only the lists it picks from grew, so a group of processes, which
  shifts no clock, still draws no offset.

### Checked (step 5)

On 20 Dec 2026, macOS (Apple M4 Max), Rust 1.99.0, Docker Desktop 29.7.2;
the containers ran in Docker Desktop's Linux machine, on arm64. The gates
ran on GitHub's runners.

- **Step 4's gate.** Run 50669304997 passed on both hosts, macOS in 15 min
  41 s and Linux in 16 min 53 s. Its containers' step took 112 seconds, the
  members' image built with libfaketime for amd64 included: the shifted
  clock's test passed there, and so did a run (seed 1200733695) of 14,078
  operations on 2,874 Flows, 11 faults (3 killed, 1 paused, 2 wiped, 3 cut
  off, 2 clock shifted) and no stop after a lost round. Pushed to main as
  `d15f107f`.
- **Tests first.** Against stubs, lists without faults on a majority and a
  `struck` that gave the member drawn, the three tests of `faults_tests.rs`
  failed: `left: [2] right: [1]` for a chase, `left: [0] right: [0, 1]` for
  two, and the processes' list lacked faults on two. With faults on two
  they passed. The kill of all, added next, failed first (`left: [1, 2]
  right: [0, 1, 2]`, and the processes' list lacked it); with it all three
  pass.
- **The target's tests**: 29 passed and 6 ignored, in 38.2 s, the processes'
  run of 30 seconds among them (seed 1249667754: 5,668 operations on 839
  Flows, 9 faults, 2 two paused and 1 all killed among them).
- **The day's block, both kinds, as the daily job runs them** (seeds 104,035
  to 104,039, 120 seconds each). The processes passed in 10 min 31 s, their
  runs 622 s: 25,753 operations on 3,318 Flows, 39 faults, 15 of them on a
  majority; 26,174 on 3,169, 40 (16); 24,578 on 3,420, 38 (12); 19,056 on
  2,495, 33 (7); 28,785 on 3,435, 37 (16); of the 66 on a majority, 23 all
  killed, 23 two killed and 20 two paused. The containers' four tests and
  five runs passed in 12 min 20 s: 34,502 operations on 6,580 Flows, 28
  faults (6); 33,433 on 6,123, 29 (9); 40,439 on 7,122, 38 (13); 42,815 on
  7,610, 36 (16); 42,827 on 8,162, 36 (10); of the 54 on a majority, 13 all
  killed, 12 two killed, 14 two paused and 15 two cut off.
- **The windows above** were measured from each kept run's `history.txt`
  by a script outside the repository: a check of the faults, not a rule.
- **Step 5's gate.** Run 50673358698 passed on both hosts, macOS in 17 min
  55 s and Linux in 13 min 33 s. Its containers' step took 95 seconds, its
  run (seed 1627494565) 12,411 operations on 2,144 Flows, 9 faults (1
  killed, 1 wiped, 1 cut off, 2 clock shifted, 1 two killed, 2 two cut off,
  1 all killed) and 1 stop after a lost round. Pushed to main as
  `fa935def`.


## Step 6: more Flow commands

Decided on 20 Dec 2026, on the user's "yes" to the remaining items, more
Flow commands and then a claim's partition (step 7); solo, no independent
review claimed.

### Source observations (step 6)

At `fce69fc6`, in `crates/wf-domain/src/workflow` unless named:

- **Each change needs the Flow's fence** (`validation.rs`, `require_fence`);
  a stale fence or another token is `ERR stale flow lease`, which the
  harness takes as refused (`client.rs`). Each answers `OK` when done.
  - A **fail**, like a complete, needs the running lease
    (`require_running_lease`) and ends the Flow failed at its fence; sent
    again at that fence once the Flow failed, it changes nothing and answers
    `OK`, without looking at the token (`lifecycle.rs`, `terminal_check`).
  - A **retry** needs the running lease and lets the Flow go: back to the
    state it was claimed from, `queued` unless another (`retry_run_state`),
    due after a backoff, its lease released and its fence kept, one more
    attempt counted. The default backoff starts at a second and doubles, up
    to 30 seconds, with a fifth of jitter (a probe saw 0.9, 1.8 and 4.1 s).
    Once the attempts pass the retry limit, three by default or the
    command's `MAX_RETRIES`, it fails the Flow instead (`exhausted_to`),
    still answering `OK` (`retry_transition.rs`; `wf-domain/src/policy.rs`).
    Sent again after it ran, it changes nothing and answers `OK`
    (`duplicate_retry`).
  - A **transition** moves the Flow from the state it names to another that
    is not `running` or an ending, due at once unless it names a time. It
    needs the fence and the lease's token while the Flow is leased, none
    otherwise (`require_transition_lease`); it releases the lease and keeps
    the fence (`lifecycle.rs`, `transition_record`). Sent again, it changes
    nothing and answers `OK`.
  - A **cancel** ends any Flow not ended, cancelled at its fence, with the
    lease's token while leased and none otherwise; a second one is refused,
    `ERR flow is terminal; use FLOW.REWIND` (`cancel_record`).
- **A claim takes due Flows in any state** unless it names states, and
  gives the Flow the next fence; a Flow let go at a fence waits at that
  fence. An expired lease stays `running` until a claim reclaims it. A claim
  that names no ratio reclaims expired leases at 25 % of its limit
  (`wf-application/src/commands/flow/claim.rs`), and while some lease has
  expired it runs in three passes, each a round of its own: expired leases
  up to the ratio, due Flows, then expired leases for the rest
  (`wf-node/src/composition/claim/phased.rs`, audit gap G24).
- **The text forms** (`wf-application/src/commands/flow/text.rs`,
  `text/specs.rs`): `FLOW.FAIL id token FENCING f PARTITION p`, `FLOW.RETRY
  id token FENCING f [MAX_RETRIES n] PARTITION p`, `FLOW.TRANSITION id from
  to FENCING f [LEASE_TOKEN t] PARTITION p` and `FLOW.CANCEL id FENCING f
  [LEASE_TOKEN t] PARTITION p`.
- Steps 1 to 5 completed and extended only: the model knew one ending,
  completed, and no lease let go but by its expiry.

### Decision (step 6)

1. **What a worker does with a lease**: it completes six in ten, and fails,
   retries, moves (`running` to `again`) or cancels one each; as before it
   acts at once on seven in ten, three in ten of those after extending the
   lease, abandons one and acts on two late. A change not done is sent
   again to the next member, three times at most, as a complete was.
2. **A retry allows one** (`MAX_RETRIES 1`): a Flow's second retry fails it,
   so runs see retries run out, which the default of three would leave to
   about one Flow in several thousand.
3. **A cancel of a Flow that waits**: once in eight rounds a worker reads
   one of the twenty Flows created last, on the member it sends to, and if
   the Flow waits for a claim, cancels it at the fence it read, with no
   lease; a claim in between makes the cancel stale. The read joins the
   history as a reader's does.
4. **The model**: a Flow is absent, waiting (queued or moved, for a claim to
   take), running under the lease of a fence, or ended, completed, failed or
   cancelled, at a fence. A change names the phases it may leave its Flow in
   at its fence: a complete completed, a fail failed, a cancel cancelled, a
   transition waiting, a retry waiting or failed, an extension none (still
   running). States go by fence, then running, waiting once that fence's
   lease was let go, and ended.
5. **The rules**, the same seven, now hold every change:
   - *kept*: every member's last read shows an ending done, as it ended, and
     is at least where any other change done left the Flow;
   - *refused means not run*: an ending, or a Flow waiting at a fence above
     nought, read anywhere needs a change at that fence that may have run
     and makes it;
   - *stale leases refused*: no change under a fence is done after a claim
     that gave a newer fence ended before it started;
   - *done is final*: no claim is done after an ending done, no two endings
     done differ, and after a read that shows an ending no claim is done
     and no read shows anything else;
   - *reads are current*: a read shows every change done before it started,
     and nothing that no change started before it ended could make.
6. **A run fails** also when no fail, retry, transition or cancel was done,
   besides fewer than ten completes; its summary counts each command.

### What the runs found (step 6)

- **A claim in passes hid Flows it had taken (fixed).** The target's first
  run, seed 1895974882, broke *refused means not run* and *reads are
  current* on two Flows of partition p2: reads showed fence 1 of
  `p2-c1-102` and fence 6 of `p2-c2-22`, which no claim done had given and
  no claim was unknown. Only those two Flows skipped a fence among the
  run's claims, so one claim gave both, and the only claim that could have
  was worker 1's, sent to m2 17.172 s into the run and answered `REROUTE`
  893 ms later; every other claim refused then was refused at once. By the
  members' logs m2 led term 4, lost the lead within that term 15 ms after
  the claim was sent, just after m3 started again, and led term 5 from
  45 ms before the answer. The claim ran in passes, as a lease had expired:
  by their order the first reclaimed `p2-c2-22`, whose lease had run out,
  and the second took `p2-c1-102`, created just before; the timing fits
  the second's round committing only once m2 led term 5. The third found
  the shard not serving yet and was refused, and that refusal became the
  claim's answer (`phased::after`), which says nothing ran. A claim over
  several shards answers the Flows it took when a later round fails
  (`claim::finish`, "durable claims are never hidden"); the passes did not.
  Now a pass refused after earlier ones took Flows answers those Flows,
  and one its node could not make durable (`Unavailable`) leaves the
  claim's outcome unknown, since a lost round may have claimed Flows it
  cannot name (`phased::failed_pass`).
- **Nothing else broke**: in the day's block of both kinds no rule broke,
  and no member stopped but by a lost round.
- **The new commands ran under faults**: among processes the workers' done
  changes were 8,317 completes, 1,440 fails, 1,316 retries, 1,372
  transitions and 1,757 cancels. 339 of the cancels were of a Flow that
  waited, 92 of them above fence nought, besides 90 such cancels a claim
  made stale first; 105 Flows failed at a retry that ran out. The members'
  last reads showed 8,346 Flows completed, 1,545 failed, 1,762 cancelled,
  143 running and 36 waiting. In containers: 24,203 completes, 4,021
  fails, 3,994 retries, 4,023 transitions and 4,907 cancels, 971 of a Flow
  that waited (299 above fence nought) and 89 made stale; 368 Flows failed
  at a retry that ran out.
- **As much work as before**: 126,927 operations among processes on the
  same seeds, against 124,346 in step 5, and 215,071 in containers,
  against 194,016. A run's faults draw apart from its clients, so the same
  seeds struck the same faults, but for one more in a container run that
  fitted in its two minutes. Stops after a lost round: 1 to 10 a run among
  processes, 2 to 6 in containers. Each wiped member answered reads within
  1.6 s.

### Alternatives (step 6)

- **The default retry limit**: retries would almost never run out (above).
- **Claims that name states** (`STATE again`): a claim takes due Flows in
  any state without one; a filter on claims, not a Flow command, and a
  later step.
- **Cancels at random, without a read**: most would be stale; the read
  first gives the race with a claim that matters.
- **Rewind, fork, signal, values**: more commands, whose models need a
  Flow's events, children or payloads; later steps.
- **The same rule for a claim over several shards** (`claim::finish`),
  which answers what it took after `Unavailable` too: a lost round there
  stops its node, which then answers nothing, and the runs never take that
  path, since every claim names one partition. A later step, with claims
  that name none.

### Consequences (step 6)

- A run completes fewer Flows, about six in ten of the leases it acts on,
  and ends more of them otherwise; the floor of ten completes holds easily.
- A claim in passes that is refused part way answers the Flows its earlier
  passes took, where it was refused before; a client gets leases it would
  otherwise have seen only expire.
- The gate's runs of 30 seconds, of both kinds, and the daily job's send
  every new command.

### New files and types (step 6)

- `crates/wf-node/src/composition/claim/phased_tests.rs`: what a claim in
  passes answers when a pass fails.
- `history::Change`, the changes a worker sends under a fence, each with the
  phases it may make, and `Act::Change`, which replaces `Act::Complete` and
  `Act::Extend`; `history::Phase` gains `Failed` and `Cancelled` and calls
  queued `Waiting`; `history::rank` orders states.
- `phased::failed_pass`.

### Design review, step 6 (solo)

Done by the implementer; no independent review is claimed.

- *Answers sent again*: a fail, a retry or a transition sent again after it
  ran changes nothing and answers `OK`, which the checker takes as done; the
  first one ran, so the state the model asks for holds either way. A second
  cancel is refused, rightly: it ran nothing.
- *One change a lease*: a worker sends at most one of the five under a
  lease, after an extension at most, so no command's no-op answers `OK` for
  a state another made, such as a fail at the fence where a retry that ran
  out failed the Flow, which `terminal_check` answers without the token.
- *A retry's two ends*: a retry done may leave its Flow waiting or failed;
  the model does not count attempts, so it allows a failure at a first retry
  too. The limit is a policy, not a rule of leases and fences.
- *A cancel without a lease* takes only a Flow that waits: one running
  refuses it (`require_transition_lease`), so the read-then-cancel races a
  claim, whose newer fence makes it stale, and nothing else.
- *Waiting at a fence above nought* comes only from a retry or a
  transition: an expired lease stays running until reclaimed, which gives a
  new fence. So *refused means not run* may ask for such a change.
- *The fix*: `failed_pass` keeps to the outcomes a client reads. A refusal
  (`REROUTE`, `BUSY`, a malformed or refused command) ran nothing, so the
  Flows taken stand; `Unavailable` may have run, so the claim's outcome is
  unknown. The rule is the one a claim over several shards keeps, and
  `FLOW.FIRE_DUE`'s (G51).
- *Production code*: one function in the claim's composition; no stored
  state, consensus or storage change, so `stress-replica.sh` is not due.

### Checked (step 6)

On 20 Dec 2026, macOS (Apple M4 Max), Rust 1.99.0, Docker Desktop 29.7.2;
the containers ran in Docker Desktop's Linux machine, on arm64. The gates
ran on GitHub's runners.

- **Step 5's record.** Run 50675651675 passed on both hosts, macOS in 18 min
  24 s and Linux in 19 min 27 s; its containers' step took 113 seconds, its
  run (seed 1892312120) 7,684 operations on 1,298 Flows, 9 faults and 2
  stops after a lost round. Pushed to main as `fce69fc6`.
- **Tests first, the checker.** The model's types and the checker's code
  were first changed without changing what it judged (the target's tests
  passed: 29, and 5 ignored). Eight new tests then failed against it: the
  endings and releases a
  last read does not show (*kept*, two), one only a refused change could
  make (*refused*), stale leases that end or let go (*stale*), a claim after
  an ending or two endings (*final*), reads behind or ahead of them
  (*current*, two), and a read of `failed`, `cancelled` and `again`
  (`left`/`right`). A history with every change that keeps every rule broke
  none, then and after. With the new model all 25 tests of the checker and
  the commands pass.
- **Tests first, the fix.** With `failed_pass` answering the error as
  before, its three tests ran: a refusal after Flows were taken failed
  (`left: Err(Reroute)`), a refusal with none taken and `Unavailable` after
  some passed. With the fix all three pass, and so do the 14 reclaim tests
  of `queue_node`.
- **The target's tests**: 37 passed and 5 ignored, in 35.3 s, the
  processes' run of 30 seconds among them (seed 1799878633: 8,437
  operations on 1,000 Flows, 8 faults, 2 all killed among them). The
  node's 291 unit tests pass.
- **The day's block, both kinds, as the daily job runs them** (seeds 104,035
  to 104,039, 120 seconds each). A first start of the processes' block was
  stopped in its first run, to add `MAX_RETRIES`. The processes then passed,
  their runs 616 s: 27,683 operations on 3,115 Flows, 39 faults; 25,616 on
  2,799, 40; 23,125 on 2,764, 38; 21,053 on 2,278, 33; 29,450 on 3,059, 37.
  The containers' four tests and five runs passed in 11 min 52 s: 37,630
  operations on 6,355 Flows, 28 faults; 38,308 on 6,094, 30; 48,391 on
  8,454, 38; 44,269 on 6,750, 36; 46,473 on 7,676, 36.
- **The counts above** were taken from each kept run's `history.txt` by a
  script outside the repository: a check of the workload, not a rule.
- Clippy (`wf-node`, `wf-consensus`, all targets), the panic ratchet and
  the architecture tests pass.


## Step 7: a claim's partition

Decided on 20 Dec 2026, on the same "yes" as step 6; solo, no independent
review claimed.

### Source observations (step 7)

At `f9fc4b05`:

- **A claim takes Flows of the partitions it names only**: one that names a
  single partition goes to the shard that partition routes to
  (`wf-node/src/composition/router/holders.rs`, `single_owner_shard`), and
  the shard picks its candidates within the partitions named
  (`supervision/shard/state/claim.rs`). Every claim of a run names one.
- **A Flow's id names its partition** (`p2-c1-7` is in `p2`), which every
  command of a run sends (`commands.rs`, step 1).
- **The history kept no claim's partition**: a worker drew it, sent it and
  dropped it. So step 1's design review noted that *unknown claims* weaken
  two checks, a fence a read shows passing with any claim of unknown
  outcome in the run (*refused means not run*) or any started before the
  read ended (*reads are current*): "A claim's partition would narrow that;
  a later step may add it."

### Decision (step 7)

1. **Each claim records the partition it claims from** (`Act::Claim`'s
   `partition`), which `history.txt` shows.
2. **A claim of unknown outcome explains a fence only of a Flow in its
   partition**, as the Flow's id names it, in both rules.
3. **A claim's answer that names a Flow of another partition is strange**:
   the model cannot read it, so its outcome is unknown and the run fails, as
   for any such answer.

### What the runs found (step 7)

- **Nothing broke** in the day's block of either kind, so no fence a read
  showed needed a claim from another partition.
- **Claims of unknown outcome were few, but in every run**: 108 in the
  processes' five runs and 42 in the containers' (1 to 21 a run). A read
  showed a fence no claim done gave 34 times in the processes' runs and
  once in the containers'; each was of a Flow whose partition had such a
  claim.
- **The narrowing bites where they are few**: in the containers' first run
  the only one was from `p1`, which before this step excused a gap in any
  Flow's fences; now the Flows of `p0`, `p2` and `p3` are held to the
  claims done. In three of the containers' five runs, 6 partitions of 20
  had no claim of unknown outcome.

### Alternatives (step 7)

- **A Flow's partition from its create**, recorded in `Act::Create`: the id
  names it already, by the rule every command keeps.
- **A rule of its own for a claim that takes a Flow of another partition**:
  a strange answer already fails the run and names the answer.
- **Narrower still**, by what the claim could have taken (Flows due when it
  ran, four at most): the model would need each Flow's due time in the
  group's clock, which the clients cannot see (step 1).

### Consequences (step 7)

- A claim whose outcome is unknown now covers the Flows of one partition of
  four, not all of them, so the two rules hold the other three to what the
  claims done gave.
- `history.txt` shows each claim's partition, which a script reading a
  history must allow for.

### New files and types (step 7)

None: `Act::Claim` gains `partition`, and `commands::claimed` reads a
claim's answer for the partition it claimed from.

### Design review, step 7 (solo)

Done by the implementer; no independent review is claimed.

- *Narrowed, not dropped*: an unknown claim may still have given any Flow of
  its partition the next fence, at any time from its start; the model knows
  neither its limit nor which Flows were due.
- *The id as the source*: the checker reads a Flow's partition from its id
  through `commands::partition`, the same function that names the partition
  in every command, so the two cannot disagree.
- *A claim done with no Flow of its partition*, an empty answer, explains
  nothing and needs nothing; the change bears only on unknown ones.
- *No production code changes.*

### Checked (step 7)

On 21 Dec 2026, macOS (Apple M4 Max), Rust 1.99.0, Docker Desktop 29.7.2;
the containers ran in Docker Desktop's Linux machine, on arm64. The gates
ran on GitHub's runners.

- **Step 6's gate.** Run 50685220153 passed on both hosts, macOS in 17 min
  55 s and Linux in 16 min 13 s. Its containers' step took 102 seconds, its
  run (seed 2093442684) 6,840 operations on 1,020 Flows, 8 faults (3 killed,
  2 paused, 2 two killed, 1 two cut off) and 2 stops after a lost round.
  Pushed to main as `f9fc4b05`, the fix as `c6e6bb6d` before it.
- **Tests first.** With the partition recorded but not read, the two new
  tests failed: a history whose only claim of unknown outcome was from
  partition `b` broke no rule where a read of Flow `a` at fence 1 should
  break *refused means not run* and *reads are current* (`[]`), and a
  claim's answer naming `p1-c0-1` was read for partition `p2` (`left:
  Some([Lease { flow: "p1-c0-1", .. }]) right: None`). The same history
  with the claim from `a` broke none, then and after. With the change all
  27 tests of the checker and the commands pass.
- **The target's tests**: 39 passed and 5 ignored, in 37.6 s, the
  processes' run of 30 seconds among them (seed 1997806264: 6,277
  operations on 739 Flows, 10 faults).
- **The day's block, both kinds, as the daily job runs them** (seeds 104,035
  to 104,039, 120 seconds each). The processes passed, their runs 618 s:
  27,599 operations on 3,047 Flows, 39 faults; 25,878 on 2,697, 40; 23,526
  on 2,736, 38; 18,475 on 2,119, 33; 28,638 on 3,043, 37. The containers'
  four tests and five runs passed in 12 min 4 s: 38,121 operations on 6,391
  Flows, 28 faults; 37,800 on 6,000, 31; 43,945 on 7,512, 38; 41,827 on
  6,513, 36; 43,007 on 6,774, 36.
- **The counts above** were taken from each kept run's `history.txt` by a
  script outside the repository: a check of the workload, not a rule.
- Clippy (`wf-node`, `wf-consensus`, all targets), the panic ratchet and
  the architecture tests pass.
- **Step 7's gate.** Run 50688901300 passed on both hosts, macOS in 18 min
  6 s and Linux in 16 min 27 s. Its containers' step took 106 seconds, its
  run (seed 2132240278) 7,232 operations on 1,318 Flows, 9 faults (1
  killed, 1 paused, 1 wiped, 1 cut off, 1 clock shifted, 1 two killed, 1 two
  paused, 2 two cut off) and 2 stops after a lost round. Pushed to main as
  `c763b94d`.


## Step 8: a claim over several shards

Decided on 21 Dec 2026, on the user's "yea go" to fixing the gap step 6's
alternatives noted (test-first, with claims in the runs that span
partitions); solo, no independent review claimed.

### Source observations (step 8)

At `c8340c36`:

- **A claim over several shards answered what it took after a round that
  may have run.** Its rounds go to shards of their own and are gathered
  (`claim.rs`); a failed round set `failure`, and `finish` answered the
  Flows taken whenever there were any, as "durable claims are never
  hidden". That holds for a refusal, which ran nothing. A shard that could
  not make its round durable answers `Unavailable`, and that round may have
  leased Flows that no answer names: the claim then answered `OK` with the
  other shards' Flows, telling its client that it knew what it took.
- **The packed claim** (`claim/packed.rs`, the SDK's binary claims and the
  rest of a fused `FLOW.COMPLETE_AND_CLAIM`) **kept the same rule** in its
  own `finish`, and both coordinators **went on to further rounds** after
  such a round, leasing more Flows to answer.
- **A claim that starts on one shard** and goes on to others when that
  shard is short (`claim/single.rs`, `claim/packed/entry.rs`) carried a
  first round's `Unavailable` on into those rounds as a plain failure.
- **The claim in passes** answers `Unavailable` after Flows were taken
  (step 6, `phased::failed_pass`); each pass is itself a claim, over
  several shards when it names no single one.
- **A claim names several partitions with `PARTITIONS <count> <name>...`**
  (`wf-application` `flow/text/options.rs`); partitions on one shard take
  the one-shard path (`router/holders.rs`, `single_owner_shard`). In a node
  of two shards, as every run's member is, `p0` routes to shard 1 and `p1`,
  `p2` and `p3` to shard 0 (`router::shard_index`, checked in a unit test
  run once). Every claim of a run named one partition, so no run took the
  path.

### Decision (step 8)

1. **One rule answers every claim that gathers rounds**
   (`claim/round.rs`, `answer`): after a round its shard could not make
   durable (`Unavailable`) the claim answers `Unavailable` however many
   Flows the other rounds took; otherwise a failure fails it only when
   nothing was taken. Both coordinators keep whether such a round came
   (`unknown`), since a refusal answered later in the same gathered round
   may replace the failure; a node stopping after every round answered
   still answers what they took. `phased::failed_pass` uses the same rule.
2. **Such a round ends the claim**: no further round is sent, so no more
   Flows are leased only to wait out their leases unseen. A claim that
   started on one shard answers that shard's `Unavailable` at once.
3. **One claim in four of a run names two partitions**, `p0` and one of
   the other three, so that it asks both shards of its member, each in a
   round of its own; `history.txt` shows a claim's partitions.
4. **A claim of unknown outcome explains a fence of a Flow in any partition
   it named**, and a claim's answer that names a Flow of a partition it did
   not name is strange, as in step 7.
5. **A run fails also when no claim of two partitions was done**; its
   summary counts them apart (`pair claim`).

### What the runs found (step 8)

- **Nothing broke** in the day's block of either kind, and no member
  stopped but by a lost round.
- **A claim of two partitions asked both shards**: among processes 2,925
  were done, 518 refused and 39 unknown; 2,499 of those done took Flows,
  1,088 of them Flows of both partitions, so both shards gave Flows to one
  claim. In containers 8,502 were done, 141 refused and 10 unknown.
- **`Unavailable` came back**: 8 of the processes' 39 unknown claims of two
  partitions answered `ERR flow store unavailable`, and 15 claims of one;
  the others lost their answer to a fault. A history cannot tell whether
  any of the 8 had other rounds' Flows, which it would have answered as
  `OK` before this step.
- **Unknown claims still explain every gap**: among processes a read showed
  a fence no claim done gave 42 times, each of a Flow whose partition an
  unknown claim had named.
- **As much work as before**: 116,168 operations among processes on the
  same seeds, against 124,116 in step 7, and 211,495 in containers,
  against 204,700. Stops after a lost round: 1 to 9 a run among processes,
  1 to 7 in containers. Each wiped member answered reads within 1.7 s.

### Alternatives (step 8)

- **Answer the Flows taken and mark the claim partial**: the reply has no
  such field in any protocol, and a client that reads `OK` takes the list
  as whole.
- **Go on to further rounds after `Unavailable`**: their Flows would be
  answered by nobody; a node whose round is lost stops (ADR-018), so they
  would mostly be refused anyway.
- **Claims that name no partition** (`PARTITION ANY`): they too take the
  path, but an unknown one would excuse a fence of every Flow, undoing step
  7's narrowing; `p0` and another keeps it to two partitions of four.
- **Two partitions drawn at random**: half the pairs would sit on one
  shard. The pair is tied to how a node of two shards routes them, which
  the source observation states.

### Consequences (step 8)

- A claim over several shards, unpacked or packed, answers `Unavailable`
  after a round its shard could not make durable, where it answered the
  other shards' Flows; those Flows wait out their leases, as after any
  claim whose answer was lost. A governed claim keeps the credits those
  Flows drew until they leave `running`, as for any lease no worker acts
  on; the credits no Flow drew are released as before.
- Such a claim sends no further round.
- The runs ask two shards in one claim about a quarter of the time, and an
  unknown claim of two partitions excuses gaps in both.

### New files and types (step 8)

- `crates/wf-node/src/composition/claim/round_tests.rs`: what a claim that
  gathers rounds answers.
- `round::answer`; `ClaimRun` and `PackedRun` gain `unknown`.
- `Act::Claim`'s `partition` becomes `partitions`.

### Design review, step 8 (solo)

Done by the implementer; no independent review is claimed.

- *Which errors are unknown*: only `Unavailable`. `Reroute`, `Busy`,
  admission and governance refusals are answered before a shard decides
  anything, so the rounds that took Flows stand (step 1's source
  observations).
- *The stopping node*: a router gone between rounds fails the claim with
  `Unavailable` as before, but each round had answered, so the claim's
  Flows are known and are answered (`unknown` stays false).
- *The fused claim*: `FLOW.COMPLETE_AND_CLAIM`'s first round runs with the
  completes on one shard and goes on through `continue_packed_short`, so it
  takes the packed rule; its answer for the completes is unchanged.
- *What the harness checks*: the checker cannot see a claim answer `OK`
  that should have been unknown unless a hidden Flow's fence then shows; the
  runs take the path, and the unit tests hold the rule.
- *Production code*: the claim's composition only; no stored state,
  consensus or storage change, so `stress-replica.sh` is not due.

### Checked (step 8)

On 21 Dec 2026, macOS (Apple M4 Max), Rust 1.99.0, Docker Desktop 29.7.2;
the containers ran in Docker Desktop's Linux machine, on arm64. The gates
ran on GitHub's runners.

- **Step 7's record.** Run 50690973807 passed on both hosts, macOS in 17
  min 27 s and Linux in 16 min 36 s; its containers' run (seed 1372967527)
  8,827 operations on 1,762 Flows, 6 faults and 1 stop after a lost round.
  Pushed to main as `c8340c36`.
- **Tests first, the fix.** With `answer` drawn out of the two `finish`
  functions and answering as they did, its four tests ran: `Unavailable`
  after other rounds took Flows failed (`left: Ok([..two Flows..])`,
  `right: Err(Unavailable)`); a refusal after Flows were taken, a failure
  with none taken and a node stopping after every round answered passed.
  With the fix all four pass, and so do the three of `phased_tests`, now
  through `answer`, and the 14 reclaim tests of `queue_node`. The node's
  295 unit tests pass.
- **Tests first, the harness.** With both partitions recorded but only the
  first read, the two new tests failed: an unknown claim of `b` and `a`
  left a read of Flow `a` at fence 1 breaking *refused means not run* and
  *reads are current*, and an answer naming `p1-c0-1` was not read for a
  claim of `p0` and `p1` (`left: None`). Reading every partition, all 29
  tests of the checker and the commands pass.
- **The target's tests**: 41 passed and 6 ignored, in 35.9 s.
- **The day's block, both kinds, as the daily job runs them** (seeds 104,035
  to 104,039, 120 seconds each). The processes passed, their runs 618 s:
  25,798 operations on 2,922 Flows, 39 faults; 24,492 on 2,616, 40; 20,741
  on 2,626, 38; 18,496 on 2,282, 33; 26,641 on 2,910, 36. The containers'
  four tests and five runs passed in 11 min 54 s: 36,009 operations on
  6,185 Flows, 28 faults; 39,165 on 6,359, 31; 43,005 on 7,144, 38; 47,571
  on 7,608, 36; 45,745 on 7,194, 36.
- **The counts above** were taken from the processes' kept `history.txt`
  files by a script outside the repository, a check of the workload and not
  a rule; the containers' come from each run's summary, as their kept
  histories were removed before the script read them.
- Clippy (`wf-node`, `wf-consensus`, all targets), the panic ratchet,
  `cargo doc` with warnings denied and the architecture tests pass.
- **Step 8's gate.** Run 50755049605 passed on both hosts, macOS in 19 min
  3 s and Linux in 18 min 38 s. Its containers' step took 114 seconds, its
  run (seed 1095944669) 13,182 operations on 2,566 Flows, 12 faults (3
  killed, 2 paused, 2 cut off, 5 clock shifted) and 1 stop after a lost
  round. Pushed to main as `601411ea`, the fix as `6ca50a60` before it.


## Step 9: partial cuts, and clients that do not all wait

Decided on 22 Dec 2026, on the user's "continue?" to the two ideas steps 2
and 5 left, partial cuts and then a power cut (step 10); solo, no independent
review claimed.

### Source observations (step 9)

At `ed66a028`:

- **A cut takes a member off its peers' network whole** (step 2), so no run
  had two members that do not reach each other while a third reaches both,
  nor traffic lost one way.
- **A member asks before it stands** (`enable_pre_vote`), and one that
  heard the leader within its lease says no, so a follower parted from the
  leader alone should not depose it. A request and its answer share a
  connection (`group/peer/link.rs`), so an append may arrive and be kept
  while its answer is lost.
- **A command run in a container with `docker exec --privileged --user 0`**
  may set the packet filter of the container's own network, though the
  container and its node have no such right. Tried on both sides of a
  bridge: a rule on what comes in drops one way only, by the kernel's count
  of datagrams, a connection across it hangs, a rule comes and goes in
  about 30 ms, and a container that stops loses its rules.
- **Every client waited five seconds for an answer, and no cut or pause
  holds longer.** The workers send to the leader, so once it was cut off or
  paused all four waited on it until it was back: the member that led next
  got no write. In the first two runs of this step, with partial cuts and
  the old waits, ten cuts of the leader held 32 s in all, and no write was
  done for almost all of each one. So steps 2 to 8 checked that a
  deposed leader does no harm once it is back, and hardly ever while
  another leads.

### Decision (step 9)

1. **Three partial cuts, in containers**, for up to five seconds: *two
   parted*, two members that do not reach each other while the third reaches
   both; *deafened*, a member that hears neither peer while both hear it;
   and *muted*, one neither peer hears while it hears both. Two members
   parted are drawn as for any fault on two (step 5), the leader and another
   half the time; one is drawn as for any fault on one.
2. **One member's packet filter drops the traffic** (`cuts.rs`): what the
   named peers send it as it comes in, what it sends them as it goes out,
   by rules in a table of their own that one command sets and one removes.
   Clients reach a member at another address, so they still do.
3. **The members' image has nftables** beside libfaketime, both at pinned
   versions, in a module of its own (`image.rs`).
4. **How often**: of seventeen faults in containers two part two members,
   one deafens and one mutes; full cuts of one go from three to two.
   Processes on one host have none.
5. **Each client waits for a time of its own**: the workers 5 s, 2 s, 1 s
   and 0.5 s, the readers 1 s and 0.5 s. Some leave a member
   that hangs for the one that leads next while others still wait on the
   first. Both kinds of group run so.

### What the runs found (step 9)

Containers, seeds 104,035 to 104,039, 120 seconds each. A write counts here
when it was sent and done within the fault; *quiet* is the median, over the
faults of a row, of the longest stretch without a write done.

| Fault | Struck | Faults | Held | Writes done a second | Quiet |
|---|---|---|---|---|---|
| Two parted | leader and another | 12 | 27.0 s | 313 | 0.2 s |
| Two parted | both followers | 9 | 25.9 s | 264 | 0.2 s |
| Deafened | leader | 3 | 7.7 s | 39 | 2.0 s |
| Deafened | follower | 1 | 1.4 s | 576 | 0.0 s |
| Muted | leader | 7 | 16.3 s | 21 | 1.9 s |
| Muted | follower | 7 | 13.9 s | 254 | 0.1 s |
| Cut off | leader | 12 | 30.3 s | 27 | 2.0 s |
| Cut off | follower | 7 | 21.6 s | 228 | 0.9 s |

- **No rule broke**, in either kind of group.
- **A leader parted from one follower keeps the lead** and serves as if
  nothing were cut: it has a majority with the other, and the parted one
  asks before it stands and is told no.
- **A leader that hears nobody or that nobody hears is replaced** about two
  seconds in, as one cut off whole is. The members beside it elect another,
  which gets writes for the rest of the cut.
- **The new leader now gets work while the old one is still up.** With five
  seconds' wait for all, the group did 1.4 writes a second while its leader
  was cut off (two runs, ten cuts); with waits of their own, 27 (five runs,
  twelve cuts). Processes have pauses only: 17 a second over 41 pauses of
  the leader.
- **So the runs of steps 2 to 8 say less than their records do.** They hold
  for what they did: a deposed leader's late answers, and its return.
  Two leaders with work at once is tested from this step on.

### Alternatives (step 9)

- **A network for each pair of members**: a member has one address in the
  list every member is given, which the group's id is made of (step 1).
- **Leaving the rules to `iptables`**: the same filter, a command for each
  rule, so a cut would come in parts.
- **`NET_ADMIN` for the containers**: every process of theirs, the node
  among them, would hold it for the whole run.
- **Partial cuts that last longer than a client waits, or overlap other
  faults**: a fault still ends before the next is drawn, as the notes need;
  a shift alone lasts (step 4).
- **One short wait for every client**: none would then wait on a deposed
  leader, whose late answers are what a history must also hold.

### Consequences (step 9)

- More outcomes are unknown: a client that leaves a member learns nothing
  of its last command. The rules allow either, and an unknown claim still
  explains a fence only in the partitions it named (steps 7 and 8).
- The same seed draws other faults in containers than before.
- The gate's containers' step has one more test, of about 20 seconds.

### New files and types (step 9)

- `crates/wf-node/tests/histories/cuts.rs`: what a partial cut drops, and
  the rules that do; `cuts_tests.rs`, its tests, one of them in containers.
- `crates/wf-node/tests/histories/image.rs`: the members' image, from
  `clocks.rs` and `containers.rs`.
- `crates/wf-node/tests/histories/workload_tests.rs`: the clients' waits.
- `Fault::Part`, `Deafen` and `Mute`; `client::To`, a member's port and how
  long to wait for it.

### Design review, step 9 (solo)

Done by the implementer; no independent review is claimed.

- *A node runs what it ran*: no production code changes, and only the
  harness's own command has the right to set the filter.
- *Both ways at one member*: two parted members have the rules at the first
  alone, in and out, so the cut is whole at once and needs no second
  command.
- *A member that stops during a cut* loses its rules with its network, and
  starts again reaching all; the command that would remove them then fails,
  which is taken as done only when the node has ended.
- *How one-way loss shows*: a datagram for a port nothing listens on is
  counted by the kernel that gets it, so the test sees each direction by
  itself, where a connection needs both.
- *Over TCP a one-way cut soon stops both ways*, as no new connection
  opens; what differs from a full cut is the exchange under way, whose
  request arrives and whose answer is lost, or the reverse.
- *Unknown outcomes*: leaving a member early makes no done answer unknown;
  a command may still run after its client left, as before after five
  seconds.

### Checked (step 9)

On 22 Dec 2026, macOS (Apple M4 Max), Rust 1.99.0, Docker Desktop 29.7.2;
the containers ran in Docker Desktop's Linux machine, on arm64. The gates
ran on GitHub's runners.

- **Step 8's record.** Run 50798773658 passed on both hosts; pushed to main
  as `ed66a028`. The first scheduled daily jobs passed too, the simulation
  (run 50799752214, on `601411ea`) and the histories (run 50811057097, on
  `ed66a028`).
- **Tests first, the cuts.** Against stubs, five tests failed: what two
  parted, a deafened and a muted member drop (`left: None`), whom a part
  strikes (`left: [1] right: [0, 1]`), the containers' list, which lacked
  it, and the rules (`left: ""`). With whom and what in place but no rules
  the containers' test failed: `Part of [0, 1]: member 0 hears 1: true`.
  With the rules all pass.
- **Tests first, the waits.** With every client waiting five seconds, three
  members of which two hang left the test with `no worker left a hanging
  member`. With waits of their own two workers create Flows at the third
  while the first still waits.
- **The target's tests**: 47 passed and 7 ignored, in 36.5 s.
- **The day's block, both kinds** (seeds 104,035 to 104,039, 120 seconds
  each), two test processes at once: passed in full. Containers, 207,155
  operations on 34,124 Flows and 167 faults, 39 of them partial cuts, with
  23 stops after a lost round and every wiped member reading again within
  1.3 s; processes, 113,768 operations on 12,770 Flows and 186 faults, with
  25 such stops and 1.7 s.
- **The counts above** were taken from the kept `history.txt` files by a
  script outside the repository: a check of the workload, not a rule.
- **Clippy** (`-D warnings`, `wf-node` and `wf-consensus`, all targets),
  the panic ratchet and the architecture tests pass. Step 10 records this
  step's gate.


## Step 10: power cuts

Decided on 22 Dec 2026, on the same "continue?" as step 9; solo, no
independent review claimed.

### Source observations (step 10)

At `808cbc21`:

- **No fault of a real group lost a write.** A killed process leaves what it
  wrote with the kernel, which still stores it, so a node that answered
  before it synced would have passed every run of steps 1 to 9. The
  simulation (ADR-041) loses appends no one was told are kept, but at the
  log's port: the files and their syncs are not in it.
- **A round is answered once a majority synced it** (`log/group`): each
  append is written, then `sync_data`; a new segment's file has its
  directory synced as it is made; a snapshot is written beside its place,
  synced and renamed there.
- **The kernel can lose a file system's unsynced writes on request.** ext4
  has an ioctl that shuts a mounted file system down
  (`FS_IOC_SHUTDOWN`, made for such tests); with `NOLOGFLUSH` it does not
  even write its journal out. Tried in a container on a loop device: after
  the next mount a synced file is whole, while an unsynced file and a
  rename that nothing synced are gone; after a plain kill all are there.
- **ext4 hides some missing syncs.** By default it writes a file early when
  it is renamed over another or cut to nothing (`auto_da_alloc`), and
  commits its journal every five seconds.
- **The members' data was on the test's host** through a bind mount: on a
  Mac, a share of the Docker machine's, whose syncs say nothing of a disk.

### Decision (step 10)

1. **Two power cuts, in containers**: one member loses its power, or all
   three do at once, as in an outage. The members start again after as long
   as after a kill. What a member had written and not synced is gone; what
   it had synced is not.
2. **Each member has a disk of its own** (`disks.rs`): an ext4 file system
   on an image file in a volume of its container, mounted on a loop device
   without `auto_da_alloc` and with a commit a minute. The container's first
   process is root's: it makes the file system, mounts it, and becomes the
   node's first process as the host's user, without a right left.
3. **A power cut is one command in the container**, with every right for
   itself alone: it stops the node (`SIGSTOP`), shuts the file system down,
   and kills the node, which so never sees a write fail. A loss of power
   gives it no last word either.
4. **A wipe gives a member a new disk**: the number of its disk is in a
   file the host writes, and the next start makes a disk of that number.
5. **A failed run keeps the disks**, `m1/disk.tar.gz` and so on, beside its
   history, as it kept the data directories before.
6. **How often**: of 21 faults in containers two cut one member's power and
   two cut all three's. Six of the 21 strike a majority, under a third.
   Processes have none: their power is the host's.

### What the runs found (step 10)

**No rule broke on the real node**, in either kind of group. In containers
one member lost its power 8 times and all three at once 13 times; every Flow a
client was told of was there after, as it was told, and each group led again
once its members were back: after a cut of all three the first write was done
0.3 s (median) after the last member was started, and 1.5 s at worst.

**Whether the cuts find what they are for** was tried with broken nodes,
built from a copy outside the repository, whose log alone differs:

| The log's sync | Seeds | Found |
|---|---|---|
| Never | 104,035 | The group lost everything at the first cut of all three. The members knew their data was gone and none led again; the run failed for it. The containers' test failed too: a Flow whose create was done read as absent. |
| One round in sixteen | 104,035, 104,036, 104,038, 104,039 | Every run: 69, 10, 46 and 118 broken rules. Flows whose create was done were gone, a claim gave a fence given before, and Flows that had ended were claimed again. |
| Begun once the round was answered | 104,035 to 104,037 | Nothing (limits, below). |

The second also found a fault of the node itself. A member whose log was
shorter than what it had acknowledged panicked in its Raft core, and its
node neither stopped nor served: ADR-046 stops a node whose core reports
why it stopped, and a core that panics reports nothing. The node now stops
for that too (ADR-046, amendment of 22 Dec).

### Alternatives (step 10)

- **A file system in user space that forgets** (LazyFS, over FUSE): it also
  tears writes and reorders them, but it is another program to build into
  the image and to trust.
- **The device mapper's `dm-flakey` or `dm-log-writes`**: the kernel of
  Docker Desktop's machine has neither.
- **A virtual machine for each member, killed whole**: the truest, and too
  slow and too large for a run on every push.
- **A preloaded library that holds writes back**, as libfaketime holds the
  clock: the node's own calls would then be what is simulated.

### Consequences (step 10)

- A sync now costs what it does on a journalling file system, so a run in
  containers does fewer operations than in step 9: 112,596 in the day's
  block against 207,155. The node that syncs one round in sixteen (above) did
  29 to 51 percent more than the real one on the same seeds.
- The containers start with the right to mount and with the host's loop
  devices, and without AppArmor's profile. The node has none of it.
- The host needs loop devices and ext4 in its kernel, as Docker Desktop's
  machine and GitHub's Linux runners have.
- The gate's containers' step has one more test, of about 10 seconds.

### Limits (step 10)

- **All or nothing.** Everything since the last sync is lost, or, where the
  kernel wrote it early, kept. A write torn in the middle, or a later one
  kept and an earlier one lost, is rare here; recovery from a torn tail has
  its own tests in `wf-storage`.
- **A sync commits the whole journal.** The next append's sync makes an
  earlier rename or a new file's name durable too, so a missing directory
  sync shows only when the power goes in between.
- **A node that syncs a moment too late is hardly found.** To show,
  the power must go between an answer and its sync on two members at once.
  The node that began its sync only once it had answered passed three runs.
  That a round is not answered before its sync rests on the log's own tests,
  whose storage holds a sync back (`tests/group_log/gated.rs`), not on
  these runs.
- **The disk itself never lies.** A drive that says it synced what is still
  in its own cache is not tested; nor is a file system other than ext4.

### New files and types (step 10)

- `crates/wf-node/tests/histories/disks.rs`: the members' disks, the power
  cut, a new disk and a kept one; `disks_tests.rs`, its test in containers.
- `Fault::Power` and `PowerAll`; `Runtime::power_off`, `wipe`, `keep` and
  `shell`; `Runtime::contained` in place of `partitions` and `clocks`, which
  always agreed.

### Design review, step 10 (solo)

Done by the implementer; no independent review is claimed.

- *A node runs what it ran*: this step changes no production code (ADR-046's
  amendment, which it led to, does), and the node starts as the same user
  with the same words, from a first process that has given up every right for
  good (`--bounding-set=-all`, `--no-new-privs`).
- *Whether the cut really loses writes* is tested by itself, not taken from
  the histories: a file synced is there after it and one written after it is
  not, while a kill keeps both.
- *A second mount of one image would ruin it.* The kernel unmounts a stopped
  container's file system a moment after it stopped, so a start waits until
  no loop device holds the image, and fails after ten seconds.
- *A member that stopped by itself just before* ran no command to cut its
  power, so its own status is noted, as for a kill (step 3). What the
  command printed tells the two apart, as the container may end before the
  command does.
- *All at once*: a thread for each member runs its cut. One after another,
  as a kill of all is, they would be some tenths of a second apart, in which
  the members still up sync what the first one lost, and an outage does not
  wait for that.
- *No wait after a power cut*: a member that kept what it synced kept every
  promise, so it is not faulty as a wiped one is, and the next fault may
  strike at once. If that were wrong the histories would say so.

### Checked (step 10)

On 22 Dec 2026, on the machine of step 9.

- **Step 9's gate.** Run 51007661318 passed on both hosts: Linux in 19 min
  44 s, the containers' step 2 min 11 s of it (its run, seed 1,833,220,599,
  made 8,138 operations on 1,273 Flows under 8 faults), and macOS in 18 min
  51 s, once GitHub had a machine for it. Pushed to main as `808cbc21`.
- **Tests first, the disks.** With `power_off` a plain kill the containers'
  test failed: `of cut's files m1 holds ["cut", "cut-late"], not ["cut"]`.
  With the real one it passes, each of six times, in 8 to 10 seconds (22
  beside the processes' block).
- **Tests first, the faults.** With the names alone, two tests failed: whom
  a cut of all strikes (`left: [1] right: [0, 1, 2]`) and the containers'
  list (`no Power in [Kill, …]`).
- **The target's tests**: 48 passed and 8 ignored, in 36.8 s.
- **The day's block, both kinds** (seeds 104,035 to 104,039, 120 seconds
  each), two test processes at once: passed in full, on the final code.
  Containers, 112,596 operations on 15,817 Flows and 144 faults, with 21
  stops after a lost round and every wiped member reading again within
  1.4 s; processes, 88,037 operations on 10,186 Flows and 184 faults, with
  26 such stops and 1.9 s.
- **The first container block** cut the members' power one after another and
  ran the node without ADR-046's amendment; it passed too (120,119
  operations).
- **Clippy** (`-D warnings`, `wf-node` and `wf-consensus`, all targets), the
  panic ratchet and the architecture tests pass.
- **This step's gate**, with ADR-046's amendment and the parts test's fix:
  run 51017074812 passed on both hosts, Linux in 16 min 56 s and macOS in 15
  min 5 s. The containers' step took 2 min 18 s: the power cut's test passed
  on GitHub's runner too, whose kernel has the loop devices and ext4 it
  needs; the 30-second run (seed 1,500,179,740: 5,064 operations, 7 faults)
  drew no power cut. Pushed to main as `9dfa4dd6`.
