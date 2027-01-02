# Development checks

The workspace contains M0 infrastructure, a partial pure M1 domain core and
scoped synchronous durable-log/state adapters with source-derived tests.
Repeatable protected snapshot advancement and trusted received-snapshot composition
beyond the local log tail are implemented. Accepted Raft callbacks, the consensus
runtime, caches and live transports remain incomplete. Reference
integrity, registration and architecture checks do not establish full workflow
parity or milestone completion. See the handoff for current results.

Use Rust **1.99.0**, edition **2024**, on Linux or macOS. The CI host matrix is
`ubuntu-24.04` and `macos-15`; local checks use the current native host. Windows
and cross compilation are not part of the supported M0 matrix.

The offline parity ledger generator and its regression checks require **Python 3**
with its standard library. The wrapper runs those bookkeeping tests with
`python3 -B -m unittest discover -s tests/parity -p 'test_*.py'` on both hosts.
These tests check lossless regeneration, not workflow execution or parity.

Compiler-lineage process controls also require installed **Elixir 1.19.5** and
**Erlang/OTP release 28** on PATH. CI pins OTP **28.3.1**; the local wrapper checks
the release major, while source-capture verification binds the actual build
separately. Install these versions using the
[official Elixir installation guidance](https://elixir-lang.org/install/)
before running the wrapper. This tooling runs synthetic controls; it does not
load or execute the original FerricStore tests during infrastructure checks.

The console's scripts (ADR-038) are tested without a browser by **Node.js 22
or newer** on PATH, with nothing installed beside it: the wrapper runs
`node --test crates/wf-api-http/tests/console/*.test.mjs`, Node's own test
runner over the `.mjs` files the node serves. Both CI images ship Node.js 22.
The wrapper checks the major version and fails with a setup message when
Node.js is missing or older. Node.js is a check tool only: nothing of it is
built into, or needed by, the `ferricstore2` binary.

Install the pinned compiler components and audit tool from the repository root:

```bash
rustup toolchain install 1.99.0 --profile minimal --component rustfmt --component clippy
bash scripts/install-cargo-deny.sh
rustup toolchain install 1.100.1 --profile minimal
bash scripts/install-verus.sh
bash scripts/check.sh
```

The wrapper's checks are in five parts, and it runs those it is asked for
([ADR-070](adr/070-the-checks-run-side-by-side.md)): `lint`, `simulation`,
`node` (the tests of `wf-node`), `crates` (the tests of every other crate) and
`release`. Without a name it runs all of them, which is what a change needs:

```bash
bash scripts/check.sh lint crates
```

While working on a change, the quickest way to run tests is:

```bash
bash scripts/test-local.sh                # the whole workspace
bash scripts/test-local.sh -p wf-node     # these packages
```

It runs the test programs side by side and gives them a disk in memory. A Mac
takes milliseconds for a write that must be on disk, and some tests make
thousands: `snapshot_recovery` took 278 seconds on its disk and 18 in memory.
It leaves nothing on the real disk. It is not the gate: CI
runs the same tests on real disks.

The consensus tests hold two rules to proven twins in `crates/wf-proofs`
([ADR-040](adr/040-proven-twins-of-consensus-rules.md)). The wrapper runs
Verus `0.2026.12.13.c2ee748` from `.tools/verus` on that crate, on Rust
1.100.1, Verus's own toolchain; the workspace stays on 1.99.0.
`scripts/install-verus.sh` downloads that release for the host (macOS or
Linux, arm64 or x86-64) and refuses an archive whose SHA-256 differs from the
one it pins. The wrapper fails with these commands when Verus is missing or
another release. Verus is a check tool only: nothing of it is built into, or
needed by, the `ferricstore2` binary.

The audit tool belongs in `.tools`, never a global installation for these checks.
`scripts/install-cargo-deny.sh` downloads its release for the host and refuses an
archive whose SHA-256 differs from the one it pins.
The advisory database and its lock also live under the ignored repository-local
`.tools/advisory-dbs`, as configured by `deny.toml`; run individual audits from
the repository root. Normal RustSec fetching remains enabled. This location
keeps audit writes within the workspace and changes no audit threshold.
The wrapper requires exactly `cargo-deny 0.20.2`; missing or different versions
fail with a setup message. It does not install tools or silently skip audits.
`.github/workflows/advisories.yml` runs the advisory audit on main every morning
(05:23 UTC, or by hand), so an advisory or yank published between pushes shows
up the day it appears rather than at the next push.
The wrapper queries installed Elixir/OTP versions with the same removed
startup/code-path environment variables as the trusted verifier. Missing or
different versions fail before Rust checks; no original collector runs here.
Dependency downloads and the live RustSec advisory database need network access;
an unavailable prerequisite is a failed check. Keep `Cargo.lock` in version
control with the workspace; checks use `--locked` and cannot resolve a new
dependency graph.

CI calls the same wrapper on both hosts, its parts side by side: `lint` and
`simulation` share a runner, and each other has its own
(`.github/workflows/check.yml`). `lint` runs formatting;
Python bookkeeping regressions; the console's script tests; warnings-denied,
locked Clippy on all targets, which reports the compiler's own warnings too;
documentation with warnings denied; Verus on `crates/wf-proofs`; and all four
`cargo-deny` checks (advisories, bans, licenses and sources). `simulation` runs
the seeds of every change (ADR-041). `node` and `crates` run the workspace's
tests and doctests, the architecture rules (`cargo arch`) among them, and
`crates` then runs `cargo reference` and `cargo progress`.
`release` builds the release `ferricstore2` binary. `CARGO_BUILD_WARNINGS`
is set to `deny`, and rustdoc receives `-D warnings`. A failure stops what its
runner has left, and the other runners go on. `tests/lint/test_check_parts.py` holds that CI leaves no part out.

`scripts/run-tests.sh` runs the tests: cargo builds the test programs once, then
four run at a time, eight tests in each (`WF_TEST_PROGRAMS`, `WF_TEST_THREADS`),
started as cargo would start them. It fails when one that was built was not
started. It prints a line for each program, and of a failed one what the test
harness says of its failures.

CI is the per-commit gate. A change is committed, pushed to the `gate`
branch, and goes to `main` as the same commit once every job passed there.
The full run takes about 7 minutes on GitHub's runners. A tag starts no checks:
`release.yml` publishes only a commit that `check.yml` passed.

## Examples in the documentation

A fenced block marked `fs` is an example the node is asked to run: a line
that starts with `>` is a command, and what follows is the answer it gave.
`crates/wf-node/tests/documentation` starts a node of its own for each page,
sends its commands in order and compares the answers. Times, lease tokens
and generated ids may differ; everything else is as the page shows it. A
failure prints the page, the command, the answer in the page and the node's,
so a changed answer is corrected by copying the node's. A line
`# wait 300 ms: ...` waits. A busy machine may take longer, so the command after
it is asked again, for 30 seconds at most, until it answers what the page shows.
That is done only while it changes nothing: a read, a claim that got no Flow, or
one that was refused.

```bash
cargo test -p wf-node --test documentation
```

The same tests hold that every command has its section and its opcode in
[Commands](commands/README.md), every setting its row in
[Settings](configuration.md), every option a table names is one the node
knows, and every link leads somewhere. A new command, option or setting is
documented in the change that adds it.

## Replica events and simulations

A replica test's events are recorded only when asked (ADR-018). With
`WF_TEST_EVENTS` set to a directory, each test process that starts a
replicated group (a `queue_node` test's node directory, a consensus `group`
test's runtime) writes its info events to a file of its own there,
`events-<pid>-<nanos>.log`, and prints that path to standard error, which
nextest shows for a failed test. They include `OpenRaft`'s elections, votes
and leader changes. Each line names its thread; a member's runtime threads are
`wf-group-<id>`. A thread of the recording's own writes the file: written
from the members' threads, it slowed them past their leases under stress.
The test's own thread waits as it ends, up to thirty seconds, until the lines
queued before then are written, so a failed test's file keeps its last
events.
Under `cargo test` a binary's tests share one process and so one file; run
them under nextest, one process per test:

```bash
WF_TEST_EVENTS=/tmp/wf-events cargo nextest run -p wf-node --test queue_node replica_frames
```

Replicated groups also run in a simulation
([ADR-041](adr/041-deterministic-simulation-of-groups.md)):
`crates/wf-consensus/tests/simulation` runs the members of a group, the network
between them, their disks and their snapshot stores on the test's one thread,
with Tokio's clock paused, and draws every delay, cut, crash and wiped disk from
a seed. A seed always runs the same history, so a failure replays exactly; a
failed seed prints the history it ran, in group time. Twenty simulated seconds
of faults take well under a second. Its clients write, read on any member,
change members' roles and stop leaders that hand over; the checks hold what
every member applied and what every read saw. It is its own test target, so
its panic hook stays out of the `group` tests' process.

Tokio also draws at random (the order a watch channel wakes its waiters in),
and takes a seed only when built with `--cfg tokio_unstable`. The script below
builds the simulation so, in `target/simulation`, leaving every other build
alone; `scripts/check.sh` runs it. A plain `cargo test` ignores the scenarios.
Arguments filter the tests:

```bash
bash scripts/simulate.sh
bash scripts/simulate.sh the_same_seed
```

A long run tries both scenarios on many more seeds than the gate, a seed at a
time on each of the host's CPUs (`WF_SIMULATION_THREADS` sets how many); 2,000
seeds take about three minutes on 16 cores. A run that breaks prints its seed,
what broke, whether a second run of the seed ran the same history, and the
command that runs that seed alone, which prints the history of each of its
runs. Long runs pass since `OpenRaft` 0.10.2 (ADR-041, step 7), and
`.github/workflows/simulation.yml` runs one on main every morning (04:47 UTC,
or by hand with the seeds to run): 2,000 seeds, a new block each day, the
day's number since 1970 times 2,000 onward (ADR-041, step 8), in four jobs that
each take a quarter of them. A seed it finds
broken fails the job; its log names the seed and the command that runs it alone.

```bash
bash scripts/simulate-seeds.sh 1000..3000
bash scripts/simulate-seeds.sh 1029
bash scripts/simulate-seeds.sh 1000..3000 2/4   # the second of four shares
```

Groups of real processes run histories
([ADR-045](adr/045-histories-of-real-groups.md)):
`crates/wf-node/tests/histories` starts three members of the node binary with
HTTP on, and runs four workers that create, claim and extend Flows, and
complete, fail, retry, move or cancel them (step 6), a claim in four over two
partitions on different shards (step 8), and two readers, while
members are killed, paused and wiped: one at a time,
two together but never two wiped, or all three killed together (step 5).
Each operation is recorded with when it was sent, when its answer came and
whether it ran (done), did not (refused) or may have (unknown). Once the faults
end, every member reads every Flow, and a checker holds the history to a small
model of a Flow's leases, fences and endings. `cargo test` runs one of 30 seconds,
about 40 in all; `WF_HISTORY_SEED` sets its seed, which fixes the faults'
draws but does not replay the run. A failed run names its directory, which
keeps each member's log and `history.txt`, one operation a line. Longer runs
use a release build:

```bash
bash scripts/histories.sh
WF_HISTORY_SECONDS=600 WF_HISTORY_RUNS=5 bash scripts/histories.sh
```

With Docker, the members can run in containers, where a fault can also cut a
member off from its peers, or two together, while their clients still reach
them (ADR-045, steps 2 and 5), cut two members off from each other while the
third reaches both, or one member one way only (step 9), shift the wall clock
its node reads, with libfaketime, hours either way at most (step 4), or cut a
member's power, or all three members', which loses what they had written and
not synced (step 10): each member's data directory is an ext4 file system of
its own, on a loop device. The script first checks that a cut holds both ways,
that a partial one drops what it names and no more, that a fault on a member
that stopped by itself just before notes its stop, that a shifted clock moves
the leases its member gives, and that a power cut loses what was not synced
and no more, then runs histories of 30 seconds (`WF_HISTORY_SECONDS` and
`WF_HISTORY_RUNS` as above). A failed run leaves each member's disk in its
directory, as `m1/disk.tar.gz`: the disk image, which `mount -o loop` opens on
Linux. On Linux the script uses the node cargo builds; elsewhere it first
builds a Linux one into `target/linux/`, in a container capped at 12 GB. The
members' image, Ubuntu 24.04 with its libfaketime and nftables packages, is
built on first use, which needs the Ubuntu archive. CI runs it on Linux
beside the parts of `scripts/check.sh`; GitHub's macOS runners have no Docker. `WF_HISTORY_KEEP=1`
keeps a run's directory and `history.txt` even when it passed. A member's log
shows its shifted clock.

```bash
bash scripts/histories-containers.sh
WF_HISTORY_SECONDS=300 WF_HISTORY_RUNS=3 bash scripts/histories-containers.sh
```

`.github/workflows/histories.yml` runs longer ones of both kinds on main every
morning (05:37 UTC, or by hand from a given first seed): five runs of 120
seconds of each kind, each run on a Linux runner of its own, the processes on
a release build and the containers on a debug one, from a new block of seeds
each day, the day's number since 1970 times five onward (ADR-045, step 3). A
failed run fails the job, whose artifact keeps that run's directory for 14
days.

The wrapper also runs `cargo progress`, which validates source/runtime identity
accounting and actual assertion links without certifying execution or full
workflow parity. Architecture checks enforce 400 physical lines per production
Rust `src` file and 600 per tooling/integration-test file, as recorded in
[ADR-003](adr/003-source-size-limits.md).

Group related code by responsibility. A module with private children uses
`feature.rs` and `feature/child.rs`; a multi-file Cargo integration target uses
`tests/<target>/main.rs` with child modules beside it. In crates with a
combined `tests/main.rs` ([ADR-012](adr/012-one-test-binary-per-crate.md)), add
the new target there with `#[path = "<target>/main.rs"] mod <target>;` so the
suite stays one binary. Small cohesive modules
can stay in one file; Rust does not require one file per type. This follows the
[Rust Book's module layout](https://doc.rust-lang.org/book/ch07-05-separating-modules-into-different-files.html).
Size limits include comments and blank lines. Before creating or moving files,
types or modules, record the concrete architecture review and implementation
assignment required by [AGENTS.md](../AGENTS.md); review the resulting code and
ownership after implementation as well.

The supported feature profile is the default profile: there are currently no
first-party Cargo features. New feature combinations require an explicit reviewed
matrix and matching architecture/audit coverage. Do not substitute a blind
`--all-features` run when features may be mutually exclusive.

First-party packages are private (`publish = false`) and inherit workspace
package/lint policy. Crate roots forbid unsafe code. Clippy `all` and `pedantic`
are denied along with the selected unwrap, expect, panic, todo, unimplemented,
dbg and lock-across-await restrictions. Test exceptions must be narrow, explain
the reason, and undergo review; broad allowances are rejected by architecture
checks. There is no first-party open-source license grant.

The root `clippy.toml` fixes block nesting at **4**, cognitive complexity at **25**
and function length at **100** Clippy-counted lines. Nesting includes enclosing
inline item scopes, not just `if` and loop bodies. These are project limits;
Rust has no universal nesting standard. Cognitive complexity is a coarse lint
guardrail, not a reliable measure of how understandable code is. Both nesting
and complexity lints are denied explicitly, and `cargo arch` rejects weakened
lint levels, changed thresholds or a missing config. The CI wrapper selects this
root config explicitly. See the official [nesting lint](https://rust-lang.github.io/rust-clippy/stable/index.html#excessive_nesting)
and [complexity lint](https://rust-lang.github.io/rust-clippy/stable/index.html#cognitive_complexity).

`deny.toml` permits MIT, Apache-2.0, BSD, ISC, Zlib and verified Unicode-3.0 third-party licenses, rejects unknown
registries and unapproved Git sources, duplicate versions and wildcard requirements, and
denies yanked, unmaintained and unsound dependencies. Unpublished workspace
packages are exempt only from license declarations. Third-party dev/build
dependencies remain audited. One advisory is ignored: chrono is unmaintained, and
`object_store` needs it until its next breaking release ([ADR-068](adr/068-finished-flows-are-kept-in-s3.md)). Three exact
duplicate-version exceptions cover `syn@2.0.119`, `thiserror@1.0.69` and
`thiserror-impl@1.0.69`: the reviewed architecture/Serde tooling requires
incompatible upstream majors. Every exception has its chain and review owner in
the policy; it must be re-reviewed on dependency updates. An unused exception
fails through `--deny unmatched-skip`. The exact reviewed redb Git source is
selected in [ADR-007](adr/007-durable-log-storage.md); other Git sources remain
closed. See [the evidence](reviews/infrastructure-ci-review.md).
New license requirements or exceptions need evidence and review.

Useful individual commands are:

```bash
cargo arch       # Locked architecture policy tests, including negative fixtures.
cargo reference  # Preserved input integrity; no workflow implementation claim.
cargo progress   # Checked identity/assertion accounting; no execution certification.
cargo parity     # require-parity: must fail while included cases remain unported.
```

`cargo parity` is intentionally outside the green infrastructure gate. Future
workflow acceptance requires the source case/assertion mappings, runtime
collection and actual execution described in [the parity contract](workflow-test-parity.md).

The pinned audit release was reviewed against its [upstream manifest](https://github.com/EmbarkStudios/cargo-deny/blob/0.20.2/Cargo.toml)
(MSRV 1.88.0, edition 2024, MIT OR Apache-2.0), [release](https://github.com/EmbarkStudios/cargo-deny/releases/tag/0.20.2)
and [check configuration](https://embarkstudios.github.io/cargo-deny/checks/cfg.html).
Its own install resolution is frozen by `cargo install --locked`; it is not a
workspace/runtime dependency. Checkout is pinned to
`3d3c42e5aac5ba805825da76410c181273ba90b1`, verified with upstream
`refs/tags/v7.0.1`. CI grants only `contents: read`, does not persist checkout
credentials and does not publish source or request secrets.

CI installs compiler-control tooling with
[erlef/setup-beam v1.24.0](https://github.com/erlef/setup-beam/releases/tag/v1.24.0)
at verified release commit `fc68ffb90438ef2936bbb3251622353b3dcb2f93`.
Its [pinned action inputs](https://raw.githubusercontent.com/erlef/setup-beam/fc68ffb90438ef2936bbb3251622353b3dcb2f93/action.yml)
select strict quoted Elixir1.19.5/OTP28.3.1 with Hex/Rebar installation disabled.
The [upstream compatibility guide](https://github.com/erlef/setup-beam/blob/fc68ffb90438ef2936bbb3251622353b3dcb2f93/README.md)
supports the existing Linux/macOS runner matrix. Authoring this prerequisite
does not establish successful installation or checks on either CI runner.

The original M0 wrapper passed locally on native macOS: 53 infrastructure tests,
three compile-fail doctests, documentation/architecture/reference checks and all
four audits. `cargo parity` separately fails as required. The authored Linux and
macOS GitHub runner matrix subsequently passed for the foundation commit recorded
in [the handoff](CONTINUE.md). Current continuation changes need their own final
checks and CI result. Actual negative
checks and reciprocal acceptance are recorded in [the CI review](reviews/infrastructure-ci-review.md).
