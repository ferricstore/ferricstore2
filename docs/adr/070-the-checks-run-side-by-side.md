# ADR-070: The checks run side by side

Status: accepted (2027-01-02). The user asked to "optimize the testing time". The design is solo; another agent reviews the
change before it is merged. Replaces the single job of `check.yml` ([ADR-012](012-one-test-binary-per-crate.md) left it as it was) and the
single jobs of the daily runs ([ADR-041](041-deterministic-simulation-of-groups.md), step 8, and
[ADR-045](045-histories-of-real-groups.md), step 3). No test, no assertion and no host is dropped.

## Context

A change goes to `main` once CI passed for it, so the time CI takes is the time each change waits. It took **18 to 27 minutes**.
Measured on two runs of 0.2.19, a job per host did this, one after the other:

| | Linux | macOS |
|---|---|---|
| building cargo-deny from source | 73 s | 154 s |
| `cargo check`, then Clippy | 45 s | 75 s |
| building the tests | 130 s | 180 s |
| the tests, a program after the other | 7 min | 7 min |
| the simulation | 2 min | 2 min |
| the architecture tests, a second time | 45 s | 45 s |
| the release build | 222 s | 264 s |
| the histories in containers | 200 s | |

The same commit was checked three times: on the `gate` branch, on `main` and for its tag.

A test program waits more than it works: elections, leases and timeouts pass in real time. On a Mac a test also waits for its disk. Rust
makes a write durable there with `F_FULLFSYNC`, which takes milliseconds, and some tests make thousands.

## Decision

1. **`scripts/check.sh` has parts**: `lint`, `simulation`, `node`, `crates` and `release`. Without a name it runs all of them, as
   before. CI runs them side by side on both hosts, `lint` and `simulation` on one runner and each other on its own, and the
   histories in containers beside them. A tool that a part needs
   is looked for before the first check.
2. **What ran twice runs once.** Clippy reports the compiler's warnings, so `cargo check` is gone. The architecture rules are tests of
   the workspace, so they ran there already.
3. **cargo-deny is a pinned download**, as Verus is: `scripts/install-cargo-deny.sh` refuses an archive whose SHA-256 is not the one
   in the script. It takes a second.
4. **The test programs run side by side.** In `scripts/run-tests.sh` cargo builds them once and writes down how it would start each: the
   program, its directory and its variables. Then four run at a time with eight tests each, started just so. The run fails
   when one that was built was not started, or when cargo named none. Two earlier forms were wrong:
   - *It ran no tests and passed.* It read what cargo prints for people. GitHub's jobs ask for colours, so it knew no program and ran
     the doctests alone. The review found it. What cargo says for machines is read now.
   - *It took the node away from the tests.* Each program was run by a `cargo test` of its own. On a Mac each of these deletes the node's
     program and copies it again, and a test that started the node just then found none. One did on GitHub. Now no cargo
     that builds runs beside the tests.

   The tests of the script use the real cargo on a small package, with each way a caller may have it speak, and hold both.
5. **A tag starts no checks.** `release.yml` refuses a pushed tag unless `check.yml` passed for its commit. A pull request's run does not
   count: it is of the merge with `main`.
6. **The daily runs are split**: 2,000 seeds of the simulation in four jobs, and each history in a job of its own.
7. **The library that checks passwords is optimized in test builds** (`Cargo.toml`, `ring`). A password check is 100,000 rounds: 1.3 to
   2.4 seconds when it is not optimized and 15 ms when it is, and the tests sign in again and again. Only this one is: optimizing every
   dependency saved no more in the tests and took a minute longer to build.
8. **`scripts/test-local.sh` is the quick run on one's own machine.** It is `run-tests.sh` with a disk in memory for what the tests
   write. It says nothing about a real disk, so it is not the gate.

`tests/lint/test_check_parts.py` holds that CI runs every part once on both hosts, and `tests/lint/test_run_tests.py` that a program
that fails, or that did not run, fails the run.

## Measurements

A whole run, from the push to the last job, with every test on both hosts (4,973 on macOS, 4,975 on Linux): **6 min 56 s**. The two
runs of 0.2.19 took 25 min 31 s and 26 min 37 s.

| Job | Linux | macOS |
|---|---|---|
| `lint simulation` | 219 s | 233 s |
| `node` | 201 s | 262 s |
| `crates` | 210 s | 336 s |
| `release` | 232 s | 396 s |
| histories in containers | 266 s | |

Other runs of the same day took 6.5 and 8.5 minutes. A job on macOS may wait for a runner first, and the release build there is now the longest.

| | before | now |
|---|---|---|
| the daily simulation, 2,000 seeds | 33 min | 13 to 18 min a share |
| the daily histories | 15 min | 5.5 to 7 min a run |
| every test on a Mac of 16 cores, on its disk in memory | | 2 min; 6 to 9 min beside other heavy work |

## Consequences

- The jobs take nine runners at once, where GitHub gives this account twenty, five of them Macs. Two runs at once wait for a Mac.
- Each job builds what it needs, and the runners still work less in all: 39 minutes for a change, where it was 46 to 49. They cost
  nothing for a public repository.
- Tests that were timed by the wall's clock showed themselves: each passed on a quiet machine and failed now and then beside others.
  About thirty are corrected. They wait for what they need, and not for a time, and none expects less than before. Eight copies of a
  program at once show such tests sooner than one run after the other does.
- Some of the failures were right. They found that the server cut off its clients
  ([ADR-071](071-a-connection-says-goodbye.md)), and ways in which a Flow waited beside an idle worker: three, and the review
  of their fixes found a fourth ([ADR-013](013-queue-node-lifecycle.md), 2 Jan 2027).
- A failed test is reported with what the harness says of it. The output of the programs that passed is not kept.

## Alternatives

- **A build cache.** Not taken. It saves a part of the build, and a check that starts from nothing cannot pass because of
  something left from another run. It can be added when the build is what is left.
- **nextest**, which runs each test as a process of its own. The tests of a program share nodes' threads and, with `WF_TEST_EVENTS`, a file; the
  gate would need one tool more. It stays what the stress runs use.
- **Fewer hosts.** Linux and macOS are both for production.
- **A disk in memory in CI.** The durability tests would then pass on a disk nobody has.
