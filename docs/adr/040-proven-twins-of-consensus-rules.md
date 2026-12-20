# ADR-040: Proven twins of consensus rules, for tests only

Status: accepted (2026-12-19). Solo decision on the user's request
("lets use it on all algorithem of the distrbuted between the followers and
the leaders no?", "only use it for testing ofcourse"), and their "yes start
the pilot but it's dependency for test only no ?" to the pilot proposed in
answer; no independent review is claimed. This is the pilot: two rules.
ADR-042 (20 Dec 2026) changed the ballot and its twin
([Since ADR-042](#since-adr-042)).

## Context

The user asked to use Verus, the deductive verifier for Rust
([guide](https://verus-lang.github.io/verus/guide/),
[repository](https://github.com/verus-lang/verus)), on the leader and
follower algorithms, for testing only.

Source observations, from `crates/wf-consensus/src` at `03fb7c7f`:

- The replication itself, elections, appends and commits, is OpenRaft's
  (`openraft =0.10.1`, ADR-018), asynchronous code run on Tokio.
- Of the crate's 49 source files, 19 use `async` or `await`: the join
  task, the member, the peer links and server, the proposer, reads, roles,
  snapshots and the bridge (`group/machine.rs`).
- Verus does not verify `async` functions, `async` blocks or `await`
  ([supported features](https://verus-lang.github.io/verus/guide/features.html)).

So Verus cannot check OpenRaft or the asynchronous half of this crate. It
can check the crate's rules that are plain synchronous code. Two of them
guard the failures this layer has had:

- **Contiguity** (`group/machine/contiguity.rs`, ADR-018): committed
  entries reach the bridge one index after another, the first one after
  the applied position. OpenRaft checks that only in debug builds, so a
  stream that skipped an entry would otherwise advance the member past an
  entry it never applied.
- **The ballot** (`group/ballot.rs`, ADR-019): a member that starts
  without the mark that it votes may have lost its log, and its vote could
  then elect a member that lacks committed entries. It votes once the join
  task found the group new, or once it applied a commit point that a
  leader at or above every other member's term set in its own term.

## Decision

1. **A tooling crate, `crates/wf-proofs`**, holds a twin of each rule: the
   rule written again as plain code inside `verus!`, with what it must do
   written beside it as Verus specifications and proofs. Verus checks that
   each twin does what is written.
2. **Outside Verus the twins are ordinary Rust.** The crate's one
   dependency is Verus's library, `vstd =0.0.0-2026-12-13-1030` (MIT;
   `std` feature, no defaults). When rustc 1.99.0 builds it without Verus,
   `verus!` erases the specifications and proofs, and the twins build,
   pass Clippy with the workspace's lints and run like any other code.
3. **The real rules are held to their twins by tests in `wf-consensus`**,
   which names `wf-proofs` as a dev dependency. Each test runs the real
   rule and its twin on the same inputs and requires the same answers and
   the same state after every call:
   - `group/machine/contiguity/tests.rs`: every last index (none, or one of
     nine edge values, from 0 to `u64::MAX`) with every one of those nine
     indexes; and every run of five indexes taken from no entry, from
     index 0 and from `u64::MAX - 3`.
   - `group/ballot/tests.rs`: every run of four calls, from both kinds of
     start, over 24 calls: `open`, `catch_up` at terms 4 and 5, `applied`
     at none, 8 and 9, and heartbeats at terms 4 and 5 without a commit
     point or with one at 8 or 9, written in term 4 or 5 by member 2 (the
     leader) or 3. That is 663,552 runs.
4. **Verus runs in `scripts/check.sh`**, after `cargo arch`, so on both CI
   hosts and before every push to main. It is the pinned release
   `0.2026.12.13.c2ee748`, whose date matches `vstd`'s, installed in
   `.tools/verus` by `scripts/install-verus.sh`. The script downloads that
   release for the host and refuses an archive whose SHA-256 differs from
   the digest it pins (those GitHub lists for the release's assets; the
   macOS arm64 one was also computed here). Verus runs on Rust 1.100.1,
   its own toolchain; the workspace stays on 1.99.0. The CI job installs
   both before the wrapper runs.
5. **It is test-only, and the checks enforce it.** In
   `architecture/policy.toml`, `wf-proofs` is a tooling package, and
   `cargo arch` fails any normal or build edge from a runtime package to a
   tooling package (`graph.rs`), and any runtime source outside a
   `#[test]` function or an inline `cfg(test)` module that names one
   (`source.rs`; a test module in its own file is read without its
   declaration's `cfg`). So the tests name the twins inside their test
   functions. `vstd` is
   classified for `wf-proofs` alone.

### What Verus proves

For contiguity (`crates/wf-proofs/src/contiguity.rs`):

- `Contiguity::take` takes an entry exactly when it follows the last one
  taken (in whole numbers, so nothing follows `u64::MAX` and an index never
  wraps to 0), and a refused entry leaves the last index as it was.
- `taken_after_applied_are_the_next`: the entries a run of takes accepts
  after the applied position are exactly the ones after it, one by one;
  none is skipped and none is taken twice.
- `the_next_are_taken`: and a run of exactly those entries is taken whole.
- `taken_from_none_follow_the_first`: from no last index, the first entry
  sets where the run starts and the rest follow it one by one.

For the ballot (`crates/wf-proofs/src/ballot.rs`):

- Each method changes the standing and the commit point as `after` says:
  a member that votes keeps no point; a later leader's own point replaces
  an earlier one's, and within one term the first stays; a member catching
  up to a term votes once it applied a point a leader at that term or
  above set.
- `a_fresh_member_votes_only_for_a_reason`: after any run of calls, a
  member that started without the mark votes only if the join task found
  the group new, or it applied a commit point that a leader at or above
  the asked term set in its own term. `Model` follows the calls with the
  reason the member votes; `every_run_keeps_the_rule` proves the rule
  holds after every run, by induction over the calls.

### New files and types

Reviewed here, as AGENTS.md asks of a solo change.

| File | Types and items | Owns |
| --- | --- | --- |
| `crates/wf-proofs/Cargo.toml`, `src/lib.rs` | | the crate (tooling, unpublished) |
| `crates/wf-proofs/src/contiguity.rs` | `Contiguity`; `follows`, `chain` and four proofs | the contiguity twin |
| `crates/wf-proofs/src/ballot.rs` | `Standing`, `Ballot`; `Call`, `Why`, `Model` (proofs only); `heard`, `caught_up`, `after`, `start`, `reason`, `step`, `run`, `justified` and three proofs | the ballot twin |
| `crates/wf-consensus/src/group/machine/contiguity/tests.rs` | | the contiguity comparisons |
| `crates/wf-consensus/src/group/ballot/tests.rs` (not new) | `Call`; `heartbeat_from`, `calls`, `own_point` | the ballot comparison |
| `crates/wf-consensus/src/group/testing.rs` (not new) | `runs` | every run of a given length over given items |
| `scripts/install-verus.sh` | | installing the pinned Verus |

### Not changed

- **No production code.** `group/machine/contiguity.rs` gains only the
  declaration of its test module.
- **The production dependency graph.** `cargo tree -p wf-node -e normal`
  and `cargo tree -p wf-consensus -e normal` list no `vstd`, no Verus
  crate and no `wf-proofs`; `wf-proofs` appears only under
  `wf-consensus`'s dev dependencies.
- **The workspace toolchain**, Rust 1.99.0, and every lint and limit:
  the new crate inherits the workspace lints and passes the architecture
  checks and the panic ratchet unchanged.

## How a twin differs from its rule

The twins are written again, not copied, and the tests are what links them
to the real rules:

- **No `let` chains.** Verus `0.2026.12.13` refuses `let` in conditions,
  which both real rules use; the twins state the same tests with `match`.
- **The ballot's heartbeat.** The real `hear` takes OpenRaft's
  `AppendEntriesRequest`; the twin takes the leader's term and its own
  commit point, if the heartbeat carries one the leader wrote in its own
  term. The test works that out from the numbers it chose (the point's
  term is the leader's, and member 2 wrote it), not from OpenRaft's
  leader-id comparison that the real rule makes, so that comparison is
  tested too.
- **No ghost fields.** Outside Verus, `verus!` turns a ghost value built in
  running code into `Ghost::assume_new_fallback(|| unreachable!())`, which
  the workspace's `clippy::unreachable` refuses. So the reason a member
  votes lives in the proofs-only `Model`, not in the twin.

## Alternatives

- **Verus on all the leader and follower code.** Refused: that code is
  asynchronous, and most of it is OpenRaft's. Checking OpenRaft would mean
  rewriting Raft in Verus's synchronous subset.
- **`vstd` as a dev dependency of `wf-consensus`, twins in its test
  modules.** Refused: a runtime package's external dependencies, dev
  included, start empty, and Verus's macros would then sit in a runtime
  package's declared graph. A tooling crate keeps them out of every one.
- **The twins in a crate outside the workspace, built only by Verus.**
  Refused: the tests could not run the twins and the real rules in one
  build, so nothing would link the proofs to the code that runs.
- **Kani**, a bounded model checker that checks the real functions
  themselves rather than twins. Not evaluated in this step.
- **A model checker (TLA+, Stateright) for the protocol, and deterministic
  simulation for the asynchronous half.** Not part of this step.

## Consequences

- **The proofs are about the twins.** That the real rules match them is
  shown on the inputs the tests run, not on every input. A change to a
  rule that its twin does not follow fails those tests; that is the
  intended alarm.
- **Two crates in two versions**, in the dev graph only:
  `verus_builtin_macros` requires `convert_case ^0.4` and
  `synstructure ^0.13.2`, beside 0.10 (OpenRaft's `derive_more`) and 0.14
  (the architecture tool's ICU chain). They are `deny.toml` skips, to be
  reviewed again at each Verus update.
- **Every run of the checks needs Verus and Rust 1.100.1.** `check.sh`
  fails with the install commands when `.tools/verus` is missing or holds
  another release. Each CI job downloads the toolchain and a 34 to 40 MB
  archive. Verus takes about two seconds on this crate.
- **Updating Verus** moves `vstd`'s version, the release and its four
  digests together: `Cargo.toml`, `architecture/policy.toml`,
  `scripts/install-verus.sh`, `scripts/check.sh` and the CI job.
- **rustfmt does not format inside `verus!`**, so the twins are formatted
  by hand.

## Checked

On 19 Dec 2026, macOS (arm64). Linux results are those of the CI gate.

Before the twins existed, the tests failed to build:
`error[E0432]: unresolved import wf_proofs::contiguity` (twice) and
`wf_proofs::ballot`. Before the policy entry, `cargo arch` failed with
`unclassified workspace package wf-proofs` and
`unclassified external edge wf-consensus -> wf-proofs (dev, ...)`.

Verus, with the specifications written and the induction proofs still
empty: `13 verified, 3 errors` (the three contiguity proofs), and after
the ballot's `Model` was added, `18 verified, 2 errors` (its two run
proofs). With the proofs written: `20 verified, 0 errors`.

Then: the nine ballot and contiguity tests of `wf-consensus` pass
(0.37 s); Clippy on all targets, `cargo arch` and the panic ratchet pass;
`cargo-deny` passes bans, licenses and sources with the two skips.

## Since ADR-042

On 20 Dec 2026 ADR-042 changed the ballot: a member that may have lost its
log takes entries only from a leader at least as new as every vote the
other members hold, and none before they all answered; leaders are
compared by term and then member (`OpenRaft`'s `leader_id_adv`), where
terms were. The twin changed with it:

- Leaders are pairs of a term and a member, compared by `at_least` and
  `newer`. `Standing::CatchingUp` holds the newest vote, `Call::CatchUp`
  takes it, and `Call::Take` (in place of the heartbeat) takes the leader
  and its own commit point. `Ballot::admits` and `Ballot::take` are the
  real ones' twins; `take` refuses a leader `admitted` refuses, and keeps a
  point only from one it takes.
- One more proof, `a_member_that_does_not_vote_takes_only_a_leader_as_new_as_every_vote`:
  while a member asks it admits no leader; while it catches up it admits
  exactly the leaders at least as new as the newest vote; and a refused
  take changes neither its standing nor its point.
- The comparison in `group/ballot/tests.rs` runs every run of four calls,
  from both kinds of start, over 22 calls: `open`, `applied` at none, 8
  and 9, and for each of the leaders (4, 2), (4, 3) and (5, 2), `catch_up`
  at it, `admits` it, and heartbeats from it without a commit point, with
  its own at 8 or 9, or with one at 9 that another member wrote. That is
  468,512 runs.
- Verus: `22 verified, 0 errors`.
