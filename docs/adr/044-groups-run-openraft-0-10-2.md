# ADR-044: Groups run OpenRaft 0.10.2, which sends no entries read for a plan it dropped

Status: accepted (2026-12-20). Solo decision under the user's "yes lets
work on this" (the simulation plan of ADR-041): it fixes the fault that
ADR-041's long runs found after step 6, which lies in `OpenRaft` itself,
by taking the release of the 0.10 line that fixes it. It amends ADR-018
(the version). No independent review is claimed.

## Context

Source observations, from `crates/wf-consensus/src` at `212df258`, and
from `OpenRaft` 0.10.1 and 0.10.2 as published on crates.io:

- **The fault.** The long run after ADR-041's step 6 (seeds 1000 to 2999,
  both scenarios, 4,000 runs) broke 13 times, every time on the same debug
  assertion of `OpenRaft` 0.10.1 (`replication/stream_state.rs:116`): an
  `AppendEntries` request whose first entry does not follow its
  `prev_log_id`, as in seed 1029, `prev_log_id(T1-N1.25)` before an entry
  at index 28. Each of the 13 seeds breaks the same way on a second run.
- **Its cause, in 0.10.1.** A leader's replication stream builds each
  request from its plan, then reads the request's entries from the log
  (`StreamState::next_request`, `read_log_entries`). Whether `RaftCore`
  still runs that plan (the plan's inflight id) it checks only while it
  waits for new entries (`get_log_id_range`), not before a read. A
  follower whose log went back (a member that lost its data, with
  `allow_log_reversion`, ADR-042) makes `RaftCore` drop the plan and start
  another; it postpones a purge only while the plan it knows of is in
  flight (`try_purge_log`). A stream of the dropped plan with entries left
  to send never waits, so it reads on, from a log that a purge may have
  cut meanwhile: the log reader returns the entries the log still keeps
  (`LogStore::budgeted`; the reader's contract lets a purged prefix be
  absent), and the request starts after a gap.
- **What it does to a group.** A debug build (the tests, the simulation)
  panics in the leader's replication task. A release build sends the
  request; the follower's entry log refuses entries that do not follow
  (`EntryLogError::Gap`), a storage error, and the follower stops until it
  restarts (ADR-041, step 4). No write is lost, but the group runs a
  member short until then.
- **The fix, in 0.10.2** (30 Nov 2026; `OpenRaft` #2559, commits
  `a97992b7`, `89b73270`, `ce51f749`, `1d983418`). A stream checks that
  its plan is current before every request, and under the log reader's
  lock before and after every read; it sends nothing it read for a plan
  that ended (`StreamState::may_read`, `is_plan_current`). A plan dropped
  becomes a clear, and `RaftCore` purges the entries the dropped plan could
  read only once the replication task confirms that no read of it runs
  (`ReplicationCore::confirm_clear`, `wait_for_reads`). With log reversion
  allowed, a late reply no longer restores progress for entries the
  follower lost.

## Decision

1. **Groups run `OpenRaft` =0.10.2** (`Cargo.toml`, `Cargo.lock`,
   `architecture/policy.toml`), the release of the 0.10 line (ADR-018)
   that fixes the fault. No copy of `OpenRaft` is patched or vendored. The
   lock file changes `openraft` and its three crates
   (`openraft-macros`, `openraft-rt`, `openraft-rt-tokio`) only; no crate
   is added.
2. **No code changes for it.** None of the interfaces 0.10.2 changed or
   removed is used: `Raft::new`'s error (now `RaftError<C, ConfigError>`)
   is only formatted, and nothing uses `MessageSummary`,
   `RaftLogId::new`, `RaftVote::to_owned_vote`, `RaftEntry::set_log_id` or
   a clock of its own. The group's settings pass 0.10.2's stricter
   `Config::validate` (a 100 ms heartbeat, `SnapshotPolicy::Never`).
3. **What 0.10.2 asks of a transport, checked against `peer/link.rs`.**
   It keeps votes, pre-votes, heartbeats and leadership transfers in
   flight past their timeouts until the transport ends them, and it polls
   a stopped replication's `stream_append` until its output ends. The link
   ends every call at its `hard_ttl` (`call`, `call_vectored`), as 0.10.1
   did by dropping the call; the default `stream_append`, which the link
   takes, sends one `append_entries` at a time and ends its output once
   the call under way returns. A call dropped halfway drops its connection:
   `exchange` takes the stream and puts it back only after a whole answer.
   The guide asks a transport to time out at `soft_ttl`, three quarters of
   `hard_ttl`; the link keeps `hard_ttl`, so every call keeps the window it
   had under 0.10.1. A quarter less would fail answers that come late but
   in time now, such as a vote saved under load (ADR-027), and this change
   needs no new timing.
4. **The seeds stay in the gate**: the 13 seeds the long run found it in
   are one test (`scenarios/lost_data.rs`).

### Why this is enough

A stream reads the log only while it holds the reader's lock, and checks
under it, before and after the read, that its plan is current; `RaftCore`
changes the plan before it purges what the plan could read, and purges it
only once the replication task has taken that lock after the change. So a
read either ends before the purge, and reads whole entries, or begins
after the plan changed, and is not sent. A request built from a plan
`RaftCore` dropped never goes out, so a request whose entries skip some
cannot. The 13 seeds now hold every check, and so do 10,000 runs of the
long run (ADR-041, step 7).

## Consequences

- **Other changes of 0.10.2 that reach a group**, from its change log:
  a linearizable read compares whole log ids, so a read no longer waits
  for an old index after a newer leader replaced an uncommitted suffix
  (`Linearizer`; the group's reads, ADR-018); `initialize()` returns once
  the first membership entry is flushed (`group/join.rs`); a follower that
  skips a snapshot its log already covers answers once that log is
  durable; retrying a leadership transfer to the same member no longer
  extends the source's recovery deadline (the hand-over, ADR-034); a
  pre-vote refusal carrying the committed form of the vote held no longer
  cancels the round; and with `runtime-stats` off, as here, `OpenRaft`'s
  statistics allocate nothing (about 33.5 KiB a member, by its own
  profile).
- **Cost**: level. A stream now takes the reader's lock once a request
  (up to 4,096 entries, ADR-018). The replica benchmark at `212df258` and
  with 0.10.2 (below) spent the same CPU per Flow on the leader and the
  followers; its throughput moved less than its runs vary.
- **Versions**: no stored state changes. The group log, its snapshots and
  the peer frames are encoded by the group's own code (`group/codec.rs`,
  `group/wire`), which compiled against 0.10.2 unchanged, so they carry
  the same fields. A group of members on both versions was not run.

## Alternatives

- **A patched 0.10.1, vendored**: the same fix, with a copy of `OpenRaft`
  to keep in step by hand; not needed now that a release carries it.
- **Working around it in the log reader**: an error from
  `limited_get_log_entries` is a storage error, which stops the leader; an
  empty answer breaks the reader's contract, and 0.10.1 takes it for a
  heartbeat and retries every 10 ms. Neither keeps the stream from reading
  a log a purge cut.
- **Leaving it**: the long runs keep breaking on these seeds, so they
  cannot run in a job, and a release build keeps stopping followers.

## New files and types

Reviewed here, as AGENTS.md asks of a solo change.

| File | Types and items | Owns |
| --- | --- | --- |
| `Cargo.toml`, `Cargo.lock`, `architecture/policy.toml` (not new) | `openraft` =0.10.2 | the version |
| `tests/simulation/scenarios/lost_data.rs` (not new) | `the_seeds_a_long_run_found_a_stale_read_of_the_log_in_hold` | the fault's seeds |

## Design review (solo)

Done by the implementer; no independent review is claimed.

- *Safety*: above. 0.10.2's own tests cover the clear and the reads it
  waits for (`replication/clear_plan_test.rs`,
  `replication/stream_state/stream_state_test.rs`); this change holds the
  seeds that found it here.
- *Liveness*: a purge now waits for the reads of a dropped plan, each
  bounded by the link's deadline; `RaftCore` runs no purge while a closed
  replication task may still read.
- *Scope*: a version of a dependency the group already has, within the
  line ADR-018 chose; no setting, stored state or wire format changes.
- *A node's request path*: the replication stream's, measured below.

## Checked

On 20 Dec 2026. macOS: Apple M4 Max (16 cores), Rust 1.99.0. Linux results
are those of the CI gate.

Tests first:

- The seeds' test failed with 0.10.1 (`212df258`): seed 1449 of the
  scenario with faults, `prev_log_id(T1-N1.86)` before an entry at index
  89, in 0.42 s. The long run after step 6 broke on all 13.

With 0.10.2:

- The seeds' test passes (6.68 s).
- The simulation (`bash scripts/simulate.sh`: 26 passed, the long run
  ignored), after seed 1043's test moved to seeds that still show what it
  tests (ADR-041, step 7).
- The long run: seeds 1000 to 2999, 4,000 runs in 160 s, none broke; seeds
  3000 to 5999, 6,000 runs in 233 s, none broke.
- The replica benchmark (`ab_replica.py` in the parity rig: three members
  on fresh data, four SDK clients at the leader, 200,000 Flows a run, six
  rounds alternating the release binaries of `212df258` and of this
  change, load average 4.5 to 6.9 during the runs): median 237,760 and
  232,555 Flows/s, runs from 201,263 to 244,577 and from 212,792 to
  243,469, each side faster in three of the six rounds; 3.1 and 3.1 ms of
  the leader's CPU per 1,000 Flows, 1.7 and 1.7 of a follower's. The
  leader's RSS was lower with 0.10.2 in each round, median 421.7 and 389.4
  MB (not traced).
- Seeded clippy, and `bash scripts/check.sh`: exit 0 in 9 min 30 s, 3,875
  tests passed, Verus 22 verified, `Infrastructure checks passed`.
