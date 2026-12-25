# ADR-036: `FLOW.COMPLETE_AND_CLAIM` fuses worker completion and claim into one turn

Status: accepted (2026-12-10). Solo decision.

## Context

In steady-state queue processing, every worker turn previously required two
separate FSNP round-trips and two server wake/WAL cycles:

1. `FLOW.COMPLETE_MANY` (`0x0210`): TCP read, Tokio dispatch, shard wakeup(s),
   WAL append + `sync_data`, TCP write.
2. `FLOW.CLAIM_DUE` (`0x0203`): a second TCP read, Tokio dispatch, shard
   wakeup(s), WAL append + `sync_data`, TCP write.

Wrapping the two commands in a generic `PIPELINE` (`0x000E`) does not remove
this overhead: `PIPELINE` carries typed `Term` maps rather than compact binary
payloads (`FLAG_CUSTOM_PAYLOAD`) and dispatches the two commands independently,
still waking every touched shard twice and writing two WAL rounds.

With per-command Rust execution already near the OS floor, cross-thread shard
wakeups (`semaphore_wait/signal`) and socket I/O dominate server CPU. Fusing
completion and replacement claim into one compact opcode cuts worker frames,
network round-trips, shard wakeups, and WAL rounds on overlapping shards in
half without changing any workflow, lease, or durability semantics.

## Decision

- **Opcode and capability negotiation:**
  - `FLOW.COMPLETE_AND_CLAIM` is assigned FSNP opcode `0x025C`.
  - `HELLO` / `STARTUP` / `OPTIONS` advertise compact codec
    `flow_complete_and_claim_v1` for opcode `0x025C` under
    `capabilities.response_codecs.compact_response_opcodes` and
    `capabilities.response_codecs.supported`.
  - `PROTOCOL_CODECS` accepts `flow_complete_and_claim_v1` in `STARTUP`'s
    `compact_response_codecs`. Clients that do not ask for it see no change to
    `selected_compact`; clients connecting to older servers detect absence of
    `0x025C` in `compact_response_opcodes` and fall back to separate
    `FLOW.COMPLETE_MANY` + `FLOW.CLAIM_DUE`.
- **Compact wire format (`FLAG_CUSTOM_PAYLOAD`, `0x02`):**
  - **Request (tag `0x9F`):**
    `[0x9F][compact FLOW.COMPLETE_MANY body][compact FLOW.CLAIM_DUE body]`.
    Reusing the exact compact layouts (`0x92`/`0x93` and `0x91`) keeps request
    encoding and decoding zero-drift across server and SDKs. An empty
    completion list (`count == 0`) is permitted and acts as a pure claim.
  - **Reply (status `0x0000`, tag `0x8A`):**
    `[status_ok: u16][0x8A][complete_section][claim_section]` where:
    - `complete_section` is:
      - `0x00` + `count: u32` when every completion succeeded (`AllOk`);
      - `0x01` + `count: u32` + `count` entries (`0x00` for ok, `0x01` +
        `u32 len` + UTF-8 message for item error) when any completion item
        failed;
      - `0x02` + `status: u16` + `u32 len` + UTF-8 message when the completion
        side failed with a service error after dispatch.
    - `claim_section` is:
      - `0x00` + `count: u32` + `count` compact claimed jobs encoded with the
        exact `flow_claim_jobs_v1` layout for the requested `ClaimShape`;
      - `0x01` + `status: u16` + `u32 len` + UTF-8 message when the claim side
        failed with a service error after dispatch.
  - Pre-execution refusals (malformed payload, `NOAUTH`, `NOPERM`, `BUSY`,
    `REROUTE`, `Unavailable`) return the standard FSNP error map with the
    corresponding status code and run neither side.
- **Coordinated shard dispatch (ADR-011, ADR-013, ADR-017):**
  - `QueueService::complete_and_claim_packed` validates node serving state and
    checks shard admission (`ADR-017`) across the union of completion shards
    and initial claim holder shards before enqueuing either side, so overload
    refuses cleanly without partial execution.
  - On the ungoverned fast path, completions (`Request::CompletePacked`) and
    initial claims (`Request::ClaimPacked`) are enqueued via `send_deferred`
    under one shared `WakeMask`, followed by a single `flush_wakes`. Overlapping
    shards wake once, drain both requests into the same round, apply
    completions before claims, and commit both in one `RoundLog` / `sync_data`
    (ADR-011). Multi-round claims, peeks, priority selection, and blocking
    claims reuse `claim::packed` unchanged.
  - When governance running limits apply to the claim, completions run to
    durability first so released running credits are visible to the governed
    claim. A shard sends a round's credit releases before any of the round's
    replies (10 Dec), so the release reaches the limit's shard ahead of the
    governed claim's spend; before, the two raced and the claim could be
    refused with the credit its own completion had freed. The same order
    serves a worker that completes, then claims in a separate request.
  - Completion and claim outcomes are joined independently so a per-item lease
    error on completions never discards freshly leased jobs (nor vice versa).
  - Completions that are not independent go together, as in
    `FLOW.COMPLETE_MANY` (ADR-014). The packed path decides each one, so since
    26 Dec such a batch runs as the general `FLOW.COMPLETE_MANY` first and claims
    after it, in two rounds. SDK workers send `independent`. Before, a refused
    Flow left the others of its batch completed.
  - Pipelined `FLOW.COMPLETE_AND_CLAIM` frames also participate in
    `BatchOp` / `dispatch_batch` wakeup coalescing on a connection.
- **ACL (ADR-030):**
  - `FLOW.COMPLETE_AND_CLAIM` is listed in the `FLOW` and `WRITE` categories
    and `keys::WRITES`.
  - Execution requires permission for both `FLOW.COMPLETE_MANY` and
    `FLOW.CLAIM_DUE` (as well as key-pattern checks for both the completed
    items and the claim scope), ensuring existing ACL restrictions on either
    command cannot be bypassed while existing `+flow.complete_many
    +flow.claim_due` users work without policy changes.

## Consequences

- Steady-state workers halve network round-trips, FSNP frame overhead, shard
  wakeups, and WAL rounds on overlapping shards.
- No new WAL record types, Raft log formats, or `ShardState` mutations are
  introduced; replication, replay, and snapshots see ordinary completion and
  claim records.
- Both completion and claim outcomes remain independent across shards, matching
  the existing SDK `fuse_complete_claim` contract.
