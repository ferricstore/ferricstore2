# ADR-037: Credit-based push delivery for Flow workers

Status: accepted (2026-12-10). Solo decision. Amended by
[ADR-062](062-temporary-logins.md) (30 Dec 2026): a subscription ends when its user does.

## Context

Even with `FLOW.COMPLETE_AND_CLAIM` (ADR-036), pull-based workers still wait
for a round-trip between finishing one batch and receiving the next (unless
they spawn extra threads or duplicate connections), and empty queues still
incur polling or wake-then-pull round-trips.

FSNP v1 already reserves `lane = 0, request_id = 0` for unsolicited
server-pushed frames (`GOAWAY`, `EVENT`, `WINDOW_UPDATE`), and `ferricstore2`
already wakes parked claims via the Dekker-paired `Waiters` thread without
polling. Adding credit-bounded push delivery over that same mechanism lets a
worker subscribe once, grant bounded credits, receive durably leased job
batches while executing earlier batches, and refill credits with zero pull
round-trips.

## Decision

- **Opcodes and capability negotiation:**
  - `0x025D` `FLOW.PUSH.SUBSCRIBE` (client → server)
  - `0x025E` `FLOW.PUSH.CREDIT` (client → server; supports `FLAG_NO_REPLY`)
  - `0x025F` `FLOW.PUSH.UNSUBSCRIBE` (client → server)
  - `0x0260` `FLOW.PUSH.BATCH` (server → client, unsolicited on `lane = 0,
    request_id = 0, flags = FLAG_CUSTOM_PAYLOAD`)
  - `HELLO` / `STARTUP` / `OPTIONS` advertise compact codec
    `flow_push_batch_v1` for opcode `0x0260` under
    `capabilities.response_codecs.compact_response_opcodes` and accept
    `flow_push_batch_v1` in `PROTOCOL_CODECS`. Older clients and servers remain
    unaffected.
- **Compact wire format (`FLAG_CUSTOM_PAYLOAD`, `0x02`):**
  - `FLOW.PUSH.SUBSCRIBE` request (tag `0xA1`):
    `[0xA1][subscription_id: u64][initial_credits: u32][max_batch: u32][compact CLAIM_DUE body (tag 0x91)]`.
    `subscription_id` must be non-zero and unique on the connection;
    `max_batch` is `1..=10_000`; `initial_credits` is `0..=100_000`; at most 64
    active subscriptions per connection. Reply: `OK`.
  - `FLOW.PUSH.CREDIT` request (tag `0xA2`):
    `[0xA2][subscription_id: u64][grant_credits: u32]`.
    Adds `grant_credits` (capped at `100_000`) to `subscription_id` and starts
    pumping if idle. With `FLAG_NO_REPLY`, no reply frame is emitted.
  - `FLOW.PUSH.UNSUBSCRIBE` request (tag `0xA3`):
    `[0xA3][subscription_id: u64]`.
    Cancels and removes `subscription_id` (idempotent). Already-leased jobs
    remain valid until completed or expired. Reply: `OK`.
  - `FLOW.PUSH.BATCH` unsolicited frame (status `0x0000`, tag `0x8B`):
    `[status_ok: u16][0x8B][subscription_id: u64][kind: u8]...` where:
    - `kind = 0x00`: `[count: u32][count × compact job (flow_claim_jobs_v1)]`
    - `kind = 0x01`: subscription terminated `[status: u16][len: u32][utf8
      message]` (e.g. `STATUS_REROUTE` on leader demotion, `STATUS_NOPERM` on
      revoked permissions, or `STATUS_ERROR` on shutdown / waiter saturation).
- **Server execution, durability, and backpressure (ADR-011, ADR-017, ADR-030, ADR-033):**
  - Each active subscription lives on its connection (`wf-api-tcp/src/session/push.rs`)
    with atomic credit count, at most one in-flight `claim_due_packed`
    (`block_ms = Some(0)`), and a dedicated `Cancellation`.
  - Before issuing a claim, the subscription atomically reserves
    `min(credits, max_batch)` credits; any unused credits (`reserved - claimed`)
    are refunded on completion so the server never leases more jobs than
    granted credits.
  - The node parks a subscription's claim until a Flow is due. For a governed
    claim (a running limit or governance options), an empty blocking claim
    releases any unused credits and parks on `Router::waiters` until a Flow
    arrives; on `Wake::Retry` from empty-queue parking it peeks first (O(1)
    holder shards, then read-only `empty::check`) and spends credits only when
    claimable work actually exists in its scope, avoiding durable spend+release
    WAL churn on sibling-partition traffic. An indefinite single-slot
    credit-exhausted claim (`block_ms == Some(0)`, `limit == 1`) parks on
    `CreditWaiters` for immediate FIFO wakeup when a durable `Op::Release` frees
    credits (paired with a 120 ms companion backup timer in `Router::waiters`
    for lease-TTL expiry, cancellation, and external releases; when a release
    wakes the claim, its companion backup entry is evicted immediately via a
    removable waiter tag rather than waiting 120 ms for timer expiry). Multi-slot
    claims (`limit > 1`) still return `GOVERNANCE_LIMIT_EXCEEDED` immediately so a
    push subscription halves `asked` down to `1` before parking, and doubles
    again (up to `max_batch`) with each batch; any remaining empty answer or
    single-slot refusal still retries after a jittered 100 ms backoff rather
    than ending the subscription. Review fix, 10 Dec: before, the first empty
    answer stopped the subscription for good and the first refusal ended it,
    so a governed type never got a push.
  - A batch the connection may not send (over the response byte limit) ends
    its subscription with `STATUS_BAD_REQUEST` and the limit's message, as a
    pulled claim's reply would; its Flows stay leased until their leases
    expire. Before (review fix, 10 Dec) the subscription went quiet.
  - A batch whose claim was already taking Flows when `UNSUBSCRIBE` or a
    connection close cancelled it is not sent; its Flows wait out their
    leases.
  - Every pushed batch is delivered only from the durable `claim_due_packed`
    callback (after WAL `sync_data`, ADR-011) directly into the connection's
    writer channel (coalesced into `write_vectored` with normal replies) and
    charged against `ConnBudget` outbound limits (ADR-017).
  - Active subscriptions keep `ConnBudget::idle()` false so idle subscribed
    connections are not closed by `idle_timeout`, while `SESSION_CHECK` still
    closes them on credential revocation.
  - `FLOW.PUSH.SUBSCRIBE` checks `FLOW.CLAIM_DUE` ACL and key rules; each push
    iteration re-verifies session validity and command permission (ADR-030).
  - Connection close, `QUIT`, `GOAWAY` shutdown, or `UNSUBSCRIBE` immediately
    cancels all subscription claims and clears all state.
  - A later `AUTH` on the connection as another user ends its subscriptions
    with `kind = 0x01` and `STATUS_AUTH` (`NOAUTH the connection signed in as
    another user`): a client grants credits with `FLAG_NO_REPLY`, so nothing
    else would tell it that no batch comes any more. One as the same user, or
    one that fails, leaves them as they are; each iteration still checks the
    session they were opened under.
- **No WAL or shard format changes:**
  - Replication, replay, and snapshots see ordinary durable claim records.

## Consequences

- Steady-state push workers issue zero `FLOW.CLAIM_DUE` requests and receive
  leased batches into their local buffer while processing earlier batches,
  refilling credits with 37-byte `FLAG_NO_REPLY` frames.
- Strict credit bounding and ADR-017 outbound accounting prevent slow consumers
  from building unbounded server memory.
- Leader failover or permission revocation terminates subscriptions explicitly
  via `kind = 0x01`, letting SDKs reroute cleanly without hanging.
