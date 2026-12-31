# Flow business-test audit (ADR-014 steps 1 to 10)

After step 15 the user asked that steps 1 to 10 be checked against the
Elixir unit tests the same way (port their business cases). This map lists
every test in the 58 Elixir files picked as business tests for those steps
(Elixir `main` 6a5f2bc34, `apps/ferricstore/test/ferricstore`, 669 tests),
with its status. Files that test only storage, projection, hibernation,
Raft or LMDB internals are not listed.

Statuses:

- **ported**: a Rust test in `crates/wf-node/tests/queue_node/audit/`
  states the same scenario and assertions; it passed on the current code.
- **fixed**: ported, failed, and the node was changed to pass it (the
  failing run is recorded in the coordination review).
- **covered**: an earlier Rust test already states it (named).
- **internal**: not ported; it checks an Elixir mechanism the node does not
  have (reason given).
- **later step**: belongs to steps 11 to 15, ported there.
- **gap**: the node lacks the feature; the ported test waits outside the
  repository (`~/repos/ferricstore2-parity-rig/pending-tests/`) until the
  change that closes the gap, named below, lands.
- **open**: not yet audited.

Since 21 Nov the user wants Elixir's features, not its quirks ("i don't
care about legacy"): a port keeps what a client can rely on, not Elixir's
wording or internal steps, and an Elixir behaviour that looks unintended is
recorded instead of copied.

Gaps found so far:

- G2 (closed): a typed `FLOW.CREATE_MANY` took only the queue fast path
  (no all-or-nothing batches, item options, named values or `idempotent`).
- G3 (closed): `_MANY` item maps kept only the id, partition, lease token
  and fence.
- G4 (closed): `_MANY` list items were read in one order; Elixir reads
  `TRANSITION_MANY` as `[id, fence, token]` and `CANCEL_MANY` as
  `[id, fence]` or `[id, partition, fence]`.
- G5 (closed by the value codec): structured values (maps, lists) were
  taken only on create; transition, complete, fail, retry, cancel and value
  put took bytes only.
- G6 (closed by ADR-016 phase C): replacing a value dropped its old
  version, so a rewind or history could not bring it back.
- G7 (closed by ADR-016 phase C): `FLOW.HISTORY` ignored `values: true`.
- G8 (closed): retention cleanup reported `more?` until an extra empty pass.
- G9 (closed): `value_refs` (attach an existing value by reference) was
  not read. Reads resolve attached references on the Flow's own shard;
  claim records do not resolve them yet.
- G10 (closed, 22 Nov): a value another Flow attached went with its owner
  at retention cleanup. Each shard now counts the Flows holding each
  reference (attached now or named in kept history); a held value moves to
  the shard's shared values when its owner goes and is removed with its
  last holder. Holdings are in shard images (snapshot version 15).
- G11 (closed): an attached reference outside the Flow's slot was taken
  and then read as nil; it is refused with Elixir's text (`CROSSSLOT Flow
  shared value refs must hash to the Flow shard`; the rule is the slot).
- G12 (closed): `FLOW.GET` took `values` only as a list; it takes `true`,
  `false`, a name or a list, as claims do.
- G13 (closed): terminal retention started at the server's clock; it
  starts at the command's time, never before the server's clock, as Elixir
  stamps it (mutations, step chains, child settles, cancel on close).
- G14 (closed): a rewind to a claim event answered `not found`; it answers
  `running state is only entered by FLOW.CLAIM_DUE`.
- G15 (closed): the batch cap's text was invented (`items exceeds
  maximum`); it is Elixir's `batch item count exceeds maximum 100000`.
- G16 (closed): `payload_ref` (a stored value as the payload) was refused.
  Create, start-and-claim, transition, step-continue and retry take it,
  as Elixir's do; a given payload wins and a later payload replaces it.
  Reads and claims resolve it on the Flow's shard (missing:
  `payload_missing`), it must share the Flow's slot, and it holds the
  value (G10). Snapshot version 16. History events keep showing the
  Flow's own payload reference only.
- G17 (closed): `FLOW.EXTEND_LEASE` refused `return: ok_on_success`, which
  Elixir's lease commands take; it replies `OK` instead of the record.
- G18 (closed): a repeated `SPAWN_CHILDREN` compared only the group policy
  and each child's id, type, state, partition and payload, in the order
  sent. It compares what Elixir's request hash does: the wait state and
  each child's due time, priority, retention, active-time limit, history
  caps, correlation id and payload reference too, children in id and
  partition order.
- G19 (closed): an empty `wait_state` was taken as a state, and the
  parent's move failed as `store unavailable`; it is a missing wait state,
  refused as Elixir refuses it.
- G20 (closed): a claim's state `any` (any case, alone) was read as a state
  of that name; it is every state, as Elixir reads it. A cross-slot child
  now answers Elixir's text (`...must hash to the same shard`).
- G21 (closed): a Flow past its active-time limit failed only in the timeout
  sweep and cleanup. A claim that meets one fails it and claims the next
  match; a completion or failure of one (`FLOW.COMPLETE`, `FLOW.FAIL` and
  the queue protocol's completion) fails it and answers `ERR flow
  max_active_ms exceeded`, as Elixir's terminal and claim paths do. A shard
  with no deadline due pays one map lookup.
- G22 (closed): two refusals had the node's own text: an empty
  `partition_key` on commands and reads now says `...must be a non-empty
  string or :global` (info and stats keep Elixir's read API's shorter
  text), and `result_ref`, `error_ref` and `reason_ref` on a mutation say
  `ERR flow <name> input is not supported; use <value>` instead of the
  unknown-option refusal.
- G23 (closed): a history event took its command's time, so a claim whose
  time was behind the Flow's last change got an earlier event id
  (`2000-2` after `10000-1`). An event's time is never below the last
  event's, as Elixir's stream ids only rise.
- G24 (closed): a claim's `reclaim_ratio` was applied by each shard to its
  share of the limit, so a limit split into ones took due work and
  reclaimed nothing. A non-blocking claim with a ratio and a limit above
  one runs Elixir's three passes over every shard (expired leases up to
  the ratio, then due Flows, then expired leases for the rest), but only
  when some shard's earliest lease deadline (published after each round)
  has passed; otherwise one pass takes the same Flows. Each pass is a round
  of its own: a pass refused after earlier passes took Flows answered the
  refusal and hid them, which a history of a real group found (ADR-045
  step 6); the claim now answers them, and stays unknown after a pass its
  node could not make durable (`phased::failed_pass`, `phased_tests`). A
  claim over several shards, unpacked or packed, answered what its other
  rounds took after such a round too; one rule now serves both, and that
  claim stops at such a round (`round::answer`, `round_tests`; ADR-045
  step 8).
- G25 (closed): a claim's limit was split over shards by their ready
  counts and the rest given in shard order, so priority held only within a
  shard (a limit-1 claim took a priority-0 Flow while a priority-2 one
  waited on another shard), limit-1 claims kept taking the same shard, and
  a limit of 2 over a skewed pair took both from one shard. Shards publish
  ready counts per priority; a claim without a priority filter goes to the
  shards holding the highest priority any holds; the split gives every
  chosen shard one Flow first (from a turn that rotates per claim, so
  small claims take turns) and the rest by weight.
- G26 (closed): an all-or-none batch that failed before its last item
  answered only the items up to the failure, and the reply gather turned
  the missing ones into `ERR flow store unavailable`. Every item of a
  failed unit now answers the failure.
- G27 (closed): a batch whose items name their own partitions decided each
  item alone, so a stale item left its partition's other items moved.
  Each partition is now all or none in a mutation or create batch (Elixir
  uses the shard, which a client cannot see; a create batch here used the
  shard too).
- G28 (closed): a batch put back after an item failed kept the child
  events and credit releases its earlier items queued, so the parent
  counted a child as finished while it still ran (and logged it), and a
  governed Flow's credit was released while it still held its lease. A
  unit's queued child events and credit releases are dropped with it.
- G29 (closed): a batch's `return` option other than `ok_on_success` was
  ignored, so `return: full` created the Flows; every batch command now
  takes `items` or `ok_on_success` and refuses the rest, as Elixir does.
- G30 (closed): G25 steered a claim to the shards holding the highest
  priority of any type, so a claim for one type went to a shard holding
  another type's priority-2 Flow and answered nothing, or took that
  shard's priority-0 Flow over a priority-1 one elsewhere. While ready
  Flows of more than one priority are held, a claim without a priority
  filter now asks the shards first; each answers the highest priority
  among its claimable Flows of the claim's type and how many have it, and
  each round goes to the shards at the highest, for that many. Otherwise
  the first round goes to shards with ready Flows (ready work before
  expired leases), as G25 did.
- G31 (closed): a record's `indexed_state_meta` was stamped when the
  Flow was written and never changed, so after a policy changed or
  removed the key existing Flows reported the old one; Elixir's migration
  moves them. GET reads the key from the type's current policy (searches
  never depended on it). Attribute names stay as written: Elixir makes
  attribute index changes future-only.
- G32 (closed): parent, root and correlation ids were bounded at 256 bytes
  with "too large (max 256 bytes)", so a 300-byte parent or root id
  Elixir takes was refused and a long correlation id got the wrong text.
  They take Elixir's 4096-byte reference bound, and a new correlation id
  its own 256 ("is longer than 256 bytes").
- G33 (closed): a child group's id, wait state and exhaust states were not
  bounded: a 129-byte group id or a 65-byte state was accepted. They take
  128 and 64 bytes, with Elixir's texts.
- G34 (closed): a claim's states and partitions were not bounded (65
  states were taken), and a lease deadline past the exact integer ceiling
  had its own text. A claim's states times partitions stay within 64, as
  Elixir bounds every claim, and the deadline refusal uses Elixir's text.
- G35 (closed): every command refused any option outside its own list
  ("ERR <command> option X is not supported by this server"), so a create
  carrying `worker` or `lease_ms` failed where Elixir ignores them. The
  node now reads options as Elixir's native server does: a known Flow
  option a command does not read is ignored, `return` is refused where
  the command takes none ("ERR flow return option is not supported"), and
  any other key is "ERR native unknown flow option X".
- G36 (closed): `FLOW.HISTORY` with `values: true` showed each value
  bare and unbounded, and read `max_bytes` (no Elixir history option)
  instead of `payload_max_bytes`, so a ceiling above 65536 was not
  refused. History values now come with their stored size and are
  omitted above `payload_max_bytes`, as Elixir's `HistoryValues`
  hydration does; the record view's hydration is shared (`hydrated`).
- G37 (closed, revised): replaced value versions were capped by count (as
  many as history holds events), so a churning named value could evict a
  payload version an event still in history named. The first fix
  (e875c88) pruned versions no kept event could name; Elixir's "retention
  cleanup deletes owned payload refs from trimmed history" then showed
  that Elixir keeps a replaced value readable after its events leave the
  history, until retention cleanup removes the Flow. The node then kept
  every replaced version for as long as the Flow lived. Since 31 Dec
  (ADR-069, issue 58) one goes once no event left in the history names it
  and no Flow points at it, as with Elixir's value release.
- G38 (closed): `RUN_STEPS_MANY` and `SPAWN_CHILDREN` took any number of
  items (and step batches any number of items times steps), so one
  request could admit unbounded work. Both are capped as batches are, at
  100000 items (G15), and a step batch's items times steps at 100000,
  with Elixir's texts.
- P2 (closed 24 Nov): a hot Flow kept its replaced value versions in
  memory (`FlowMeta::retained`) until it was removed, where Elixir keeps
  them in its value store on disk; a long-lived Flow that replaces values
  often grew. Log half: a change logs only the versions it kept, not every
  one. Memory half (ADR-016 phase D): past `kept_memory_bytes` (16 KiB) a
  running Flow's versions go to cold files and stay readable from there.
- P1 (closed 24 Nov): a batch's shared payload was logged in each Flow's
  after-image; a run of after-images holding one payload is now one log
  record with the payload once, as Elixir logs it once per command.

## `flow_write_contract_test.exs`

| Line | Test | Status |
|---|---|---|
| 18 | flow create has a no-values fast path for named value refs | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 25 | flow create rejects metadata that cannot fit its QueryRow before routing | ported (`audit::write_contract::public_limits_refuse_long_types_and_states_and_leave_the_flow_alone`; the QueryRow bound is Elixir's own) |
| 42 | flow transition rejects an unencodable QueryRow atomically | ported (same test) |
| 83 | create admission reserves internal and policy projection bytes | internal: reserves Elixir's QueryRow bytes in internal create attrs |
| 102 | flow named value refs do not scan whole flow records on the no-value hot path | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 111 | flow no-value transition fast path avoids value_ref map lookup for normal records | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 124 | router flow many batches use fixed shard buckets | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 131 | router flow pipeline results use ordered tuples instead of index maps | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 148 | flow create fast apply inserts due lifecycle indexes once | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 155 | flow claim partition-key aggregation is not quadratic | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 162 | flow pipeline write result assembly is tuple based | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 172 | flow pipeline transitions avoid oversized transition batch apply | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 201 | flow claim_due adjacent pipeline prepends run results without list concatenation | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 213 | flow claim_due state normalization avoids generic Enum.uniq hot path | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 228 | Flow LMDB async enqueue guard avoids Process.info on apply hot path | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 249 | flow soak latency metrics are sampled without extra hot event counters | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 262 | flow query aggregators accumulate chunks without repeated list concatenation | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 271 | flow history projection avoids grouping when pending entries stay on the apply shard | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 280 | flow LMDB mirror enqueue stays async on the state-machine hot path | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 292 | flow history projection never sync-writes from state-machine apply | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 305 | flow history projection entries stay lazy on the state-machine hot path | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 332 | flow history projector pressure path stores overflow instead of sync-failing apply | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 353 | flow claim_due native planner owns history-ready planning without LMDB sync | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 369 | flow history hot path skips after-history pass when records need no trim or terminal mirror | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 377 | flow transition due-index moves cache repeated batch keys | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 394 | flow claim_due native multi-key path does not sort due keys before the NIF scan | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 408 | flow apply key-size validation does not call Router on the hot path | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 422 | flow small values skip blob externalization dispatch on apply hot path | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 440 | flow many router stamps per-shard batches so apply does not rehash each item | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 473 | flow many apply uses the command-level shard stamp before per-record rehash fallback | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 500 | flow claim_due validates due-index key size without building every due key | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 515 | flow claim_due AUTO skips empty shards before Raft writes | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 540 | flow claim_due AUTO encodes invariant due-key components once per precheck | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 562 | flow claim_due reclaim precheck does not scan cold due rows for running leases | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 576 | flow claim_due AUTO cold precheck uses broad shard prefix instead of per bucket partition scans | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 590 | flow claim_due AUTO cold precheck does not repeat the same LMDB probe per priority | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 616 | flow claim_due cold precheck avoids repeated directory syscalls for initialized shards | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 631 | flow claim_due fast index path avoids generic per-plan tuple dispatch | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 647 | flow terminal transition skips empty due and metadata index passes | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 656 | flow terminal transition caches repeated lifecycle index keys | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 679 | flow non-idempotent create fast path does not synchronously query LMDB for existence | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 706 | flow registry markers use segment-keydir storage instead of apply projection | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 731 | flow retry many history builds entries and next records in one traversal | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 738 | flow multi-row history queues async projection once per apply batch | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 761 | flow fast create history builds entries and records in one traversal | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 769 | flow secondary indexes are native-only on the replicated apply hot path | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 783 | fifo lane maintenance bypasses unrelated due-catalog bookkeeping | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 801 | flow secondary indexes are not backed by ETS tables at boot or rebuild | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 834 | native Flow index apply_batch does not flatten grouped ops on the hot path | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 847 | native Flow claim planning passes float candidates directly to the NIF | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 861 | flow native claim key construction validates generated keys in one fast path | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 873 | flow native claim hydration reuses precomputed state-key prefix | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 890 | flow history projector computes initial LFU once per published batch | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 902 | flow blob-ref writes compute initial LFU once per value | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 914 | flow state-record blob staging reuses LFU for the ETS row and cold write | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 925 | flow fast create state records use known-new pending originals without ETS lookups | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 932 | singular write commands return success only while claim/get return flow data | ported (`audit::write_contract::singular_write_commands_return_success_only_while_claim_and_get_return_flow_data`) |
| 1113 | batch write commands return success only while claim/get return flow data | ported (`audit::write_contract::batch_write_commands_return_success_only`) |
| 1201 | independent complete_many returns per-item success and completes valid jobs | ported (`audit::write_contract::independent_complete_many_answers_each_item_or_one_ok`) |
| 1220 | independent complete_many can return single ok on full success | ported (same test) |
| 1239 | independent complete_many ok-on-success preserves per-item failures | ported (same test) |
| 1274 | flow step_continue atomically advances logical state and keeps a fresh running lease | ported (`audit::write_contract::step_continue_advances_the_logical_state_under_a_fresh_running_lease`) |
| 1336 | flow start_and_claim creates the first logical step with a running lease | ported (`audit::write_contract::start_and_claim_creates_the_first_step_under_a_running_lease`) |
| 1384 | flow run_steps_many defaults persisted timestamps to the cluster clock | ported (wording: no hybrid clock, the server's wall clock; a step named `completed` is refused as START_AND_CLAIM refuses it, see the test) |
| 1410 | flow run_steps_many runs deterministic step chains in one public command | ported (`audit::write_contract::run_steps_many_runs_step_chains_in_one_command`) |
| 1442 | flow run_steps_many rejects duplicate ids without partial creation | ported (`audit::write_contract::run_steps_many_refuses_duplicate_ids_without_creating_any`) |
| 1471 | retention apply consumes explicit versioned candidates without lagged projection reads | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 1526 | retention planning is bounded and executes shard-local commands | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 1560 | retention uses durable shared ref counts without global reference scans | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 1593 | replicated flow apply does not invoke node-local application callbacks | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 1600 | cold Flow state reads use QueryRows and authoritative hydration only | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 1616 | retention cleanup ownership planning uses the bounded durable member index | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 1633 | retention apply requires the durable flow identity guard | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 1663 | Flow mutations acquire shared refs in their owning shard apply | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 1677 | startup refreshes active file size after retention metadata backfill writes | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 1733 | state_meta policy reindex enqueues durable bounded migration work | internal: asserts Elixir source text (hot-path shape), not behaviour |
| 1757 | Flow policy updates allocate once and install through each Raft group | internal: asserts Elixir source text (hot-path shape), not behaviour |

## `flow_attributes_test.exs`

| Line | Test | Status |
|---|---|---|
| 8 | create stores attributes in durable Flow state and codec round trips them | ported (`audit::attributes::attributes_are_stored_and_read_back_across_a_restart`; the codec round trip is a reopen) |
| 41 | transition merges and deletes attributes without touching payload refs | ported (`audit::attributes::a_transition_merges_and_deletes_attributes`) |
| 83 | list and stats filter by projected attributes | ported (`audit::attribute_queries::queries_and_stats_filter_by_attributes`; FLOW.LIST is retired in Elixir, the SDK lists with FLOW.QUERY) |
| 132 | claim_due compact job return can include attributes | ported (`audit::attributes::claims_return_attributes_in_records_and_compact_attribute_jobs_only`) |
| 159 | claim_due records include attributes by default and compact mode omits them | ported (same test) |
| 209 | attributes persist through transition complete fail retry and rewind | ported (`audit::attributes::attributes_persist_through_retry_transition_complete_fail_and_rewind`) |
| 322 | terminal records keep attributes queryable through async projection | ported (`audit::attribute_queries::completed_flows_stay_queryable_by_attribute_until_retention_cleanup`) |
| 382 | restart rebuild preserves attribute search correctness | ported (`audit::attribute_queries::attribute_queries_and_discovery_survive_a_restart`) |
| 465 | retention cleanup removes terminal attribute indexes | ported (`audit::attribute_queries::completed_flows_stay_queryable_by_attribute_until_retention_cleanup`) |
| 587 | rejects oversized attributes at command boundary | ported (`audit::attributes::attribute_limits_refuse_at_the_command_and_leave_the_flow_alone`) |
| 600 | rejects an attribute merge that would overflow the existing bounded record | ported (same test) |
| 640 | explicit null attributes round trip without matching missing attributes | ported (`audit::attribute_queries::an_explicit_null_attribute_round_trips_and_differs_from_a_missing_one`; FQL `IS NULL`, the SDK cannot send a null parameter) |
| 681 | rejects oversized attribute keys values and invalid types | ported (`audit::attributes::attribute_limits_refuse_at_the_command_and_leave_the_flow_alone`) |
| 710 | rejects attribute numbers that cannot be represented by query and native codecs | ported (`audit::attributes::signed_64_bit_attribute_bounds_are_accepted`; the protocol's integers are signed 64-bit, so larger ones cannot be sent) |
| 742 | flow policy limits indexed attributes to three names | ported (`audit::attributes::a_policy_indexes_at_most_three_attribute_names`) |
| 761 | indexed attributes support broad cross-state and cross-type search | ported (`audit::attribute_queries::attribute_search_spans_states_and_types`) |
| 847 | non-indexed attributes remain exact-queryable but broad search fails clearly | ported (same test, the exact query; the broad-search refusal belongs to the retired FLOW.SEARCH, and FLOW.QUERY filters any attribute) |
| 894 | broad search retains indexed policy knowledge when no rows exist | internal: the retired FLOW.SEARCH's refusal rules for broad search |
| 930 | broad search repairs missing and corrupt indexed-attribute refcounts | internal: repairs Elixir's LMDB refcount keys |
| 1015 | indexed-attribute repair is fenced by the membership revision | internal: fences Elixir's LMDB refcount repair |
| 1057 | indexed attribute policy changes are future-only for broad indexes | covered (`flow_info::state_any_sees_attributes_indexed_when_the_flow_was_written`: the broad index under FLOW.STATS state any; FLOW.SEARCH itself is retired) |
| 1109 | indexed attributes added during transition become broad-searchable | covered (same test, the transition case) |
| 1150 | indexed attributes support cross-type state search without partition-scope under-return | ported (`audit::attribute_queries::attribute_search_spans_states_and_types`) |
| 1193 | indexed attribute search honors time reverse and count windows | ported (`audit::attribute_queries::attribute_search_honors_time_windows_order_and_count`) |
| 1259 | attribute discovery lists policy-indexed keys and top values | covered (`flow_info::discovery_counts_policy_indexed_values_of_live_flows`) |
| 1304 | attribute discovery preserves string values containing NUL bytes | covered (same test, value `acme\0north`) |
| 1330 | attribute discovery marks bounded counts as approximate when scan limit is reached | internal: Elixir's discovery scan limit; the node counts exactly, so a count is never approximate |
| 1374 | multi-attribute search plans from selective candidate before applying count | ported (`audit::attribute_queries::attribute_search_honors_time_windows_order_and_count`) |
| 1416 | retention cleanup removes attribute discovery entries | covered (`flow_info::discovery_counts_policy_indexed_values_of_live_flows`, retention cleanup part) |
| 1470 | auto partition attribute discovery excludes expired terminal projections | ported (`audit::attribute_queries::auto_bucket_discovery_leaves_out_expired_terminal_flows`) |

## `flow_test/sections/flow_history_hot_max_rejects_values_above_configured_maximum.exs`

| Line | Test | Status |
|---|---|---|
| 8 | flow history hot max rejects values above configured maximum | ported (`audit::history_limits::requests_past_the_node_s_limits_are_refused`; the node's maximum is Elixir's default, 10000) |
| 27 | flow create_many and transition_many reject oversized batches | fixed (same test; batches capped at Elixir's largest setting, 100000, with Elixir's wording: G15) |
| 55 | flow claim_due rejects oversized limit | ported (same test; claim maximum 10000) |
| 80 | flow_rewind rejects trimmed target event with stale stream index | ported (`audit::history_limits::a_rewind_to_an_event_trimmed_from_history_is_refused`) |
| 123 | flow_rewind restores a previous history state and reindexes atomically | ported (`audit::history_limits::a_rewind_restores_an_earlier_state_and_its_counts`) |
| 185 | flow_rewind persists the supplied reason and its history reference | ported (`audit::history_limits::a_rewind_keeps_its_reason_and_a_later_rewind_can_restore_it`) |
| 249 | flow_rewind reads back a large binary reason | ported (same test) |
| 268 | flow_rewind validates target, expected state, and active leases | ported (`audit::history_limits::a_rewind_checks_its_target_expected_state_and_lease`) |
| 303 | flow_rewind refuses an event recorded while the Flow was claimed | fixed (same test; G14) |
| 333 | flow_rewind rejects parent and child flows | ported (`audit::history_limits::parents_and_children_are_not_rewound`) |
| 386 | terminal retention from create expires flow state record | ported (`audit::history_limits::terminal_retention_starts_at_the_terminal_command`) |
| 418 | terminal retention uses wall-valid command time | fixed (same test; G13) |
| 448 | retention cleanup revalidates stale LMDB terminal candidate after rewind | ported (same test) |
| 504 | retention cleanup skips while async history projection is still pending | internal: waits on Elixir's async history projector |
| 579 | retention cleanup preserves shared value refs used by another flow | ported (`audit::shared_values::a_shared_value_stays_while_another_flow_attaches_it`) |
| 650 | retention cleanup does not global-scan refs for private payload values | ported (`audit::shared_values::a_flow_s_own_payload_and_unreferenced_named_values_go_with_it`; the scan hook is Elixir's) |
| 708 | retention cleanup reclaims unreferenced owner named shared values without scanning | ported (same test) |
| 775 | retention cleanup preserves owner named values referenced by a live flow | fixed (`audit::shared_values::an_owner_s_named_value_stays_while_a_live_flow_attaches_it`; G10) |
| 899 | retention cleanup preserves an owner shared value used as a payload ref | fixed (`audit::payload_refs::an_owner_s_value_used_as_a_payload_outlives_the_owner`; G16 with G10) |
| 968 | retention tracks named payload result and error shared refs | fixed (same test for `payload_ref`; `result_ref` and `error_ref` are Elixir's internal router inputs, refused by its public commands) |
| 1095 | bounded partial and full cleanup preserve a shared value with a live consumer | fixed (`audit::shared_values::an_owner_s_named_value_stays_while_a_live_flow_attaches_it`; G10) |
| 1177 | retention cleanup rejects a racing cross-shard shared value consumer | fixed (`audit::shared_values::a_flow_on_another_shard_cannot_attach_a_value`; G11; the race hook is Elixir's) |
| 1290 | same-shard child shared ref acquisition ordered before cleanup preserves the value | fixed (`audit::shared_values::a_child_s_attached_value_outlives_its_owner`; G10) |
| 1413 | retention cleanup preserves owner named values referenced by retained history | fixed (`audit::shared_values::a_value_named_in_kept_history_outlives_its_owner`; G10) |
| 1521 | retention cleanup does not delete generated values for colon-prefixed flow ids | fixed (`audit::shared_values::cleanup_of_a_flow_keeps_values_of_ids_it_prefixes`; GET `values: true`, G12) |

## `flow_test/sections/flow_policy_exposes_type_state_retry_retention_defaults.exs`

| Line | Test | Status |
|---|---|---|
| 8 | flow policy exposes type and state retry and retention defaults | ported (`audit::policy_lifecycle::a_policy_resolves_type_defaults_under_state_overrides`; Elixir's typed protocol has no top-level retention, so the type's retention time goes through the text form and its history cap is not settable on the wire) |
| 57 | flow policy writes use one monotonic internal generation on every shard | internal: Elixir's policy stamping and generation keys; `version` is refused on its wire (`unknown flow option version`) |
| 137 | flow policy rejects hot history cap because it is internal | ported (`audit::policy_lifecycle::a_policy_refuses_internal_type_only_and_renamed_fields`, at state level as Elixir's wire takes it) |
| 146 | flow policy rejects state-level max_active_ms because it is type-level only | ported (same test) |
| 157 | flow policy is mirrored to LMDB asynchronously | internal: Elixir's LMDB mirror |
| 193 | standalone restart rebuilds stored policy and retry uses it | ported (`audit::policy_lifecycle::a_restart_keeps_policies_leases_and_child_groups`; generation instead of the in-process `version`) |
| 277 | native claim batch state write survives standalone restart | ported (same test) |
| 333 | standalone restart preserves spawned child group state | ported (same test) |
| 396 | stored state retry policy drives retry exhaustion without command override | ported (`audit::policy_lifecycle::a_retry_follows_the_state_policy_unless_the_command_overrides_it`; also `wf-domain` `retry_policy_transitions`) |
| 429 | command retry policy overrides stored state policy | ported (same test; also `wf-domain` `retry_policy_transitions`) |
| 466 | flow retry policy accepts thirty day backoff cap | covered (`wf-domain` `retry_policy::flow_retry_policy_accepts_thirty_day_backoff_cap`) |
| 483 | flow retry policy computes standard backoff timing | covered (`wf-domain` `retry_policy::flow_retry_policy_computes_standard_backoff_timing`) |
| 533 | flow retry policy keeps generated backoff values bounded and deterministic | covered (`wf-domain` `retry_policy::flow_retry_policy_keeps_generated_backoff_values_bounded_and_deterministic`) |
| 583 | flow retry policy rejects old max_attempts name | ported (`audit::policy_lifecycle::a_policy_refuses_internal_type_only_and_renamed_fields`) |
| 592 | flow retry policy decoder rejects old stored max_attempts key | internal: Elixir's stored policy term format |
| 618 | flow_retry_many atomically reschedules one-partition batch | ported (`audit::policy_lifecycle::retry_many_reschedules_a_batch_or_none_of_it`) |
| 671 | flow_retry_many rolls back when any item fails guard | ported (same test) |
| 715 | flow_retry_many rejects invalid retry policy before mutating records | ported (same test) |
| 757 | expired running lease can be reclaimed | ported (`audit::policy_lifecycle::an_expired_lease_is_reclaimed_by_a_running_claim_or_reclaim`) |
| 798 | flow_reclaim exposes expired running lease reclaim | ported (same test) |
| 833 | flow_extend_lease extends running lease with fencing guards | ported (`audit::policy_lifecycle::a_lease_extends_under_its_fence_and_not_once_finished`) |
| 877 | flow_extend_lease can return OK without materializing the updated record | fixed (same test; G17) |
| 904 | expired lease reclaim fences old worker and records takeover history | ported (`audit::policy_lifecycle::a_reclaim_fences_the_old_worker_and_records_the_takeover`) |
| 955 | flow_extend_lease rejects terminal flow | ported (`audit::policy_lifecycle::a_lease_extends_under_its_fence_and_not_once_finished`) |

## `flow_test/sections/flow_internal_keys_use_compact_partition_tags.exs`

| Line | Test | Status |
|---|---|---|
| 8 | flow internal keys use compact partition tags | internal: Elixir's key layout |
| 30 | flow state record encoding is compact | internal: Elixir's state record codec |
| 100 | flow state record encoding preserves zeroes nils and empty binaries | internal: Elixir's state record codec |
| 137 | flow history encoding is compact and includes metadata | internal: Elixir's history codec |
| 242 | flow_create stores state and prevents duplicate ids | ported (`audit::records_and_claims::a_create_stores_the_flow_once`) |
| 269 | flow_create and flow_transition accept payload_ref for shared payloads | fixed (`audit::payload_refs::create_and_transition_take_a_payload_reference`; G16) |
| 298 | managed shared value refs must share the Flow hash slot | fixed (`audit::payload_refs::a_shared_payload_reference_must_share_the_flow_s_slot_and_reads_as_the_payload`; G16, G11 wording) |
| 327 | flow_transition without value options preserves existing named value refs | ported (`audit::records_and_claims::a_transition_without_value_options_keeps_named_values`) |
| 356 | flow_get hydrates payload refs only when full or payload is requested | ported (`audit::records_and_claims::a_read_returns_the_payload_only_when_asked_and_within_its_cap`) |
| 387 | flow_claim_due returns payload inline up to cap without rolling back missing payloads | ported (same test, the inline payload; a payload the store lost is Elixir's storage case) |
| 437 | pipeline_read_batch preserves order across get, missing, and history reads | covered (order: `wf-api-tcp` `session::flow::a_typed_pipeline_reports_each_command_in_order`; each read's answer: the GET and HISTORY tests) |
| 480 | pipeline_read_batch accepts Rust Flow AST reads directly | internal: Elixir's in-process Rust-AST pipeline form |
| 504 | pipeline_read_batch rejects removed Flow terminal query ASTs | internal: removed Elixir terminal-query pipeline forms |
| 518 | pipeline_write_batch_independent works in raft mode | ported (`audit::records_and_claims::each_command_of_an_independent_batch_answers_for_itself`; order: the `wf-api-tcp` pipeline test) |
| 552 | pipeline_write_batch_independent accepts Rust Flow AST writes directly | internal: Elixir's in-process Rust-AST pipeline form |
| 578 | pipeline_write_batch_independent terminal commands preserve per-command success | ported (`audit::records_and_claims::each_command_of_an_independent_batch_answers_for_itself`) |
| 643 | pipeline_write_batch_independent terminal commands skip cross-terminal pre-read | internal: Elixir's terminal pre-read hook |
| 690 | pipeline_write_batch_independent terminal commands preserve duplicate flow order | ported (same test, the repeated completion) |
| 736 | pipeline_write_batch_independent transitions preserve duplicate flow order | ported (same test, two transitions in order) |
| 772 | pipeline_claim_due_batch coalesces compatible claims and preserves worker boundaries | ported (`audit::records_and_claims::claims_one_after_another_keep_each_worker_s_leases`; coalescing is Elixir's) |
| 810 | pipeline_claim_due_batch coalesces job-only claim responses | ported (`audit::records_and_claims::claims_answer_in_the_shape_they_ask_for`, the `jobs` shape) |
| 868 | claim_due supports compact job responses | ported (same test) |
| 894 | claim_due compact state response includes the claimed run state | ported (same test) |
| 921 | claim_due multi-state precheck does not miss work after an empty route state | ported (same test) |

## `flow_test/sections/flow_spawn_children_rejects_missing_wait_state_waiting_children.exs`

| Line | Test | Status |
|---|---|---|
| 8 | flow_spawn_children rejects missing wait_state when waiting for children | ported (`audit::children_rules::a_spawn_that_waits_needs_a_wait_state_and_changes_nothing_without_one`) |
| 41 | flow_spawn_children rejects empty wait_state for running parent | fixed (same test; an empty wait state answered `store unavailable`: G19) |
| 71 | stale child terminal command does not double count parent child group | ported (`audit::children_rules::a_repeated_child_completion_counts_once`) |
| 128 | nested child completion resolves parent and propagates to grandparent | ported (`audit::children_rules::a_nested_completion_resolves_the_parent_and_the_grandparent`) |
| 198 | flow_spawn_children can fail parent on child failure or ignore terminal failures | ported (`audit::children_rules::a_failed_child_fails_its_parent_or_is_ignored`) |
| 282 | flow_cancel parent cancels direct running children when configured | ported (`audit::children_rules::cancelling_a_parent_cancels_its_children_and_records_them`) |
| 329 | flow_spawn_children is idempotent by group id and rejects conflicts | ported (`audit::children_rules::a_group_spawn_is_idempotent_and_refuses_a_different_group`; children in another order are the same group) |
| 371 | flow_spawn_children idempotency includes child max_active_ms | fixed (same test; the spawn hash left out child fields: G18) |
| 413 | flow_spawn_children remains idempotent after child progress | ported (same test) |
| 465 | flow_spawn_children rejects new groups on terminal parents | ported (`audit::children_rules::a_terminal_parent_spawns_no_new_group`) |
| 501 | child group resolution cancels other open child groups when parent closes | ported (`audit::children_rules::a_parent_that_closes_cancels_its_other_open_groups`) |
| 566 | flow_spawn_children rejects child partition overrides across Raft groups | ported (`audit::children_rules::a_child_outside_its_parent_s_slot_is_refused`; Elixir's text `...same shard`, the rule is the slot) |
| 599 | colocated child completion survives Ra shard restart without duplicate parent summary | ported (`audit::children_rules::a_resolved_group_survives_a_restart_without_counting_twice`; a reopen replays the node's log) |
| 657 | terminal parent cancellation cancels colocated children | ported (`audit::children_rules::cancelling_a_parent_cancels_its_children_and_records_them`) |
| 700 | flow_complete_many resolves colocated child groups | ported (`audit::children_joins::complete_many_resolves_a_group_of_its_children`) |
| 762 | Raft routing rejects child dependencies across independent groups | ported (`audit::children_rules::a_child_outside_its_parent_s_slot_is_refused`) |
| 804 | colocated nested child completion resolves parent and grandparent | ported (`audit::children_rules::a_nested_completion_resolves_the_parent_and_the_grandparent`) |
| 880 | resolved nonterminal child join schedules the parent for a due claim | ported (`audit::children_joins::a_resolved_join_makes_the_parent_due_in_its_next_state`) |
| 975 | wait any keeps a parent blocked until an unresolved sibling closes | ported (`audit::children_joins::wait_any_keeps_the_parent_until_a_child_succeeds`) |
| 1085 | resolved nonterminal child join is included in a cross-shard due scan | fixed (`audit::children_joins::a_joined_parent_is_found_by_a_claim_across_shards`; claim state `any` was read as a state name: G20) |
| 1178 | resolved failed child join schedules a nonterminal failure successor | ported (`audit::children_joins::a_join_s_terminal_outcome_is_not_due_and_a_nonterminal_one_is`) |
| 1188 | resolved successful child join leaves terminal success out of the due index | ported (same test) |
| 1192 | resolved failed child join leaves terminal failure out of the due index | ported (same test) |

## `flow_test/sections/flow_max_active_ms_times_out_flows.exs`

| Line | Test | Status |
|---|---|---|
| 6 | max_active_ms defaults to infinite and does not affect active flows when unset | ported (`audit::active_timeouts::a_flow_without_a_limit_never_times_out`) |
| 28 | max_active_ms moves overdue non-terminal flows to failed and starts retention | ported (`audit::active_timeouts::an_overdue_flow_fails_and_starts_its_retention`; the type's retention through the text form) |
| 87 | timeout cleanup also removes terminal flows already expired before the pass | ported (`audit::active_timeouts::one_cleanup_limit_covers_timeouts_and_removals`) |
| 144 | timeout cleanup applies one active candidate limit across shards | ported (same test) |
| 181 | timeout and terminal cleanup share one limit across shards | covered (`flow_cleanup::a_flow_past_its_active_limit_fails_and_cleanup_removes_expired_flows`, the shared limit and continuation) |
| 262 | a stale active candidate does not consume the terminal cleanup limit | internal: Elixir's after-plan hook racing a candidate |
| 351 | retention bounds shard-local cleanup commands globally | internal: Elixir's retention command key and byte budgets |
| 441 | terminal cleanup requires trusted backfill verification and the exact watermark | internal: Elixir's shared-ref backfill watermark |
| 526 | create max_active_ms overrides the type policy for one flow | ported (`audit::active_timeouts::a_create_limit_overrides_or_opts_out_of_the_type_s`) |
| 551 | create max_active_ms infinity opts one flow out of the type policy timeout | ported (same test) |
| 576 | claim_due fails a flow whose max active deadline has elapsed | fixed (`audit::active_timeouts::a_claim_fails_overdue_flows_and_takes_the_next_eligible_one`; G21) |
| 603 | claim_due keeps a batch of unexpired max active candidates eligible | ported (same test) |
| 637 | claim_due skips an expired candidate and claims the next eligible flow | fixed (same test; G21) |
| 676 | spawn rejects max-active child dependencies across independent groups | ported (`audit::active_timeout_children::a_refused_cross_slot_spawn_leaves_later_claims_alone`) |
| 724 | rejected cross-shard timeout dependencies do not starve an eligible claim | ported (same test) |
| 833 | claim_due applies an expired child to a same-shard parent in another partition | fixed (`audit::active_timeout_children::a_claim_that_meets_an_overdue_child_fails_its_parent_s_group`; G21; the child shares the parent's partition, as children share their parent's slot here) |
| 898 | complete fails a running flow whose max active deadline has elapsed | fixed (`audit::active_timeouts::a_completion_past_the_limit_fails_the_flow`; G21) |
| 933 | complete enforces max_active_ms for a colocated child and parent | fixed (`audit::active_timeout_children::a_late_child_completion_fails_its_parent_s_group`; G21) |
| 1004 | timeout cleanup reloads lineage records changed earlier in the same batch | ported (`audit::active_timeout_children::a_parent_and_child_timing_out_together_agree`) |
| 1062 | timeout cleanup enforces max_active_ms for hibernated flows | internal: Elixir hibernates active Flows; the node keeps live Flows in memory |
| 1133 | timeout cleanup fails closed when a hibernated flow reverse index is missing | internal: Elixir's hibernated reverse index |
| 1182 | timeout cleanup propagates a child failure to a colocated parent | ported (`audit::active_timeout_children::a_cleanup_timeout_of_a_child_fails_its_parent_s_group`) |
| 1244 | max active deadlines are projected into a bounded hot index | internal: Elixir's bounded hot deadline index |

## `flow_codec_test.exs`

| Line | Test | Status |
|---|---|---|
| 11 | record codec round trips small and nil fields | internal: Elixir's record, history and term codecs (the node's own codecs are tested in `wf-node` image and log tests) |
| 25 | record codec round trips fields that require multibyte length headers | internal: Elixir's record, history and term codecs (the node's own codecs are tested in `wf-node` image and log tests) |
| 40 | batch record decoding preserves order and matches single-record decoding | internal: Elixir's record, history and term codecs (the node's own codecs are tested in `wf-node` image and log tests) |
| 56 | batch record decoding rejects malformed input atomically and enforces its page bound | internal: Elixir's record, history and term codecs (the node's own codecs are tested in `wf-node` image and log tests) |
| 73 | record codec round trips private governance reservation identity | internal: Elixir's record, history and term codecs (the node's own codecs are tested in `wf-node` image and log tests) |
| 91 | record codec round trips sealed system metadata without exposing it | internal: Elixir's record, history and term codecs (the node's own codecs are tested in `wf-node` image and log tests) |
| 109 | record codec round trips private schedule metadata without exposing it | internal: Elixir's record, history and term codecs (the node's own codecs are tested in `wf-node` image and log tests) |
| 130 | private schedule metadata preserves opaque target type bytes | internal: Elixir's record, history and term codecs (the node's own codecs are tested in `wf-node` image and log tests) |
| 146 | empty system metadata keeps dedicated record bytes unchanged | internal: Elixir's record, history and term codecs (the node's own codecs are tested in `wf-node` image and log tests) |
| 153 | record codec rejects governance metadata outside the current exact shape | internal: Elixir's record, history and term codecs (the node's own codecs are tested in `wf-node` image and log tests) |
| 185 | record decoders reject semantically invalid required fields | internal: Elixir's record, history and term codecs (the node's own codecs are tested in `wf-node` image and log tests) |
| 210 | record decoders reject malformed reserved sidecar fields | internal: Elixir's record, history and term codecs (the node's own codecs are tested in `wf-node` image and log tests) |
| 245 | record encoders reject invalid query metadata instead of dropping it | internal: Elixir's record, history and term codecs (the node's own codecs are tested in `wf-node` image and log tests) |
| 259 | record codec omits redundant immutable defaults from every state version | internal: Elixir's record, history and term codecs (the node's own codecs are tested in `wf-node` image and log tests) |
| 291 | record meta codec matches full record projection | internal: Elixir's record, history and term codecs (the node's own codecs are tested in `wf-node` image and log tests) |
| 336 | terminal after noop batch NIF detects records without terminal side effects | internal: Elixir's record, history and term codecs (the node's own codecs are tested in `wf-node` image and log tests) |
| 357 | history codec keeps terminal metadata and refs | internal: Elixir's record, history and term codecs (the node's own codecs are tested in `wf-node` image and log tests) |
| 380 | history codec stores per-event data without repeated immutable flow metadata | internal: Elixir's record, history and term codecs (the node's own codecs are tested in `wf-node` image and log tests) |
| 424 | history codec round trips fields that require multibyte length headers | internal: Elixir's record, history and term codecs (the node's own codecs are tested in `wf-node` image and log tests) |
| 442 | history metadata normalization ignores unsupported compound values | internal: Elixir's record, history and term codecs (the node's own codecs are tested in `wf-node` image and log tests) |
| 451 | value codec stores normal binaries raw and escapes magic-prefixed binaries | covered (`wf-application` `value_codec::tests::every_value_reads_back_as_sent` and `plain_binaries_are_stored_as_they_are`: plain binaries stay raw, marker-prefixed ones are escaped and read back as sent) |
| 469 | typed values reject non-canonical external terms without deserializing them | internal: Elixir's record, history and term codecs (the node's own codecs are tested in `wf-node` image and log tests) |
| 483 | child group decoding rejects the unsupported external-term format | internal: Elixir's record, history and term codecs (the node's own codecs are tested in `wf-node` image and log tests) |

## `flow/policy_command_test.exs`

| Line | Test | Status |
|---|---|---|
| 6 | ordinary KV commands bypass policy stamping unchanged | internal: Elixir's policy stamping, fences, compact references and stored policy envelopes |
| 14 | signal transitions are policy-sensitive commands | internal: Elixir's policy stamping, fences, compact references and stored policy envelopes |
| 23 | ordinary KV batches return the original list without consulting context | internal: Elixir's policy stamping, fences, compact references and stored policy envelopes |
| 34 | ordered batches stamp later commands against an earlier Flow target | internal: Elixir's policy stamping, fences, compact references and stored policy envelopes |
| 77 | an explicit type overrides an earlier target for the same batch key | internal: Elixir's policy stamping, fences, compact references and stored policy envelopes |
| 110 | mixed policy batches preserve zero-arity opaque commands | internal: Elixir's policy stamping, fences, compact references and stored policy envelopes |
| 132 | malformed policy-sensitive commands fail before policy reads | internal: Elixir's policy stamping, fences, compact references and stored policy envelopes |
| 140 | malformed keyed command batches return errors instead of raising | internal: Elixir's policy stamping, fences, compact references and stored policy envelopes |
| 148 | existing-flow policy stamping fails closed while the state shard is unavailable | internal: Elixir's policy stamping, fences, compact references and stored policy envelopes |
| 170 | existing hot flows are stamped without a shard process round trip | internal: Elixir's policy stamping, fences, compact references and stored policy envelopes |
| 223 | single commands fence their compact reference with the exact coordinator policy | internal: Elixir's policy stamping, fences, compact references and stored policy envelopes |
| 260 | policy-sensitive commands carry a fixed-size reference and one exact fence | internal: Elixir's policy stamping, fences, compact references and stored policy envelopes |
| 301 | existing-flow stamps fence the observed type and incarnation | internal: Elixir's policy stamping, fences, compact references and stored policy envelopes |
| 356 | policy and migration codecs expose one canonical beta wire shape | internal: Elixir's policy stamping, fences, compact references and stored policy envelopes |
| 388 | outer Flow batches replicate compact references instead of repeated policies | internal: Elixir's policy stamping, fences, compact references and stored policy envelopes |
| 434 | obsolete cross-shard envelopes bypass policy traversal unchanged | internal: Elixir's policy stamping, fences, compact references and stored policy envelopes |
| 442 | nested batches store each policy reference once | internal: Elixir's policy stamping, fences, compact references and stored policy envelopes |
| 489 | policy snapshot size has a deterministic inclusive boundary | ported (`audit::policy_commands::a_policy_past_the_size_limit_is_refused_and_one_under_it_is_kept`; the bound is on the node's own encoding) |
| 516 | oversized, compressed, and trailing stored policy envelopes are rejected before decode | internal: Elixir's policy stamping, fences, compact references and stored policy envelopes |
| 539 | policy generations stop at the exact migration score boundary | internal: Elixir's policy stamping, fences, compact references and stored policy envelopes |
| 557 | multi-type commands enforce one total snapshot bundle limit | internal: Elixir's policy stamping, fences, compact references and stored policy envelopes |
| 626 | command tag dispatch does not allocate tag strings | internal: Elixir's policy stamping, fences, compact references and stored policy envelopes |
| 634 | hot policy stamping does not call the shard process | internal: Elixir's policy stamping, fences, compact references and stored policy envelopes |

## `flow_test/sections/flow_spawn_children_wait_any_resolves_on_first_successful_child_across_s.exs`

| Line | Test | Status |
|---|---|---|
| 8 | flow_spawn_children wait any resolves on first successful child in one Raft group | ported (`audit::wait_any::wait_any_resolves_on_the_first_success_and_cancels_the_rest`) |
| 60 | flow_spawn_children wait any resolves failure when every local child fails | ported (`audit::wait_any::wait_any_fails_when_every_child_fails`) |
| 124 | flow_fail_many fail_parent policy closes parent and cancels local siblings | ported (`audit::wait_any::a_batch_failure_that_fails_the_parent_cancels_its_siblings`) |
| 190 | flow_create_many spans shards and rolls back failing shard group | ported (`audit::wait_any::a_create_batch_refuses_a_partition_s_items_together`; the node's all-or-none unit is the partition, Elixir's the shard a client cannot see) |
| 234 | flow_create emits telemetry without automatic worker pubsub wakeups | internal: Elixir's telemetry and pubsub |
| 267 | flow APIs reject malformed inputs before raft apply | fixed (`audit::wait_any::malformed_creates_are_refused_with_elixir_s_texts`, `..._claims_...`, `..._mutations_and_reads_...`, `..._transitions_failures_and_cancels_...` and `value_reference_inputs_are_refused_naming_the_value_to_send`; G22; its keyword-list and key-size cases are its own API's) |
| 404 | flow_claim_due atomically leases due flows and removes them from due set | ported (`audit::claim_reads::a_claim_leases_due_flows_once`) |
| 441 | flow_claim_due skips Raft write when native due index proves selected partition is empty | internal: counts Elixir's Raft writes for an empty claim |
| 487 | flow_claim_due empty precheck does not drop work due near unstamped apply time | internal: Elixir's unstamped apply time |
| 522 | all-partition claims avoid Raft writes for an empty type without hiding newly due work | ported (`audit::claim_reads::claims_across_partitions_find_new_work_and_nothing_early`; the write count is Elixir's) |
| 567 | all-partition empty precheck respects future deadlines and encoded type boundaries | ported (same test) |
| 602 | all-partition empty precheck falls back when its bounded catalog page is full | ported (same test; the catalog page is Elixir's) |
| 648 | all-partition empty precheck does not hide hibernated work | internal: Elixir hibernates active Flows |
| 690 | flow_claim_due skips Raft writes when all selected partition keys are empty | internal: counts Elixir's Raft writes for empty partitions |
| 720 | flow_claim_due leases large batches without duplicates and drains due members | ported (`audit::claim_reads::a_claim_leases_due_flows_once`) |
| 760 | partition_key keeps related flow keys on one shard and can spread partitions | internal: Elixir's key layout |
| 780 | flow lifecycle maintains state, inflight, and worker indexes | internal: Elixir's index tables (the lifecycle itself: the claim, retry and complete tests) |
| 865 | flow_list, flow_info, and flow_stuck read lifecycle indexes | ported (`audit::claim_reads::lifecycle_reads_list_count_and_find_stuck_flows`; FLOW.LIST, FLOW.TERMINALS and FLOW.STUCK are retired, read as the SDK's FLOW.QUERY text) |
| 916 | flow_info counts pending terminal records before LMDB writer flush | ported (same test) |
| 967 | flow_info does not write zero LMDB terminal counters for active-only types | internal: Elixir's LMDB terminal counters |
| 1004 | flow_info does not build empty terminal score indexes for active-only types | internal: Elixir's terminal score indexes |

## `flow_test/sections/flow_history_supports_range_reverse_event_worker_filters.exs`

| Line | Test | Status |
|---|---|---|
| 8 | flow_history supports range reverse event and worker filters | ported (`audit::history_filters::history_filters_by_event_range_time_order_event_worker_and_version`) |
| 125 | flow_history filtered cold query finds recent tail events beyond oldest scan window | ported (`audit::history_filters::version_windows_return_their_events_and_the_latest_page`; scan windows are Elixir's storage) |
| 173 | flow_history filtered cold query returns latest matching page | ported (same test, the latest page) |
| 224 | flow_history filtered cold query keeps old head window before filtering | ported (same test) |
| 287 | flow_history filtered cold query finds retained middle events beyond sampled edges | ported (same test) |
| 337 | flow_terminals and flow_failures list terminal records by state and time range | ported (`audit::history_filters::terminal_and_failure_lists_filter_by_state_and_time`; FLOW.TERMINALS is retired, read as the SDK's FLOW.QUERY text) |
| 431 | flow_terminals returns completed failed and cancelled records with the same timestamp | ported (same test, three Flows finished at one time) |
| 478 | cold terminal query seeks to filtered time window instead of sampling prefix head | internal: Elixir's LMDB seek for cold terminal rows |
| 538 | flow_history event ids stay monotonic when claim time is behind record time | fixed (`audit::history_filters::history_keeps_its_cap_and_its_event_ids_rise`; G23) |
| 568 | flow_history falls back to bounded history key scan when Flow index misses | internal: Elixir's history key scan fallback |
| 617 | flow history hot max keeps only latest configured hot events | internal: Elixir's hot and cold history tiers |
| 672 | flow history hot-only count returns latest events when hot window is larger than total | internal: Elixir's hot-only reads |
| 710 | flow history max events hard-caps stored history records | ported (`audit::history_filters::history_keeps_its_cap_and_its_event_ids_rise`) |
| 771 | flow history max events defaults to 100k and rejects invalid caps | ported (same test) |
| 791 | flow history LMDB filtered scans stay bounded to requested history count | internal: Elixir's LMDB scan bound |
| 801 | flow history hard default is clamped by configured maximum | internal: Elixir's configured history defaults |
| 818 | flow history configured maximum cannot exceed hard cap | ported (same test; the node's maximum is the hard cap, 1000000) |
| 828 | flow history uses configured default hot max when omitted | internal: Elixir's configured hot default |
| 859 | flow history default hot max keeps no events hot | internal: Elixir's configured hot default |
| 875 | flow history hot max accepts zero | ported (same test) |

## `flow_test/sections/flow_create_stores_debug_lineage_metadata_indexes_it.exs`

| Line | Test | Status |
|---|---|---|
| 8 | flow_create stores debug lineage metadata and indexes it | ported (`audit::lineage::a_flow_keeps_its_lineage_and_lineage_queries_find_it`; its index tables are Elixir's) |
| 64 | flow_create stores default root without indexing one unique root per flow | ported (same test) |
| 82 | flow_by_parent root and correlation query lineage indexes | ported (`audit::lineage::lineage_queries_take_windows_states_order_and_counts`; its terminal-only query as a state, since the SDK refuses terminal_only with a lineage query) |
| 200 | lineage before_id cursor requires an explicit reverse timestamp boundary | internal: Elixir's `before_id` lineage cursor; the SDK's FLOW.QUERY text has none |
| 226 | lineage before_id cursor paginates equal timestamps without duplicates | internal: same |
| 259 | cold lineage query seeks to filtered time window instead of sampling prefix head | internal: Elixir's LMDB scan limit and cold projection (the SDK refuses include_cold and consistent_projection) |
| 334 | reverse cold lineage query samples from the newest side of a filtered window | internal: same |
| 396 | flow_create_many creates one-partition batch atomically | fixed (G2) |
| 428 | flow write APIs return ok and reject return option | fixed (`audit::lineage::batch_writes_answer_ok` and `...::batch_commands_refuse_other_return_modes`; G29) |
| 495 | flow_create_many lets item attrs override common attrs | fixed (G2) |
| 524 | flow_create_many auto-partitions missing partition and rolls back duplicate batches | fixed (G2) |
| 566 | flow_create_many independent keeps successful items when one create fails | fixed (G2) |
| 592 | flow_create_many independent auto-partitions without client-side grouping | ported (`audit::lineage::an_independent_batch_without_partitions_spreads_and_stays_claimable`) |
| 624 | flow_create_many independent auto-partitioned flows are claimable by partition keys | ported (same test) |
| 668 | flow_claim_due partition_keys tries later shards when an earlier stale candidate claims nothing | internal: Elixir's stale native index member and claim cursor table |
| 755 | flow_create_many idempotent retry returns existing records without duplicate writes | fixed (G2) |
| 794 | flow_create_many idempotency conflict rolls back same shard group | fixed (G2) |
| 824 | flow_spawn_children wait none creates full child flows and advances parent | ported (`audit::spawn_waits::a_group_waiting_for_none_advances_its_parent_at_once`) |
| 864 | flow_spawn_children wait all advances parent only after direct children finish | ported (`audit::spawn_waits::a_group_waiting_for_all_advances_after_every_child`; its lane sequences are Elixir's) |

## `flow_test/sections/flow_claim_due_automatically_reclaims_expired_leases_ratio.exs`

| Line | Test | Status |
|---|---|---|
| 8 | flow_claim_due automatically reclaims expired leases by ratio | fixed (`audit::reclaim_batches::expired_leases_are_reclaimed_by_ratio_off_or_after_ready_work`; G24) |
| 49 | flow_claim_due can disable automatic expired lease reclaim | ported (same test) |
| 79 | flow_claim_due limit one prefers ready queued work before expired lease reclaim | ported (same test) |
| 119 | expired running lease reclaim is partition scoped | ported (`audit::reclaim_batches::a_running_claim_reclaims_only_its_partition`; the stuck list as the SDK's FLOW.QUERY text) |
| 199 | flow_transition atomically moves state, due index, and history | ported (`audit::reclaim_batches::a_transition_moves_state_due_time_and_history_but_never_into_running`) |
| 250 | flow_transition rejects direct moves into running state | ported (same test) |
| 271 | flow_transition_many atomically moves one-partition batch | ported (`audit::batch_moves::a_transition_batch_moves_a_partition_together_or_not_at_all`) |
| 325 | flow_transition_many rejects direct moves into running state | ported (same test) |
| 359 | flow_transition_many shared payload keeps per-flow refs and values | ported (`audit::batch_moves::a_shared_batch_payload_gives_each_flow_its_own_reference`) |
| 414 | flow_transition_many shared payload is encoded once in the replicated command | ported (`audit::batch_moves::a_batch_s_shared_payload_is_logged_once`: the node's log grows by less than 20 payloads, as Elixir's Raft log; P1 closed) |
| 453 | independent flow_transition_many shared payload is encoded once per shard | ported (`audit::batch_moves::an_independent_batch_s_shared_payload_is_logged_once_per_shard`) |
| 494 | flow_transition_many rolls back when any item fails guard | ported (`audit::batch_moves::a_transition_batch_moves_a_partition_together_or_not_at_all`) |
| 545 | flow_transition_many independent keeps successful items when one item fails | ported (`audit::batch_moves::an_independent_transition_batch_keeps_its_successes`) |
| 577 | flow transition pipeline batch preserves duplicate key ordering | covered (`audit::records_and_claims::each_command_of_an_independent_batch_answers_for_itself`, two transitions in order) |
| 601 | flow_transition_many spans shards and rolls back failing shard group | ported (`audit::batch_moves::a_transition_batch_moves_a_partition_together_or_not_at_all`; all-or-none per partition, Elixir's unit is the shard) |
| 655 | flow many commands route auto-partition records by their real state key | ported (`audit::batch_moves::items_without_a_partition_go_to_their_own_auto_partition`) |
| 758 | flow_complete_many atomically completes one-partition batch | ported (`audit::batch_moves::a_completion_batch_finishes_a_partition_together_or_not_at_all`) |
| 807 | flow_complete_many rolls back when any item fails guard | ported (same test) |
| 864 | flow_complete_many spans shards and rolls back failing shard group | ported (same test; per partition) |

## `flow_test/sections/claim_due_multi_state_claims_earliest_due_job_instead_first_listed_state.exs`

| Line | Test | Status |
|---|---|---|
| 8 | claim_due multi-state claims earliest due job instead of first listed state | ported (`audit::multi_state_claims::a_claim_over_several_states_takes_the_earliest_due`) |
| 46 | pipeline_claim_due_batch groups interleaved independent partitions | ported (`audit::multi_state_claims::claims_per_partition_take_one_each_without_overclaiming`; pipelined claims are answered one by one) |
| 99 | pipeline_claim_due_batch batches distinct partition claims without overclaiming | ported (same test) |
| 167 | pipeline_claim_due_batch singleton partition list claims across shards | ported (`audit::multi_state_claims::a_claim_spans_listed_auto_and_any_partitions`) |
| 205 | pipeline_claim_due_batch singleton auto partition scans across shards | ported (same test) |
| 243 | pipeline_claim_due_batch singleton any partition scans across shards | ported (same test) |
| 280 | pipeline_claim_due_batch accepts omitted NOW option | ported (`audit::multi_state_claims::a_claim_without_a_clock_takes_work_due_in_the_past`) |
| 303 | flow_claim_due BLOCK waits without polling and wakes after due create | covered (`blocking::a_blocking_claim_wakes_for_a_create`) |
| 343 | flow_claim_due BLOCK re-registers after a spurious wake loses the claim | internal: Elixir's waiter registry (the node's waits use an epoch against lost wakeups, ADR-013) |
| 389 | flow_claim_due BLOCK wakes when due create uses default state | ported (`audit::multi_state_claims::a_blocking_claim_wakes_for_a_create_in_the_default_state`) |
| 428 | flow_claim_due BLOCK uses claim limit as waiter credit capacity | ported (`audit::multi_state_claims::one_waking_claim_takes_up_to_its_limit_and_the_others_keep_waiting`) |
| 482 | flow_claim_due BLOCK times out with an empty claim | covered (`blocking::a_blocking_claim_returns_nothing_at_its_deadline`) |
| 498 | flow_claim_due BLOCK is not consumed by retry policy backoff wake | ported (`audit::multi_state_claims::a_blocking_claim_wakes_for_a_retry_due_after_its_backoff`) |
| 563 | flow_claim_due BLOCK wakes for retry scheduled before waiter registers | ported (same test) |
| 623 | pipeline_claim_due_batch preserves sequential reclaim preference | internal: Elixir's pipeline batching reclaims before ready work, unlike its single limit-one claim (`flow_claim_due limit one prefers ready queued work before expired lease reclaim`); the node answers each pipelined claim as a single one |
| 680 | pipeline_read_batch hydrates Flow GET payloads with per-command caps | covered (`audit::records_and_claims::a_read_returns_the_payload_only_when_asked_and_within_its_cap`) |
| 718 | flow_create idempotent retry returns matching existing record and rejects conflicts | ported (`audit::multi_state_claims::an_idempotent_create_answers_the_existing_flow_or_a_conflict`) |
| 758 | flow_create idempotent retry matches large blob-backed payloads | ported (same test) |
| 806 | flow due index stays derived and does not persist per-flow zset members | internal: Elixir's due index storage |

## `flow/workflow_sdk_test.exs`

| Line | Test | Status |
|---|---|---|
| 188 | create derives type, state and partition key from attrs | internal: Elixir's in-process workflow DSL tested against a stub store (a client library; the node serves the commands it sends, tested per command) |
| 208 | derived partition keys cannot collide through component delimiters | internal: Elixir's in-process workflow DSL tested against a stub store (a client library; the node serves the commands it sends, tested per command) |
| 226 | create_many groups by shard in core by passing per-item partition keys | internal: Elixir's in-process workflow DSL tested against a stub store (a client library; the node serves the commands it sends, tested per command) |
| 244 | workflow commands cannot override the declared flow type | internal: Elixir's in-process workflow DSL tested against a stub store (a client library; the node serves the commands it sends, tested per command) |
| 270 | partition builders reject non-scalar values without raising | internal: Elixir's in-process workflow DSL tested against a stub store (a client library; the node serves the commands it sends, tested per command) |
| 281 | child builds child specs with workflow defaults | internal: Elixir's in-process workflow DSL tested against a stub store (a client library; the node serves the commands it sends, tested per command) |
| 297 | fanout wraps flow_spawn_children with parent guard defaults and aliases | internal: Elixir's in-process workflow DSL tested against a stub store (a client library; the node serves the commands it sends, tested per command) |
| 329 | children and waiting_children query by parent with partition inherited from job | internal: Elixir's in-process workflow DSL tested against a stub store (a client library; the node serves the commands it sends, tested per command) |
| 350 | claim_due applies state defaults and wraps returned records as jobs | internal: Elixir's in-process workflow DSL tested against a stub store (a client library; the node serves the commands it sends, tested per command) |
| 367 | ok follows on_ok transition and carries lease/fencing guards | internal: Elixir's in-process workflow DSL tested against a stub store (a client library; the node serves the commands it sends, tested per command) |
| 386 | ok can complete terminal states | internal: Elixir's in-process workflow DSL tested against a stub store (a client library; the node serves the commands it sends, tested per command) |
| 404 | error applies state retry policy and exhausted target | internal: Elixir's in-process workflow DSL tested against a stub store (a client library; the node serves the commands it sends, tested per command) |
| 425 | install_policy writes DSL retry policy into embedded API | internal: Elixir's in-process workflow DSL tested against a stub store (a client library; the node serves the commands it sends, tested per command) |
| 445 | install_policy writes each declared state execution mode | internal: Elixir's in-process workflow DSL tested against a stub store (a client library; the node serves the commands it sends, tested per command) |
| 461 | install_policy can explicitly patch an existing policy | internal: Elixir's in-process workflow DSL tested against a stub store (a client library; the node serves the commands it sends, tested per command) |
| 470 | worker polls claim_due and applies ok result | internal: Elixir's in-process workflow DSL tested against a stub store (a client library; the node serves the commands it sends, tested per command) |
| 497 | run_once and handle convert handler return values to ok or error commands | internal: Elixir's in-process workflow DSL tested against a stub store (a client library; the node serves the commands it sends, tested per command) |
| 531 | handle does not convert storage mutation failures into a second command | internal: Elixir's in-process workflow DSL tested against a stub store (a client library; the node serves the commands it sends, tested per command) |
| 554 | reclaim_once wraps reclaimed records as jobs | internal: Elixir's in-process workflow DSL tested against a stub store (a client library; the node serves the commands it sends, tested per command) |

## `flow_value_payload_test.exs`

| Line | Test | Status |
|---|---|---|
| 19 | create stores a full payload value and claim/get hydrate it from internal storage | ported |
| 55 | transition can replace payload and retry error preserves current payload | fixed (G5, value codec) |
| 124 | complete and fail store result/error values without requiring public refs | fixed (G5, value codec) |
| 182 | terminal retention does not materialize existing generated payload value refs | internal: Elixir copies no generated ref at terminal time; its read after cleanup contradicts the cleanup tests |
| 223 | value_mget can omit values larger than max_bytes without decoding them | fixed (G5, value codec) |
| 240 | shared value TTL uses command time when now_ms is omitted | ported |
| 247 | shared value expiry stays in the exact integer domain | ported (wording; an expiry past 2^53 - 1 is no limit with u64 times) |
| 260 | value_mget returns hot values and leaves ordinary missing refs as nil | ported |
| 269 | cancel terminal retention does not materialize existing generated payload value refs | internal: as line 182 |
| 300 | cancel rejects public reason_ref input without touching external value | ported (refused as an unknown option) |
| 331 | cancel stores inline reason payload as an owned terminal value | fixed (G5, value codec) |
| 385 | retention cleanup removes expired terminal state, history, and owned values | fixed (G5, value codec) |
| 441 | retention cleanup returns an exact continuation without a final empty pass | fixed (G8) |
| 523 | retention sweeper runs cleanup through Flow command path | covered: `retention::a_completed_flow_is_removed_after_retention` |
| 610 | rewind from terminal back to active clears value ref expiration | ported |
| 675 | batch APIs also persist full value fields | fixed (G2, G3, G5) |
| 787 | history only hydrates stored values when values option is requested | fixed (G5, value codec) |

## `flow_test/sections/flow_native_due_index_mirrors_create_claim_due.exs`

| Line | Test | Status |
|---|---|---|
| 8 | Flow native due index mirrors create and claim_due | ported (`audit::partition_scopes::a_partition_scopes_claims_reads_completions_and_history`; its index tables are Elixir's) |
| 117 | FLUSHDB clears native Flow secondary indexes after durable deletes | internal: FLUSHDB (KV) and Elixir's native index tables |
| 166 | flow_claim_due validates record due time when native due score is stale | internal: Elixir's stale native due scores |
| 209 | flow_claim_due keeps metadata-indexed flows claimable through generic fallback | internal: Elixir's generic claim fallback |
| 243 | flow_claim_due restores native overfetch beyond requested limit | internal: Elixir's native overfetch |
| 282 | partition_key scopes claim, complete, retry, get, and history | ported (`audit::partition_scopes::a_partition_scopes_claims_reads_completions_and_history`) |
| 344 | flow_claim_due only scans the selected partition | ported (`audit::partition_scopes::claims_take_one_partition_listed_ones_or_every_auto_bucket`) |
| 398 | flow_claim_due can scan selected partition_keys in one call | ported (same test) |
| 452 | flow_create without partition auto-spreads and default claim_due fetches across buckets | ported (same test) |
| 510 | flow_claim_due can scan any partition and selected states | ported (`audit::partition_scopes::any_partition_and_unnamed_states_take_every_due_flow`) |
| 570 | flow_claim_due omitted state claims any due state | ported (same test) |
| 595 | flow_claim_due any partition drains higher priority across shards first | fixed (`audit::partition_scopes::any_partition_claims_take_higher_priority_first_and_share_shards`; G25) |
| 647 | flow_claim_due any partition rotates start shard per type | fixed (same test; G25) |
| 706 | flow_claim_due any partition spreads small limits across shards under skew | fixed (same test; G25) |
| 756 | flow_claim_due skips stale due index members without starving live work | internal: Elixir's stale due index members |
| 779 | flow_claim_due single-key native scan continues after stale candidate batch | internal: Elixir's native scan batches |
| 820 | flow_claim_due multi-key native scan continues after stale candidate batch | internal: Elixir's native scan batches |

## `flow_user_value_atoms_test.exs`

| Line | Test | Status |
|---|---|---|
| 11 | create rejects payloads with atom keys or atom values | internal: the protocol carries no atoms, so a client cannot send one |
| 33 | create accepts payloads whose only atoms are true, false and nil | ported (`audit::plain_values::booleans_and_nil_read_back_from_a_payload`) |
| 59 | create_many rejects an item payload with atoms before writing any item | internal: the protocol carries no atoms, so a client cannot send one |
| 77 | complete and fail reject atoms in result and error values | internal: the protocol carries no atoms, so a client cannot send one |
| 115 | value_put rejects values containing atoms | internal: the protocol carries no atoms, so a client cannot send one |
| 123 | signal rejects atoms in named values before recording the signal | internal: the protocol carries no atoms, so a client cannot send one |
| 141 | complete_many rejects atoms in an atom-keyed map item result | internal: the protocol carries no atoms, so a client cannot send one |
| 163 | complete_many rejects atoms in a string-keyed map item result | internal: the protocol carries no atoms, so a client cannot send one |
| 185 | create_many rejects atoms in a tagged tuple item payload | internal: the protocol carries no atoms, so a client cannot send one |
| 213 | transition_many rejects atoms in item values | internal: the protocol carries no atoms, so a client cannot send one |
| 229 | retry_many rejects atoms in an item error | internal: the protocol carries no atoms, so a client cannot send one |
| 252 | fail_many rejects atoms in the batch error | internal: the protocol carries no atoms, so a client cannot send one |
| 274 | cancel rejects atoms in the reason | internal: the protocol carries no atoms, so a client cannot send one |
| 289 | instance cancel rejects atoms in the reason | internal: the protocol carries no atoms, so a client cannot send one |
| 304 | cancel_many rejects atoms in an item reason | internal: the protocol carries no atoms, so a client cannot send one |
| 318 | batch, signal, value and cancel paths accept string keys with true, false and nil | ported (`audit::plain_values::booleans_and_nil_pass_batches_signals_values_and_cancels`) |

## `flow_test/sections/flow_fail_many_atomically_fails_one_partition_batch.exs`

| Line | Test | Status |
|---|---|---|
| 8 | flow_fail_many atomically fails one-partition batch | ported (`audit::terminal_batches::a_failure_batch_fails_a_partition_together_or_not_at_all`) |
| 52 | flow_fail_many rolls back when any item fails guard | fixed (same test; G26: its stale item sorts first) |
| 96 | flow_retry_many spans shards and rolls back failing shard group | fixed (`audit::terminal_batches::a_mixed_batch_decides_each_partition_together`; G27: all-or-none per partition, Elixir's unit is the shard) |
| 144 | flow_retry_many terminal exhaustion updates colocated parent child group | ported (`audit::transition_guards::a_batch_retry_that_exhausts_settles_the_parent_group`) |
| 198 | flow_fail_many spans shards and rolls back failing shard group | fixed (same mixed test; G27) |
| 245 | flow_cancel_many atomically cancels one-partition queued batch | ported (`audit::terminal_batches::a_cancel_batch_cancels_a_partition_together_or_not_at_all`) |
| 279 | flow_cancel_many rolls back when any item fails guard | ported (same test) |
| 310 | terminal many independent keeps successful items when one item fails | ported (`audit::terminal_batches::independent_terminal_batches_keep_their_successes`) |
| 468 | terminal many independent does not pre-read records for cross-shard planning | internal: Elixir's pre-read hook (the independent replies are ported in the test above) |
| 518 | terminal local-only mixed complete_many skips cross-shard pre-read | ported (`audit::terminal_batches::a_mixed_batch_that_succeeds_finishes_every_partition`; its pre-read hook is Elixir's) |
| 573 | flow_cancel_many spans shards and rolls back failing shard group | fixed (same mixed test; G27) |
| 612 | flow_transition enforces expected state and running lease guard | ported (`audit::transition_guards::a_transition_checks_the_state_it_leaves_and_a_running_lease`) |
| 661 | flow_transition rejects terminal states so terminal hooks stay centralized | ported (`audit::transition_guards::a_transition_never_enters_a_terminal_state`) |
| 708 | flow_transition rolls back index changes when derived keys are invalid | ported (`audit::transition_guards::a_transition_refuses_a_state_over_64_bytes_and_changes_nothing`; its uncapped internal transition is Elixir's) |
| 746 | flow_fail and flow_cancel write terminal states and remove due work | ported (`audit::transition_guards::fail_and_cancel_finish_a_flow_and_drop_its_due_work`) |
| 817 | flow_history returns transition events | ported (`audit::partition_scopes::a_partition_scopes_claims_reads_completions_and_history`; its ordered-index and stream tables are Elixir's) |

## `flow_test/sections/flow_claim_due_drains_higher_priorities_before_lower_priorities_default.exs`

| Line | Test | Status |
|---|---|---|
| 8 | flow_claim_due drains higher priorities before lower priorities by default | fixed (`audit::priority_retries::claims_take_higher_priorities_first_or_one_named_band`; G30, a G25 regression) |
| 47 | flow_claim_due priority option targets one priority band | ported (same test) |
| 88 | flow_complete enforces lease token guard and writes terminal state | ported (`audit::priority_retries::a_completion_checks_its_lease_and_finishes_the_flow`) |
| 128 | terminal flows reject normal transition and cancel | ported (`audit::priority_retries::a_finished_flow_refuses_transitions_and_cancels`) |
| 163 | flow_retry clears lease and reschedules flow | ported (`audit::priority_retries::a_retry_clears_the_lease_and_reschedules`) |
| 211 | flow_claim_due promotes hibernated cold due flow | ported (`audit::priority_retries::a_flow_due_far_ahead_is_claimed_when_due` and `...::flows_due_far_ahead_in_auto_buckets_are_claimed_by_their_keys`; its LMDB parking is Elixir's) |
| 485 | blocking claim_due schedules wake from cold due rows | internal: Elixir's cold due rows and claim waiter schedule (a blocking claim woken when a Flow falls due: `blocking::a_blocking_claim_wakes_when_a_scheduled_flow_falls_due`) |
| 555 | hibernation schedules due wake for existing claim waiter | internal: Elixir's hibernation waiter schedule (same node test) |
| 588 | flow_retry returns to claimed run_state with computed backoff | ported (`audit::priority_retries::a_retry_policy_backs_off_into_the_claimed_state`) |
| 661 | flow_retry exhausts to configured active state | ported (`audit::priority_retries::a_retry_that_exhausts_moves_to_its_active_or_terminal_state`) |
| 706 | flow_retry terminal exhaustion keeps stable audit metadata | ported (same test) |
| 748 | flow_retry terminal exhaustion updates colocated parent child group | ported (`audit::priority_retries::a_retry_that_exhausts_settles_the_parent_group`) |
| 795 | flow_retry rejects invalid retry policy | ported (`audit::priority_retries::a_retry_refuses_an_invalid_policy`) |

## `flow_state_meta_test.exs`

| Line | Test | Status |
|---|---|---|
| 36 | state_meta stores durable per-state metadata and survives later states | ported (`audit::state_meta::state_metadata_is_kept_per_state_across_states_and_restarts`; its codec round trip as a restart) |
| 88 | claim preserves separator-bearing type and state index components | ported (`audit::state_meta::a_claim_keeps_type_and_state_names_holding_separators`) |
| 119 | state_meta version is queryable only when policy indexes that metadata key | ported (`audit::state_meta::searches_find_state_metadata_before_and_after_the_index_policy`) |
| 180 | state metadata value discovery returns bounded typed counts from its index | internal: Elixir's `ReadAPI.state_meta_values` has no command, and the SDK has none |
| 210 | indexed state_meta policy backfills existing flow records | ported (same search test; its LMDB rows are Elixir's) |
| 273 | changing or removing indexed state_meta policy deletes stale LMDB query rows | fixed (`audit::state_meta::the_indexed_key_follows_the_policy`; G31; its LMDB rows as the record's key and searches) |
| 315 | indexed state_meta can query terminal state metadata | ported (same search test) |
| 362 | retention cleanup deletes indexed state_meta query rows from LMDB | ported (`audit::state_meta::retention_cleanup_removes_a_finished_flow_from_searches`; its LMDB rows as searches) |
| 438 | state_meta and indexed_state_meta stay bounded | ported (`audit::state_meta::state_metadata_and_its_index_stay_bounded`) |
| 455 | rejects a state_meta merge that would overflow an existing state entry | ported (same test) |
| 495 | explicit null state_meta values survive the durable codec | ported (`audit::state_meta::null_values_and_64_bit_bounds_are_kept`) |
| 512 | rejects state_meta numbers that cannot be represented by query and native codecs | ported (same test: the bounds are kept; out-of-range integers cannot be sent, as the protocol's integers are 64-bit) |
| 547 | state_meta update rejects growth beyond the entry cap atomically | ported (`audit::state_meta::state_metadata_and_its_index_stay_bounded`) |

## `flow/read_api_test.exs`

| Line | Test | Status |
|---|---|---|
| 28 | terminal query timestamps reject values above the exact integer ceiling | internal: Elixir's retired `terminals` read; the SDK's FQL builder checks times against the same ceiling before sending (`_bounded_time`) |
| 33 | stuck query timestamps reject values above the exact integer ceiling | internal: Elixir's retired `stuck` read; same SDK check |
| 38 | candidate scan counts cover disjoint RAM and LMDB index entries | internal: Elixir's RAM and LMDB candidate scan counts |
| 42 | candidate selection never prefers a failed count over a successful count | internal: Elixir's candidate scoring |
| 51 | query callers may lower but cannot raise the bounded candidate scan ceiling | internal: Elixir's `query_scan_limit` option (the node has no scan limit: counts are exact) |
| 56 | attribute discovery fails closed on corrupt query-index values | internal: Elixir's LMDB query-index rows |
| 68 | attribute discovery rejects query-index key and value mismatches | internal: Elixir's LMDB query-index rows |
| 81 | attribute discovery decodes typed values inside query-index key components | ported (`flow_info::discovery_counts_policy_indexed_values_of_live_flows` keeps `acme\0north` whole) |
| 95 | attribute discovery retains maximum-size string values outside the LMDB key | ported (`audit::read_api::attribute_discovery_keeps_a_256_byte_value_whole`) |
| 111 | attribute discovery propagates expired query-index deletion failures | internal: Elixir's LMDB expired-row deletion |
| 124 | an omitted count respects a configured maximum below the built-in default | internal: Elixir's configured `flow_max_count` |
| 143 | relationship queries scan auto partitions instead of passing atoms into key builders | internal: Elixir's `:auto` partition atom (the SDK requires a partition name) |
| 165 | list applies terminal-only filtering before truncating active state indexes | ported (`audit::read_api::a_lineage_query_finds_a_flow_in_its_auto_partition`; its terminal-only list has no SDK form) |

## `flow/flow_input_limits_test.exs`

| Line | Test | Status |
|---|---|---|
| 9 | public create takes a 256-byte id and rejects a longer one without writing it | ported (`audit::input_limits::ids_take_256_bytes_and_a_longer_one_writes_nothing`) |
| 23 | a batch with one long id writes none of its items | ported (same test) |
| 38 | start and claim rejects a long id | ported (same test) |
| 45 | spawned children are new Flows and take the same limit | ported (`audit::input_limits::a_child_group_takes_a_128_byte_id_and_64_byte_states`) |
| 58 | a Flow created with a longer id before the limit keeps working | internal: Elixir's uncapped internal create; the node has no form of it, so no Flow predates its limits |
| 92 | a new Flow takes a 256-byte partition key and rejects a longer one | ported (`audit::input_limits::partitions_take_256_bytes_on_every_new_flow_path`) |
| 119 | children inherit a parent's longer partition key but cannot open a new one | ported (child group test: a child naming a 300-byte partition is refused; its inherited longer key predates the limit) |
| 149 | a Flow stored under a longer partition key keeps working | internal: as line 58 |
| 179 | new Flows take a type up to 128 bytes, a state up to 64 and a correlation id up to 256 | fixed (`audit::input_limits::types_states_correlations_and_workers_stay_bounded`; G32) |
| 211 | a claim or start takes a worker name up to 256 bytes | ported (same test) |
| 229 | a transition, step or reschedule moves only into a state up to 64 bytes | ported (`audit::input_limits::moves_into_a_state_take_64_bytes`; its reschedule has no wire command) |
| 243 | a child group takes a group id up to 128 bytes and states up to 64 | fixed (child group test; G33; Elixir's spawns name no wait_state, which the node checks first, so each case names one) |
| 268 | a Flow stored with a longer type and state can still be claimed and completed | internal: as line 58 |

## `flow_signal_test.exs`

| Line | Test | Status |
|---|---|---|
| 21 | signal attaches named values and history records the signal | ported |
| 62 | signal can atomically attach values and guarded-transition state | ported |
| 109 | signal rejects entry into a fifo state without an explicit partition | fixed |
| 137 | fifo claims follow signal state-entry order instead of creation order | ported |
| 180 | signal transition requires an if_state guard | ported |
| 206 | signal cannot transition a leased running flow without matching running guard | ported |
| 242 | signal cannot transition an already terminal flow | ported |
| 282 | signal if_state guard rejects stale state without value writes | ported |
| 315 | signal idempotency key replays same digest and rejects conflicting digest | ported |
| 357 | signal idempotency key rejects conflicting transition semantics | ported |
| 403 | passive signal preserves active lease and fencing token | ported |
| 452 | retention cleanup removes signal-owned named value blobs | ported |

## `flow_named_values_test.exs`

| Line | Test | Status |
|---|---|---|
| 21 | create stores multiple named values and get hydrates selected names only | ported |
| 45 | named value put is idempotent and override creates a new immutable ref | ported |
| 106 | WARaft blob side-channel named value put returns original large value | ported (a large value reads back whole; no side channel here) |
| 146 | claim_due hydrates selected named values with one logical request | ported |
| 173 | value_mget decodes refs and preserves request order | ported |
| 193 | transition can add and drop named values without hydrating bytes | ported |
| 235 | terminal commands can attach named values | ported |
| 270 | retention cleanup removes owned named value blobs | ported |
| 324 | retention cleanup removes overridden named value versions from history | fixed (G6, ADR-016 phase C) |
| 386 | transition_many stores named value blobs for every transitioned flow | ported |
| 438 | rewind restores named value refs from the target history snapshot | fixed (G6, ADR-016 phase C) |
| 486 | create_many and spawn_children support per-item named values | fixed (G2, G9) |

## `flow/pipeline_history_read_test.exs`

| Line | Test | Status |
|---|---|---|
| 10 | results returns empty map for no history ops | internal: Elixir's pipelined history read callbacks (hot rank index, cold reads, decode contexts); hot and cold history tiers are Elixir's |
| 14 | results sends cold or consistent ops through read callback | internal: Elixir's pipelined history read callbacks (hot rank index, cold reads, decode contexts); hot and cold history tiers are Elixir's |
| 35 | results prepares consistent cold ops once before reading without per-op consistency | internal: Elixir's pipelined history read callbacks (hot rank index, cold reads, decode contexts); hot and cold history tiers are Elixir's |
| 67 | results returns prepare error for consistent cold ops without reading | internal: Elixir's pipelined history read callbacks (hot rank index, cold reads, decode contexts); hot and cold history tiers are Elixir's |
| 91 | results batches hot rank requests and hydrates ranked events | internal: Elixir's pipelined history read callbacks (hot rank index, cold reads, decode contexts); hot and cold history tiers are Elixir's |
| 118 | results fail every hot request closed when the rank batch reply is short | internal: Elixir's pipelined history read callbacks (hot rank index, cold reads, decode contexts); hot and cold history tiers are Elixir's |
| 141 | results fail a malformed hot rank result closed without raising | internal: Elixir's pipelined history read callbacks (hot rank index, cold reads, decode contexts); hot and cold history tiers are Elixir's |
| 161 | results batch fetches decode contexts for hot history entries | internal: Elixir's pipelined history read callbacks (hot rank index, cold reads, decode contexts); hot and cold history tiers are Elixir's |
| 218 | results fails a hot read closed when its batched decode context is missing | internal: Elixir's pipelined history read callbacks (hot rank index, cold reads, decode contexts); hot and cold history tiers are Elixir's |
| 239 | results preserves an explicit decode context error | internal: Elixir's pipelined history read callbacks (hot rank index, cold reads, decode contexts); hot and cold history tiers are Elixir's |
| 262 | results skips hot index and fallback scan when record disables hot history | internal: Elixir's pipelined history read callbacks (hot rank index, cold reads, decode contexts); hot and cold history tiers are Elixir's |
| 290 | results falls back when hot rank index is unavailable or empty | internal: Elixir's pipelined history read callbacks (hot rank index, cold reads, decode contexts); hot and cold history tiers are Elixir's |

## `flow/fifo_lane_test.exs`

| Line | Test | Status |
|---|---|---|
| 8 | member round-trips an exact 128-bit state-entry sequence and id | internal: Elixir's FifoLane member codec |
| 15 | member byte order preserves sequence order beyond float precision | internal: Elixir's FifoLane member byte order |
| 22 | native lane rank uses encoded sequence order beyond float precision | internal: Elixir's native lane rank |
| 38 | decoder rejects truncation and an empty id | internal: Elixir's FifoLane member decoder |
| 43 | running records remain in the lane of their logical run state | internal: Elixir's lane keys; a running Flow holding its run state's lane is in `flow_fifo::fifo_lanes_take_one_head_per_partition_and_keep_order_across_a_restart` |
| 58 | running members sort ahead of queued members while preserving entry order within each class | internal: Elixir's native lane scores; running heads ahead of queued ones in entry order: same node test |
| 91 | native fifo head lookup resolves all lanes and due scores in one request | internal: Elixir's native head lookup |
| 124 | terminal records do not have active lane entries | internal: Elixir's lane index entries; a finished head freeing its lane is in `flow_fifo::a_finished_head_wakes_a_parked_claim_for_its_lane` |
| 135 | lane keys remain colocated with their partition | internal: Elixir's lane key hash tags (the node's lanes live on the partition's shard) |

## `flow/claim_due_api_test.exs`

| Line | Test | Status |
|---|---|---|
| 7 | wait_keys supports explicit state | internal: Elixir's claim waiter keys |
| 12 | wait_keys rejects a state filter whose expanded footprint is unbounded | fixed (`audit::claim_api::a_claims_states_times_partitions_stay_within_64`; G34) |
| 19 | wait_keys rejects a partition filter whose expanded footprint is unbounded | fixed (same test; G34) |
| 26 | wait_keys bounds the combined state and partition footprint | fixed (same test; G34) |
| 42 | wait_keys accounts for encoded type and state bytes before generating internal keys | internal: Elixir's key-size check on generated waiter keys |
| 50 | return_records supports compact jobs | ported (`audit::claim_api::a_compact_claim_answers_id_partition_lease_and_fence`) |
| 61 | claim_due rejects inexact lease timestamps before routing | fixed (`audit::claim_api::claim_times_and_sizes_stay_within_their_ceilings`; G34: the deadline text) |
| 93 | claim_due rejects block timeouts larger than the VM timer limit before routing | ported (same test) |
| 101 | claim_due rejects payload hydration above the configured ceiling before routing | ported (same test) |

## `flow/mutation_attrs_test.exs`

| Line | Test | Status |
|---|---|---|
| 7 | create_attrs preserves default state, auto partition, and named value options | ported (`audit::create_rules::a_create_defaults_its_state_and_partition_and_takes_infinity`; its value options are in `audit::value_refs`) |
| 23 | create_attrs accepts infinity while validating compact query metadata | ported (same test; stored as no limit, as Elixir's `resolve_max_active_ms` stores it) |
| 33 | schedule discovery metadata is accepted only through the internal schedule path | ported (`audit::create_rules::schedule_metadata_is_not_a_client_option`; its internal path is the node's schedule thread) |
| 63 | transition_attrs rejects direct transition into running | ported (`audit::reclaim_batches::a_transition_moves_state_due_time_and_history_but_never_into_running`) |
| 71 | create attrs rejects unleased running state before replicated mutation preparation | fixed (`audit::create_rules::running_is_refused_on_every_create_path`; G35: `worker` and `lease_ms` were refused as unsupported options) |
| 81 | batch and spawned child creation share the unleased running rejection | ported (same test) |
| 99 | create_attrs rejects timestamps that cannot be represented exactly by Flow indexes | ported (`audit::create_rules::times_and_lease_deadlines_stay_within_the_exact_integer_range`) |
| 116 | lease mutations reject deadlines outside the exact Flow timestamp range | ported (same test) |

## `flow_test/sections/flow_list_auto_partitions_merges_hot_ids_before_hydration.exs`

| Line | Test | Status |
|---|---|---|
| 6 | Flow auto partition key list exposes all hidden buckets in order | covered: the node's auto buckets are `__flow_auto__:0` to `255` (`Partition::Auto(u8)`); created Flows' buckets are checked in `audit::partition_scopes` |
| 15 | Flow list without partition merges hot auto partitions by update order | internal: Elixir's in-process `Flow.list` across auto buckets; an FQL collection read names one partition |
| 44 | Flow list applies reverse ordering before count on an explicit partition | ported (`audit::list_order::a_list_in_one_partition_orders_before_its_count`) |
| 76 | Flow list without partition preserves sparse auto partition ordering | internal: as line 15 |
| 108 | Flow list return meta trims heavy fields through embedded API | ported (`audit::list_order::a_projected_list_leaves_heavy_fields_out`; `return: :meta` as a projection) |
| 142 | Flow list without partition fetches more hot records from a skewed auto partition | internal: as line 15 |

## `flow/many_item_opts_test.exs`

| Line | Test | Status |
|---|---|---|
| 7 | create parses binary tuple and map item shapes | internal: Elixir's in-process tuple and keyword item shapes (the wire's map and list items are G3 and G4) |
| 24 | terminal item parsers preserve map values and lease tuple shapes | internal: as line 7 |
| 38 | cancel and transition preserve optional lease and partition keys | ported (`audit::many_items::a_cancel_items_own_metadata_and_attributes_apply`; its tuple shape is Elixir's) |
| 59 | merge applies item opts over base opts and pins partition key | internal: Elixir's `ManyItemOpts.merge` (item options over shared ones: G3, `audit::create_many`) |
| 67 | invalid item opts keep existing error messages | ported (`audit::many_items::items_with_empty_ids_or_lease_tokens_are_refused`; its keyword-list error is Elixir's) |
| 77 | item parsers reject empty ids and required lease tokens at the boundary | ported (same test) |

## `flow/history_read_test.exs`

| Line | Test | Status |
|---|---|---|
| 26 | filtered reverse hot reads scan the bounded history window | internal: Elixir's hot and cold history reads (scan windows, batch results, storage failures, LMDB sweep limits, projector, decode contexts) |
| 44 | history availability is not normalized to an empty result | internal: Elixir's hot and cold history reads (scan windows, batch results, storage failures, LMDB sweep limits, projector, decode contexts) |
| 55 | cold history batches require exact results and preserve storage failures | internal: Elixir's hot and cold history reads (scan windows, batch results, storage failures, LMDB sweep limits, projector, decode contexts) |
| 84 | history sweep limits stay bounded when mutable configuration is invalid | internal: Elixir's hot and cold history reads (scan windows, batch results, storage failures, LMDB sweep limits, projector, decode contexts) |
| 95 | history projector failures do not expose internal reasons | internal: Elixir's hot and cold history reads (scan windows, batch results, storage failures, LMDB sweep limits, projector, decode contexts) |
| 105 | history decode context distinguishes missing state from corruption and read failures | internal: Elixir's hot and cold history reads (scan windows, batch results, storage failures, LMDB sweep limits, projector, decode contexts) |

## `flow/history_query_test.exs`

| Line | Test | Status |
|---|---|---|
| 20 | filtering is false when query has no filters | internal: Elixir's `HistoryQuery.filtering?` |
| 24 | fetch_count only asks scan count for filtered queries | internal: Elixir's history scan count |
| 33 | apply filters by event worker timestamp version and event id ranges | ported (`audit::history_filters::history_filters_by_event_range_time_order_event_worker_and_version`) |
| 73 | apply reverses before taking count for reverse queries | ported (`audit::history_requests::event_ids_within_a_millisecond_compare_by_version_number`, its reverse page) |
| 86 | range validators reject inverted ranges | ported (`audit::history_requests::history_ranges_run_forward`) |
| 96 | event id ranges compare versions within a millisecond as numbers | ported (`audit::history_requests::event_ids_within_a_millisecond_compare_by_version_number`) |

## `flow/fencing_retry_test.exs`

| Line | Test | Status |
|---|---|---|
| 33 | complete retry after committed response loss is a no-op success | ported (`audit::fencing_retries::a_resent_completion_failure_or_transition_is_a_no_op`) |
| 53 | fail retry after committed response loss is a no-op success | ported (same test) |
| 70 | transition retry after committed response loss is a no-op success | ported (same test) |
| 96 | retry retry after committed response loss is guarded by latest history event | ported (`audit::fencing_retries::a_resent_retry_is_a_no_op_until_the_flow_moves_on`) |
| 135 | retry retry without explicit run_at is a no-op while scheduled in original state | ported (same test) |
| 159 | same fencing token does not turn a different terminal effect into success | ported (`audit::fencing_retries::the_same_fence_does_not_turn_another_terminal_effect_into_success`) |

## `flow_test/sections/flushdb_clears_flow_lmdb_terminal_projections.exs`

| Line | Test | Status |
|---|---|---|
| 8 | FLUSHDB clears Flow LMDB terminal projections | out of scope: `FLUSHDB` is a key-value command the workflow-only node does not serve |
| 134 | retention cleanup deletes owned payload refs from trimmed history | fixed (`audit::retention_values::a_payload_reads_until_no_event_names_it_or_retention_removes_the_flow`; G37 as revised) |
| 214 | terminal retention expires queryable flow history | ported (`audit::retention_values::a_finished_flows_history_ends_with_its_retention`) |
| 247 | terminal ttl override must be positive | ported (`audit::retention_values::a_completions_own_retention_must_be_positive`) |
| 272 | flow create inherits retention defaults from policy | ported (`audit::retention_values::a_create_takes_its_types_retention_defaults`; type-wide retention through the text form) |

## `flow_stats_test.exs`

| Line | Test | Status |
|---|---|---|
| 10 | stats counts active workflows beyond list count cap | ported (`flow_info::info_and_stats_count_states_partitions_and_leases`: stats count past any list cap; its configured cap is Elixir's) |
| 34 | stats counts indexed attribute candidates beyond list count cap | ported (`audit::attribute_queries::queries_and_stats_filter_by_attributes`) |
| 54 | attribute stats ignore expired terminal projection rows | ported (`flow_info::discovery_counts_policy_indexed_values_of_live_flows`, its expired terminal Flows) |
| 77 | attribute stats fail closed when exact scan would exceed limit | internal: Elixir's stats scan limit; the node counts exactly |
| 96 | info and stats stop counting a Flow that retention cleaned up | ported (`flow_info::info_and_stats_count_states_partitions_and_leases`, its retention cleanup) |

## `flow/metadata_extension_test.exs`

| Line | Test | Status |
|---|---|---|
| 61 | dedicated no-op configuration carries no schema or metadata | internal: Elixir's embedding metadata extension API (providers, scopes, schemas); it has no wire form |
| 79 | shared binding validates and seals required typed scope | internal: Elixir's embedding metadata extension API (providers, scopes, schemas); it has no wire form |
| 115 | dedicated storage scope leaves partition bytes untouched | internal: Elixir's embedding metadata extension API (providers, scopes, schemas); it has no wire form |
| 122 | provider output cannot introduce fields or malformed values | internal: Elixir's embedding metadata extension API (providers, scopes, schemas); it has no wire form |
| 132 | schema configuration rejects ambiguous and redefined field identities | internal: Elixir's embedding metadata extension API (providers, scopes, schemas); it has no wire form |

## `flow/history_api_test.exs`

| Line | Test | Status |
|---|---|---|
| 7 | validates history time range before reading storage | ported (`audit::history_requests::history_ranges_run_forward`) |
| 12 | rejects non-keyword options | internal: Elixir's keyword lists |
| 17 | rejects value hydration above the configured ceiling before reading storage | fixed (`audit::history_requests::history_cursors_are_event_ids_and_values_stay_bounded`; G36) |
| 22 | prepare rejects malformed history event cursors | ported (same test) |
| 36 | an omitted count respects a configured maximum below the built-in default | internal: Elixir's configured `flow_max_count` |

## `flow/child_policy_test.exs`

| Line | Test | Status |
|---|---|---|
| 7 | validate_children requires a non-empty list | ported (`audit::spawn_limits::a_spawn_checks_its_children_policies_and_exhaust_states`) |
| 14 | validate_no_parent_child_id rejects parent id as child id | ported (`audit::spawn_limits::a_spawn_checks_its_children_policies_and_exhaust_states`) |
| 21 | optional_policy normalizes binary values and rejects unsupported values | ported (`audit::spawn_limits::a_spawn_checks_its_children_policies_and_exhaust_states`) |
| 38 | exhaust_to_opts accepts explicit map or success/failure options | ported (`audit::spawn_limits::a_spawn_checks_its_children_policies_and_exhaust_states`) |
| 49 | exhaust_to_opts rejects missing or empty states | ported (`audit::spawn_limits::a_spawn_checks_its_children_policies_and_exhaust_states`) |

## `flow_run_steps_many_validation_test.exs`

| Line | Test | Status |
|---|---|---|
| 8 | run_steps_many rejects batches above the configured Flow item limit | fixed (`audit::spawn_limits::step_and_child_batches_stay_within_the_batch_cap`; G38: capped at 100000 as batches are, G15; Elixir's default is 1000) |
| 19 | run_steps_many bounds the item-by-step work admitted to one Raft apply | fixed (same test; G38) |
| 30 | spawn_children rejects child batches above the configured Flow item limit | fixed (same test; G38) |
| 44 | pipeline claim_due rejects inexact timestamps before routing | covered: `audit::claim_api::claim_times_and_sizes_stay_within_their_ceilings` refuses a `now_ms` above the exact ceiling; a pipelined claim reads the same options |

## `flow/rewind_target_level_test.exs`

| Line | Test | Status |
|---|---|---|
| 24 | a rewind applies to an event this node's projector has not reached yet | internal: Elixir's projector feature level (a rewind reads its target directly: `flow_rewind::a_rewind_restores_an_event_and_remembers_it`) |
| 44 | apply refuses an event past the history cap that this node still holds | ported (`audit::history_limits::a_rewind_to_an_event_trimmed_from_history_is_refused`; its held-entry reader is Elixir's) |
| 75 | apply refuses a target entry that does not decode | internal: Elixir's target entry decoding |
| 97 | a rewind restores a cold event of a partitioned Flow | ported (`audit::history_limits::a_rewind_restores_an_earlier_state_and_its_counts`; a live Flow's history has no cold tier in the node) |

## `flow/options_test.exs`

| Line | Test | Status |
|---|---|---|
| 7 | binary options validate required and optional strings | covered: the node's `Opts` readers keep these texts (`opts.rs` mirrors `Flow.Options`), as the ports exercise them (`audit::input_limits` worker checks) |
| 26 | integer and boolean options preserve Flow error messages | covered (same readers) |
| 45 | integer options reject values above Flow's exact integer ceiling | ported (`audit::create_rules::integer_options_take_the_exact_ceiling_and_refuse_beyond_it`) |
| 64 | ref size and put helpers preserve existing semantics | internal: Elixir's Options helpers; the node's `payload_ref` is one of its own short references, refused above 256 bytes (G16) |

## `flow_facade_correctness_test.exs`

| Line | Test | Status |
|---|---|---|
| 8 | get fails closed when the persisted Flow record is corrupt | internal: Elixir's corrupt-record fixture written under its storage key |
| 26 | lease governance renewal preserves storage unavailability | internal: asserts Elixir source text, not behaviour |
| 34 | get rejects payload hydration above the configured ceiling | ported (`audit::metadata_shapes::a_read_keeps_hydration_within_its_ceiling`) |

## `flow/retry_policy_test.exs`

| Line | Test | Status |
|---|---|---|
| 6 | flow policies reject malformed per-state policy values | ported (`audit::metadata_shapes::a_state_policy_is_a_map_and_keeps_its_own_mode`) |
| 18 | flow policies omit absent fields from their canonical snapshot | ported (`audit::metadata_shapes::a_state_policy_is_a_map_and_keeps_its_own_mode`) |
| 27 | each state retains its independently configured execution mode | ported (`audit::metadata_shapes::a_state_policy_is_a_map_and_keeps_its_own_mode`) |

## `flow/record_read_test.exs`

| Line | Test | Status |
|---|---|---|
| 7 | filter_index_records applies field filter sort reverse and count | internal: Elixir's record-read scan windows and candidate limit (the node counts exactly) |
| 20 | filtered candidate scans resume after an underfilled heuristic window | internal: Elixir's record-read scan windows and candidate limit (the node counts exactly) |
| 52 | filtered candidate scans fail explicitly when the bounded window is not exhaustive | internal: Elixir's record-read scan windows and candidate limit (the node counts exactly) |

## `flow/partition_key_test.exs`

| Line | Test | Status |
|---|---|---|
| 6 | encodes components with byte lengths | internal: a client-side helper for composite partition names; the node takes the bytes it makes |
| 11 | delimiter bytes cannot make different component lists collide | internal: a client-side helper for composite partition names; the node takes the bytes it makes |
| 16 | uses byte sizes for arbitrary binary components | internal: a client-side helper for composite partition names; the node takes the bytes it makes |

## `flow/metadata_validation_test.exs`

| Line | Test | Status |
|---|---|---|
| 6 | attributes identify canonical persisted metadata without rebuilding it | ported (`audit::metadata_shapes::attribute_lists_and_names_are_normalized_or_refused`; its persisted-shape predicates are Elixir's) |
| 36 | state metadata identifies canonical scalar-only persisted metadata | ported (`audit::metadata_shapes::attribute_lists_and_names_are_normalized_or_refused`; its persisted-shape predicates are Elixir's) |
| 56 | normalization rejects names that cannot be addressed by FQL | ported (`audit::metadata_shapes::attribute_lists_and_names_are_normalized_or_refused`; its persisted-shape predicates are Elixir's) |

## `flow/idempotent_create_after_progress_test.exs`

| Line | Test | Status |
|---|---|---|
| 31 | a retry after a worker claimed the Flow answers it | ported (`audit::create_retries::an_idempotent_create_resent_after_progress_answers_the_flow`) |
| 38 | a retry after the Flow completed answers it | ported (`audit::create_retries::an_idempotent_create_resent_after_progress_answers_the_flow`) |
| 52 | a different request for a claimed Flow still conflicts | ported (`audit::create_retries::an_idempotent_create_resent_after_progress_answers_the_flow`) |

## `flow/history_values_test.exs`

| Line | Test | Status |
|---|---|---|
| 8 | history hydration marks storage failures without exposing their reason | internal: Elixir's storage read failures (the node's values are in memory or its cold files) |
| 21 | history file-reference size is the exact stored byte count | fixed (`audit::history_requests::history_values_carry_their_size_and_are_omitted_above_the_bound`; G36: sizes and omission; G37: `...a_value_an_event_still_names_stays_readable_in_history`) |
| 32 | history hydration marks corrupted typed values | internal: Elixir's typed value corruption marker |

## `flow/create_running_validation_test.exs`

| Line | Test | Status |
|---|---|---|
| 6 | public create rejects running without reserving the identity or disrupting writes | ported (`audit::create_retries::a_create_refused_for_running_reserves_nothing`; its batch case is in `audit::create_rules`, its start-and-claim in `audit::steps_contract`) |
| 18 | public atomic batch rejects a running item without writing earlier valid items | ported (`audit::create_retries::a_create_refused_for_running_reserves_nothing`; its batch case is in `audit::create_rules`, its start-and-claim in `audit::steps_contract`) |
| 33 | the supported atomic start and claim still creates a leased running execution | ported (`audit::create_retries::a_create_refused_for_running_reserves_nothing`; its batch case is in `audit::create_rules`, its start-and-claim in `audit::steps_contract`) |

## `flow_batch_state_write_error_test.exs`

| Line | Test | Status |
|---|---|---|
| 23 | below level 5 COMPLETE_MANY answers OK past a refused state write | internal: Elixir's raft-backend corruption fixture and feature levels |
| 29 | at level 5 COMPLETE_MANY fails on a refused state write, as FLOW.COMPLETE does | internal: Elixir's raft-backend corruption fixture and feature levels |

## `flow_batch_indexed_attributes_test.exs`

| Line | Test | Status |
|---|---|---|
| 23 | below level 5 a Flow closed by COMPLETE_MANY keeps the indexed names it had | internal: Elixir's older releases below feature level 5 |
| 34 | at level 5 Flows closed in batches are indexed as single commands index them | ported (`audit::batch_indexing::flows_closed_in_batches_are_indexed_as_single_commands_index_them`) |

## `flow_workflow_demo_test.exs`

| Line | Test | Status |
|---|---|---|
| 18 | demo logs full workflow lifecycle and query results | covered: its steps (create, claim, complete, a list, a correlation lookup, info, history) are ported across `audit::*`; it logs them to stdout |

## `flow_batch_waiter_correctness_test.exs`

| Line | Test | Status |
|---|---|---|
| 7 | a failed independent create does not suppress a committed item's waiter wake | ported (`audit::batch_indexing::a_failed_independent_create_does_not_keep_a_claim_from_waking`) |

## `flow/retention_cleanup_error_test.exs`

| Line | Test | Status |
|---|---|---|
| 26 | a failed Flow storage flush answers a client error | internal: Elixir's LMDB writer flush failure |

## `flow/payload_return_test.exs`

| Line | Test | Status |
|---|---|---|
| 7 | uses the configured payload return size as a hard ceiling | internal: Elixir's configured payload return ceiling (the default 65536 ceiling is ported in `audit::claim_api`, `audit::history_requests` and `audit::metadata_shapes`) |

## `flow/lmdb_writer/quarantine_flow_test.exs`

| Line | Test | Status |
|---|---|---|
| 21 | an undecodable Flow record is quarantined while the rest of its shard keeps projecting | internal: Elixir's LMDB writer quarantine |
