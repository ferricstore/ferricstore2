# Commands

Every command of the server: what it is for, its options, its answer, and an
example that ran. New here? Start with the [quickstart](../quickstart.md) and
[the ideas behind Flows](../concepts.md). If you use an SDK you will not type
these, but the names, options and answers are the same: see
[what each is called in your SDK](#in-the-sdks).

## Sending a command

Over [HTTP](../transports/http.md), a command is a list. Make yourself a small
helper and paste the examples into it:

```sh
fs() { curl -s -u default: http://127.0.0.1:8080/v1/commands -d "{\"commands\":[$1]}"; echo; }

fs '["FLOW.CREATE", "order-1", "TYPE", "order"]'
```

```json
{"results":[{"status":"ok","value":"OK"}]}
```

These pages show the command after `>` and under it the `value` alone:

```fs
> ["FLOW.CREATE", "order-1", "TYPE", "order"]
"OK"
> ["FLOW.GET", "order-1"]
{"id": "order-1", "type": "order", "state": "queued", "version": 1, ...}
> ["FLOW.CREATE", "order-1", "TYPE", "order"]
{"error": {"code": "error", "message": "ERR flow already exists", "retry_after_ms": 0,
   "retryable": false, "safe_to_retry": false}}
```

`...` stands for fields that are left out, and `{"error": ...}` for an answer
whose `status` is `error`. Your times, tokens and references differ from the
ones here. A test runs every example against a node, so they work as written.

### Two forms

**The text form** is a list: the name, a few values in a fixed order, then
options by name, in any order and in capitals or not. Numbers and booleans may be
written as themselves or as text.

```text
["FLOW.CREATE", "order-1", "TYPE", "order", "PRIORITY", 2]
```

**The typed form** is a map of the command's name, its number and its options.
It takes lists and maps, so it can say things the text form cannot. The option
tables give both names. The number is the command's
[opcode](#every-command).

```text
{"command": "FLOW.CREATE", "opcode": 513, "payload": {"id": "order-1", "type": "order", "priority": 2}}
```

Some commands have one form only; their page says so.

## What holds for every command

- **Times** are milliseconds: a point in time since 1970, or a length. Options
  that end in `_AT` are points. The node's clock decides, not yours.
- **Partitions.** A Flow made with a partition is found only with it, so give
  the same one in every command about it. Made without, the node chooses one from
  the id, and you never say it.
- **Payloads, results, errors and values** are bytes. The node does not look into
  them. Up to 64 KiB come with a Flow; larger ones say their size, and
  [`FLOW.VALUE.MGET`](values-and-signals.md#flowvaluemget) reads them. Over HTTP
  in plain JSON, only UTF-8 text fits: see
  [envelopes](../transports/http.md#envelopes) for the rest.
- **Names that begin with `__`** are the node's own, and so are types with
  `#fork:` in them and attributes that begin with `fork.`.
- **An unknown option is refused**: `ERR syntax error` in the text form,
  `ERR native unknown flow option <name>` in the typed one. An option that belongs
  to another command is ignored in the typed form.
- **An answer of `OK` means stored.** The write is on disk, in a group on most
  members, before the node answers. If a connection breaks before the answer
  comes, the write may have happened: read the Flow, or repeat the command where
  that is [safe](../errors.md#is-it-safe-to-send-again).

| Name | Longest |
|---|---|
| a Flow's id | 256 bytes |
| a type | 128 bytes |
| a state | 64 bytes |
| a partition | 256 bytes |
| a worker, a pool | 256 bytes |
| a correlation id | 256 bytes |

[Errors](../errors.md) lists what can go wrong and what to do about it.

## Every command

**[Creating, changing and finishing](lifecycle.md)**

| Command | Opcode | What it is for |
|---|---|---|
| [`FLOW.CREATE`](lifecycle.md#flowcreate) | 513 | Start a Flow |
| [`FLOW.CREATE_MANY`](lifecycle.md#flowcreate_many) | 527 | Start many |
| [`FLOW.GET`](lifecycle.md#flowget) | 514 | Read one Flow |
| [`FLOW.TRANSITION`](lifecycle.md#flowtransition) | 517 | Move it to its next state |
| [`FLOW.TRANSITION_MANY`](lifecycle.md#flowtransition_many) | 529 | The same for many |
| [`FLOW.COMPLETE`](lifecycle.md#flowcomplete) | 516 | Say it is done, with its result |
| [`FLOW.COMPLETE_MANY`](lifecycle.md#flowcomplete_many) | 528 | The same for many |
| [`FLOW.RETRY`](lifecycle.md#flowretry) | 518 | Say it failed, and try again later |
| [`FLOW.RETRY_MANY`](lifecycle.md#flowretry_many) | 530 | The same for many |
| [`FLOW.RELEASE`](lifecycle.md#flowrelease) | 609 | Hand it back without counting an attempt |
| [`FLOW.RELEASE_MANY`](lifecycle.md#flowrelease_many) | 610 | The same for many |
| [`FLOW.FAIL`](lifecycle.md#flowfail) | 519 | Say it failed for good |
| [`FLOW.FAIL_MANY`](lifecycle.md#flowfail_many) | 531 | The same for many |
| [`FLOW.CANCEL`](lifecycle.md#flowcancel) | 520 | Stop it, because nobody wants it any more |
| [`FLOW.CANCEL_MANY`](lifecycle.md#flowcancel_many) | 532 | The same for many |

**[Claiming work](claiming.md)**

| Command | Opcode | What it is for |
|---|---|---|
| [`FLOW.CLAIM_DUE`](claiming.md#flowclaim_due) | 515 | Take work that is due, or wait for some |
| [`FLOW.RECLAIM`](claiming.md#flowreclaim) | 533 | Take only work whose worker went away |
| [`FLOW.EXTEND_LEASE`](claiming.md#flowextend_lease) | 521 | Hold on to a Flow for longer |
| [`FLOW.STEP_CONTINUE`](claiming.md#flowstep_continue) | 546 | Go on to the next step and keep the Flow |
| [`FLOW.START_AND_CLAIM`](claiming.md#flowstart_and_claim) | 547 | Start a Flow that you already hold |
| [`FLOW.RUN_STEPS_MANY`](claiming.md#flowrun_steps_many) | 548 | Write down Flows that are already done |
| [`FLOW.COMPLETE_AND_CLAIM`](claiming.md#flowcomplete_and_claim) | 604 | Finish work and take more in one turn |
| [`FLOW.PUSH.SUBSCRIBE`](claiming.md#flowpushsubscribe) | 605 | Have work sent to you |
| [`FLOW.PUSH.CREDIT`](claiming.md#flowpushcredit) | 606 | Say you can take more |
| [`FLOW.PUSH.UNSUBSCRIBE`](claiming.md#flowpushunsubscribe) | 607 | Stop it |
| [`FLOW.WORKER_HEARTBEAT`](claiming.md#flowworker_heartbeat) | 611 | Say that you live, and learn which partitions to prefer |
| [`FLOW.WORKER_LEAVE`](claiming.md#flowworker_leave) | 612 | Say that you stop |
| [`FLOW.WORKERS`](claiming.md#flowworkers) | 613 | See who lives in a pool |

**[Values and signals](values-and-signals.md)**

| Command | Opcode | What it is for |
|---|---|---|
| [`FLOW.VALUE.PUT`](values-and-signals.md#flowvalueput) | 523 | Store a shared or a named value |
| [`FLOW.VALUE.MGET`](values-and-signals.md#flowvaluemget) | 524 | Read values by reference |
| [`FLOW.SIGNAL`](values-and-signals.md#flowsignal) | 525 | Tell a Flow that something happened |

**[Parents and children](children.md)**

| Command | Opcode | What it is for |
|---|---|---|
| [`FLOW.SPAWN_CHILDREN`](children.md#flowspawn_children) | 544 | Start children and wait for them |

**[Policies](policies.md)**

| Command | Opcode | What it is for |
|---|---|---|
| [`FLOW.POLICY.SET`](policies.md#flowpolicyset) | 542 | Say how a type retries, keeps and orders its Flows |
| [`FLOW.POLICY.GET`](policies.md#flowpolicyget) | 543 | See what holds for a type |

**[Keeping finished Flows](archive.md)**

| Command | Opcode | What it is for |
|---|---|---|
| [`FLOW.ARCHIVE.GET`](archive.md#flowarchiveget) | 615 | Read a Flow that is kept in S3 |
| [`FLOW.ARCHIVE.LIST`](archive.md#flowarchivelist) | 616 | See which Flows are kept there |
| [`FLOW.ARCHIVE.RESTORE`](archive.md#flowarchiverestore) | 617 | Bring one of them back to the node |
| [`FLOW.ARCHIVE.ERASE`](archive.md#flowarchiveerase) | 618 | Delete one of them for good |
| [`FLOW.ARCHIVE.STATUS`](archive.md#flowarchivestatus) | 614 | See how much is kept and what waits |

**[Reading and counting](reading.md)**

| Command | Opcode | What it is for |
|---|---|---|
| [`FLOW.HISTORY`](reading.md#flowhistory) | 522 | See what happened to a Flow |
| [`FLOW.QUERY`](reading.md#flowquery) | 561 | Find Flows by type, state, time or attribute |
| [`FLOW.QUERY.INDEXES`](reading.md#flowqueryindexes) | text form only | See which indexes answer queries |
| [`FLOW.INFO`](reading.md#flowinfo) | 540 | Count a type's Flows in the built-in states |
| [`FLOW.STATS`](reading.md#flowstats) | 557 | Count one state, or by attribute |
| [`FLOW.ATTRIBUTES`](reading.md#flowattributes) | 558 | List the indexed attributes in use |
| [`FLOW.ATTRIBUTE_VALUES`](reading.md#flowattribute_values) | 559 | List the values of one attribute |
| [`FLOW.RETENTION_CLEANUP`](reading.md#flowretention_cleanup) | 545 | Remove what is past its retention now |

**[Going back and trying another way](forks.md)**

| Command | Opcode | What it is for |
|---|---|---|
| [`FLOW.REWIND`](forks.md#flowrewind) | 534 | Run a Flow again from an earlier point |
| [`FLOW.FORK`](forks.md#flowfork) | 601 | Run copies of it from an earlier point |
| [`FLOW.FORK.GET`](forks.md#flowforkget) | 602 | See how the copies do |
| [`FLOW.FORK.CANCEL`](forks.md#flowforkcancel) | 603 | Stop the copies |

**[Schedules](schedules.md)**

| Command | Opcode | What it is for |
|---|---|---|
| [`FLOW.SCHEDULE.CREATE`](schedules.md#flowschedulecreate) | 549 | Make Flows at given times |
| [`FLOW.SCHEDULE.GET`](schedules.md#flowscheduleget) | 550 | Read a schedule |
| [`FLOW.SCHEDULE.LIST`](schedules.md#flowschedulelist) | 553 | List schedules |
| [`FLOW.SCHEDULE.PAUSE`](schedules.md#flowschedulepause) | 555 | Stop one for a while |
| [`FLOW.SCHEDULE.RESUME`](schedules.md#flowscheduleresume) | 556 | Let it go on |
| [`FLOW.SCHEDULE.FIRE`](schedules.md#flowschedulefire) | 554 | Make its Flow now |
| [`FLOW.SCHEDULE.FIRE_DUE`](schedules.md#flowschedulefire_due) | 552 | Run every schedule that is due (for tests) |
| [`FLOW.SCHEDULE.DELETE`](schedules.md#flowscheduledelete) | 551 | End it |

**[Governance](governance.md)**

| Command | Opcode | What it is for |
|---|---|---|
| [`FLOW.EFFECT.RESERVE`](governance.md#floweffectreserve) | 576 | Write down an outside effect before doing it |
| [`FLOW.EFFECT.CONFIRM`](governance.md#floweffectconfirm) | 577 | Say that it was done |
| [`FLOW.EFFECT.FAIL`](governance.md#floweffectfail) | 578 | Say that it did not happen |
| [`FLOW.EFFECT.COMPENSATE`](governance.md#floweffectcompensate) | 579 | Say that it was undone |
| [`FLOW.EFFECT.GET`](governance.md#floweffectget) | 580 | Read an effect |
| [`FLOW.GOVERNANCE.LEDGER`](governance.md#flowgovernanceledger) | 581 | List what was decided about a Flow's effects |
| [`FLOW.APPROVAL.REQUEST`](governance.md#flowapprovalrequest) | 582 | Ask a person |
| [`FLOW.APPROVAL.APPROVE`](governance.md#flowapprovalapprove) | 583 | Say yes |
| [`FLOW.APPROVAL.REJECT`](governance.md#flowapprovalreject) | 584 | Say no |
| [`FLOW.APPROVAL.GET`](governance.md#flowapprovalget) | 585 | Read an approval |
| [`FLOW.APPROVAL.LIST`](governance.md#flowapprovallist) | 595 | List approvals, such as those still pending |
| [`FLOW.BUDGET.RESERVE`](governance.md#flowbudgetreserve) | 589 | Set some of a budget aside before spending |
| [`FLOW.BUDGET.COMMIT`](governance.md#flowbudgetcommit) | 599 | Say what it really cost |
| [`FLOW.BUDGET.RELEASE`](governance.md#flowbudgetrelease) | 600 | Give it back unspent |
| [`FLOW.BUDGET.GET`](governance.md#flowbudgetget) | 590 | Read a budget |
| [`FLOW.BUDGET.LIST`](governance.md#flowbudgetlist) | 597 | List budgets |
| [`FLOW.LIMIT.LEASE`](governance.md#flowlimitlease) | 591 | Take credits of a limit |
| [`FLOW.LIMIT.SPEND`](governance.md#flowlimitspend) | 592 | Use a credit |
| [`FLOW.LIMIT.RELEASE`](governance.md#flowlimitrelease) | 593 | Give it back |
| [`FLOW.LIMIT.GET`](governance.md#flowlimitget) | 594 | Read a limit |
| [`FLOW.LIMIT.LIST`](governance.md#flowlimitlist) | 598 | List limits |
| [`FLOW.CIRCUIT.OPEN`](governance.md#flowcircuitopen) | 586 | Tell workers to leave a service alone |
| [`FLOW.CIRCUIT.GET`](governance.md#flowcircuitget) | 588 | Ask before calling it |
| [`FLOW.CIRCUIT.CLOSE`](governance.md#flowcircuitclose) | 587 | Say it is back |
| [`FLOW.GOVERNANCE.OVERVIEW`](governance.md#flowgovernanceoverview) | 596 | See all of these together |

**[The server](server.md)**

| Command | Opcode | What it is for |
|---|---|---|
| [`PING`](server.md#ping) | 3 | See that the node answers |
| [`FERRICSTORE.CAPABILITIES`](server.md#ferricstorecapabilities) | text form only | See what this server can do |
| [`ACL`](server.md#acl) | text form only | Manage users |
| [`CLUSTER.ROLE`](server.md#clusterrole) | 779 | See what this member is |
| [`CLUSTER.PROMOTE`](server.md#clusterpromote) | 777 | Make a replica a voter |
| [`CLUSTER.DEMOTE`](server.md#clusterdemote) | 778 | Make a voter a replica |
| [`CLUSTER.UPGRADE`](server.md#clusterupgrade) | text form only | Finish an upgrade of a group |

## In the SDKs

Each SDK documents its methods with examples of their own:
[Python](https://github.com/ferricstore/ferricstore-python),
[TypeScript](https://github.com/ferricstore/ferricstore-typescript),
[Go](https://github.com/ferricstore/ferricstore-go),
[Java](https://github.com/ferricstore/ferricstore-java),
[Elixir](https://github.com/ferricstore/ferricstore-elixir). These are the
client's methods; in Elixir, functions of `FerricStore.Flow`. For everyday work
their queues and workflows are easier: they claim, retry and complete for you. In
TypeScript they also [extend the lease](claiming.md#flowextend_lease) of a long
job; in the others that is yours to do.

| Command | Python | TypeScript | Go | Java | Elixir |
|---|---|---|---|---|---|
| `APPROVAL.APPROVE` | `approval_approve` | `approvalApprove` | `ApprovalApprove` | `flowGovernance().approvalApprove` |  |
| `APPROVAL.GET` | `approval_get` | `approvalGet` | `ApprovalGet` | `flowGovernance().approvalGet` |  |
| `APPROVAL.LIST` | `approval_list` | `approvalList` | `ApprovalList` | `flowGovernance().approvalList` |  |
| `APPROVAL.REJECT` | `approval_reject` | `approvalReject` | `ApprovalReject` | `flowGovernance().approvalReject` |  |
| `APPROVAL.REQUEST` | `approval_request` | `approvalRequest` | `ApprovalRequest` | `flowGovernance().approvalRequest` |  |
| `ATTRIBUTES` | `attributes` | `attributes` | `Attributes` | `flowInsights().attributes` |  |
| `ATTRIBUTE_VALUES` | `attribute_values` | `attributeValues` | `AttributeValues` | `flowInsights().attributeValues` |  |
| `BUDGET.COMMIT` | `budget_commit` | `budgetCommit` | `BudgetCommit` | `flowGovernance().budgetCommit` |  |
| `BUDGET.GET` | `budget_get` | `budgetGet` | `BudgetGet` | `flowGovernance().budgetGet` |  |
| `BUDGET.LIST` | `budget_list` | `budgetList` | `BudgetList` | `flowGovernance().budgetList` |  |
| `BUDGET.RELEASE` | `budget_release` | `budgetRelease` | `BudgetRelease` | `flowGovernance().budgetRelease` |  |
| `BUDGET.RESERVE` | `budget_reserve` | `budgetReserve` | `BudgetReserve` | `flowGovernance().budgetReserve` |  |
| `CANCEL` | `cancel` | `cancel` | `Cancel` | `cancel` | `cancel` |
| `CANCEL_MANY` | `cancel_many` | `cancelMany` | `CancelMany` | `cancelMany` |  |
| `CIRCUIT.CLOSE` | `circuit_close` | `circuitClose` | `CircuitClose` | `flowGovernance().circuitClose` |  |
| `CIRCUIT.GET` | `circuit_get` | `circuitGet` | `CircuitGet` | `flowGovernance().circuitGet` |  |
| `CIRCUIT.OPEN` | `circuit_open` | `circuitOpen` | `CircuitOpen` | `flowGovernance().circuitOpen` |  |
| `CLAIM_DUE` | `claim_due` | `claimDue` | `ClaimDue` | `claimDue` | `claim_due` |
| `COMPLETE` | `complete` | `complete` | `Complete` | `complete` | `complete` |
| `COMPLETE_AND_CLAIM` | `complete_jobs_and_claim_jobs` | `completeJobsAndClaimJobs` | `CompleteAndClaim` | `completeAndClaim` | `complete_and_claim` |
| `COMPLETE_MANY` | `complete_many` | `completeMany` | `CompleteMany` | `completeMany` | `complete_many` |
| `CREATE` | `create` | `create` | `Create` | `create` | `create` |
| `CREATE_MANY` | `create_many` | `createMany` | `CreateMany` | `createMany` | `create_many` |
| `EFFECT.COMPENSATE` | `effect_compensate` | `effectCompensate` | `EffectCompensate` | `effectCompensate` |  |
| `EFFECT.CONFIRM` | `effect_confirm` | `effectConfirm` | `EffectConfirm` | `effectConfirm` |  |
| `EFFECT.FAIL` | `effect_fail` | `effectFail` | `EffectFail` | `effectFail` |  |
| `EFFECT.GET` | `effect_get` | `effectGet` | `EffectGet` | `effectGet` |  |
| `EFFECT.RESERVE` | `effect_reserve` | `effectReserve` | `EffectReserve` | `effectReserve` |  |
| `EXTEND_LEASE` | `extend_lease` | `extendLease` | `ExtendLease` | `extendLease` |  |
| `FAIL` | `fail` | `fail` | `Fail` | `fail` | `fail` |
| `FAIL_MANY` | `fail_many` | `failMany` | `FailMany` | `failMany` |  |
| `FORK` | `fork` | `fork` | `Fork` | `flowForks().fork` |  |
| `FORK.CANCEL` | `fork_cancel` | `forkCancel` | `ForkCancel` | `flowForks().cancel` |  |
| `FORK.GET` | `fork_get` | `forkGet` | `ForkGet` | `flowForks().get` |  |
| `GET` | `get` | `get` | `Get` | `get` | `get` |
| `GOVERNANCE.LEDGER` | `governance_ledger` | `governanceLedger` | `GovernanceLedger` | `flowGovernance().ledger` |  |
| `GOVERNANCE.OVERVIEW` | `governance_overview` | `governanceOverview` | `GovernanceOverview` | `flowGovernance().overview` |  |
| `HISTORY` | `history` | `history` | `History` | `history` | `history` |
| `INFO` | `info` | `info` | `Info` | `flowInfo` |  |
| `LIMIT.GET` | `limit_get` | `limitGet` | `LimitGet` | `flowGovernance().limitGet` |  |
| `LIMIT.LEASE` | `limit_lease` | `limitLease` | `LimitLease` | `flowGovernance().limitLease` |  |
| `LIMIT.LIST` | `limit_list` | `limitList` | `LimitList` | `flowGovernance().limitList` |  |
| `LIMIT.RELEASE` | `limit_release` | `limitRelease` | `LimitRelease` | `flowGovernance().limitRelease` |  |
| `LIMIT.SPEND` | `limit_spend` | `limitSpend` | `LimitSpend` | `flowGovernance().limitSpend` |  |
| `POLICY.GET` | `policy_get` | `policyGet` | `PolicyGet` | `policyGet` | `policy_get` |
| `POLICY.SET` | `install_policy` | `installPolicy` | `InstallPolicy` | `installPolicy` | `policy_set` |
| `PUSH.SUBSCRIBE` | `open_push_subscription` | `openFlowPushSubscription` | `OpenPushSubscription` | `openPushSubscription` | `open_push_subscription` |
| `QUERY` | `query` | `query` | `FlowQuery` | `flowQuery` | `query` |
| `QUERY.INDEXES` | `query_indexes` | `queryIndexes` | `FlowQueryIndexes` | `flowInsights().queryIndexes` | `query_indexes` |
| `RECLAIM` | `reclaim` | `reclaim` | `Reclaim` | `reclaim` |  |
| `RELEASE` | `release` | `release` | `Release` | `release` | `release` |
| `RELEASE_MANY` | `release_many` | `releaseMany` | `ReleaseMany` | `releaseMany` | `release_many` |
| `RETENTION_CLEANUP` | `retention_cleanup` | `retentionCleanup` | `RetentionCleanup` | `retentionCleanup` |  |
| `RETRY` | `retry` | `retry` | `Retry` | `retry` | `retry` |
| `RETRY_MANY` | `retry_many` | `retryMany` | `RetryMany` | `retryMany` |  |
| `REWIND` | `rewind` | `rewind` | `Rewind` | `rewind` |  |
| `RUN_STEPS_MANY` | `run_steps_many` | `runStepsMany` | `RunStepsMany` | `flowSteps().runMany` |  |
| `SCHEDULE.CREATE` | `schedule_create` | `scheduleCreate` | `ScheduleCreate` | `flowSchedules().create` |  |
| `SCHEDULE.DELETE` | `schedule_delete` | `scheduleDelete` | `ScheduleDelete` | `flowSchedules().delete` |  |
| `SCHEDULE.FIRE` | `schedule_fire` | `scheduleFire` | `ScheduleFire` | `flowSchedules().fire` |  |
| `SCHEDULE.FIRE_DUE` | `schedule_fire_due` | `scheduleFireDue` | `ScheduleFireDue` | `flowSchedules().fireDue` |  |
| `SCHEDULE.GET` | `schedule_get` | `scheduleGet` | `ScheduleGet` | `flowSchedules().get` |  |
| `SCHEDULE.LIST` | `schedule_list` | `scheduleList` | `ScheduleList` | `flowSchedules().list` |  |
| `SCHEDULE.PAUSE` | `schedule_pause` | `schedulePause` | `SchedulePause` | `flowSchedules().pause` |  |
| `SCHEDULE.RESUME` | `schedule_resume` | `scheduleResume` | `ScheduleResume` | `flowSchedules().resume` |  |
| `SIGNAL` | `signal` | `signal` | `Signal` | `signal` | `signal` |
| `SPAWN_CHILDREN` | `spawn_children` | `spawnChildren` | `SpawnChildren` | `spawnChildren` |  |
| `START_AND_CLAIM` | `start_and_claim` | `startAndClaim` | `StartAndClaim` | `startAndClaim` |  |
| `STATS` | `stats` | `stats` | `Stats` | `flowInsights().stats` |  |
| `STEP_CONTINUE` | `step_continue` | `stepContinue` | `StepContinue` | `flowSteps().stepContinue` | `step` |
| `TRANSITION` | `transition` | `transition` | `Transition` | `transition` | `transition` |
| `TRANSITION_MANY` | `transition_many` | `transitionMany` | `TransitionMany` | `transitionMany` |  |
| `VALUE.MGET` | `value_mget` | `valueMGet` | `ValueMGet` | `valueMGet` | `value_mget` |
| `VALUE.PUT` | `value_put` | `valuePut` | `ValuePut` | `valuePut` | `value_put` |

Where a cell is empty, send the command by its name: `client.command(...)`, in
Go `Command`, in Elixir `FerricStore.command/4` for the text form and
`FerricStore.SDK.request/4` for the typed one. All the names begin
with `FLOW.`, left out here.
