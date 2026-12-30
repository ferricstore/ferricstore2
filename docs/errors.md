# Errors

What a refusal looks like, what it means, and whether to send the command again.

## What an error looks like

A command that is refused changes nothing, but for the few whose row below says
otherwise. Its answer says why, and whether sending it again can help:

```fs
> ["FLOW.CREATE", "order-1", "TYPE", "order"]
"OK"
> ["FLOW.CREATE", "order-1", "TYPE", "order"]
{"error": {"code": "error", "message": "ERR flow already exists", "retry_after_ms": 0,
   "retryable": false, "safe_to_retry": false}}
```

| Field | What it says |
|---|---|
| `code` | The kind of error, for your program to look at. |
| `message` | What is wrong, for you. Do not take it apart in code: it may get clearer. |
| `retryable` | `true`: the same command can work a little later. |
| `safe_to_retry` | `true`: nothing of it ran, so sending it again does nothing twice. |
| `retry_after_ms` | How long to wait first. |

A refused [query](flow-query.md#errors) has more: `detail`, `hint` and
`position` say what is wrong, where, and what to write instead. A refusal by
[governance](commands/governance.md) has fields that say how much is left.

The SDKs raise an error of their language's kind with the same fields. They wait
and send again by themselves when the server says `busy` or `reroute`.

| `code` | It means | Do |
|---|---|---|
| `error` | The command was understood and refused. `message` says why. | See [below](#messages-and-what-to-do). |
| `bad_request` | The command or its options could not be read. | Correct it; sending it again gives the same. |
| `busy` | The node has too much waiting, or is near the end of its memory or disk. Nothing ran. Near that end only commands that start new Flows are refused, and with hardly any memory left also [those that only add to it](../deploy/README.md#memory-and-disk); claims, completions, retries, moves and `FLOW.SPAWN_CHILDREN` always go on. | Wait `retry_after_ms` and send it again. If it goes on: more workers, or [more room](../deploy/README.md#memory-and-disk). |
| `reroute` | This member does not lead its group, or knows no leader now. Nothing ran. | The SDKs go to the one that does. Over HTTP, send to the [leader](transports/http.md#clusters). |
| `deadline_exceeded` | HTTP: the request's time was up before this command began. It did not run. | Send it again, in a smaller batch. |
| `binary_reply` | HTTP: the answer is not text, and plain JSON cannot carry it. The command ran. | Ask in another [envelope](transports/http.md#envelopes). |
| `GOVERNANCE_...` | A budget, a limit, an approval or an effect says no. | See [Governance](commands/governance.md). |
| any other | A query was refused. | See [Querying Flows](flow-query.md#errors). |

HTTP also has errors for a whole request, such as 401 for a wrong password:
[A request refused whole](transports/http.md#a-request-refused-whole).

## Is it safe to send again?

Sometimes no answer comes: the network broke, or your own timeout was shorter.
Then you do not know whether the command ran. Send it again as it was; this is
what happens if the first one did run:

| Command | The second one | So |
|---|---|---|
| `FLOW.CREATE`, `FLOW.CREATE_MANY`, `FLOW.RUN_STEPS_MANY` | is refused: `ERR flow already exists` | It is there. With `IDEMPOTENT true` a create answers `OK`. |
| `FLOW.COMPLETE`, `FLOW.FAIL`, `FLOW.RETRY`, `FLOW.RELEASE`, `FLOW.TRANSITION`, and their `_MANY` | answers `OK` and changes nothing | Safe, with the same tokens. |
| `FLOW.CANCEL` | is refused: `ERR flow is terminal; use FLOW.REWIND` | It is cancelled, or ended before. |
| `FLOW.CLAIM_DUE`, `FLOW.RECLAIM` | gives *other* Flows | What the first one took comes back when its lease ends. |
| `FLOW.EXTEND_LEASE` | extends it again | Safe. |
| `FLOW.STEP_CONTINUE`, `FLOW.START_AND_CLAIM` | is refused | You lost the new lease token. Let the lease end, and claim the Flow. |
| `FLOW.SIGNAL` | writes a second signal | Give an `IDEMPOTENCY_KEY`, and it is written once. |
| `FLOW.SPAWN_CHILDREN` | answers `OK` and makes no more children | Safe, with the same `group_id` and children. |
| `FLOW.VALUE.PUT` | makes a second value; a named one stays as it is | Safe: an unused value goes away. |
| `FLOW.FORK` | answers the same copies | Safe. |
| `FLOW.REWIND` | rewinds again, if no worker took the Flow since | Give `EXPECT_STATE`, and the second one is refused. |
| `FLOW.SCHEDULE.CREATE` | is refused: `ERR flow already exists` | It is there. |
| `FLOW.SCHEDULE.FIRE` | makes a second Flow | Look with `FLOW.SCHEDULE.GET` first. |
| `FLOW.EFFECT.*` | answers `already_reserved` or `already_applied` | Safe. This is what effects are for. |
| `FLOW.APPROVAL.*` | is refused: `GOVERNANCE_CONFLICT` | It was asked, or decided. Read it with `FLOW.APPROVAL.GET`. |
| `FLOW.BUDGET.*` | answers the same | Safe, with the same `reservation_id`. |
| `FLOW.LIMIT.LEASE`, `FLOW.LIMIT.SPEND` | takes credits again | What the first one took comes back when its `ttl_ms` ends. |
| `FLOW.POLICY.SET` | sets the same again | Safe. With `EXPECTED_GENERATION`, the second one is refused. |
| every command that reads | reads | Safe. |

Here a worker did not get its `OK`, asks again, and nothing happens twice:

```fs
> ["FLOW.CREATE", "mail-1", "TYPE", "mail"]
"OK"
> ["FLOW.CLAIM_DUE", "mail", "WORKER", "w1", "RETURN", "jobs_compact"]
[["mail-1", "__flow_auto__:194", "w1:1798151023518:1", 1]]
> ["FLOW.COMPLETE", "mail-1", "w1:1798151023518:1", "FENCING", 1, "RESULT", "sent"]
"OK"
> ["FLOW.COMPLETE", "mail-1", "w1:1798151023518:1", "FENCING", 1, "RESULT", "sent"]
"OK"
> ["FLOW.HISTORY", "mail-1"]
[["1798151023508-1", {"event": "created", ...}],
 ["1798151023518-2", {"event": "claimed", ...}],
 ["1798151023527-3", {"event": "completed", ...}]]
```

What the node cannot undo is the work itself: the mail that was sent before the
worker lost its connection. See [A step can run twice](concepts.md#a-step-can-run-twice).

## Messages, and what to do

`ERR` begins the message of every refusal of this kind; `NOPERM`, `NOAUTH` and
`WRONGPASS` those about users.

**About the Flow**

| Message | Why | What to do |
|---|---|---|
| `ERR flow not found` | No Flow has this id, or its retention ended, or it has a partition and you did not name it. | Give the same `PARTITION` as when it was made. |
| `ERR flow already exists` | The id is taken. | Fine if it is your own retry: say `IDEMPOTENT true`. Else choose another id. |
| `ERR flow idempotency conflict` | The id is taken by a Flow with other content. | It is other work under a used id. Choose another id. |
| `ERR stale flow lease` | You do not hold the Flow any more, or never did: the lease ended and another worker has it, or it was moved or cancelled. | Drop the work; somebody else does it. If it happens often, ask for a longer `LEASE_MS`, or [extend](commands/claiming.md#flowextend_lease) it. |
| `ERR flow wrong state`, `ERR flow state mismatch` | It is not in the state you said. | Read it with `FLOW.GET`: somebody moved it first. |
| `ERR flow changed concurrently` | It changed while your command ran. | Read it, and decide again. |
| `ERR flow is terminal; use FLOW.REWIND` | It ended. | Leave it, or [rewind](commands/forks.md#flowrewind) it to run again. |
| `ERR flow running state is only entered by FLOW.CLAIM_DUE` | You named `running` as the state to go to. | Name the next step. |
| `ERR terminal flow state requires FLOW.COMPLETE, FLOW.FAIL, or FLOW.CANCEL` | You named `completed`, `failed` or `cancelled` as the state to go to. | Use the command that ends it. |
| `ERR flow fencing_token is required` | The command needs `FENCING`. | From the claim. For a Flow nobody holds: the `fencing_token` that `FLOW.GET` answers. |
| `ERR flow max_active_ms exceeded` | It lived longer than its `MAX_ACTIVE_MS` allows. | It ends as `failed`. Allow more in the type's policy. |
| `ERR flow is too large: it would take <n> bytes and may take at most <n>` | A Flow and all it holds take 31 MiB at most: its payload, result and error, named values, signals, effects and children, but not its history or the values it replaced. | Put what is large in a [shared value](commands/values-and-signals.md#flowvalueput) and give the Flow its reference, or start another Flow. This one goes on as it was. |
| `ERR flow parent is terminal` | The parent ended, and takes no more children. | |
| `CROSSSLOT Flow shared value refs must hash to the Flow shard` | The shared value was put for another partition than the Flow's. | Put it again with the `PARTITION` of the Flow ([shared values](commands/values-and-signals.md#flowvalueput)). |
| `CROSSSLOT Flow dependency keys must hash to the same shard` | The command joins Flows of different partitions, such as a parent and its children. | Give them the same `PARTITION`. |
| `ERR flow child group idempotency conflict` | The `group_id` was used with other children. | Name another group. |

**About order and policies**

| Message | Why | What to do |
|---|---|---|
| `ERR flow partition_key is required for fifo state` | A state that goes in order does so within a partition. | Give the Flow a `PARTITION`. |
| `ERR flow priority is not supported for fifo state` | The order is the order. | Leave `PRIORITY` out. |
| `ERR flow policy has no option <name>` | No policy, or no state in one, has an option of that name. Nothing was set. | Look for a typing error in the [options](commands/policies.md#flowpolicyset). |
| `ERR stale flow policy generation` | Somebody changed the policy since you read it. | Read it again with `FLOW.POLICY.GET`, and set it with the new generation. |

**About the command**

| Message | Why | What to do |
|---|---|---|
| `ERR syntax error` | Text form: an option this command does not have, or one without its value. | Compare with the command's [table](commands/README.md). An option that is only in the table's *Typed name* column needs the typed form. |
| `ERR native unknown flow option <name>` | Typed form: the same. | |
| `ERR wrong number of arguments for '<name>' command` | Something required is missing. | |
| `ERR command <name> is not supported by this server` | ferricstore2 serves Flows, not key-value commands. | Use a [FerricStore](concepts.md#two-servers) server for those. |
| `ERR flow command is too large: its Flows would take more than the <n> bytes they may take together` | `FLOW.SPAWN_CHILDREN` and `FLOW.FORK` make all their Flows or none, in one write of 31 MiB at most. Nothing was made. | Fewer at a time. A value they all have counts once for each: put it as a [shared value](commands/values-and-signals.md#flowvalueput) and give its reference. |
| `ERR reply exceeds the response limit` | The answer is larger than 64 MiB. The command ran. | Ask for fewer at a time, or read values [by reference](commands/values-and-signals.md#flowvaluemget). |
| `ERR too many blocked FLOW.CLAIM_DUE requests are waiting` | Too many workers wait on this node with `BLOCK`. | One claim for many jobs (`LIMIT`) in place of many claims. |

**About users**

| Message | Why | What to do |
|---|---|---|
| `NOAUTH Authentication required.` | The server wants a password. It does from the moment the first user with a password is on, also from programs that connected without one before. | Put the user in the URL: `ferric://alice:secret@host:6388`. See [`ACL`](commands/server.md#acl). |
| `NOAUTH session credentials changed` | The user got another password, was turned off or was removed after this connection signed in. | Sign in again with what is right now. |
| `WRONGPASS ...` | The name or the password is wrong, or the user is off or expired. So is a [temporary login](commands/server.md#temporary-logins) that ended: its connection is closed, and it cannot sign in again. | Ask for a new login; renew one before it ends. |
| `ERR this member has not reached its group since it started, ...` | A group's member just started and finds no leader, so it does not know who may come in. Over HTTP: 503 `authentication_unavailable`. | Try again, or another member. If it lasts, too few of the group's voters are up. |
| `NOPERM ...` | The user may not run this command, or not on this partition. | An administrator can allow it: [`ACL SETUSER`](commands/server.md#acl). |
| `NOPERM user '<name>' cannot give '<command>', which it may not run itself` | `ACL ISSUE` asked for more than the issuer has. The same for keys. | Ask for less, or give the issuer the right too. |
| `NOPERM this login is limited to some Flow types, ...` | A [temporary login](commands/server.md#temporary-logins) with `TYPE` sent a command that names no type and holds no lease, such as `FLOW.HISTORY`. | Issue it without `TYPE`. |

**About the node**

| Message | Why | What to do |
|---|---|---|
| `BUSY flow shards are overloaded, retry later` | See `busy` above. | |
| `REROUTE this member does not lead the slot; refresh SHARDS` | See `reroute` above. | |
| `ERR flow store unavailable` | The node could not write to its disk, or is stopping. It may have written before that. | Look at the node's log. Then [send it again](#is-it-safe-to-send-again). |
| `ERR this node is not in a group` | `CLUSTER.*` on a node that runs alone. | |
