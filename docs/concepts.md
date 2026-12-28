# The ideas

What the words mean, how they fit together, and which one to reach for. Each
part links to the commands that do it. To try them, start with the
[quickstart](quickstart.md).

## What it does, and what it leaves to you

ferricstore2 remembers pieces of work and hands them out. For each one it keeps
what it is, how far it has come, who works on it now and what happened so far.
Your workers do the work, in any language, and say how it went.

It does not run your code, and it does not replay it. A workflow here is not a
function that is run again from the top after a crash. It is a record that moves
from state to state when a worker says so. What was moved stays moved.

| You want | Then use |
|---|---|
| a job queue: send mails, resize pictures | one type, one state, a [queue worker](quickstart.md#the-same-from-a-program) |
| a process of several steps: order, charge, pack, ship | one type, [a state for each step](#states) |
| to wait for a payment, a person or a webhook | a state nobody claims, and a [signal](commands/values-and-signals.md#flowsignal) |
| to do something tomorrow | [`RUN_AT`](commands/lifecycle.md#flowcreate) |
| to do something every night | a [schedule](commands/schedules.md) |
| to split work up and join it again | [children](commands/children.md) |
| an agent whose steps cost money and need approval | states, and [governance](commands/governance.md) |
| messages of one conversation in order | a [`fifo` state](commands/policies.md#flowpolicyset), the conversation as partition |

## Flows

A **Flow** is one piece of work: one order, one mail, one document. It has

- an **id** you choose. Take one that says what it is, such as `order-1042`.
  Creating it a second time is refused, so a web request that is sent twice
  cannot start the work twice;
- a **type**, such as `order`. Workers ask for work by type, and a
  [policy](commands/policies.md) holds for a type;
- a **state**, which says what has to happen next;
- a **payload**, the input. When it ends it has a **result** or an **error**;
- a **history**: every change with its time and its worker.

A Flow that ended is kept for 7 days unless you say otherwise, and is then
removed with its history.

## States

A state names the step a Flow is *waiting for*. Choose them yourself; there is
nothing to declare first. An order may go `charge`, `pack`, `ship`:

```text
create ──► charge ──► pack ──► ship ──► completed
           ▲    │
           └────┘                       or failed, or cancelled
         after a wait
```

A worker claims a Flow in one of these states, does the step, and moves it to the
next. While it is held its `state` is `running` and `run_state` says which step
it is. Three states are ends: `completed`, `failed` and `cancelled`.

One state for each step that can fail or wait by itself is a good size. Two
things that must be repeated together belong in one state.

```fs
> ["FLOW.CREATE", "order-1", "TYPE", "order", "STATE", "charge"]
"OK"
> ["FLOW.CLAIM_DUE", "order", "STATE", "charge", "WORKER", "cashier-1"]
[{"id": "order-1", "state": "running", "run_state": "charge",
  "lease_token": "cashier-1:1798150651754:1", "fencing_token": 1, ...}]
> ["FLOW.TRANSITION", "order-1", "running", "pack", "LEASE_TOKEN", "cashier-1:1798150651754:1", "FENCING", 1]
"OK"
> ["FLOW.GET", "order-1"]
{"id": "order-1", "state": "pack", "lease_owner": null, ...}
```

Letting go between two steps costs a round trip, and lets another worker take
the next one. A worker that wants to go on by itself says so with
[`FLOW.STEP_CONTINUE`](commands/claiming.md#flowstep_continue) in place of a
transition.

## Claims and leases

A worker **claims** work: "give me orders that wait for `charge`". What it gets is
its own for the time of a **lease**, 30 seconds unless it asks for more, and it
can [extend](commands/claiming.md#flowextend_lease) that while it works.

If the worker crashes, nobody has to notice. The lease ends, the Flow is due
again, and the next claim takes it. If the worker was only slow, whatever it
still sends is refused, because its **lease token** and **fencing token** are no
longer the ones that hold.

The tokens are for your other systems too. The fencing token goes up with every
claim, so a database that remembers the highest one it saw can refuse a write
from a worker that is behind.

[Leases](commands/claiming.md#leases) shows it step by step.

## A step can run twice

A worker charges a card and then loses power before it can say so. The order is
due again, and the next worker charges the card a second time. No queue can
prevent this, because the card and the order are in two systems. What you can do:

1. **Make the step safe to repeat.** Give the payment provider an idempotency
   key made of the Flow's id and the step, `order-1-charge`. Nearly every
   provider takes one, and then it charges once.
2. **Where the other system takes no key, write down what you are about to do.**
   [`FLOW.EFFECT.RESERVE`](commands/governance.md#floweffectreserve) keeps it
   beside the Flow, so the next worker learns that somebody got this far and
   can look before it acts.

What the node does promise is that a Flow *moves* once: one transition, one
result, however many workers tried.

## Failing

| What happened | Say | Then |
|---|---|---|
| it may work later: a timeout, a busy service | [`FLOW.RETRY`](commands/lifecycle.md#flowretry) | it comes back after a wait that grows, 3 times unless the policy says otherwise, then ends as `failed` |
| it will never work: a card that does not exist | [`FLOW.FAIL`](commands/lifecycle.md#flowfail) | it ends as `failed` |
| nothing is wrong, but I have to stop: a deploy | [`FLOW.RELEASE`](commands/lifecycle.md#flowrelease) | another worker takes it at once, and no retry is used up |
| nobody wants it any more | [`FLOW.CANCEL`](commands/lifecycle.md#flowcancel) | it ends as `cancelled` |
| the worker died | nothing | the lease ends and another worker takes it |

A failed Flow is not lost. Once the bug is fixed, [rewind](commands/forks.md#flowrewind)
it to the step that broke and it runs again from there.

## Partitions

A **partition** is a group that a Flow belongs to: a tenant, a customer, a
conversation. It is optional. Give one when

- you want to ask questions about the group: a
  [query](flow-query.md) looks into one partition;
- workers should take work of one group, of the group they are
  [quick with](commands/claiming.md#flowclaim_due), or
  one at a time in order;
- users may see only their own: an [ACL rule](commands/server.md#acl) can name
  partitions.

Then it is part of the Flow's name. Every command about the Flow must say it, and
the same id in two partitions is two Flows. Without one, the node picks one from
the id and you never say it.

```fs
> ["FLOW.CREATE", "order-1", "TYPE", "sale", "PARTITION", "tenant-a", "PAYLOAD", "a lamp"]
"OK"
> ["FLOW.CREATE", "order-1", "TYPE", "sale", "PARTITION", "tenant-b", "PAYLOAD", "a chair"]
"OK"
> ["FLOW.GET", "order-1", "PARTITION", "tenant-b", "PAYLOAD"]
{"id": "order-1", "partition_key": "tenant-b", "payload": "a chair", ...}
> ["FLOW.CLAIM_DUE", "sale", "WORKER", "w1"]
[]
> ["FLOW.CLAIM_DUE", "sale", "WORKER", "w1", "PARTITION", "tenant-b"]
[{"id": "order-1", "partition_key": "tenant-b", ...}]
> ["FLOW.CLAIM_DUE", "sale", "WORKER", "w1", "PARTITION", "ANY"]
[{"id": "order-1", "partition_key": "tenant-a", ...}]
```

A claim without `PARTITION` takes Flows that were made without one. Say `ANY` to
take all.

## Payload, values, attributes

Four places to put data, and what each is for:

| Put it in | When | Example |
|---|---|---|
| the **payload** | it is the input of the work | the order's lines |
| a **[named value](commands/values-and-signals.md)** | a step makes it and a later one needs it; each has a name of its own and is sent only when asked for | the receipt, a 4 MB scan |
| an **attribute** | you want to find or count Flows by it | `region=eu`, `plan=free` |
| the **state meta** | it says something about the state the Flow is in now | who has to approve |

Payloads and values are bytes to the node: JSON, MessagePack, a picture. Up to
64 KiB they come along with the Flow. Larger ones stay on disk, the answer says
how large they are, and you fetch them
[by reference](commands/values-and-signals.md#flowvaluemget). The SDKs do that
by themselves.

A request carries 16 MiB at most, and a Flow takes 31 MiB with all it holds: its
payload, result and error, its named values, signals, effects and children. What
would make it larger [is refused](errors.md#messages-and-what-to-do), and the Flow
goes on as it was. What many Flows need goes in a
[shared value](commands/values-and-signals.md#flowvalueput), which each only
names. What is larger goes in a store for files, and the Flow has its address.

Queries can filter by any attribute at once. To list the values it takes and how
many Flows have each, name it in the type's policy as
[indexed](commands/policies.md#flowpolicyset).

## Policies

What all Flows of a type have in common goes in its **policy**: how often to
retry and how long to wait, what to do when the retries are used up, how long to
keep a Flow after its end, whether a state goes in order. Set it when you deploy.
[`FLOW.POLICY.SET`](commands/policies.md#flowpolicyset)

## Waiting

- **For a time:** `RUN_AT` on a create, a transition or a retry. A million Flows
  that wait cost nothing but their place in memory.
- **For something outside:** move the Flow to a state that no worker claims, such
  as `awaiting_payment`, and [signal](commands/values-and-signals.md#flowsignal)
  it when the webhook comes. No worker sits and waits.
- **For other Flows:** [spawn children](commands/children.md), and the parent
  goes on when they are done.
- **As a worker, for work:** `BLOCK` on a claim. The answer comes the moment
  something is due, so there is no need to ask again and again.

## Going back, and trying another way

Because the history is kept, a Flow can be put back to any point of it
([rewind](commands/forks.md#flowrewind)), or copies of it can start from there
([fork](commands/forks.md#flowfork)): the same conversation from the same
question with two prompts, three runs of each, without touching the original.

## When an answer says `OK`

The change is on disk before the answer is sent. In a [group of
nodes](../deploy/README.md#a-group-how-members-find-each-other) it is on the
disks of most of them, so a machine can burn down and nothing that was answered
is lost. If the connection breaks before the answer comes, you do not know:
[Is it safe to send again?](errors.md#is-it-safe-to-send-again) says what to do.

A node near the end of its memory or its disk refuses *new* Flows as `busy` and
goes on finishing the ones it has. With hardly any memory left it refuses as well
what only adds to it, such as a value or a signal that moves nothing. The SDKs
wait and send again.

## Two servers

The FerricStore SDKs talk to two servers:

| | [FerricStore](https://github.com/ferricstore/ferricstore) | ferricstore2 |
|---|---|---|
| Flows: queues, workflows, schedules, governance | yes | yes |
| key-value, lists, streams, pub/sub, transactions | yes | no: `ERR command ... is not supported by this server` |
| written in | Elixir | Rust |
| runs inside your application | in an Elixir one | [in any, as a child process](embedded.md) |

A program that only uses Flows runs on either one, and changes the address to
move.
