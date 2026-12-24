# Quickstart

In ten minutes: start a node, give it an order to look after, take the order
through two steps, let a step fail and a worker crash, and look at what
happened. Then the same from Python, TypeScript, Go, Java or Elixir.

**What it is for.** Work that takes several steps, or that must not get lost when
a process dies: orders, sign-ups, payments, document pipelines, agents. Your code
does the work. ferricstore2 remembers how far each piece of work has come, hands
it to one worker at a time, and gives it to the next one when a worker goes away.

## 1. Start a node

```sh
VERSION=0.2.13 PLATFORM=darwin-arm64  # or darwin-x64, linux-x64, linux-arm64
curl -L https://github.com/ferricstore/ferricstore2/releases/download/v$VERSION/ferricstore2-v$VERSION-$PLATFORM.tar.gz | tar -xz
./ferricstore2-v$VERSION-$PLATFORM/ferricstore2 --data-dir ./flows --http-enabled true --http-console-enabled true
```

It is ready when it prints `READY port=6388 ... http_port=8080`. SDKs use port
6388. Port 8080 is for `curl`, and for the console at
<http://127.0.0.1:8080/console>: sign in as `default`, with any password.

In another terminal, make a helper to send one command:

```sh
fs() { curl -s -u default: http://127.0.0.1:8080/v1/commands -d "{\"commands\":[$1]}"; echo; }

fs '["PING"]'
```

```json
{"results":[{"status":"ok","value":"PONG"}]}
```

From here on, `>` is what to send with `fs`, and under it is the `value` that
comes back. `...` stands for fields that are left out.

## 2. Create a Flow

A **Flow** is one piece of work. It has an id that you choose, a **type**, a
**state** and a payload:

```fs
> ["FLOW.CREATE", "order-1", "TYPE", "order", "STATE", "charge", "PAYLOAD", "3 books"]
"OK"
> ["FLOW.GET", "order-1", "PAYLOAD"]
{"id": "order-1", "type": "order", "state": "charge", "payload": "3 books",
 "attempts": 0, "version": 1, ...}
```

It is on disk now. Stop the node, start it again, and the order is still there.

## 3. Be a worker

A worker asks for work of a type that is due, and says who it is. The answer has
two values that prove the worker holds the Flow, the `lease_token` and the
`fencing_token`:

```fs
> ["FLOW.CLAIM_DUE", "order", "STATE", "charge", "WORKER", "w1"]
[{"id": "order-1", "run_state": "charge", "payload": "3 books",
  "lease_token": "w1:1798150508151:1", "fencing_token": 1, ...}]
```

Now charge the card, in your own code. Then move the order to its next step, and
give both values back. **Take yours from the answer above**, here and below:

```fs
> ["FLOW.TRANSITION", "order-1", "running", "ship", "LEASE_TOKEN", "w1:1798150508151:1", "FENCING", 1]
"OK"
```

Any worker may take the next step, on this machine or on another:

```fs
> ["FLOW.CLAIM_DUE", "order", "STATE", "ship", "WORKER", "w2"]
[{"id": "order-1", "run_state": "ship", "payload": "3 books",
  "lease_token": "w2:1798150508161:2", "fencing_token": 2, ...}]
> ["FLOW.COMPLETE", "order-1", "w2:1798150508161:2", "FENCING", 2, "RESULT", "parcel 812"]
"OK"
> ["FLOW.GET", "order-1", "FULL"]
{"id": "order-1", "type": "order", "state": "completed", "payload": "3 books",
 "result": "parcel 812", "version": 5, ...}
```

`completed` is an end: nobody can claim it any more.

## 4. When a step fails

Say so with `FLOW.RETRY`, and the Flow comes back by itself after a moment, which
grows with each try. After three retries it ends as `failed`. A
[policy](commands/policies.md) changes the numbers for a type.

```fs
> ["FLOW.CREATE", "order-2", "TYPE", "order", "STATE", "charge", "PAYLOAD", "1 lamp"]
"OK"
> ["FLOW.CLAIM_DUE", "order", "STATE", "charge", "WORKER", "w1"]
[{"id": "order-2", "run_state": "charge", "lease_token": "w1:1798150508176:1",
  "fencing_token": 1, ...}]
> ["FLOW.RETRY", "order-2", "w1:1798150508176:1", "FENCING", 1, "ERROR", "bank did not answer"]
"OK"
> ["FLOW.GET", "order-2", "PAYLOAD"]
{"id": "order-2", "state": "charge", "attempts": 1, "error": "bank did not answer",
 "next_run_at_ms": 1798150509084, ...}
```

The order is in `charge` again, with one attempt counted, and is due in about a
second. A worker can wait for it: `BLOCK` keeps the claim open until there is
work, for as long as you say:

```fs
> ["FLOW.CLAIM_DUE", "order", "STATE", "charge", "WORKER", "w1", "BLOCK", 5000]
[{"id": "order-2", "run_state": "charge", "attempts": 1,
  "lease_token": "w1:1798150509089:2", "fencing_token": 2, ...}]
> ["FLOW.COMPLETE", "order-2", "w1:1798150509089:2", "FENCING", 2]
"OK"
```

## 5. When a worker crashes

A claim is a **lease**. It ends after 30 seconds, or after `LEASE_MS`, and then
the Flow is due again. So a crash needs no clean-up. Here `w1` takes an order for
a tenth of a second and is never heard of again:

```fs
> ["FLOW.CREATE", "order-3", "TYPE", "order", "STATE", "charge"]
"OK"
> ["FLOW.CLAIM_DUE", "order", "STATE", "charge", "WORKER", "w1", "LEASE_MS", 100]
[{"id": "order-3", "run_state": "charge", "lease_token": "w1:1798150509105:1",
  "fencing_token": 1, ...}]
# wait 300 ms: w1 crashed
> ["FLOW.CLAIM_DUE", "order", "STATE", "charge", "WORKER", "w2"]
[{"id": "order-3", "run_state": "charge", "lease_token": "w2:1798150509413:2",
  "fencing_token": 2, ...}]
> ["FLOW.COMPLETE", "order-3", "w1:1798150509105:1", "FENCING", 1]
{"error": {"code": "error", "message": "ERR stale flow lease", ...}}
> ["FLOW.COMPLETE", "order-3", "w2:1798150509413:2", "FENCING", 2]
"OK"
```

`w1` was only slow and came back too late: its answer is refused, because `w2`
holds the order now. But the card may have been charged by both. So give the
payment provider an idempotency key, such as `order-3-charge`, and it charges
once. [Doing the work twice](concepts.md#a-step-can-run-twice) says more.

## 6. Wait for a time, or for an event

`RUN_AT` is a time in milliseconds since 1970. Before it, nobody gets the Flow:

```fs
> ["FLOW.CREATE", "remind-1", "TYPE", "reminder", "RUN_AT", 4102444800000]
"OK"
> ["FLOW.CLAIM_DUE", "reminder", "WORKER", "w1"]
[]
```

To wait for a customer or a webhook, put the Flow in a state that no worker asks
for, and send a signal when it happens:

```fs
> ["FLOW.CREATE", "order-4", "TYPE", "order", "STATE", "awaiting_payment"]
"OK"
> ["FLOW.SIGNAL", "order-4", "SIGNAL", "paid", "IF_STATE", "awaiting_payment", "TRANSITION_TO", "ship"]
"OK"
> ["FLOW.GET", "order-4"]
{"id": "order-4", "state": "ship", ...}
```

## 7. See what happened

Every change is an event with its time:

```fs
> ["FLOW.HISTORY", "order-2"]
[["1798150508172-1", {"event": "created", "state": "charge", ...}],
 ["1798150508176-2", {"event": "claimed", "state": "running", ...}],
 ["1798150508181-3", {"event": "retry", "state": "charge", ...}],
 ["1798150509089-4", {"event": "claimed", "state": "running", ...}],
 ["1798150509096-5", {"event": "completed", "state": "completed", ...}]]
```

Or ask for all orders in a state. A query looks into one partition, so give your
Flows one, such as the customer or the tenant they belong to:

```fs
> ["FLOW.CREATE", "order-5", "TYPE", "order", "STATE", "charge", "PARTITION", "acme"]
"OK"
> ["FLOW.QUERY", "FQL1",
   "FROM runs WHERE partition_key = @customer AND state = @state ORDER BY updated_at_ms DESC LIMIT 10 RETURN RECORDS (run_id, type, state)",
   "customer", "acme", "state", "charge"]
{"records": [{"id": "order-5", "state": "charge", "type": "order"}], ...}
```

[Querying Flows](flow-query.md) has all of it. The console shows the same with a
mouse. A worker sees Flows with a partition when it names it, `"PARTITION", "acme"`,
or says `"PARTITION", "ANY"`.

## The same from a program

The SDKs do the claiming, retrying and completing. You write the function that
does the work. Each program below puts an order in a queue and works on it; start
two of them, and they share the work. Give a worker a lease longer than its
longest job, or [extend it](commands/claiming.md#flowextend_lease) while it runs.

**Python** (`pip install ferricstore`)

```python
from ferricstore import QueueClient

orders = QueueClient.from_url("ferric://127.0.0.1:6388").queue(type="order")
orders.enqueue("order-1", payload=b"3 books", idempotent=True)


def ship(job):
    print(job.id, job.payload)
    return b"shipped"


orders.worker(concurrency=10).run(ship)
```

**TypeScript** (`npm install @ferricstore/ferricstore`)

```ts
import { FerricStoreClient, JsonCodec, QueueClient } from "@ferricstore/ferricstore";

const flow = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", { codec: new JsonCodec() });
const orders = new QueueClient(flow).queue("order");
await orders.enqueue("order-1", { payload: { books: 3 }, idempotent: true });

await orders.worker({ worker: "shipper-1", concurrency: 10 }).run(async (job) => {
  console.log(job.id, job.payload);
  return { shipped: true };
});
```

With `npm install @ferricstore/ferricstore2` as well, a program can start the
node itself: [An embedded node](embedded.md).

**Go** (`go get github.com/ferricstore/ferricstore-go`)

```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	ferricstore "github.com/ferricstore/ferricstore-go"
)

func main() {
	ctx := context.Background()
	client := ferricstore.NewClient("127.0.0.1:6388", ferricstore.WithCodec(ferricstore.JSONCodec{}))
	defer client.Close()

	orders := ferricstore.NewQueueClient(client).Queue("order")
	if _, err := orders.Enqueue(ctx, "order-1", map[string]any{"books": 3}, ferricstore.CreateOptions{
		Idempotent: ferricstore.Bool(true),
	}); err != nil {
		log.Fatal(err)
	}

	ship := func(ctx context.Context, job ferricstore.FlowRecord) error {
		fmt.Println(job.ID, job.Payload)
		return nil // an error here means: try again later
	}
	if _, err := orders.Worker("shipper-1", ship, ferricstore.WorkerOptions{Concurrency: 10}).RunForever(ctx, 50*time.Millisecond); err != nil {
		log.Fatal(err)
	}
}
```

**Java** (Maven: `io.github.ferricstore:ferricstore-java`)

```java
import com.ferricstore.*;
import java.util.Map;

public class Orders {
  public static void main(String[] args) throws Exception {
    try (FerricStoreClient client = FerricStoreClient.connect("ferric://127.0.0.1:6388", new JsonCodec())) {
      Queue orders = new QueueClient(client).queue("order");
      orders.enqueue("order-1", Map.of("books", 3));

      try (QueueWorkerSession worker = orders.worker("shipper-1").concurrency(10).openSession(job -> {
        System.out.println(job.id() + " " + job.payload());
        return Map.of("shipped", true);
      })) {
        while (true) {
          if (worker.runOnce().claimed() == 0) Thread.sleep(50);
        }
      }
    }
  }
}
```

**Elixir** (`{:ferricstore_sdk, "~> 0.21"}`)

```elixir
{:ok, client} = FerricStore.start_link(url: "ferric://127.0.0.1:6388")

orders = FerricStore.Queue.new(client, "order", worker: "shipper-1")
FerricStore.Queue.enqueue(orders, "order-1", payload: "3 books")

FerricStore.Queue.run_once(orders, fn job ->
  IO.inspect({job["id"], job["payload"]})
  "shipped"
end)
```

If the function fails, the Flow is retried after a while; in Elixir it ends as
`failed`. If the program dies, the Flow goes to another one when its lease ends.

## What to read next

| To | Read |
|---|---|
| understand types, states, leases, partitions and how they fit | [The ideas](concepts.md) |
| look up a command, its options and an example | [Commands](commands/README.md) |
| know what an error means and whether to try again | [Errors](errors.md) |
| run it for real: memory, disk, backup, a group of three | [Running ferricstore2](../deploy/README.md) |
| set something | [Settings](configuration.md) |
| start it from inside your application | [An embedded node](embedded.md) |
