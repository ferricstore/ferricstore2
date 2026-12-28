# An embedded node

`ferricstore2` can run as a child process of your application: one binary, one
data directory, no server to install or look after. The application talks to it
over loopback TCP with the same SDK, so moving to a node of its own later changes
the address and nothing else.

It serves the Flow API: queues, workflows, [queries and history](flow-query.md),
schedules, governance and forks ([every command](commands/README.md)). It serves
no key-value commands, pub/sub or transactions, and none of the Elixir server's
`FERRICSTORE.TELEMETRY` commands.

## With an SDK

Two SDKs start, watch and stop the node for you. Both find the binary by an
option, by `FERRICSTORE_BINARY`, or on `PATH` ([getting a
binary](../deploy/README.md#getting-a-binary)).

- **TypeScript**: `FerricStoreClient.embedded()`, in the
  [SDK's README](https://github.com/ferricstore/ferricstore-typescript#embedded-node).
- **Elixir**: `FerricStore.embedded/1`, in the
  [SDK's README](https://github.com/ferricstore/ferricstore-elixir#readme).

Python, Go and Java have no launcher. Start the process as below; the Java SDK's
README shows it whole.

## Starting it yourself

```sh
ferricstore2 --host 127.0.0.1 --port 0 --data-dir ./flows --stop-with-stdin true
```

| Flag | Why |
|---|---|
| `--host 127.0.0.1` | only this machine reaches it |
| `--port 0` | the system picks a free port, so two applications never collide |
| `--data-dir` | where Flows are kept, between runs too. One node a directory: a second one ends with an error |
| `--stop-with-stdin true` | the node stops when its standard input closes, so it cannot outlive your process, however that ends |

Wait for one line on standard output, and take the port from it:

```text
READY port=53124 shards=8
```

`tls_port=` and `http_port=` follow when those listeners are on. The node takes
commands from that moment. Its log goes to standard error. If the process ends
before the line, the reason is the end of standard error.

In Python:

```python
import subprocess

node = subprocess.Popen(
    ["ferricstore2", "--host", "127.0.0.1", "--port", "0",
     "--data-dir", "./flows", "--stop-with-stdin", "true"],
    stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
)
ready = node.stdout.readline().split()  # ["READY", "port=53124", "shards=8"]
port = ready[1].removeprefix("port=")
# FlowClient.from_url(f"ferric://127.0.0.1:{port}")

node.stdin.close()  # stops the node
node.wait()
```

Keep the standard input open for as long as the node should run. A child started
with its input closed or at its end stops at once.

## Stopping it

Closing standard input stops the node at once. `SIGTERM` stops it cleanly: it
finishes what it is doing first ([Stopping](../deploy/README.md#stopping)). Either
way nothing that was answered is lost: a write is on disk before its answer.

## Settings worth knowing

- `--http-enabled true --http-port 0` adds [the HTTP API](transports/http.md), so
  `curl` works on the same node.
- `--shards` is how many threads serve Flows: one a CPU unless given, at most 16.
- `--max-node-inbound-bytes` is how much of all requests together the node holds
  in memory at once: 256 MiB unless given, or a sixteenth of the memory the node
  may use where that is less. The TypeScript and Elixir launchers set 64 MiB.
- `--max-memory` is how much memory the node may use, in bytes: all of the
  machine's or the container's unless given, so give it a part when it shares
  that with the application. Near it the node refuses new Flows as `busy`, and
  nearer still what only adds to it, such as a value
  ([Memory and disk](../deploy/README.md#memory-and-disk)). On macOS the node
  cannot tell what it holds, and refuses nothing for it.
- `--min-free-disk` is how much disk to keep free, in bytes. Below it the node
  refuses new Flows as `busy` too, on macOS as well: a laptop whose disk is
  nearly full gives this error. Make room, or set `0` to not look.
- `--client-clock true` lets a caller give the time (`now_ms`). It is for tests
  that need a fixed clock; leave it off otherwise.
- `--backup-dir` backs the node up while it runs ([Backup and
  restore](../deploy/README.md#backup-and-restore)).

[Settings](configuration.md) has the rest.
