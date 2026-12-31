# ferricstore2

A workflow-only FerricStore server in Rust: durable Flows with leases, fencing, retries, schedules, governance, [queries and history](docs/flow-query.md), on one node or a replicated group. The FerricStore SDKs for TypeScript, Python, Go, Java and Elixir talk to it over the native TCP protocol or HTTP.

**It is incomplete, and its releases are pre-releases.** What of the Elixir server's workflow tests is ported, and what is not, is counted in [the parity ledger](docs/workflow-test-parity.md).

A Flow is a piece of work that takes several steps or must not get lost: an order, a sign-up, a document pipeline, an agent. Your workers do the work, in any language; the node remembers how far each Flow has come, hands it to one worker at a time, and gives it to the next one when a worker goes away.

| To | Read |
|---|---|
| try it in ten minutes | [Quickstart](docs/quickstart.md) |
| understand Flows, states, leases and partitions | [The ideas](docs/concepts.md) |
| look up a command, with its options and an example | [Commands](docs/commands/README.md) |
| find Flows, and see why a query is refused | [Querying Flows: FQL1](docs/flow-query.md) |
| know what an error means, and whether to send again | [Errors](docs/errors.md) |
| run it: memory, disk, backup, a group | [Running ferricstore2](deploy/README.md), [Settings](docs/configuration.md) |
| run it inside your application | [An embedded node](docs/embedded.md) |
| use it with `curl` | [the HTTP API](docs/transports/http.md) |

[All of the documentation](docs/README.md)

The design preserves explicit durable workflow transitions, leases, fencing, retries and workflow queries. It does not port the general Redis-compatible database or replay arbitrary user code.

Values above 64 KiB do not stay in memory. A running Flow's payload, result or error moves to disk once it has waited 2 s, and a finished Flow's values go with it to the cold files, as Elixir keeps values above `hot_cache_max_value_size` (64 KiB) on disk only. Reads are unchanged: inline up to 64 KiB, larger ones reported with their size and read with `FLOW.VALUE.MGET` ([ADR-029](docs/adr/029-big-values-on-disk.md)). A value that was replaced stays while an event of the Flow's history or another Flow names it, and is freed then ([ADR-069](docs/adr/069-an-old-value-goes-when-nothing-names-it.md)).

With `FERRICSTORE_HTTP_ENABLED=true` the node also serves the FerricStore HTTP protocol (`POST /v1/commands`, JSON or MessagePack, HTTP Basic sign-in as an ACL user), so the SDKs' HTTP transports and plain `curl` reach it without a socket held open ([the HTTP API](docs/transports/http.md), [ADR-038](docs/adr/038-http-api-and-console.md)). `FERRICSTORE_HTTP_CONSOLE_ENABLED=true` adds a console at `/console` on that listener: pages for looking at Flows, schedules and governance and for acting on them, each change asked about first, signed in as an ACL user ([Console](docs/transports/http.md#console)).

A worker's connection that waits for its next job costs the node about 2 KB of memory, about what a bare Erlang process takes: a million connections that had sent nothing measured 1.9 GB on Linux, and one that has sent Flow commands 2.2 KB, beside the operating system's own memory for their sockets ([ADR-039](docs/adr/039-what-a-waiting-connection-holds.md), [Connections](deploy/README.md#connections)).

A claim can say which partitions it would rather have (`prefer_partitions`, best first) and still take anything else in its scope in the same request: a GPU worker keeps taking work for the model it has loaded, and swaps only when that runs out. A Flow is never passed over for one that fell due `prefer_window_ms` (a minute unless given) or more after it, priority comes before preference, and a new Flow wakes a waiting claim that prefers its partition first ([ADR-050](docs/adr/050-a-claim-names-partitions-it-prefers.md)).

It can say the same of states (`prefer_states`): a worker that serves several steps of a workflow and has one of them warm keeps to that step while it has work ([ADR-066](docs/adr/066-a-claim-names-the-states-it-prefers.md)). And workers need not be told by hand which partitions are theirs: each sends `FLOW.WORKER_HEARTBEAT`, and the node shares the partitions of a pool out among those that live. When one goes, the others take over what it had and nothing else moves ([Worker heartbeat](docs/commands/claiming.md#flowworker_heartbeat), [ADR-067](docs/adr/067-workers-tell-that-they-live.md)).

Finished Flows can be kept for years without filling the node: a type's policy names a class, and when their retention ends its Flows go to an S3 bucket, with history and values. They are read back, listed, brought back or erased there by id ([Keeping finished Flows](docs/commands/archive.md), [Finished Flows in S3](deploy/README.md#finished-flows-in-s3), [ADR-068](docs/adr/068-finished-flows-are-kept-in-s3.md)).

A node backs itself up while it runs (`--backup-dir`), on its own or as a member of a group: its log every 5 s and everything once a day, so any moment of the last 7 days can be restored with `ferricstore2 restore --at <time>`, checked with `ferricstore2 backup verify`, and looked at on hold (`--hold true`) before any work is handed out. A restored directory, or any lone node's, then founds a new group ([Backup and restore](deploy/README.md#backup-and-restore), [ADR-049](docs/adr/049-backup-and-restore-of-a-node.md), [ADR-052](docs/adr/052-backup-of-a-group.md)).

`GET /metrics` on the health port tells Prometheus what a node did and how it stands: the Flows that wait and how long the oldest has, what was decided, the log's sync times, each member's lag, connections and the backup, with no Flow's name in it ([Metrics](deploy/README.md#metrics), [ADR-051](docs/adr/051-metrics-in-prometheus-text.md)).

A node stays within the memory and the disk it has: near the end of either it refuses new Flows as `busy`, which the SDKs retry, and goes on finishing the ones it has. With hardly any memory left it refuses values, plain signals and the like too ([Memory and disk](deploy/README.md#memory-and-disk), [ADR-054](docs/adr/054-a-node-stays-within-its-memory-and-disk.md), [ADR-056](docs/adr/056-a-node-with-no-memory-left-takes-only-what-frees-it.md)).

## Development

Use [the development guide](docs/development.md) for setup and local/CI checks, [architecture enforcement](docs/architecture-enforcement.md) for dependency/module rules and [test infrastructure](docs/testing-infrastructure.md) for source integrity, deterministic helpers and the incomplete workflow-parity gate.

Read [the handoff and next steps](docs/CONTINUE.md) to continue implementation from this foundation.

## Read in this order

1. [Architecture](docs/architecture.md): modules, structs, traits, dependencies and execution model.
2. [HTTP + TCP transport design](docs/transport-design.md): shared contract, detailed protocols, resource limits and [mutual reviews](docs/reviews/transport-review-record.md).
3. [Workflow evidence and parity](docs/notes/workflow-analysis.md).
4. [Raft and storage](docs/notes/raft-storage.md).
5. [Library decisions](docs/library-decisions.md) and [cache reuse/quality gates](docs/notes/rust-libraries-quality.md).
6. [Implementation plan](docs/implementation-plan.md).
7. [Existing Elixir test parity](docs/workflow-test-parity.md) and [test inventory](docs/workflow-test-inventory.md).
8. [Review record](docs/reviews/decisions.md) and [source provenance](docs/source-provenance.md).

## Status

Released as pre-releases ([releases](https://github.com/ferricstore/ferricstore2/releases)). The node runs alone and as a replicated group, with backup, metrics, TLS, users and the HTTP API. The development guide records the checks, source-size limits and remaining gaps. Component tests and reference registration do not establish complete workflow parity, performance or production readiness.

Source checkout: ferricstore/ferricstore at `66586c596e271408d9184af32eb31cd7218c126e`, plus explicitly identified working-tree observations. Local original Elixir checkouts are preserved.

## License

Apache License 2.0; see [LICENSE](LICENSE).
