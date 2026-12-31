# ferricstore2's documentation

New here? Read the [quickstart](quickstart.md), then [the ideas](concepts.md).

**Using it**

| To | Read |
|---|---|
| try it in ten minutes, with `curl` or from Python, TypeScript, Go, Java or Elixir | [Quickstart](quickstart.md) |
| understand Flows, states, leases, partitions, and which one to reach for | [The ideas](concepts.md) |
| look up a command: options, answer, an example that ran, and its name in your SDK | [Commands](commands/README.md) |
| find Flows by state, time or attribute | [Querying Flows](flow-query.md) |
| know what an error means, and whether to send the command again | [Errors](errors.md) |

**The commands, by what they are for**

| | |
|---|---|
| [Creating, changing and finishing](commands/lifecycle.md) | make Flows, move them from step to step, end them |
| [Claiming work](commands/claiming.md) | leases, waiting for work, steps in a row |
| [Values and signals](commands/values-and-signals.md) | results of steps, large data, webhooks and other events |
| [Parents and children](commands/children.md) | split work up and join it again |
| [Policies](commands/policies.md) | retries, retention, one at a time in order |
| [Keeping finished Flows](commands/archive.md) | in S3, after their retention |
| [Reading and counting](commands/reading.md) | history, queries, numbers for a dashboard |
| [Going back and trying another way](commands/forks.md) | run failed work again, compare two ways side by side |
| [Schedules](commands/schedules.md) | every night, every five minutes, once tomorrow |
| [Governance](commands/governance.md) | effects that happen once, approvals, budgets, limits, circuits |
| [The server](commands/server.md) | users and rights, a group's members, signing in |

**Running it**

| To | Read |
|---|---|
| start one, back it up, watch it, run a group of three | [Running ferricstore2](../deploy/README.md) |
| know what a setting does | [Settings](configuration.md) |
| start it from inside your application | [An embedded node](embedded.md) |
| talk to it without an SDK | [The HTTP API](transports/http.md), [the native protocol](transports/tcp.md) |

**Working on it**

| To | Read |
|---|---|
| build it and run its checks | [Development](development.md) |
| see how it is made, and why | [Architecture](architecture.md), [the decisions](adr/) |
| see what is ported from FerricStore | [The parity ledger](workflow-test-parity.md) |
