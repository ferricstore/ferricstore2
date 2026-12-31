# Settings

Every setting of the node, what it is for, and when you would change it. A node
runs with one setting, `--data-dir`; the rest have defaults that suit most.
[Running ferricstore2](../deploy/README.md) tells how the parts work together.

Each setting has a flag and an environment variable. The flag wins when both are
given:

```sh
ferricstore2 --data-dir ./flows --port 7000
FERRICSTORE_DATA_DIR=./flows FERRICSTORE_NATIVE_PORT=7000 ferricstore2
```

A value that makes no sense, or a flag that does not exist, stops the node at
its start with a line that says so. A `FERRICSTORE_*` variable that the node does
not know is named in the log and ignored. Times are in milliseconds and sizes in
bytes, unless the name says otherwise. A switch takes `true` or `false`.

Four starting points:

```sh
# On your own machine, with curl and the console
ferricstore2 --data-dir ./flows --http-enabled true --http-console-enabled true

# A server for other machines, with health checks, metrics and a backup
ferricstore2 --data-dir /var/lib/ferricstore2 --host 0.0.0.0 --health-port 6380 --backup-dir /mnt/backup

# A child process of an application
ferricstore2 --data-dir ./flows --host 127.0.0.1 --port 0 --stop-with-stdin true

# One of three members of a group
ferricstore2 --data-dir /var/lib/ferricstore2 --host 0.0.0.0 --discovery static \
  --cluster-nodes node-a,node-b,node-c --advertise-host node-a
```

## Where it keeps its data and listens

| Flag | Variable | Default | What it does |
|---|---|---|---|
| `--data-dir` | `FERRICSTORE_DATA_DIR` | required | Where everything is kept. One node a directory. Put it on a local disk, not on a network share. |
| `--host` | `FERRICSTORE_BIND_HOST` | `127.0.0.1` | The address to listen on. `0.0.0.0` lets other machines in; then set [passwords](#who-may-do-what) and [TLS](#tls). |
| `--port` | `FERRICSTORE_NATIVE_PORT` | `6388` | The port SDKs connect to (`ferric://`). `0` lets the system pick a free one, which the `READY` line names. |
| `--health-port` | `FERRICSTORE_HEALTH_PORT` | off | Serves `/health/live`, `/health/ready` and [`/metrics`](../deploy/README.md#metrics) over HTTP. For Kubernetes, load balancers and Prometheus. |
| `--log-level` | `FERRICSTORE_LOG_LEVEL` | `info` | `debug`, `info`, `notice`, `warning` or `error`. `debug` also logs failed sign-ins and refused clients. |

## How much of the machine it uses

| Flag | Variable | Default | What it does |
|---|---|---|---|
| `--shards` | `FERRICSTORE_SHARDS` | one a CPU, at most 16; 16 in a group | How many parts the Flows are split into; each is worked on by itself. The same number on every member of a group. |
| `--threads` | `FERRICSTORE_THREADS` | one a CPU | Threads that serve connections. |
| `--max-memory` | `FERRICSTORE_MAX_MEMORY` | `auto` | The memory the node may use. Near it, new Flows are refused as `busy` and the rest goes on; nearer still, what only adds to the memory is refused too ([Memory and disk](../deploy/README.md#memory-and-disk)). `auto` is the container's limit, or all of the machine's; `0` does not look. Set it when the node shares its machine. It does nothing on macOS. |
| `--min-free-disk` | `FERRICSTORE_MIN_FREE_DISK` | `auto` | The disk space to keep free; below it, new Flows are refused as `busy`. `auto` is what finishing the Flows it has takes; `0` does not look. |
| `--max-new-backlog` | `FERRICSTORE_MAX_NEW_BACKLOG` | `16384` | How many changes that start Flows may wait in one shard. Past it they are answered `busy`, so that finishing work goes first. |
| `--max-backlog` | `FERRICSTORE_MAX_BACKLOG` | `65536` | How many changes of any kind may wait in one shard. |

[Memory and disk](../deploy/README.md#memory-and-disk) says how much a Flow
takes.

## How long it keeps Flows, and how it stops

| Flag | Variable | Default | What it does |
|---|---|---|---|
| `--retention-ms` | `FERRICSTORE_RETENTION_MS` | `604800000` (7 days) | How long a Flow is kept after it ends, where neither the Flow nor its type's [policy](commands/policies.md) says. |
| `--shutdown-grace-ms` | `FERRICSTORE_SHUTDOWN_GRACE_MS` | `2000` | How long a node told to stop waits for its clients to finish. Give your supervisor a longer timeout than this. |
| `--stop-with-stdin` | `FERRICSTORE_STOP_WITH_STDIN` | `false` | Stops the node when its standard input closes, so a [child process](embedded.md) never outlives its application. |
| `--hold` | `FERRICSTORE_HOLD` | `false` | Opens the node but hands out no work and removes nothing. For looking at a restored backup before workers get it. For a node on its own. |
| `--client-clock` | `FERRICSTORE_CLIENT_CLOCK` | `false` | Takes the time from the caller's `now_ms`. For tests that need a fixed clock, never for real work. |
| `--snapshot-every` | `FERRICSTORE_SNAPSHOT_EVERY` | `100000` | In a group: after how many changes a member writes its state down, so that its log can be cut. A node on its own decides by itself. |
| `--keep-logs` | `FERRICSTORE_KEEP_LOGS` | `1000` | In a group: how many changes of the log to keep after that, for a member that is a little behind. |

## HTTP and the console

Off by default. [The HTTP API](transports/http.md) describes the requests.

| Flag | Variable | Default | What it does |
|---|---|---|---|
| `--http-enabled` | `FERRICSTORE_HTTP_ENABLED` | `false` | Serves `POST /v1/commands`, for `curl` and for programs that cannot keep a connection open. |
| `--http-bind` | `FERRICSTORE_HTTP_BIND` | `127.0.0.1` | The address to listen on. |
| `--http-port` | `FERRICSTORE_HTTP_PORT` | `8080` | The port. `0` picks a free one, which the `READY` line names. |
| `--http-console-enabled` | `FERRICSTORE_HTTP_CONSOLE_ENABLED` | `false` | Adds the [console](transports/http.md#console) at `/console`: Flows, schedules and governance in a browser. |
| `--http-allowed-hosts` | `FERRICSTORE_HTTP_ALLOWED_HOSTS` | none | Host names, with commas between them, under which a browser may open the console when the node itself has no TLS, such as behind a proxy. |
| `--http-tls-enabled` | `FERRICSTORE_HTTP_TLS_ENABLED` | `false` | HTTPS. Needs the two files below. |
| `--http-tls-cert-file` | `FERRICSTORE_HTTP_TLS_CERT_FILE` | none | The certificate, in PEM. |
| `--http-tls-key-file` | `FERRICSTORE_HTTP_TLS_KEY_FILE` | none | Its key, in PEM. |
| `--http-max-body-bytes` | `FERRICSTORE_HTTP_MAX_BODY_BYTES` | `1048576` (1 MiB) | The largest request. Raise it when payloads are larger. |
| `--http-max-batch-commands` | `FERRICSTORE_HTTP_MAX_BATCH_COMMANDS` | `1000` | The most commands in one request. |
| `--http-request-timeout-ms` | `FERRICSTORE_HTTP_REQUEST_TIMEOUT_MS` | `30000` | How long a request may take. A claim's `BLOCK` ends with it. |
| `--http-max-connections` | `FERRICSTORE_HTTP_MAX_CONNECTIONS` | `1024` | Open connections. |
| `--http-max-in-flight` | `FERRICSTORE_HTTP_MAX_IN_FLIGHT_REQUESTS` | `1024` | Requests at once; more are answered 503. |
| `--http-max-keepalive-requests` | `FERRICSTORE_HTTP_MAX_KEEPALIVE_REQUESTS` | `1000` | Requests on one connection before it is closed. |
| `--http-idle-timeout-ms` | `FERRICSTORE_HTTP_IDLE_TIMEOUT_MS` | `60000` | How long an answer waits for a client that does not read it. |
| `--http-header-timeout-ms` | `FERRICSTORE_HTTP_HEADER_TIMEOUT_MS` | `5000` | How long a request's head may take, and how long an open connection waits for its next request. |
| `--http-auth-cache-enabled` | `FERRICSTORE_HTTP_AUTH_CACHE_ENABLED` | `true` | Remembers a sign-in, so that not every request checks the password's hash. A changed password holds at once either way. |
| `--http-auth-cache-ttl-ms` | `FERRICSTORE_HTTP_AUTH_CACHE_TTL_MS` | `300000` | For how long. |
| `--http-auth-cache-max-entries` | `FERRICSTORE_HTTP_AUTH_CACHE_MAX_ENTRIES` | `10000` | How many. |

## Who may do what

Users and their rights are not settings but data: see
[`ACL`](commands/server.md#acl).

| Flag | Variable | Default | What it does |
|---|---|---|---|
| `--protected-mode` | `FERRICSTORE_PROTECTED_MODE` | `false` | Turns clients on other machines away for as long as no user has a password. |
| `--acl-auto-save` | `FERRICSTORE_ACL_AUTO_SAVE` | `false` | Writes the users to `acl.conf` in the data directory after each change. They are kept without it too; the file is for you to copy. |

## TLS

For the native port. Give the first three together, or none.

| Flag | Variable | Default | What it does |
|---|---|---|---|
| `--tls-port` | `FERRICSTORE_NATIVE_TLS_PORT` | off | The port for `ferrics://`, beside the one without TLS. |
| `--tls-cert-file` | `FERRICSTORE_NATIVE_TLS_CERT_FILE` | none | The certificate, in PEM. |
| `--tls-key-file` | `FERRICSTORE_NATIVE_TLS_KEY_FILE` | none | Its key, in PEM. |
| `--tls-ca-cert-file` | `FERRICSTORE_NATIVE_TLS_CA_CERT_FILE` | none | Asks every client for a certificate that this authority signed. |
| `--require-tls` | `FERRICSTORE_REQUIRE_TLS` | `false` | Turns away clients that come without TLS. |
| `--advertise-tls-port` | `FERRICSTORE_NATIVE_ADVERTISE_TLS_PORT` | the port above | The TLS port clients are told, when a proxy or a NAT changes it. |

## A group of nodes

[A group](../deploy/README.md#a-group-how-members-find-each-other) tells how to
set one up.

| Flag | Variable | Default | What it does |
|---|---|---|---|
| `--discovery` | `FERRICSTORE_DISCOVERY` | `none` | `none`: a node on its own. `static`: the members are listed in `--cluster-nodes`. `dns`: they are the pods of a Kubernetes StatefulSet. |
| `--cluster-nodes` | `FERRICSTORE_CLUSTER_NODES` | none | For `static`: `host[:port[:peer_port]]` of every member, with commas between them, the same list on each. |
| `--node-id` | `FERRICSTORE_NODE_ID` | from `--advertise-host` | Which one in the list this is, from 1. |
| `--dns-name` | `FERRICSTORE_DNS_NAME` | none | For `dns`: the headless service's name. |
| `--cluster-size` | `FERRICSTORE_CLUSTER_SIZE` | none | For `dns`: how many pods there are. |
| `--cluster-role` | `FERRICSTORE_CLUSTER_ROLE` | `voter` | `replica` joins as a member that answers reads and never votes, so it slows no write down. |
| `--peer-port` | `FERRICSTORE_PEER_PORT` | `7388` | Where members reach each other. It has no TLS and no password: keep it on a private network. |
| `--advertise-host` | `FERRICSTORE_ADVERTISE_HOST` | `--node-name`, then `HOSTNAME`, then `--host` | The name clients are told to reach this member under. They must be able to resolve it. |
| `--advertise-port` | `FERRICSTORE_NATIVE_ADVERTISE_PORT` | the port it listens on | The port clients are told, when a NAT or a node port changes it. |
| `--node-name` | `FERRICSTORE_NODE_NAME` | none | A name for the node; it stands in for `--advertise-host`. |

## Backup

[Backup and restore](../deploy/README.md#backup-and-restore) tells how to use
one.

| Flag | Variable | Default | What it does |
|---|---|---|---|
| `--backup-dir` | `FERRICSTORE_BACKUP_DIR` | off | Where to back up to: a directory that exists, on another disk. |
| `--backup-sync-ms` | `FERRICSTORE_BACKUP_SYNC_MS` | `5000` | How often changes are copied; the most a lost machine loses. |
| `--backup-base-hours` | `FERRICSTORE_BACKUP_BASE_HOURS` | `24` | How often everything is copied anew. |
| `--backup-keep-days` | `FERRICSTORE_BACKUP_KEEP_DAYS` | `7` | How far back you can restore. |

## Finished Flows in S3

[Finished Flows in S3](../deploy/README.md#finished-flows-in-s3) tells how to set
up the bucket. The first two go together.

| Flag | Variable | Default | What it does |
|---|---|---|---|
| `--archive-url` | `FERRICSTORE_ARCHIVE_URL` | off | `s3://<bucket>/<prefix>`: where Flows are kept after their retention. Each group needs a prefix of its own, and it cannot change later. The `AWS_*` variables say how to reach it. |
| `--archive-classes` | `FERRICSTORE_ARCHIVE_CLASSES` | none | The classes a [type's policy](commands/policies.md#flowpolicyset) may name, with commas between them. Each is a folder below the prefix. |
| `--archive-max-wait-ms` | `FERRICSTORE_ARCHIVE_MAX_WAIT_MS` | `3600000` (1 hour) | How long a Flow whose retention ended waits for others to be written with. Shorter makes more and smaller packs. |

## Limits for connections

They protect the node from clients that send too much or read too slowly. Raise
one when an SDK reports that it was reached.

| Flag | Variable | Default | What it does |
|---|---|---|---|
| `--max-connections` | `FERRICSTORE_MAX_CONNECTIONS` | `10000` | Open connections; more wait until one closes. Raise `ulimit -n` with it. |
| `--max-in-flight` | `FERRICSTORE_NATIVE_MAX_INFLIGHT_PER_CONNECTION` | `4096` | Requests of one connection that are not answered yet. |
| `--max-in-flight-bytes` | `FERRICSTORE_NATIVE_MAX_QUEUED_REQUEST_BYTES_PER_CONNECTION` | `67108864` (64 MiB) | Their size together. |
| `--max-node-inbound-bytes` | `FERRICSTORE_NATIVE_MAX_GLOBAL_INBOUND_BUFFER_BYTES` | 256 MiB, or a sixteenth of the memory if that is less | The size of the requests of all connections together. |
| `--max-response-bytes` | `FERRICSTORE_NATIVE_MAX_RESPONSE_BYTES` | `67108864` (64 MiB) | The largest answer. A larger one is an error that says so. |
| `--max-outbound-bytes` | `FERRICSTORE_NATIVE_MAX_OUTBOUND_BYTES_PER_CONNECTION` | `134217728` (128 MiB) | Answers that wait for one client to read them. Past it the connection is closed. |
| `--max-node-outbound-bytes` | `FERRICSTORE_NATIVE_MAX_GLOBAL_OUTBOUND_BYTES` | 512 MiB, or a quarter of the memory if that is less, and at least 128 MiB | The same for all clients together. |
| `--frame-timeout-ms` | `FERRICSTORE_NATIVE_FRAME_ASSEMBLY_TIMEOUT_MS` | `15000` | How long a request may take to arrive once it has begun. |
| `--idle-timeout-ms` | `FERRICSTORE_NATIVE_IDLE_TIMEOUT_MS` | `90000` | How long a client that waits for nothing may be silent before its connection is closed. SDKs open a new one when they need it. |
| `--send-timeout-ms` | `FERRICSTORE_NATIVE_SEND_TIMEOUT_MS` | `15000` | How long an answer may wait for its client to read it. |

## Coming from FerricStore

Settings the two servers share have the same names. The node also reads
`FERRICSTORE_SHARD_COUNT`, `FERRICSTORE_MAXCLIENTS` and
`FERRICSTORE_NATIVE_ADVERTISE_HOST` as `FERRICSTORE_SHARDS`,
`FERRICSTORE_MAX_CONNECTIONS` and `FERRICSTORE_ADVERTISE_HOST`.
