# ADR-036: Key-value strings and key expiry on the shards

Status: accepted (2026-12-09). Solo decision. The user asked to port the
key-value commands ("k go", 9 Dec). No independent review is claimed.

## Context

ADR-001, `README.md` and `docs/architecture.md` kept general key-value
commands out of this server: it was to be a workflow store only. The SDKs
do not split that way. Their clients send `GET`, `SET`, `DEL`, `MGET` and
`MSET` as native opcodes (0x0101 to 0x0105), `CAS` as 0x0106, and the
other string and expiry commands as `COMMAND_EXEC` text. Their
integration suites use them next to Flows (the Python failover test
writes and reads keys while a leader stops). This node refused them all,
so an application could not move to it without a second store.

This ADR reverses that part of ADR-001's scope. The rest of the Redis
surface (hashes, lists, sets, sorted sets, streams, probabilistic
structures, pub/sub) stays out until an ADR brings each family in.

What Elixir defines, and this node keeps:

- Keys are 1 to 65,535 bytes (`ERR empty key`, `ERR key too large`).
  Values are at most 1 MiB (`ERR value too large (N bytes, max M
  bytes)`), Elixir's default `max_value_size`.
- A key's slot is `crc32(hash tag) & 1023`, the tag found by Redis's
  rule (the bytes between the first `{` and the next `}` when not
  empty, else the whole key). Slots map to shards as partitions do.
- `MSET` and `MSETNX` are atomic and need one slot (`CROSSSLOT Keys in
  request don't hash to the same slot`). `DEL`, `UNLINK`, `EXISTS` and
  `MGET` take keys of any slots; each key's change is atomic on its own.
- Every reply and error text of the string and expiry commands, as
  Elixir's tests pin them.
- Native `SET` takes `ttl` (ms, at least 0), `exat` and `pxat` (positive),
  `nx`, `xx`, `get` and `keepttl`; `nx` with `xx` and two expiry options
  are refused with Elixir's texts. Its value may be any term: a binary is
  stored as bytes, any other term as its encoding, and native `GET`
  answers the term back. `SET` answers `OK`, with `nx` true or false, and
  with `get` the old value. `CAS` answers true, false or nil.

## Decision

- **Commands are pure.** `wf-application/src/commands/kv` parses the text
  and native forms into a `KvCommand` and decides one over a view of the
  keys it touches, at a time `now`, into a reply term and a list of
  changes. Nothing there knows about shards, logs or sockets.
- **Each shard keeps its keys** in memory: a map of key to value and
  optional expiry time, and an index of expiry times. Keys live on the
  shard that owns their slot, as Flows of a partition do.
- **Changes are logged as after-images**, three new records: `KEY_SET`
  (13: key, value, term flag, optional expiry), `KEY_REMOVE` (14: key)
  and `KEY_EXPIRY` (15: key, optional expiry). A command's changes on one
  shard are one record, or one `Group` when there are several, so
  `MSET` is all or nothing. Replay stores them without deciding anything;
  a record routes by its key's slot, so a changed shard count still finds
  the owner.
- **Expiry is lazy and swept.** A read takes a key past its expiry time
  as missing, on a leader and a follower alike. The serving member
  removes expired keys, earliest first, with a logged sweep of at most
  4,096 per round (the bound finished Flows' removals take), so the
  memory comes back and followers forget them too; a follower never
  sweeps on its own.
- **Snapshots carry the keys** as a last section after the kept versions,
  in local images and in a replicated export's trailer. An image without
  the section (written before this ADR) restores with no keys.
- **Multi-key reads and deletes fan out.** The composition splits keys by
  shard, sends each shard its part, and puts the replies back in request
  order (`MGET`) or adds them (`DEL`, `UNLINK`, `EXISTS`).
- **ACL:** the commands carry Elixir's categories (`@read` or `@write`,
  `@string` or `@keyspace`) and are checked against the user's key
  patterns as Elixir's `KeyDiscovery` lists them: reads (`GET`, `MGET`,
  `EXISTS`, `STRLEN`, `GETRANGE`, `TTL` and its kin, `TYPE`) need a
  pattern granting reads; `SETEX`, `PSETEX`, `MSET`, `DEL`, `UNLINK` and
  a `SET` without `NX`, `XX`, `GET`, `KEEPTTL`, `IFEQ` or `IFNE` need one
  granting writes; the rest need both.
- **Transport:** the TCP adapter reads the native opcodes' typed maps,
  the SDKs' compact `MGET` and `MSET` bodies (tag `0x94`, mode 2 or 1, at
  most 100,000 keys or pairs), `COMMAND_EXEC` text, and the native
  opcodes inside a typed `PIPELINE`.

Phase 1 commands:

- Strings: `GET`, `SET` (`EX`, `PX`, `EXAT`, `PXAT`, `NX`, `XX`, `GET`,
  `KEEPTTL`), `SETNX`, `SETEX`, `PSETEX`, `GETSET`, `GETDEL`, `GETEX`,
  `MGET`, `MSET`, `MSETNX`, `APPEND`, `STRLEN`, `INCR`, `DECR`, `INCRBY`,
  `DECRBY`, `INCRBYFLOAT`, `GETRANGE`, `SETRANGE`.
- Keyspace: `DEL`, `UNLINK`, `EXISTS`, `TYPE`, `EXPIRE`, `PEXPIRE`,
  `EXPIREAT`, `PEXPIREAT` (with `NX`, `XX`, `GT`, `LT`), `TTL`, `PTTL`,
  `EXPIRETIME`, `PEXPIRETIME`, `PERSIST`.
- Native opcodes `GET`, `SET`, `DEL`, `MGET`, `MSET` and `CAS`.

Later phases, each its own step: `KEYS`, `SCAN`, `DBSIZE`, `RENAME`,
`COPY`; `LOCK`, `UNLOCK`, `EXTEND`, `FETCH_OR_COMPUTE`, `RATELIMIT.ADD`;
then the other data structure families.

## Consequences

- Keys cost memory on every member: values are not moved to disk as
  finished Flows are (ADR-016). A node with many large keys needs the RAM.
- A snapshot holds every key in one section, so its size and the memory
  to write it grow with the keys. Chunking keys into blocks is a later
  step if key counts make it matter.
- A `DEL` of keys on several shards is several atomic deletes, as in
  Elixir; a reader can see some keys gone and others not yet.
- The workflow-only statement in ADR-001, `README.md` and
  `docs/architecture.md` now points here.
