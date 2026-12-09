# ADR-035: `FLOW.FORK` copies a run at a history event into isolated lanes

Status: accepted (2026-12-09). Solo decision. The user asked to add the
fork capability Elixir `FerricStore` gained on 5 Dec (core 0.12.25 and
the five SDKs). No independent review is claimed.

## Context

Elixir's `Ferricstore.Flow.Fork` (`docs/flow-fork.md`, core
`apps/ferricstore/lib/ferricstore/flow/fork.ex`) copies a Flow as it
stood at one of its history events into new runs, so a bench can rerun
one step of a real run many times under changed code without touching
the run. The SDKs already send `FLOW.FORK` (0x0259), `FLOW.FORK.GET`
(0x025A) and `FLOW.FORK.CANCEL` (0x025B) and claim an arm with
`fork_group` and `fork_arm`. This node refused all three.

What Elixir defines, and this node keeps:

- A fork's type is `<type>#fork:<group>:<arm>`, its partition
  `__flow_fork__:<group>` and its correlation id the group, so claims,
  stats and lists of the source type never see it.
- Fork ids are `<source>~<group>~<arm>~<index>`. Creates are idempotent:
  a retry makes nothing, a larger `count` (1 to 100) adds the missing
  indexes, and ids made from another event are refused.
- A run starts in the event's state with its priority, payload, named
  values, attributes and that state's metadata, attempts at 0 and no
  lease, plus `fork.source`, `fork.event` and `fork.arm`. Clients may
  not set `fork.*` attributes.
- `ttl_ms` (default 7 days, at most 365) sets both `max_active_ms` and
  `retention_ttl_ms`.
- The source type's policy is copied to the fork type before the runs
  are made.
- A claim event (`running`), a terminal event, a missing event, a fork of
  a fork and a stale `expected_version` are refused with Elixir's texts.
- `FLOW.FORK.GET` answers each arm's type, counts by state and runs (at
  most 1,000). `FLOW.FORK.CANCEL` cancels every open run and answers
  `cancelled`, `already_terminal` and `failed`.
- Clients may not create in a fork partition or of a fork type. A fork's
  worker may spawn children into its lane by inheriting the partition,
  but not by naming it.

## Decision

- **One `FlowCommand::Fork` variant** holds a `fork::Command`: `Fork` and
  the node's own `Create` (both boxed), `Get` and `Cancel`. Parsing, lane
  names, the seed, the plan and the replies live in
  `wf-application/src/commands/flow/fork.rs` and its `fork/` children.
- **Three steps, each on the shard that owns its data**
  (`wf-node/src/composition/fork.rs`):
  1. The source's shard finds the event, as a rewind does, and answers a
     `Seed` as a term.
  2. When the fork type's installed policy differs from the source
     type's, shard 0 sets it (`replace`), as any `FLOW.POLICY.SET`, and
     every shard installs the copy.
  3. The group's shard creates the arm's missing runs. They are created
     all or none (`create_unit`) and logged as one `Logged::Group`.

  Get and cancel go to the group's shard alone. A cancel logs its cancels
  as one group.
- **Values are copied, never referenced.** Elixir passes a value the run
  was given by reference on as that reference. Here a reference must lie
  in its Flow's slot (audit gap G11), and the group's partition lies in
  another, so the source's shard reads attached references and a payload
  reference there. The fork stores their bytes. This keeps Elixir's
  guarantee for every value, not only the run's own ones: neither side's
  retention reaches the other.
- **History keeps no payload reference.** An event without an inline
  payload gets the payload the Flow still names by reference, if any.
  Tracking references per event would change the stored history for a
  rare case, so it is not done.
- **No new request, log record or wire kind.** Replicas, replay and
  snapshots see ordinary after-images. The fast-path create
  (`QueueService::create`) refuses fork lanes too.
- **Wire:** the three opcodes, the text forms (`FLOW.FORK <id> TO_EVENT …
  GROUP … ARM …`, `FLOW.FORK.GET <group>`, `FLOW.FORK.CANCEL <group>
  [REASON r]`), and claim options `FORK_GROUP`, `ARM` and `FORK_ARM`, as
  Elixir's parser reads them.
- **ACL:** `FLOW.FORK.GET` reads and the other two write. A fork touches
  its source's partition (or id) and the group's partition; a group read
  or cancel touches the group's partition.

## Consequences

- A fork is three hops instead of one. The read and the policy copy add
  latency but no durable write. A failure between them leaves at most a
  copied policy, which the next fork finds equal and leaves alone.
- The read and the create are not atomic across shards, as in Elixir: a
  run changed after the read forks from the event that was read, which
  history never changes.
- A fork copies every value, so one with large values costs their bytes
  again. Each run of a group shares nothing with the source.
