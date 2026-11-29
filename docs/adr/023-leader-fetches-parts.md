# ADR-023: The leader fetches only the snapshot parts it does not hold

Status: accepted (2026-11-29). Solo decision after the user chose it as
the next step ("go with leader fetch next"); no independent review is
claimed.

## Context

A leader takes no snapshots of its own (its shards are ahead of the log);
every 100k entries it fetches a follower's newest snapshot, stores it and
drops its log behind it (ADR-018 phase 3). Since ADR-022 a follower's
snapshot names parts written once, but the follower still sends it whole,
every part inlined: about 1.25 GB at 2.4M Flows, for each snapshot, most
of it the same finished Flows the leader fetched the last time. The
follower reads it all back and the leader writes and hashes it all again.

## Decision

- **The leader names what it holds.** Its request for a follower's newest
  snapshot lists the follower's part ids it holds a copy of. The follower
  answers with its snapshot as stored, not inlined: inline bytes as they
  are, a part the leader holds as its id, and a part it does not hold as
  its id, its length and its bytes. Its stored body's digest and each
  part's CRC are checked as it reads, as before.
- **The leader stores it with parts of its own.** Each part it is sent
  becomes a part of its own store; one it holds is named again; it
  remembers which part of its own copies which part of which follower. A
  held part it no longer keeps fails the fetch, and the next one is whole.
  It asks the follower it fetched from last, and while that one has
  nothing newer it waits for it (about five seconds) before it asks
  another, which would cost a whole fetch; one that does not answer is
  passed over at once.
- **Everything else reads one portable stream**, as before: the leader's
  snapshot sent to a lagging member inlines its parts; a store that keeps
  no parts answers the request with its stream as inline items.
- A follower's newest snapshot request changes on the wire (it carries the
  held ids); members of one group run one version.

## Consequences

The leader's fetch carries a follower's hot Flows and the parts written
since the last fetch; a restart, or a fetch from another follower, costs
one whole fetch. The leader keeps its copies of a follower's parts on
disk, as it kept the inlined snapshot before.

Measured on a three-member group, 2.4M Flows, against 0f0d8a6: with the
default interval (100k entries) the leader fetches once or twice, the
first fetch whole either way, and CPU is level (leader 11.6 to 11.5 ms
per 1k Flows). With a snapshot every 20k entries (about nine fetches) the
leader's copy is 74 MB beside 120 parts instead of a 1.29 GB inlined file,
and its CPU 11.6 to 11.4 ms per 1k Flows over three pairs (lower in each),
followers level (9.3 and 9.2); a whole fetch costs in proportion to every
Flow kept, so the gap grows with retention.
