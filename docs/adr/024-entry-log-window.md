# ADR-024: The entry log keeps its newest entries in memory, the rest on disk

Status: accepted (2026-11-29). Solo decision after the user chose memory
as the next step ("k go"); no independent review is claimed.

## Context

A replicated member's entry log (ADR-018) kept every entry since its last
purge in memory for readers, beside the group log segments that hold the
same bytes durably. A member purges behind a snapshot, every 100k entries
by default, so between purges it held up to 100k entries: on the SDK queue
benchmark (three members), 492 MB of log at 800k Flows before the first
snapshot, and at 2.4M Flows RSS of 3.3 to 3.4 GB on every member against
about 2 GB for a node of its own with as many Flows. Nearly every read is
of the newest entries: applying committed entries and replicating to
followers that keep up. Older entries are read only for a follower that
fell behind, or replayed on open.

## Decision

- **A window.** The entry log keeps the bytes of its newest entries up to
  64 MiB (`WINDOW_BYTES`; `EntryLog::open_keeping` takes another) and
  drops the bytes of older ones once their batch is written; it keeps
  every entry's id and where it is.
- **Where an entry is.** The group log, when its owner asks
  (`GroupLog::track_positions`), keeps for each batch it writes the block
  its first record went to (segment and offset) and the record's index in
  it, until the owner takes it; recovery reports the same for every record
  it read. The entry log takes a batch's position when it drops the
  batch's bytes, and its own records (votes, marks, truncations, purges) at
  once; passing a batch drops the positions of the batches before it (a
  truncated suffix's), so none pile up.
- **Reading back.** An entry not in memory is read from its block
  (`GroupLog::read_block`: the header, then the block, checked by its
  CRC), the last block read kept for the next read, as a follower catching
  up reads a run of them. Truncations and purges work on ids as before.
- Opening reads every record, as before, then drops the bytes beyond the
  window at once.

## Consequences

Measured on a three-member group (4 SDK clients on the leader) against
004963b: at 800k Flows every member 0.9 GB instead of 1.3 to 1.38; at
2.4M Flows (three alternating pairs) leader RSS 3.40 to 2.03 GB, followers
3.32 to 2.11 GB, leader CPU level (11.4 ms per 1k Flows), followers 8.8
to 8.4. A follower that fell behind reads its missing entries from disk,
a block at a time. A first version took a batch's position with every
earlier one's: a leader saves its vote after its group's first entry, so
the vote's batch dropped that entry's position and the leader never let
any entry go (found measuring: the leader's memory did not fall;
`a_vote_saved_after_an_entry_leaves_the_entries_before_it_to_disk`).

## Amendment (2026-12-13): a failed cold read is an error

Found by the project reviewer at a36f4b7a (released 0.2.7): `EntryLog`
read an entry it had dropped from memory from its block, and when that
failed (an I/O error, a checksum mismatch, a segment cut short) it
stopped and answered the entries before it, as if the log ended there.
`LogStore` decoded whatever it got, so the state machine's apply stream
ended early and OpenRaft 0.10.1, which checks that the stream reached
the batch's last index only under `debug_assertions`, reported the batch
applied: a release build advanced past a committed entry it never took.

- **Reads fail.** `entries`, `entries_budgeted` and `entries_substituting`
  (and the `ConsensusLog` port) return `Result<Vec<Entry>, ReadFailed>`;
  `ReadFailed` holds the entries read before the failure and an error
  naming the entry. A plain short `Ok` is no failure and no longer stands
  for one: a range past the last entry or before the first kept one, a
  byte budget that ends a read before the entry that would fail (it is
  never read), and an own-node entry substituted from its head bytes
  (never read from disk) stay `Ok`. An entry a purge or truncation took
  while the read went on is gone, not unreadable, and ends the read
  short.
- **The log store.** `entries_stream` yields the entries before the
  failure and then the error; `try_get_log_entries` returns the error;
  `limited_get_log_entries`, which OpenRaft lets answer less than asked,
  returns the entries before the failure, or the error when there are
  none.
- **The bridge.** `Bridge::drain_entries` takes an entry only at the
  previous index plus one, the first at the applied position plus one
  (any first index while nothing was applied), so a stream that skips an
  entry or ended before its batch did stops the member with a storage
  error whatever OpenRaft checks.

No WAL, on-disk, snapshot or wire change. Solo decision on the
reviewer's finding; no independent review is claimed.

## Amendment: recovery replays the records it read by value (14 Dec, Wave 13B)

`State::replay` decoded every recovered record twice (once to find the last
purge, once to apply it) and copied each entry's bytes out of its record, so
opening a log held the log twice. It now takes `Recovered` by value, finds the
purge with the allocation-free `purge_of`, and keeps each entry inside the
record it was read in (`EntryBytes::from_vec(record).into_slice_from(25)`,
the tag and 24-byte id staying in the allocation like the 9-byte prefix on a
leader's rounds). Opening a 315 MB log on Linux (glibc, 64 MiB window):
VmHWM 698 to 421 MB, open 280 to 155 ms. Streaming recovery (a segment at a
time) is not built: it needs the restart peak to be the reason to.
Pinned by `replay_makes_each_entry_of_the_record_it_was_recovered_in` and
`a_reopened_log_keeps_its_entries_purge_truncation_vote_and_voter`. No
on-disk change.
