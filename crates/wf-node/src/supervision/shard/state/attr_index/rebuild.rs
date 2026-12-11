//! Incremental rebuilding of [`super::AttrIndex`] postings for restored cold
//! stubs after [`ShardState::go_live`].
//!
//! Startup (`restore_stub` + `pack_indexes`) and follower snapshot installation
//! (`export.rs`) do zero cold reads. Once a shard is live, the shard driver
//! advances [`ShardState::step_attr_rebuild`] by at most [`REBUILD_BATCH`]
//! stubs per round or idle turn, using coalesced
//! [`wf_storage::cold::ColdReader::read_batch_best_effort`] +
//! [`scan_attributes`].
//!
//! Flow types whose installed policy has no `indexed_attributes` are skipped
//! with zero disk I/O and remain safely marked in `restored_cold_types`. A type
//! stays in `restored_cold_types` (so reads use the catalog walk) until every
//! pending stub of that type has rebuilt cleanly; if any stub fails to read or
//! decode, the type stays in `restored_cold_types` and its remaining pending
//! stubs are dropped without further I/O.

use wf_application::commands::flow::meta::Attributes;
use wf_storage::cold::Location;

use super::super::super::image::project::scan_attributes;
use super::super::records::Placed;
use super::super::{Key, Map, ShardState};

/// Maximum restored stubs inspected and read from cold files in one shard turn.
pub(super) const REBUILD_BATCH: usize = 512;

/// Per-shard incremental cold-stub rebuild queue owned by [`super::AttrIndex`].
#[derive(Default)]
pub(super) struct RebuildQueue {
    /// Raw `(type_id, sequence, key)` tuples recorded by `restore_stub` before
    /// policies are installed and the shard goes live.
    pending: Vec<(u32, u64, Key)>,
    /// Per-type queues for policy-indexed types, partitioned on the first live
    /// rebuild step and drained from the back in [`REBUILD_BATCH`] slices.
    by_type: Vec<(u32, Vec<(u64, Key)>)>,
}

struct PendingBatch {
    type_id: u32,
    items: Vec<(u64, Key)>,
    finished_type: bool,
}

impl RebuildQueue {
    pub(super) fn push(&mut self, type_id: u32, sequence: u64, key: Key) {
        self.pending.push((type_id, sequence, key));
    }

    pub(super) const fn is_empty(&self) -> bool {
        self.pending.is_empty() && self.by_type.is_empty()
    }

    fn take_pending(&mut self) -> Vec<(u32, u64, Key)> {
        std::mem::take(&mut self.pending)
    }

    fn push_type(&mut self, type_id: u32, items: Vec<(u64, Key)>) {
        self.by_type.push((type_id, items));
    }

    fn take_batch(&mut self, max_stubs: usize) -> Option<PendingBatch> {
        let (type_id, items) = self.by_type.last_mut()?;
        let tid = *type_id;
        let limit = max_stubs.max(1);
        let start = items.len().saturating_sub(limit);
        let batch: Vec<(u64, Key)> = items.drain(start..).collect();
        let finished_type = items.is_empty();
        if finished_type {
            self.by_type.pop();
        }
        Some(PendingBatch {
            type_id: tid,
            items: batch,
            finished_type,
        })
    }

    fn abort_type(&mut self, type_id: u32) {
        if self.by_type.last().is_some_and(|(tid, _)| *tid == type_id) {
            self.by_type.pop();
        }
    }
}

struct ColdTarget {
    key: Key,
    state_id: u32,
    part_id: u32,
    updated_at: u64,
    sequence: u64,
    location: Location,
}

impl ShardState {
    fn has_indexed_policy_id(&self, type_id: u32) -> bool {
        self.names
            .name(type_id)
            .and_then(|name| self.policy(name))
            .and_then(|installed| installed.policy.indexed_attributes.as_deref())
            .is_some_and(|attrs| !attrs.is_empty())
    }

    fn collect_live_cold_targets(&self, items: Vec<(u64, Key)>) -> (Vec<ColdTarget>, bool) {
        let mut targets = Vec::new();
        let mut failed = false;
        for (expected_seq, key) in items {
            let Some(Placed::Cold(stub)) = self.records.get(&key) else {
                continue;
            };
            if stub.sequence != expected_seq {
                continue;
            }
            let Some(part_id) = self.partitions.lookup(&key.0) else {
                failed = true;
                break;
            };
            targets.push(ColdTarget {
                key,
                state_id: stub.state,
                part_id,
                updated_at: stub.updated_at,
                sequence: stub.sequence,
                location: stub.location(),
            });
        }
        (targets, failed)
    }

    fn rebuild_cold_batch(&mut self, type_id: u32, batch: &[ColdTarget]) -> bool {
        if batch.is_empty() {
            return true;
        }
        let locs: Vec<Location> = batch.iter().map(|t| t.location).collect();
        let mut decoded: Vec<Option<(Attributes, Vec<String>)>> =
            (0..batch.len()).map(|_| None).collect();
        self.cold
            .reader
            .borrow_mut()
            .read_batch_best_effort(&locs, |idx, bytes| {
                if let Some(slot) = decoded.get_mut(idx) {
                    *slot = scan_attributes(bytes).ok();
                }
            });
        let mut ok = true;
        for (target, parsed) in batch.iter().zip(decoded) {
            let Some((attributes, indexed)) = parsed else {
                ok = false;
                continue;
            };
            self.attr_index.insert_attributes(
                &target.key,
                (type_id, target.state_id, target.part_id),
                (target.updated_at, target.sequence),
                &attributes,
                &indexed,
            );
        }
        ok
    }

    fn prepare_attr_rebuild(&mut self) {
        let pending = self.attr_index.rebuild_mut().take_pending();
        if pending.is_empty() {
            return;
        }
        let mut grouped: Map<u32, Vec<(u64, Key)>> = Map::default();
        for (type_id, seq, key) in pending {
            if self.has_indexed_policy_id(type_id) {
                grouped.entry(type_id).or_default().push((seq, key));
            }
        }
        let mut ordered: Vec<(u32, Vec<(u64, Key)>)> = grouped.into_iter().collect();
        // Sort descending so `pop`/`last_mut` processes lowest `type_id` first.
        ordered.sort_unstable_by_key(|a| std::cmp::Reverse(a.0));
        for (type_id, items) in ordered {
            self.attr_index.rebuild_mut().push_type(type_id, items);
        }
    }

    /// Whether this live shard still has pending restored cold stubs awaiting
    /// incremental [`super::AttrIndex`] rebuild.
    #[inline]
    pub(crate) const fn needs_attr_rebuild(&self) -> bool {
        self.live && !self.attr_index.is_disabled() && self.attr_index.has_pending_rebuild()
    }

    /// Rebuilds at most [`REBUILD_BATCH`] restored cold stubs; returns `true`
    /// while more rebuild work remains.
    pub(crate) fn step_attr_rebuild(&mut self) -> bool {
        self.step_attr_rebuild_batch(REBUILD_BATCH)
    }

    /// Rebuilds at most `max_stubs` restored cold stubs for the next pending
    /// policy-indexed type; returns `true` while more work remains.
    pub(super) fn step_attr_rebuild_batch(&mut self, max_stubs: usize) -> bool {
        if !self.needs_attr_rebuild() {
            return false;
        }
        self.prepare_attr_rebuild();
        let Some(PendingBatch {
            type_id,
            items,
            finished_type,
        }) = self.attr_index.rebuild_mut().take_batch(max_stubs)
        else {
            self.cold.reader.borrow_mut().clear_scratch();
            return false;
        };
        let (targets, failed) = self.collect_live_cold_targets(items);
        let ok = !failed && self.rebuild_cold_batch(type_id, &targets);
        if !ok {
            self.attr_index.rebuild_mut().abort_type(type_id);
        } else if finished_type {
            self.attr_index.clear_restored_cold_type(type_id);
        }
        if !self.attr_index.has_pending_rebuild() {
            self.cold.reader.borrow_mut().clear_scratch();
            return false;
        }
        true
    }
}
