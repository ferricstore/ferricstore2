//! Rebuilding [`super::AttrIndex`] postings for restored cold stubs on node
//! restart and replicated snapshot installation.
//!
//! Only Flow types whose installed policy currently has non-empty
//! `indexed_attributes` are read from cold files (coalesced via
//! [`wf_storage::cold::ColdReader::read_batch_best_effort`]); queue and
//! non-indexed types pay zero startup disk I/O and remain safely marked in
//! `restored_cold_types`. If any cold image of a type fails to read or decode,
//! that type stays in `restored_cold_types` so reads fall back cleanly.

use wf_application::commands::flow::meta::Attributes;
use wf_storage::cold::Location;

use super::super::super::image::project::scan_attributes;
use super::super::records::Placed;
use super::super::{Key, Map, ShardState};

const REBUILD_BATCH: usize = 512;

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

    /// Rebuilds [`AttrIndex`] postings from cold files for restored cold stubs
    /// of types whose installed policy indexes attributes.
    pub(in super::super) fn rebuild_restored_attr_index(&mut self) {
        let pending = self.attr_index.take_pending_restore();
        if pending.is_empty() || self.attr_index.is_disabled() {
            return;
        }
        let mut by_type: Map<u32, Vec<(u64, Key)>> = Map::default();
        for (type_id, seq, key) in pending {
            if self.has_indexed_policy_id(type_id) {
                by_type.entry(type_id).or_default().push((seq, key));
            }
        }
        for (type_id, items) in by_type {
            let (targets, failed) = self.collect_live_cold_targets(items);
            let rebuilt = !failed
                && targets
                    .chunks(REBUILD_BATCH)
                    .all(|chunk| self.rebuild_cold_batch(type_id, chunk));
            if rebuilt {
                self.attr_index.clear_restored_cold_type(type_id);
            }
        }
        self.cold.reader.borrow_mut().clear_scratch();
    }
}
