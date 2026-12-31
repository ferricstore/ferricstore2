//! The shard's catalog of Flows by type, state and partition, each ordered
//! by update time (ADR-014 step 11), and the reads it answers: `FLOW.INFO`,
//! `FLOW.STATS`, `FLOW.ATTRIBUTES` and `FLOW.ATTRIBUTE_VALUES`.
//!
//! It plays the part of Elixir's per-state index sorted sets. Every stored
//! Flow is in it, kept in step by [`ShardState::index`] and
//! [`ShardState::unindex`], so it is rebuilt with the records on replay and
//! from snapshots. Buckets are keyed by interned `(type_id, state_id, part_id)`
//! integers and entries by `(updated_at, sequence)` so hot transitions hash
//! only integers with zero `Partition` hashing, `Arc` derefs, or byte compares.

use super::Map;
use super::cold::names::STATE_RUNNING;
use super::ordered::OrderedMap;
use super::records::Placed;

use wf_application::commands::flow::info::{Counter, Kind, Read, Scope, Seen, Tally};
use wf_application::commands::flow::meta::Attributes;
use wf_application::commands::queue::Partition;
use wf_storage::cold::Location;

use super::super::image::project::scan_attributes;
use super::{Entry, Key, ShardState};

#[cfg(test)]
mod tests;

/// One partition's Flows of a type and state, by update time and shard
/// sequence. Members are added near the end, so chunks stay full (ADR-026).
pub(super) type Members = OrderedMap<(u64, u64), Key>;

/// Interned `(type_id, state_id, part_id)` to the Flows there, with secondary
/// bucket lists by `part_id` and `type_id` so `FLOW.QUERY`, `FLOW.INFO`, and
/// `FLOW.STATS` never scan unrelated partitions or types.
#[derive(Default)]
pub(super) struct Catalog {
    buckets: Map<(u32, u32, u32), Members>,
    by_part: Map<u32, Vec<(u32, u32)>>,
    by_type: Map<u32, Vec<(u32, u32)>>,
}

impl Catalog {
    pub(super) fn get(&self, bucket: &(u32, u32, u32)) -> Option<&Members> {
        self.buckets.get(bucket)
    }

    pub(super) fn part_buckets(&self, part_id: u32) -> &[(u32, u32)] {
        self.by_part.get(&part_id).map_or(&[], Vec::as_slice)
    }

    pub(super) fn type_buckets(&self, type_id: u32) -> &[(u32, u32)] {
        self.by_type.get(&type_id).map_or(&[], Vec::as_slice)
    }

    pub(super) fn insert(&mut self, bucket: (u32, u32, u32), slot: (u64, u64), key: Key) {
        if let Some(members) = self.buckets.get_mut(&bucket) {
            members.insert(slot, key);
            return;
        }
        let mut members = Members::default();
        members.insert(slot, key);
        self.buckets.insert(bucket, members);
        self.by_part
            .entry(bucket.2)
            .or_default()
            .push((bucket.0, bucket.1));
        self.by_type
            .entry(bucket.0)
            .or_default()
            .push((bucket.1, bucket.2));
    }

    pub(super) fn remove(&mut self, bucket: &(u32, u32, u32), slot: &(u64, u64)) {
        if let Some(members) = self.buckets.get_mut(bucket) {
            members.remove(slot);
        }
    }

    /// The buckets held, empty ones included until the next pruning.
    pub(super) fn bucket_count(&self) -> usize {
        self.buckets.len()
    }

    #[cfg(test)]
    pub(super) fn capacity(&self) -> usize {
        self.buckets
            .capacity()
            .max(self.by_part.capacity())
            .max(self.by_type.capacity())
    }

    /// Drops the empty buckets and their entries in the bucket lists, which
    /// keep the order the buckets were made in: `schedules()` and the fork's
    /// `group_keys` read them unsorted, so a leader that prunes while it idles
    /// must list as one that never did. A bucket pruned and made again is
    /// listed again by [`Self::insert`], at the end.
    pub(super) fn prune_empty(&mut self) {
        self.buckets.retain(|_, members| !members.is_empty());
        let buckets = &self.buckets;
        self.by_part.retain(|&part_id, list| {
            list.retain(|&(type_id, state_id)| buckets.contains_key(&(type_id, state_id, part_id)));
            list.shrink_to_fit();
            !list.is_empty()
        });
        self.by_type.retain(|&type_id, list| {
            list.retain(|&(state_id, part_id)| buckets.contains_key(&(type_id, state_id, part_id)));
            list.shrink_to_fit();
            !list.is_empty()
        });
        super::upkeep::shrink_map(&mut self.buckets);
        super::upkeep::shrink_map(&mut self.by_part);
        super::upkeep::shrink_map(&mut self.by_type);
    }

    pub(super) fn pack(&mut self) {
        for members in self.buckets.values_mut() {
            members.pack();
        }
    }

    pub(super) fn keys(&self) -> impl Iterator<Item = &(u32, u32, u32)> {
        self.buckets.keys()
    }
}

static NO_ATTRIBUTES: Attributes = Attributes::new();

/// Inserts `key` at `(updated, sequence)` under `(type_id, state_id, part_id)`.
pub(super) fn catalog_insert_in(
    catalog: &mut Catalog,
    bucket: (u32, u32, u32),
    key: &Key,
    (updated, sequence): (u64, u64),
) {
    catalog.insert(bucket, (updated, sequence), key.clone());
}

/// Removes `(updated, sequence)` under `(type_id, state_id, part_id)`;
/// empty inner maps stay transiently to avoid churn and are pruned on
/// snapshot/export, or by idle upkeep.
pub(super) fn catalog_remove_in(
    catalog: &mut Catalog,
    bucket: (u32, u32, u32),
    (updated, sequence): (u64, u64),
) {
    catalog.remove(&bucket, &(updated, sequence));
}

/// Appends a cold location and flushes once `COLD_BATCH` entries accumulate.
fn push_cold_visit(
    state_ref: &ShardState,
    counter: &mut Counter<'_>,
    state: &[u8],
    (locs, expired_flags): (&mut Vec<Location>, &mut Vec<bool>),
    (loc, expired): (Location, bool),
) {
    const COLD_BATCH: usize = 512;
    locs.push(loc);
    expired_flags.push(expired);
    if locs.len() >= COLD_BATCH {
        state_ref.flush_visit_cold(counter, state, locs, expired_flags);
        locs.clear();
        expired_flags.clear();
    }
}

impl ShardState {
    pub(super) fn catalog_insert(&mut self, key: &Key, entry: &Entry) {
        catalog_insert_in(
            &mut self.catalog,
            (entry.type_id, entry.state_id, entry.part_id),
            key,
            (entry.record.updated_at().get(), entry.sequence),
        );
    }

    /// Adds `key` placed by interned type/state ids, update time, and sequence.
    pub(super) fn catalog_insert_id(
        &mut self,
        (type_id, state_id): (u32, u32),
        key: &Key,
        (updated, sequence): (u64, u64),
    ) {
        let part_id = self.partitions.id(&key.0);
        catalog_insert_in(
            &mut self.catalog,
            (type_id, state_id, part_id),
            key,
            (updated, sequence),
        );
    }

    pub(super) fn catalog_remove(&mut self, entry: &Entry) {
        catalog_remove_in(
            &mut self.catalog,
            (entry.type_id, entry.state_id, entry.part_id),
            (entry.record.updated_at().get(), entry.sequence),
        );
    }

    /// Removes the member placed by interned type/state ids, partition, update
    /// time, and sequence.
    pub(super) fn catalog_remove_id(
        &mut self,
        (type_id, state_id): (u32, u32),
        partition: &Partition,
        (updated, sequence): (u64, u64),
    ) {
        if let Some(part_id) = self.partitions.lookup(partition) {
            catalog_remove_in(
                &mut self.catalog,
                (type_id, state_id, part_id),
                (updated, sequence),
            );
        }
    }

    fn visited_partition<'a>(
        &'a self,
        partition: &Partition,
        type_id: u32,
        wanted: Option<Vec<&'a [u8]>>,
    ) -> Vec<(u32, &'a [u8], u32, &'a Members)> {
        let Some(part_id) = self.partitions.lookup(partition) else {
            return Vec::new();
        };
        if let Some(states) = wanted {
            return states
                .into_iter()
                .filter_map(|state| {
                    let state_id = self.names.lookup(state)?;
                    let members = self
                        .catalog
                        .get(&(type_id, state_id, part_id))
                        .filter(|m| !m.is_empty())?;
                    Some((state_id, state, part_id, members))
                })
                .collect();
        }
        self.catalog
            .part_buckets(part_id)
            .iter()
            .filter_map(|&(t, state_id)| {
                let members = (t == type_id)
                    .then(|| self.catalog.get(&(type_id, state_id, part_id)))
                    .flatten()
                    .filter(|m| !m.is_empty())?;
                let state = self.names.name(state_id)?.as_ref();
                Some((state_id, state, part_id, members))
            })
            .collect()
    }

    /// Collects the non-empty `(state_id, state_name, part_id, members)` buckets
    /// `read` covers, probing `catalog` directly for bounded partition reads and
    /// scanning only `type_buckets(type_id)` for auto-scope reads.
    fn visited<'a>(
        &'a self,
        read: &'a Read,
        type_id: u32,
    ) -> Vec<(u32, &'a [u8], u32, &'a Members)> {
        let wanted = read.states();
        if let Scope::Partition(partition) = &read.scope {
            return self.visited_partition(partition, type_id, wanted);
        }
        self.catalog
            .type_buckets(type_id)
            .iter()
            .filter_map(|&(state_id, part_id)| {
                let members = self
                    .catalog
                    .get(&(type_id, state_id, part_id))
                    .filter(|m| !m.is_empty())?;
                let state = self.names.name(state_id)?.as_ref();
                if !wanted.as_ref().is_none_or(|wanted| wanted.contains(&state)) {
                    return None;
                }
                let partition = self.partitions.get(part_id)?;
                read.covers(partition)
                    .then_some((state_id, state, part_id, members))
            })
            .collect()
    }

    fn leased_for(&self, need_leased: bool, type_id: u32, state_id: u32, part_id: u32) -> u64 {
        if !need_leased || state_id != STATE_RUNNING {
            return 0;
        }
        self.leased_by_bucket
            .get(&(type_id, part_id))
            .copied()
            .unwrap_or(0)
    }

    /// Fills the chunks of the removal schedule and the catalog's sets,
    /// which a restore added to out of order (ADR-026).
    pub(crate) fn pack_indexes(&mut self) {
        self.removals.pack();
        self.catalog.pack();
        self.attr_index.pack();
        for due in self.queues.values_mut() {
            due.pack();
        }
        self.upkeep.index_len = self.index_len();
    }

    /// This shard's part of `read` at wall time `now`.
    pub(crate) fn tally(&self, read: &Read, now: u64) -> Tally {
        let names = self
            .policy(&read.flow_type)
            .and_then(|installed| installed.policy.indexed_attributes.as_deref())
            .unwrap_or_default();
        let mut counter = Counter::new(read, names);
        let Some(type_id) = self.names.lookup(&read.flow_type) else {
            return counter.finish();
        };
        // One past its retention waits for the archive, and is still there.
        let now = self.archive_class(type_id).map_or(now, |_| 0);
        if let Some(tally) = self.tally_indexed(read, type_id, names, now) {
            return tally;
        }
        let counts_only = match &read.kind {
            Kind::Info => true,
            Kind::Stats { filters, .. } => filters.is_empty(),
            Kind::Names { .. } | Kind::Values { .. } => false,
        };
        let need_leased = matches!(read.kind, Kind::Info);
        for (state_id, state, part_id, members) in self.visited(read, type_id) {
            if counts_only {
                let leased = self.leased_for(need_leased, type_id, state_id, part_id);
                let flows = u64::try_from(members.len()).unwrap_or(u64::MAX);
                counter.add_count(state, flows, leased);
            } else {
                self.visit(&mut counter, (state, members), now);
            }
        }
        counter.finish()
    }

    /// Counts each Flow of one partition's members, batch-reading cold stubs
    /// with coalesced `pread`s and selective attribute decoding.
    fn visit(&self, counter: &mut Counter<'_>, (state, members): (&[u8], &Members), now: u64) {
        let mut locs: Vec<Location> = Vec::new();
        let mut expired_flags: Vec<bool> = Vec::new();
        for (_, key) in members.iter() {
            match self.records.get(key) {
                Some(Placed::Hot(entry) | Placed::Warm(entry)) => {
                    let meta = entry.meta.as_deref();
                    counter.add(&Seen {
                        state,
                        leased: entry.record.lease().is_some(),
                        expired: self
                            .removal_slot(entry)
                            .is_some_and(|(until, _)| until <= now),
                        attributes: meta.map_or(&NO_ATTRIBUTES, |meta| &meta.attributes),
                        indexed: meta.map_or(&[], |meta| meta.indexed_attributes.as_slice()),
                    });
                }
                Some(Placed::Cold(stub)) => push_cold_visit(
                    self,
                    counter,
                    state,
                    (&mut locs, &mut expired_flags),
                    (stub.location(), stub.removal <= now),
                ),
                None => {}
            }
        }
        if !locs.is_empty() {
            self.flush_visit_cold(counter, state, &locs, &expired_flags);
        }
    }

    fn flush_visit_cold(
        &self,
        counter: &mut Counter<'_>,
        state: &[u8],
        locs: &[Location],
        expired_flags: &[bool],
    ) {
        #[cfg(test)]
        self.cold.note_disk_reads(locs.len());
        let mut reader = self.cold.reader.borrow_mut();
        reader.read_batch_best_effort(locs, |idx, bytes| {
            let Ok((attributes, indexed)) = scan_attributes(bytes) else {
                return;
            };
            counter.add(&Seen {
                state,
                leased: false,
                expired: expired_flags.get(idx).copied().unwrap_or(false),
                attributes: &attributes,
                indexed: indexed.as_slice(),
            });
        });
    }
}
