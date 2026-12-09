//! The shard's catalog of Flows by type, state and partition, each ordered
//! by update time (ADR-014 step 11), and the reads it answers: `FLOW.INFO`,
//! `FLOW.STATS`, `FLOW.ATTRIBUTES` and `FLOW.ATTRIBUTE_VALUES`.
//!
//! It plays the part of Elixir's per-state index sorted sets. Every stored
//! Flow is in it, kept in step by [`ShardState::index`] and
//! [`ShardState::unindex`], so it is rebuilt with the records on replay and
//! from snapshots. Entries are keyed by `(updated_at, sequence)` so B-tree
//! and chunk searches compare only integers with zero `Arc` derefs or byte
//! comparisons.

use super::Map;
use super::cold::names::STATE_RUNNING;
use super::ordered::OrderedMap;

use wf_application::commands::flow::info::{Counter, Kind, Read, Seen, Tally};
use wf_application::commands::flow::meta::Attributes;
use wf_application::commands::queue::Partition;

use super::{Entry, Key, ShardState};

/// One partition's Flows of a type and state, by update time and shard
/// sequence. Members are added near the end, so chunks stay full (ADR-026).
pub(super) type Members = OrderedMap<(u64, u64), Key>;
/// Interned `(type_id, state_id)` then partition, to the Flows there.
pub(super) type Catalog = Map<(u32, u32), Map<Partition, Members>>;

static NO_ATTRIBUTES: Attributes = Attributes::new();

/// Inserts `key` at `(updated, sequence)` under `(type_id, state_id, partition)`.
pub(super) fn catalog_insert_in(
    catalog: &mut Catalog,
    (type_id, state_id): (u32, u32),
    key: &Key,
    (updated, sequence): (u64, u64),
) {
    if let Some(members) = catalog
        .get_mut(&(type_id, state_id))
        .and_then(|partitions| partitions.get_mut(&key.0))
    {
        members.insert((updated, sequence), key.clone());
        return;
    }
    catalog
        .entry((type_id, state_id))
        .or_default()
        .entry(key.0.clone())
        .or_default()
        .insert((updated, sequence), key.clone());
}

/// Removes `(updated, sequence)` under `(type_id, state_id, partition)`;
/// empty inner maps stay transiently to avoid churn and are pruned on
/// snapshot/export.
pub(super) fn catalog_remove_in(
    catalog: &mut Catalog,
    (type_id, state_id): (u32, u32),
    partition: &Partition,
    (updated, sequence): (u64, u64),
) {
    if let Some(members) = catalog
        .get_mut(&(type_id, state_id))
        .and_then(|partitions| partitions.get_mut(partition))
    {
        members.remove(&(updated, sequence));
    }
}

impl ShardState {
    pub(super) fn catalog_insert(&mut self, key: &Key, entry: &Entry) {
        catalog_insert_in(
            &mut self.catalog,
            (entry.type_id, entry.state_id),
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
        catalog_insert_in(
            &mut self.catalog,
            (type_id, state_id),
            key,
            (updated, sequence),
        );
    }

    pub(super) fn catalog_remove(&mut self, key: &Key, entry: &Entry) {
        catalog_remove_in(
            &mut self.catalog,
            (entry.type_id, entry.state_id),
            &key.0,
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
        catalog_remove_in(
            &mut self.catalog,
            (type_id, state_id),
            partition,
            (updated, sequence),
        );
    }

    /// The Flows `read` visits: its type's non-empty states and partitions in
    /// scope.
    fn visited<'a>(
        &'a self,
        read: &'a Read,
    ) -> impl Iterator<Item = (u32, &'a [u8], &'a Partition, &'a Members)> + 'a {
        let type_id = self.names.lookup(&read.flow_type);
        let wanted = read.states();
        self.catalog
            .iter()
            .filter(move |((t, _), _)| type_id == Some(*t))
            .filter_map(move |((_, state_id), partitions)| {
                let state = self.names.name(*state_id)?.as_ref();
                let allowed = wanted.as_ref().is_none_or(|wanted| wanted.contains(&state));
                allowed.then_some((*state_id, state, partitions))
            })
            .flat_map(move |(state_id, state, partitions)| {
                partitions
                    .iter()
                    .filter(|(partition, members)| !members.is_empty() && read.covers(partition))
                    .map(move |(partition, members)| (state_id, state, partition, members))
            })
    }

    /// Fills the chunks of the removal schedule and the catalog's sets,
    /// which a restore added to out of order (ADR-026).
    pub(crate) fn pack_indexes(&mut self) {
        self.expiries.pack();
        let sets = self.catalog.values_mut().flat_map(Map::values_mut);
        for members in sets {
            members.pack();
        }
    }

    /// This shard's part of `read` at wall time `now`.
    pub(crate) fn tally(&self, read: &Read, now: u64) -> Tally {
        let names = self
            .policy(&read.flow_type)
            .and_then(|installed| installed.policy.indexed_attributes.as_deref())
            .unwrap_or_default();
        let mut counter = Counter::new(read, names);
        let counts_only = match &read.kind {
            Kind::Info => true,
            Kind::Stats { filters, .. } => filters.is_empty(),
            Kind::Names { .. } | Kind::Values { .. } => false,
        };
        for (state_id, state, _, members) in self.visited(read) {
            if counts_only {
                let leased = self.leased_among(state_id, members);
                let flows = u64::try_from(members.len()).unwrap_or(u64::MAX);
                counter.add_count(state, flows, leased);
            } else {
                self.visit(&mut counter, (state, members), now);
            }
        }
        counter.finish()
    }

    /// Counts each Flow of one partition's members.
    fn visit(&self, counter: &mut Counter<'_>, (state, members): (&[u8], &Members), now: u64) {
        // Finished Flows on disk are read, not kept (ADR-016).
        let entries = members.iter().filter_map(|(_, key)| self.seen(key));
        for entry in entries {
            let meta = entry.meta.as_deref();
            counter.add(&Seen {
                state,
                leased: entry.record.lease().is_some(),
                expired: self
                    .removal_slot(&entry)
                    .is_some_and(|(until, _)| until <= now),
                attributes: meta.map_or(&NO_ATTRIBUTES, |meta| &meta.attributes),
                indexed: meta.map_or(&[], |meta| meta.indexed_attributes.as_slice()),
            });
        }
    }

    /// Leased Flows among running members; only running Flows hold leases.
    fn leased_among(&self, state_id: u32, members: &Members) -> u64 {
        if state_id != STATE_RUNNING {
            return 0;
        }
        let leased = members
            .iter()
            .filter(|(_, key)| {
                self.hot(key)
                    .is_some_and(|entry| entry.record.lease().is_some())
            })
            .count();
        u64::try_from(leased).unwrap_or(u64::MAX)
    }
}
