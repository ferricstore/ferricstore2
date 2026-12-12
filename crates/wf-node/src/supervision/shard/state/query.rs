//! `FLOW.QUERY` on the shard that owns the queried partition (ADR-014 step
//! 12).
//!
//! Queries evaluate predicates, sort keys, and projections directly over hot
//! entries (`RowRef`), in-RAM cold `Stub`s (`StubRow`), and zero-copy cold
//! image scans (`image::project::scan_query_row`) without building
//! `View::term()` or decoding payloads/history.

mod events;
mod scan;
mod sink;
mod stub;
#[cfg(test)]
mod tests;
mod walk;

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};

use sha2::{Digest, Sha256};
use wf_application::commands::flow::query::eval::{
    AttrSource, EncodedQuery, RowRef, StateMetaSource, StubRow,
};
use wf_application::commands::flow::query::field::Field;
use wf_application::commands::flow::query::fql::{Mode, Shape, Source};
use wf_application::commands::flow::query::walk as native_walk;
use wf_application::commands::flow::query::{Query, cursor};
use wf_application::commands::flow::term::Term;
use wf_application::commands::queue::{Partition, ServiceError};
use wf_types::version::TimestampMillis;

use super::super::image::project::scan_query_row;
use super::attr_index::QueryPlan;
use super::catalog::Members;
use super::cold::Stub;
use super::key::KeyRef;
use super::records::Placed;
use super::{Entry, Key, ShardState};
use sink::{QuerySink, TermSink, WireSink};

/// A fresh cursor key: cursors this shard issues open only here and only
/// until it restarts.
pub(super) fn cursor_key() -> cursor::Key {
    let mut digest = Sha256::new();
    for round in 0_u64..4 {
        let mut hasher = RandomState::new().build_hasher();
        hasher.write_u64(round);
        digest.update(hasher.finish().to_be_bytes());
    }
    digest.update(std::process::id().to_be_bytes());
    digest.finalize().into()
}

/// Borrows all 18 FQL1 run fields from an in-memory [`Entry`] with zero
/// allocations.
pub(super) fn entry_row_ref<'a>(key: &'a Key, entry: &'a Entry) -> RowRef<'a> {
    let record = &entry.record;
    let meta = entry.meta.as_deref();
    RowRef {
        id: record.id().as_bytes(),
        partition_key: key.0.name(),
        flow_type: record.workflow_type(),
        state: record.state(),
        version: record.version(),
        priority: entry.priority,
        created_at_ms: record.created_at().get(),
        updated_at_ms: record.updated_at().get(),
        next_run_at_ms: record.next_run_at().map(TimestampMillis::get),
        lease_deadline_ms: record.lease().map_or(0, |lease| lease.deadline.get()),
        attempts: record.attempts(),
        run_state: record.run_state(),
        max_active_ms: meta.and_then(|m| m.max_active_ms),
        parent_flow_id: meta.and_then(|m| m.parent_flow_id.as_deref()),
        root_flow_id: meta.and_then(|m| m.root_flow_id.as_deref()),
        correlation_id: meta.and_then(|m| m.correlation_id.as_deref()),
        attributes: meta.map_or(AttrSource::None, |m| AttrSource::Map(&m.attributes)),
        state_meta: meta.map_or(StateMetaSource::None, |m| {
            StateMetaSource::Map(&m.state_meta)
        }),
    }
}

fn cold_unavailable(why: &dyn std::fmt::Display) -> ServiceError {
    tracing::warn!("a Flow on disk could not be read: {why}");
    ServiceError::Unavailable
}

impl ShardState {
    /// Borrows in-RAM query fields from a cold [`Stub`] and its [`Key`].
    pub(super) fn stub_row<'a>(&'a self, key: &'a Key, stub: &Stub) -> Option<StubRow<'a>> {
        Some(StubRow {
            id: key.1.as_slice(),
            partition_key: key.0.name(),
            flow_type: self.names.name(stub.flow_type)?.as_ref(),
            state: self.names.name(stub.state)?.as_ref(),
            priority: stub.priority,
            updated_at_ms: stub.updated_at,
        })
    }

    /// Answers `query` over `partition` at time `now`.
    pub(super) fn query(
        &self,
        query: &Query,
        partition: &Partition,
        now: u64,
    ) -> Result<Term, ServiceError> {
        match query.source {
            Source::Events => self.query_events_page(query, partition, now),
            Source::Runs => {
                let mut sink = TermSink;
                self.query_runs_with(query, partition, now, &mut sink)
            }
        }
    }

    /// Answers `query` directly as compact `0xA0` (`flow_query_result_v1`) or
    /// FSNP typed-map wire bytes without constructing intermediate [`Term`]s.
    pub(crate) fn query_encoded(
        &self,
        query: &Query,
        partition: &Partition,
        now: u64,
        compact: bool,
    ) -> Result<EncodedQuery, ServiceError> {
        if query.source == Source::Runs && query.mode == Mode::Execute {
            let mut sink = WireSink::new(query, compact);
            return self.query_runs_with(query, partition, now, &mut sink);
        }
        let term = self.query(query, partition, now)?;
        let mut out = Vec::with_capacity(term.encoded_len());
        term.encode(&mut out).ok_or(ServiceError::Unavailable)?;
        Ok(EncodedQuery {
            compact: false,
            bytes: std::sync::Arc::from(out),
        })
    }

    fn query_runs_with<S: QuerySink>(
        &self,
        query: &Query,
        partition: &Partition,
        now: u64,
        sink: &mut S,
    ) -> Result<S::Answer, ServiceError> {
        if query.shape == Shape::Point {
            return self.query_point_with(query, partition, now, sink);
        }
        if let Some((total, scanned)) = self.fast_count(query, partition) {
            return sink.finish_count(query, total, scanned);
        }
        if query.only(&Field::RunId).is_none()
            && let Some(direction) = native_walk::native(query)
        {
            self.walk_native_with(query, partition, direction, now, sink)
        } else {
            self.scan_collection_or_count_with(query, partition, now, sink)
        }
    }

    fn query_point_with<S: QuerySink>(
        &self,
        query: &Query,
        partition: &Partition,
        now: u64,
        sink: &S,
    ) -> Result<S::Answer, ServiceError> {
        let Some(id) = query.run_id() else {
            return sink.finish_point(query, None, (&self.cursor_key, now), 0);
        };
        let lookup = KeyRef::new(partition, id);
        let Some((stored, slot)) = self.records.get_key_value(&lookup) else {
            return sink.finish_point(query, None, (&self.cursor_key, now), 0);
        };
        match slot {
            Placed::Hot(entry) | Placed::Warm(entry, _) => {
                let row = entry_row_ref(stored, entry);
                sink.finish_point(query, Some(&row), (&self.cursor_key, now), 1)
            }
            Placed::Cold(stub) => self.eval_cold_point_with(query, stored, stub, now, sink),
        }
    }

    fn eval_cold_point_with<S: QuerySink>(
        &self,
        query: &Query,
        stored: &Key,
        stub: &Stub,
        now: u64,
        sink: &S,
    ) -> Result<S::Answer, ServiceError> {
        let loc = stub.location();
        if let Some(entry) = self.cold.cache.borrow().get(&loc) {
            let row = entry_row_ref(stored, &entry);
            return sink.finish_point(query, Some(&row), (&self.cursor_key, now), 1);
        }
        let read = self
            .cold
            .reader
            .borrow_mut()
            .read_with(loc, |bytes| {
                scan_query_row(bytes)
                    .map(|row| sink.finish_point(query, Some(&row), (&self.cursor_key, now), 1))
            })
            .map_err(|error| cold_unavailable(&error))?;
        read.map_err(|_| cold_unavailable(&"its image did not decode"))?
    }

    fn fast_count(&self, query: &Query, partition: &Partition) -> Option<(usize, usize)> {
        if query.shape != Shape::Count || query.cursor.is_some() {
            return None;
        }
        if query.is_catalog_only() {
            let total = self.count_catalog(query, partition);
            return Some((total, total));
        }
        if query.is_catalog_and_updated_at_only() {
            return Some(self.count_updated_at(query, partition));
        }
        self.fast_count_indexed(query, partition)
    }

    fn count_catalog(&self, query: &Query, partition: &Partition) -> usize {
        self.catalog_sets_for(query, partition)
            .into_iter()
            .fold(0_usize, |total, members| {
                total.saturating_add(members.len())
            })
    }

    fn count_updated_at(&self, query: &Query, partition: &Partition) -> (usize, usize) {
        let Some((lo, hi)) = query.updated_at_range() else {
            return (0, 0);
        };
        let mut matched = 0_usize;
        let mut scanned = 0_usize;
        for members in self.catalog_sets_for(query, partition) {
            for ((updated, _), _) in members.range((lo, 0)..=(hi, u64::MAX)) {
                scanned = scanned.saturating_add(1);
                matched = matched.saturating_add(usize::from(query.matches_updated_at(*updated)));
            }
        }
        (matched, scanned)
    }

    fn direct_query_sets(
        &self,
        target_part: u32,
        wanted_types: &[&[u8]],
        wanted_states: &[&[u8]],
    ) -> Vec<&Members> {
        let type_ids: Vec<u32> = wanted_types
            .iter()
            .filter_map(|flow_type| self.names.lookup(flow_type))
            .collect();
        let state_ids: Vec<u32> = wanted_states
            .iter()
            .filter_map(|state| self.names.lookup(state))
            .collect();
        let mut sets = Vec::new();
        for &type_id in &type_ids {
            sets.extend(state_ids.iter().filter_map(|&state_id| {
                self.catalog
                    .get(&(type_id, state_id, target_part))
                    .filter(|members| !members.is_empty())
            }));
        }
        sets
    }

    fn catalog_sets_for(&self, query: &Query, partition: &Partition) -> Vec<&Members> {
        self.partitions
            .lookup(partition)
            .map_or_else(Vec::new, |part| self.catalog_query_sets(query, part))
    }

    fn catalog_query_sets(&self, query: &Query, target_part: u32) -> Vec<&Members> {
        let types = query.only(&Field::Type);
        let states = query.only(&Field::State);
        if let (Some(wanted_types), Some(wanted_states)) = (&types, &states)
            && wanted_types.len().saturating_mul(wanted_states.len()) <= 64
        {
            return self.direct_query_sets(target_part, wanted_types, wanted_states);
        }
        let allowed = |wanted: Option<&Vec<&[u8]>>, value: &[u8]| {
            wanted.is_none_or(|wanted| wanted.contains(&value))
        };
        self.catalog
            .part_buckets(target_part)
            .iter()
            .filter_map(|&(type_id, state_id)| {
                let members = self
                    .catalog
                    .get(&(type_id, state_id, target_part))
                    .filter(|m| !m.is_empty())?;
                let flow_type = self.names.name(type_id)?.as_ref();
                let state = self.names.name(state_id)?.as_ref();
                (allowed(types.as_ref(), flow_type) && allowed(states.as_ref(), state))
                    .then_some(members)
            })
            .collect()
    }

    /// Candidate scan plan for `query` over `partition`, preferring complete
    /// [`super::attr_index::AttrIndex`] postings over catalog buckets.
    pub(super) fn query_plan(&self, query: &Query, partition: &Partition) -> QueryPlan<'_> {
        let Some(target_part) = self.partitions.lookup(partition) else {
            return QueryPlan::empty(u32::MAX);
        };
        if let Some(plan) = self.attr_query_plan(query, target_part) {
            return plan;
        }
        QueryPlan::catalog(
            self.catalog_query_sets(query, target_part),
            target_part,
            wf_application::commands::flow::query::eval::is_stub_only_predicates(query),
        )
    }
}
