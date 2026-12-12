//! `FLOW.QUERY` on the shard that owns the queried partition (ADR-014 step
//! 12).
//!
//! Queries evaluate predicates, sort keys, and projections directly over hot
//! entries (`RowRef`), in-RAM cold `Stub`s (`StubRow`), and zero-copy cold
//! image scans (`image::project::scan_query_row`) without building
//! `View::term()` or decoding payloads/history.

mod scan;
mod stub;
#[cfg(test)]
mod tests;
mod walk;

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};

use sha2::{Digest, Sha256};
use wf_application::commands::flow::history::{self, HistoryEvent};
use wf_application::commands::flow::query::answer;
use wf_application::commands::flow::query::eval::{
    AttrSource, OrderPrefix, RowRef, SmallSortKey, StateMetaSource, StubRow, finish_events_page,
    finish_page, open_event_cursor, project_row, satisfies_row,
};
use wf_application::commands::flow::query::field::Field;
use wf_application::commands::flow::query::fql::{Direction, Shape, Source};
use wf_application::commands::flow::query::walk as native_walk;
use wf_application::commands::flow::query::{Failure, Query, Reason, cursor, run};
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

/// Slices the winning page of history events before calling `event_term`.
fn slice_events(
    events: &[HistoryEvent],
    after: Option<(u64, u64)>,
    descending: bool,
    limit: usize,
) -> Result<(Vec<&HistoryEvent>, bool), Failure> {
    let remaining: &[HistoryEvent] = if let Some((target_at, target_ver)) = after {
        let pos = events
            .binary_search_by_key(&target_ver, |event| event.version)
            .ok()
            .filter(|&idx| events.get(idx).is_some_and(|event| event.at == target_at))
            .or_else(|| {
                events
                    .iter()
                    .position(|event| event.at == target_at && event.version == target_ver)
            })
            .ok_or_else(|| Failure::new(Reason::QueryCursorInvalid))?;
        if descending {
            events.get(..pos).unwrap_or(&[])
        } else {
            events.get(pos.saturating_add(1)..).unwrap_or(&[])
        }
    } else {
        events
    };
    let has_more = remaining.len() > limit;
    let picked: Vec<&HistoryEvent> = if descending {
        remaining.iter().rev().take(limit).collect()
    } else {
        remaining.iter().take(limit).collect()
    };
    Ok((picked, has_more))
}

fn eval_point_row(query: &Query, row: &RowRef<'_>) -> Vec<(SmallSortKey, Term)> {
    if !satisfies_row(query, row) {
        return Vec::new();
    }
    let key = OrderPrefix::of_row(row, &query.order_by).with_id(row.id);
    let projected = project_row(row, query.projection.as_deref());
    vec![(key, projected)]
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
            Source::Runs => self.query_runs(query, partition, now),
        }
    }

    fn query_runs(
        &self,
        query: &Query,
        partition: &Partition,
        now: u64,
    ) -> Result<Term, ServiceError> {
        if query.shape == Shape::Point {
            return self.query_point(query, partition, now);
        }
        if let Some(counted) = self.fast_count(query, partition) {
            return Ok(counted);
        }
        let answered = if query.only(&Field::RunId).is_none()
            && let Some(direction) = native_walk::native(query)
        {
            self.walk_native(query, partition, direction, now)
        } else {
            self.scan_collection_or_count(query, partition, now)
        };
        answered.map_err(|failure| ServiceError::Query(Box::new(failure)))
    }

    fn query_point(
        &self,
        query: &Query,
        partition: &Partition,
        now: u64,
    ) -> Result<Term, ServiceError> {
        let Some(id) = query.run_id() else {
            return Ok(finish_page(query, Vec::new(), (&self.cursor_key, now), 0));
        };
        let lookup = KeyRef::new(partition, id);
        let Some((stored, slot)) = self.records.get_key_value(&lookup) else {
            return Ok(finish_page(query, Vec::new(), (&self.cursor_key, now), 0));
        };
        let winners = match slot {
            Placed::Hot(entry) | Placed::Warm(entry, _) => {
                eval_point_row(query, &entry_row_ref(stored, entry))
            }
            Placed::Cold(stub) => self.eval_cold_point(query, stored, stub)?,
        };
        Ok(finish_page(query, winners, (&self.cursor_key, now), 1))
    }

    fn eval_cold_point(
        &self,
        query: &Query,
        stored: &Key,
        stub: &Stub,
    ) -> Result<Vec<(SmallSortKey, Term)>, ServiceError> {
        let loc = stub.location();
        if let Some(entry) = self.cold.cache.borrow().get(&loc) {
            return Ok(eval_point_row(query, &entry_row_ref(stored, &entry)));
        }
        let read = self
            .cold
            .reader
            .borrow_mut()
            .read_with(loc, |bytes| {
                scan_query_row(bytes).map(|row| eval_point_row(query, &row))
            })
            .map_err(|error| cold_unavailable(&error))?;
        read.map_err(|_| cold_unavailable(&"its image did not decode"))
    }

    fn fast_count(&self, query: &Query, partition: &Partition) -> Option<Term> {
        if query.shape != Shape::Count || query.cursor.is_some() {
            return None;
        }
        if query.is_catalog_only() {
            let total = self.count_catalog(query, partition);
            return Some(answer::count_with_usage(query, total, total));
        }
        if query.is_catalog_and_updated_at_only() {
            let (matched, scanned) = self.count_updated_at(query, partition);
            return Some(answer::count_with_usage(query, matched, scanned));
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

    /// Answers `FROM events` by opening the cursor and slicing only the
    /// `<= limit` winning events before materializing `event_term`.
    fn query_events_page(
        &self,
        query: &Query,
        partition: &Partition,
        now: u64,
    ) -> Result<Term, ServiceError> {
        let defaults = self.defaults();
        let loaded = match query.run_id() {
            Some(id) => self.load_seen_kv(&KeyRef::new(partition, id))?,
            None => None,
        };
        let after = open_event_cursor(query, &self.cursor_key, now)
            .map_err(|failure| ServiceError::Query(Box::new(failure)))?;
        let Some((key, entry)) = loaded else {
            if after.is_some() {
                return Err(ServiceError::Query(Box::new(Failure::new(
                    Reason::QueryCursorInvalid,
                ))));
            }
            return Ok(finish_events_page(
                query,
                Vec::new(),
                false,
                0,
                (&self.cursor_key, now),
            ));
        };
        let events = entry.history.events();
        let scanned = events.len();
        let descending = matches!(query.order_by.first(), Some((_, Direction::Desc)));
        let limit = query.limit.unwrap_or(1);
        let (picked, has_more) = slice_events(&events, after, descending, limit)
            .map_err(|failure| ServiceError::Query(Box::new(failure)))?;
        let meta = entry.meta.as_deref().unwrap_or(&defaults);
        let formatted: Vec<run::Event> = picked
            .into_iter()
            .filter_map(|event| {
                let order = (event.at, event.version);
                let Term::List(parts) = history::event_term(event, &entry.record, &key.0, meta)
                else {
                    return None;
                };
                let mut parts = parts.into_iter();
                let (Some(Term::Bin(event_id)), Some(fields)) = (parts.next(), parts.next()) else {
                    return None;
                };
                Some(run::Event {
                    order,
                    row: run::event_row(event_id, fields),
                })
            })
            .collect();
        Ok(finish_events_page(
            query,
            formatted,
            has_more,
            scanned,
            (&self.cursor_key, now),
        ))
    }
}
