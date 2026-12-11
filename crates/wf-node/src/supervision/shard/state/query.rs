//! `FLOW.QUERY` on the shard that owns the queried partition (ADR-014 step
//! 12). Candidates come from the catalog, narrowed by the type and state
//! the query fixes, as record rows (the GET map's allowlisted fields); the
//! application evaluates, sorts, pages and answers. A query in update order
//! walks the catalog's sets in that order instead, one update time at a
//! time, until the page is full ([`walk`]). A point read takes the one
//! record; an event query takes the Flow's history.

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::iter::Peekable;

use sha2::{Digest, Sha256};
use wf_application::commands::flow::history;
use wf_application::commands::flow::query::answer;
use wf_application::commands::flow::query::field::Field;
use wf_application::commands::flow::query::fql::{Direction, Shape, Source};
use wf_application::commands::flow::query::walk::{self, Walk};
use wf_application::commands::flow::query::{Failure, Query, cursor, run};
use wf_application::commands::flow::record::Include;
use wf_application::commands::flow::term::Term;
use wf_application::commands::queue::{Partition, ServiceError};

use super::catalog::Members;
use super::cold::Seen;
use super::key::{KeyLookup, KeyRef};
use super::records::Placed;
use super::{Key, ShardState};

/// One catalog set's members in walk order.
type Ordered<'a> = Peekable<Box<dyn Iterator<Item = (&'a (u64, u64), &'a Key)> + 'a>>;

/// `members` in `direction`, clipped to predicate `bounds` and cursor `start`.
fn ordered<'a>(
    members: &'a Members,
    start: Option<u64>,
    (lo, hi): (u64, u64),
    direction: Direction,
) -> Ordered<'a> {
    let (eff_lo, eff_hi) = match (direction, start) {
        (Direction::Asc, Some(time)) => (lo.max(time), hi),
        (Direction::Desc, Some(time)) => (lo, hi.min(time)),
        (_, None) => (lo, hi),
    };
    let walked: Box<dyn Iterator<Item = (&'a (u64, u64), &'a Key)> + 'a> = if eff_lo > eff_hi {
        Box::new(std::iter::empty())
    } else if eff_lo == 0 && eff_hi == u64::MAX {
        match direction {
            Direction::Asc => Box::new(members.iter()),
            Direction::Desc => Box::new(members.iter().rev()),
        }
    } else {
        let range = (eff_lo, 0_u64)..=(eff_hi, u64::MAX);
        match direction {
            Direction::Asc => Box::new(members.range(range)),
            Direction::Desc => Box::new(members.range(range).rev()),
        }
    };
    walked.peekable()
}

/// The update time the walk takes next: the latest or earliest at the head
/// of a set.
fn next_time(heads: &mut [Ordered<'_>], direction: Direction) -> Option<u64> {
    let times = heads
        .iter_mut()
        .filter_map(|head| head.peek().map(|((time, _), _)| *time));
    match direction {
        Direction::Asc => times.min(),
        Direction::Desc => times.max(),
    }
}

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

/// The members of update time `time`, taken from the heads of the sets.
fn taken<'a>(heads: &mut [Ordered<'a>], time: u64) -> Vec<&'a Key> {
    let mut keys = Vec::new();
    for head in heads {
        while let Some((_, key)) = head.next_if(|((updated, _), _)| *updated == time) {
            keys.push(key);
        }
    }
    keys
}

impl ShardState {
    /// Answers `query` over `partition` at time `now`.
    pub(super) fn query(
        &self,
        query: &Query,
        partition: &Partition,
        now: u64,
    ) -> Result<Term, ServiceError> {
        let answered = match query.source {
            Source::Events => {
                let events = self.query_events(query, partition)?;
                run::events(query, events, &self.cursor_key, now)
            }
            Source::Runs => {
                if let Some(counted) = self.fast_count(query, partition) {
                    return Ok(counted);
                }
                if query.only(&Field::RunId).is_none()
                    && let Some(direction) = walk::native(query)
                {
                    self.walk(query, partition, direction, now)
                } else {
                    let rows = self.query_rows(query, partition)?;
                    run::runs(
                        query,
                        run::Runs {
                            rows,
                            key: self.cursor_key,
                            now_ms: now,
                        },
                    )
                }
            }
        };
        answered.map_err(|failure| ServiceError::Query(Box::new(failure)))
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
        None
    }

    /// Loads `key`, propagating [`ServiceError::Unavailable`] when a cold Flow
    /// image cannot be read (preserving `warm()`'s fault contract).
    fn load_seen_kv<Q: KeyLookup>(
        &self,
        key: &Q,
    ) -> Result<Option<(&Key, Seen<'_>)>, ServiceError> {
        let Some((stored, slot)) = self.records.get_key_value(key) else {
            return Ok(None);
        };
        let seen = match slot {
            Placed::Hot(entry) | Placed::Warm(entry, _) => Seen::Here(entry),
            Placed::Cold(stub) => Seen::Loaded(self.load(&stored.0, stub)?),
        };
        Ok(Some((stored, seen)))
    }

    fn row<Q: KeyLookup>(&self, key: &Q) -> Option<Term> {
        self.record_term(key, &Include::default()).map(run::row)
    }

    fn count_catalog(&self, query: &Query, partition: &Partition) -> usize {
        self.query_sets(query, partition)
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
        for members in self.query_sets(query, partition) {
            for ((updated, _), _) in members.range((lo, 0)..=(hi, u64::MAX)) {
                scanned = scanned.saturating_add(1);
                matched = matched.saturating_add(usize::from(query.matches_updated_at(*updated)));
            }
        }
        (matched, scanned)
    }

    /// The rows the query could match in `partition`.
    fn query_rows(&self, query: &Query, partition: &Partition) -> Result<Vec<Term>, ServiceError> {
        if query.shape == Shape::Point {
            let Some(id) = query.run_id() else {
                return Ok(Vec::new());
            };
            let lookup = KeyRef::new(partition, id);
            let Some((stored, entry)) = self.load_seen_kv(&lookup)? else {
                return Ok(Vec::new());
            };
            let defaults = self.defaults();
            let row = run::row(
                self.view(stored, &entry, &defaults)
                    .term(&Include::default()),
            );
            return Ok(vec![row]);
        }
        if let Some(run_ids) = query.only(&Field::RunId) {
            return Ok(run_ids
                .into_iter()
                .filter_map(|id| self.row(&KeyRef::new(partition, id)))
                .collect());
        }
        let Some((lo, hi)) = query.updated_at_range() else {
            return Ok(Vec::new());
        };
        let full_range = lo == 0 && hi == u64::MAX;
        let sets = self.query_sets(query, partition);
        let mut rows = Vec::new();
        for members in sets {
            if full_range {
                rows.extend(members.iter().filter_map(|(_, key)| self.row(key)));
            } else {
                rows.extend(
                    members
                        .range((lo, 0)..=(hi, u64::MAX))
                        .filter_map(|(_, key)| self.row(key)),
                );
            }
        }
        Ok(rows)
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
            let matching = state_ids.iter().filter_map(|&state_id| {
                self.catalog
                    .get(&(type_id, state_id, target_part))
                    .filter(|members| !members.is_empty())
            });
            sets.extend(matching);
        }
        sets
    }

    /// The catalog sets of `partition` in the types and states the query
    /// fixes.
    fn query_sets(&self, query: &Query, partition: &Partition) -> Vec<&Members> {
        let Some(target_part) = self.partitions.lookup(partition) else {
            return Vec::new();
        };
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
                let members = self.catalog.get(&(type_id, state_id, target_part))?;
                if members.is_empty() {
                    return None;
                }
                let flow_type = self.names.name(type_id)?.as_ref();
                let state = self.names.name(state_id)?.as_ref();
                (allowed(types.as_ref(), flow_type) && allowed(states.as_ref(), state))
                    .then_some(members)
            })
            .collect()
    }

    /// Answers `query` in update order: the sets are merged by update time
    /// in `direction`, and each time's rows are offered until the page is
    /// full.
    fn walk(
        &self,
        query: &Query,
        partition: &Partition,
        direction: Direction,
        now: u64,
    ) -> Result<Term, Failure> {
        let mut walk = Walk::new(query, self.cursor_key, now)?;
        let Some(bounds) = query.updated_at_range() else {
            return Ok(walk.finish());
        };
        let mut heads: Vec<Ordered<'_>> = self
            .query_sets(query, partition)
            .into_iter()
            .map(|members| ordered(members, walk.start(), bounds, direction))
            .collect();
        while let Some(time) = next_time(&mut heads, direction) {
            let rows = taken(&mut heads, time)
                .into_iter()
                .filter_map(|key| self.row(key))
                .collect();
            if !walk.offer(rows) {
                break;
            }
        }
        Ok(walk.finish())
    }

    /// The history of the queried Flow, oldest first, as event rows.
    fn query_events(
        &self,
        query: &Query,
        partition: &Partition,
    ) -> Result<Vec<run::Event>, ServiceError> {
        let defaults = self.defaults();
        let Some(id) = query.run_id() else {
            return Ok(Vec::new());
        };
        let lookup = KeyRef::new(partition, id);
        let Some((key, entry)) = self.load_seen_kv(&lookup)? else {
            return Ok(Vec::new());
        };
        let meta = entry.meta.as_deref().unwrap_or(&defaults);
        Ok(entry
            .history
            .events()
            .into_iter()
            .filter_map(|event| {
                let order = (event.at, event.version);
                let Term::List(parts) = history::event_term(&event, &entry.record, &key.0, meta)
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
            .collect())
    }
}
