//! `FROM events` history query execution on the shard owning the queried Flow.

use wf_application::commands::flow::history::{self, HistoryEvent};
use wf_application::commands::flow::query::eval::{finish_events_page, open_event_cursor};
use wf_application::commands::flow::query::fql::Direction;
use wf_application::commands::flow::query::{Failure, Query, Reason, run};
use wf_application::commands::flow::term::Term;
use wf_application::commands::queue::{Partition, ServiceError};

use super::super::ShardState;
use super::super::key::KeyRef;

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

impl ShardState {
    /// Answers `FROM events` by opening the cursor and slicing only the
    /// `<= limit` winning events before materializing `event_term`.
    pub(super) fn query_events_page(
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
