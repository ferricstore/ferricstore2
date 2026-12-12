//! Native update-order walk and page/event finalizers for zero-`Term` query
//! execution.

use super::super::super::term::Term;
use super::super::cursor::{self, Key};
use super::super::error::{Failure, Reason};
use super::super::fql::Mode;
use super::super::{Query, answer, run, walk};
use super::encode::{EncodedQuery, WireFormat, encode_page};
use super::sort::{OrderPrefix, SmallSortKey};
use super::{RowRef, project_row, satisfies_row};

/// Zero-`Term` native update-order page builder with reused per-timestamp
/// scratch buffer and direct projection or direct wire encoding.
pub struct NativeWalk<'a, R = Term> {
    query: &'a Query,
    key: Key,
    now_ms: u64,
    after: Option<Vec<u8>>,
    start: Option<u64>,
    wanted: usize,
    kept: Vec<(SmallSortKey, R)>,
    time_buf: Vec<(SmallSortKey, R)>,
    scanned: usize,
}

impl<'a, R> NativeWalk<'a, R> {
    /// Opens `query`'s cursor and prepares a native update-order walk.
    ///
    /// # Errors
    /// An invalid or expired cursor.
    pub fn new(query: &'a Query, key: Key, now_ms: u64) -> Result<Self, Failure> {
        let after = run::opened(query, &key, now_ms)?;
        let start = after
            .as_deref()
            .and_then(|after| walk::update_time(after, &query.order_by));
        let wanted = query.limit.unwrap_or(1).saturating_add(1);
        Ok(Self {
            query,
            key,
            now_ms,
            after,
            start,
            wanted,
            kept: Vec::with_capacity(wanted),
            time_buf: Vec::with_capacity(8),
            scanned: 0,
        })
    }

    /// Update time to seek from when a cursor is present.
    #[must_use]
    pub const fn start(&self) -> Option<u64> {
        self.start
    }

    /// Counts a candidate row that was rejected before full decode (e.g., stub
    /// pre-filter), preserving exact `usage.scanned_entries`.
    pub fn count_rejected(&mut self) {
        self.scanned = self.scanned.saturating_add(1);
    }

    /// Counts `count` candidate rows rejected before full decode.
    pub fn count_rejected_many(&mut self, count: usize) {
        self.scanned = self.scanned.saturating_add(count);
    }

    /// Checks whether a matching row with `(prefix, id)` falls strictly after
    /// the cursor, returning its full [`SmallSortKey`] if so.
    #[must_use]
    pub fn allows_after(&self, prefix: &OrderPrefix, id: &[u8]) -> Option<SmallSortKey> {
        if let Some(after) = &self.after {
            let prefix_bytes = prefix.as_slice();
            let after_prefix = after.get(..prefix_bytes.len()).unwrap_or(after.as_slice());
            if prefix_bytes < after_prefix {
                return None;
            }
        }
        let full = prefix.with_id(id);
        if let Some(after) = &self.after
            && full.as_slice() <= after.as_slice()
        {
            return None;
        }
        Some(full)
    }

    /// Records a pre-evaluated, pre-projected matching row at the current time.
    pub fn offer_prepared(&mut self, key: SmallSortKey, projected: R) {
        self.scanned = self.scanned.saturating_add(1);
        self.time_buf.push((key, projected));
    }

    /// Evaluates one candidate row at the current update time, invoking
    /// `project` only if it satisfies all predicates and comes after the cursor.
    pub fn offer_row_with(
        &mut self,
        row: &RowRef<'_>,
        project: impl FnOnce(&RowRef<'_>) -> Option<R>,
    ) {
        self.scanned = self.scanned.saturating_add(1);
        if !satisfies_row(self.query, row) {
            return;
        }
        let prefix = OrderPrefix::of_row(row, &self.query.order_by);
        let Some(full) = self.allows_after(&prefix, row.id) else {
            return;
        };
        if let Some(projected) = project(row) {
            self.time_buf.push((full, projected));
        }
    }

    /// Commits all matches collected at the current timestamp; returns `false`
    /// once the page (`limit + 1`) is full and the walk should stop.
    pub fn finish_time(&mut self) -> bool {
        if self.time_buf.len() > 1 {
            self.time_buf.sort_by_key(|item| item.0);
        }
        let room = self.wanted.saturating_sub(self.kept.len());
        self.kept.extend(self.time_buf.drain(..).take(room));
        self.kept.len() < self.wanted
    }

    /// Finalizes the page directly into `format` wire bytes, streaming each
    /// winning row through `write_row`.
    pub fn finish_encoded(
        self,
        format: WireFormat,
        est_row_bytes: usize,
        mut write_row: impl FnMut(R, &mut Vec<u8>) -> Option<()>,
    ) -> Option<EncodedQuery> {
        let limit = self.query.limit.unwrap_or(1);
        let has_more = self.kept.len() > limit;
        let mut winners = self.kept;
        winners.truncate(limit);
        let last_key = winners.last().map(|(k, _)| *k);
        let row_count = winners.len();
        encode_page(
            format,
            self.query,
            has_more,
            last_key.as_ref().map(SmallSortKey::as_slice),
            (&self.key, self.now_ms),
            (self.scanned, row_count, est_row_bytes),
            |out| {
                for (_, row) in winners {
                    write_row(row, out)?;
                }
                Some(())
            },
        )
    }
}

impl NativeWalk<'_, Term> {
    /// Evaluates one candidate row at the current update time, projecting it
    /// only if it satisfies all predicates and comes after the cursor.
    pub fn offer_row(&mut self, row: &RowRef<'_>) {
        let projection = self.query.projection.as_deref();
        self.offer_row_with(row, |r| Some(project_row(r, projection)));
    }

    /// Finalizes the page answer.
    #[must_use]
    pub fn finish(self) -> Term {
        finish_page(
            self.query,
            self.kept,
            (&self.key, self.now_ms),
            self.scanned,
        )
    }
}

/// Builds a page reply from already-projected `(SmallSortKey, Term)` winners.
#[must_use]
pub fn finish_page(
    query: &Query,
    mut winners: Vec<(SmallSortKey, Term)>,
    (key, now_ms): (&Key, u64),
    scanned: usize,
) -> Term {
    let limit = query.limit.unwrap_or(1);
    let has_more = winners.len() > limit;
    winners.truncate(limit);
    let next = if has_more && query.mode == Mode::Execute {
        winners
            .last()
            .map(|(last, _)| cursor::issue(key, query.digest(), now_ms, last.as_slice()))
    } else {
        None
    };
    let records: Vec<Term> = winners.into_iter().map(|(_, term)| term).collect();
    let checks = scanned.saturating_mul(query.predicates.len().min(12));
    let usage = answer::Usage::new(scanned.max(records.len()), records.len(), checks);
    answer::records(query, records, next, &usage)
}

/// Opens a `FROM events` cursor into its `(at_ms, version)` order pair.
///
/// # Errors
/// An invalid or expired cursor.
pub fn open_event_cursor(
    query: &Query,
    key: &Key,
    now_ms: u64,
) -> Result<Option<(u64, u64)>, Failure> {
    let Some(token) = &query.cursor else {
        return Ok(None);
    };
    let bytes = cursor::open(key, query.digest(), now_ms, token).map_err(Failure::new)?;
    let (at_bytes, rest) = bytes
        .split_first_chunk::<8>()
        .ok_or_else(|| Failure::new(Reason::QueryCursorInvalid))?;
    let (ver_bytes, tail) = rest
        .split_first_chunk::<8>()
        .ok_or_else(|| Failure::new(Reason::QueryCursorInvalid))?;
    if !tail.is_empty() {
        return Err(Failure::new(Reason::QueryCursorInvalid));
    }
    Ok(Some((
        u64::from_be_bytes(*at_bytes),
        u64::from_be_bytes(*ver_bytes),
    )))
}

/// Finalizes a `FROM events` page after slicing only the `<= limit` winning
/// events, projecting each row and issuing the next cursor when `has_more`.
#[must_use]
pub fn finish_events_page(
    query: &Query,
    events: Vec<run::Event>,
    has_more: bool,
    scanned: usize,
    (key, now_ms): (&Key, u64),
) -> Term {
    let next = if has_more && query.mode == Mode::Execute {
        events.last().map(|event| {
            let mut raw = [0_u8; 16];
            if let Some(lo) = raw.get_mut(..8) {
                lo.copy_from_slice(&event.order.0.to_be_bytes());
            }
            if let Some(hi) = raw.get_mut(8..16) {
                hi.copy_from_slice(&event.order.1.to_be_bytes());
            }
            cursor::issue(key, query.digest(), now_ms, &raw)
        })
    } else {
        None
    };
    let records: Vec<Term> = events
        .into_iter()
        .map(|event| run::project(event.row, query.projection.as_deref()))
        .collect();
    let usage = answer::Usage::new(scanned.max(records.len()), records.len(), 0);
    answer::records(query, records, next, &usage)
}
