//! Dual-target output abstraction for `FLOW.QUERY` execution: lets every
//! query path (`query_point`, `fast_count`, `walk_native`, `scan_stub_topk`,
//! `scan_ranked_cold_topk`, `scan_general_topk`, `collect_run_ids`) emit
//! either a legacy [`Term`] or zero-`Term` [`EncodedQuery`] wire bytes with
//! zero duplicated scan or pruning logic.

use std::ops::Range;
use std::sync::Arc;

use wf_application::commands::flow::query::eval::{
    EncodedQuery, NativeWalk, OrderPrefix, RowRef, RowSlab, SmallSortKey, WireFormat, encode_count,
    encode_page, encode_row_into, finish_page, project_row, satisfies_row,
};
use wf_application::commands::flow::query::{Query, answer, cursor};
use wf_application::commands::flow::term::Term;
use wf_application::commands::queue::ServiceError;

use super::super::{Entry, Key};
use super::entry_row_ref;
use super::scan::TopKItem;

/// A winning row collected by `scan_stub_topk`: hot and cached cold entries
/// stay borrowed until final emission (never projecting the `limit + 1`
/// sentinel), while uncached cold winners store their pre-encoded row `R`.
pub(super) enum StubProjected<'a, R> {
    Hot(&'a Key, &'a Entry),
    Cached(&'a Key, Arc<Entry>),
    Cold(R),
}

pub(super) type StubSlot<'a, R> = Option<(SmallSortKey, StubProjected<'a, R>)>;

pub(super) trait QuerySink {
    type WalkRow;
    type TopKRow;
    type Answer;

    fn project_walk_row(&mut self, query: &Query, row: &RowRef<'_>) -> Option<Self::WalkRow>;
    fn project_topk_row(&self, query: &Query, row: &RowRef<'_>) -> Option<Self::TopKRow>;
    fn finish_count(
        &self,
        query: &Query,
        total: usize,
        scanned: usize,
    ) -> Result<Self::Answer, ServiceError>;
    fn finish_point(
        &self,
        query: &Query,
        row: Option<&RowRef<'_>>,
        cursor_ctx: (&cursor::Key, u64),
        scanned: usize,
    ) -> Result<Self::Answer, ServiceError>;
    fn finish_walk(
        &self,
        walk: NativeWalk<'_, Self::WalkRow>,
    ) -> Result<Self::Answer, ServiceError>;
    fn finish_topk(
        &self,
        query: &Query,
        selected: Vec<(SmallSortKey, TopKItem<'_, Self::TopKRow>)>,
        cursor_ctx: (&cursor::Key, u64),
        scanned: usize,
    ) -> Result<Self::Answer, ServiceError>;
    fn finish_stub_winners(
        &self,
        query: &Query,
        winners: Vec<StubSlot<'_, Self::WalkRow>>,
        cursor_ctx: (&cursor::Key, u64),
        scanned: usize,
    ) -> Result<Self::Answer, ServiceError>;
}

/// Legacy `Term` output sink (HTTP, `EXPLAIN ANALYZE`, unit tests).
pub(super) struct TermSink;

impl QuerySink for TermSink {
    type WalkRow = Term;
    type TopKRow = Term;
    type Answer = Term;

    fn project_walk_row(&mut self, query: &Query, row: &RowRef<'_>) -> Option<Term> {
        Some(project_row(row, query.projection.as_deref()))
    }

    fn project_topk_row(&self, query: &Query, row: &RowRef<'_>) -> Option<Term> {
        Some(project_row(row, query.projection.as_deref()))
    }

    fn finish_count(
        &self,
        query: &Query,
        total: usize,
        scanned: usize,
    ) -> Result<Term, ServiceError> {
        Ok(answer::count_with_usage(query, total, scanned))
    }

    fn finish_point(
        &self,
        query: &Query,
        row: Option<&RowRef<'_>>,
        cursor_ctx: (&cursor::Key, u64),
        scanned: usize,
    ) -> Result<Term, ServiceError> {
        let winners = match row {
            Some(row) if satisfies_row(query, row) => {
                let key = OrderPrefix::of_row(row, &query.order_by).with_id(row.id);
                vec![(key, project_row(row, query.projection.as_deref()))]
            }
            _ => Vec::new(),
        };
        Ok(finish_page(query, winners, cursor_ctx, scanned))
    }

    fn finish_walk(&self, walk: NativeWalk<'_, Term>) -> Result<Term, ServiceError> {
        Ok(walk.finish())
    }

    fn finish_topk(
        &self,
        query: &Query,
        selected: Vec<(SmallSortKey, TopKItem<'_, Term>)>,
        cursor_ctx: (&cursor::Key, u64),
        scanned: usize,
    ) -> Result<Term, ServiceError> {
        let limit = query.limit.unwrap_or(1);
        let projection = query.projection.as_deref();
        let winners = selected
            .into_iter()
            .enumerate()
            .map(|(idx, (sort_key, item))| {
                let term = match item {
                    TopKItem::Hot(..) if idx >= limit => Term::Nil,
                    TopKItem::Hot(key, entry) => {
                        project_row(&entry_row_ref(key, entry), projection)
                    }
                    TopKItem::Projected(term) => term,
                };
                (sort_key, term)
            })
            .collect();
        Ok(finish_page(query, winners, cursor_ctx, scanned))
    }

    fn finish_stub_winners(
        &self,
        query: &Query,
        winners: Vec<StubSlot<'_, Term>>,
        cursor_ctx: (&cursor::Key, u64),
        scanned: usize,
    ) -> Result<Term, ServiceError> {
        let limit = query.limit.unwrap_or(1);
        let projection = query.projection.as_deref();
        let materialized = winners
            .into_iter()
            .flatten()
            .enumerate()
            .map(|(idx, (sort_key, item))| {
                let term = match item {
                    StubProjected::Hot(..) | StubProjected::Cached(..) if idx >= limit => Term::Nil,
                    StubProjected::Hot(key, entry) => {
                        project_row(&entry_row_ref(key, entry), projection)
                    }
                    StubProjected::Cached(key, entry) => {
                        project_row(&entry_row_ref(key, &entry), projection)
                    }
                    StubProjected::Cold(term) => term,
                };
                (sort_key, term)
            })
            .collect();
        Ok(finish_page(query, materialized, cursor_ctx, scanned))
    }
}

/// Zero-`Term` wire output sink encoding directly into compact `0xA0` or FSNP
/// typed-map bytes with slab-backed native/stub cold rows.
pub(super) struct WireSink {
    format: WireFormat,
    slab: RowSlab,
}

impl WireSink {
    pub(super) fn new(query: &Query, want_compact: bool) -> Self {
        let format = WireFormat::select(query, want_compact);
        Self {
            format,
            slab: RowSlab::default(),
        }
    }

    fn write_topk_item(
        &self,
        item: &TopKItem<'_, Vec<u8>>,
        projection: Option<&[wf_application::commands::flow::query::field::Selector]>,
        out: &mut Vec<u8>,
    ) -> Option<()> {
        match item {
            TopKItem::Hot(key, entry) => {
                encode_row_into(self.format, &entry_row_ref(key, entry), projection, out)
            }
            TopKItem::Projected(bytes) => {
                out.extend_from_slice(bytes);
                Some(())
            }
        }
    }

    fn write_stub_item(
        &self,
        item: &StubProjected<'_, Range<usize>>,
        projection: Option<&[wf_application::commands::flow::query::field::Selector]>,
        out: &mut Vec<u8>,
    ) -> Option<()> {
        match item {
            StubProjected::Hot(key, entry) => {
                encode_row_into(self.format, &entry_row_ref(key, entry), projection, out)
            }
            StubProjected::Cached(key, entry) => {
                encode_row_into(self.format, &entry_row_ref(key, entry), projection, out)
            }
            StubProjected::Cold(range) => {
                out.extend_from_slice(self.slab.slice(range.clone()));
                Some(())
            }
        }
    }
}

impl QuerySink for WireSink {
    type WalkRow = Range<usize>;
    type TopKRow = Vec<u8>;
    type Answer = EncodedQuery;

    fn project_walk_row(&mut self, query: &Query, row: &RowRef<'_>) -> Option<Range<usize>> {
        self.slab
            .push_row(self.format, row, query.projection.as_deref())
    }

    fn project_topk_row(&self, query: &Query, row: &RowRef<'_>) -> Option<Vec<u8>> {
        let mut buf = Vec::with_capacity(256);
        encode_row_into(self.format, row, query.projection.as_deref(), &mut buf)?;
        Some(buf)
    }

    fn finish_count(
        &self,
        query: &Query,
        total: usize,
        scanned: usize,
    ) -> Result<EncodedQuery, ServiceError> {
        encode_count(self.format, query, total, scanned).ok_or(ServiceError::Unavailable)
    }

    fn finish_point(
        &self,
        query: &Query,
        row: Option<&RowRef<'_>>,
        cursor_ctx: (&cursor::Key, u64),
        scanned: usize,
    ) -> Result<EncodedQuery, ServiceError> {
        let matched = row.filter(|r| satisfies_row(query, r));
        let row_count = usize::from(matched.is_some());
        let projection = query.projection.as_deref();
        encode_page(
            self.format,
            query,
            false,
            None,
            cursor_ctx,
            (scanned, row_count, row_count.saturating_mul(256)),
            |out| match matched {
                Some(r) => encode_row_into(self.format, r, projection, out),
                None => Some(()),
            },
        )
        .ok_or(ServiceError::Unavailable)
    }

    fn finish_walk(
        &self,
        walk: NativeWalk<'_, Range<usize>>,
    ) -> Result<EncodedQuery, ServiceError> {
        walk.finish_encoded(self.format, 256 * 16, |range, out| {
            out.extend_from_slice(self.slab.slice(range));
            Some(())
        })
        .ok_or(ServiceError::Unavailable)
    }

    fn finish_topk(
        &self,
        query: &Query,
        mut selected: Vec<(SmallSortKey, TopKItem<'_, Vec<u8>>)>,
        cursor_ctx: (&cursor::Key, u64),
        scanned: usize,
    ) -> Result<EncodedQuery, ServiceError> {
        let limit = query.limit.unwrap_or(1);
        let has_more = selected.len() > limit;
        selected.truncate(limit);
        let last_key = selected.last().map(|(k, _)| *k);
        let row_count = selected.len();
        let est_bytes = selected.iter().fold(0_usize, |acc, (_, item)| {
            acc.saturating_add(match item {
                TopKItem::Hot(..) => 256,
                TopKItem::Projected(bytes) => bytes.len(),
            })
        });
        let projection = query.projection.as_deref();
        encode_page(
            self.format,
            query,
            has_more,
            last_key.as_ref().map(SmallSortKey::as_slice),
            cursor_ctx,
            (scanned, row_count, est_bytes),
            |out| {
                for (_, item) in &selected {
                    self.write_topk_item(item, projection, out)?;
                }
                Some(())
            },
        )
        .ok_or(ServiceError::Unavailable)
    }

    fn finish_stub_winners(
        &self,
        query: &Query,
        winners: Vec<StubSlot<'_, Range<usize>>>,
        cursor_ctx: (&cursor::Key, u64),
        scanned: usize,
    ) -> Result<EncodedQuery, ServiceError> {
        let limit = query.limit.unwrap_or(1);
        let mut flat: Vec<(SmallSortKey, StubProjected<'_, Range<usize>>)> =
            winners.into_iter().flatten().collect();
        let has_more = flat.len() > limit;
        flat.truncate(limit);
        let last_key = flat.last().map(|(k, _)| *k);
        let row_count = flat.len();
        let est_bytes = flat.iter().fold(0_usize, |acc, (_, item)| {
            acc.saturating_add(match item {
                StubProjected::Hot(..) | StubProjected::Cached(..) => 256,
                StubProjected::Cold(range) => range.len(),
            })
        });
        let projection = query.projection.as_deref();
        encode_page(
            self.format,
            query,
            has_more,
            last_key.as_ref().map(SmallSortKey::as_slice),
            cursor_ctx,
            (scanned, row_count, est_bytes),
            |out| {
                for (_, item) in &flat {
                    self.write_stub_item(item, projection, out)?;
                }
                Some(())
            },
        )
        .ok_or(ServiceError::Unavailable)
    }
}
