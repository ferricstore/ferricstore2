//! Shared traversal order, reverse-scan detection, and deferred hot-row
//! top-k projection helpers for [`super`] and [`super::super::stub`].

use wf_application::commands::flow::query::Query;
use wf_application::commands::flow::query::eval::{
    BoundedTopK, OrderPrefix, RowRef, satisfies_row,
};
use wf_application::commands::flow::query::field::Field;
use wf_application::commands::flow::query::fql::Direction;

use super::super::super::attr_index::Set;
use super::super::super::catalog::Members;
use super::super::super::{Entry, Key};
use super::super::entry_row_ref;
use super::super::sink::QuerySink;

/// A winning candidate stored in [`BoundedTopK`]: hot rows stay borrowed and
/// defer projection/encoding until only the final `<= limit` page winners remain.
pub(in super::super) enum TopKItem<'a, R> {
    Hot(&'a Key, &'a Entry),
    Projected(R),
}

/// Prefers reverse (newest-first) traversal of `(updated_at, sequence)` sets
/// whenever the first time/version `ORDER BY` term is descending, filling
/// [`BoundedTopK`] early to maximize prefix pruning.
pub(in super::super) fn prefer_reverse_scan(query: &Query) -> bool {
    for &(ref field, dir) in &query.order_by {
        if matches!(
            field,
            Field::UpdatedAtMs | Field::CreatedAtMs | Field::Version
        ) {
            return dir == Direction::Desc;
        }
    }
    false
}

pub(in super::super) fn offer_hot_row<'a, R>(
    query: &Query,
    key: &'a Key,
    entry: &'a Entry,
    topk: &mut BoundedTopK<TopKItem<'a, R>>,
) {
    let row = entry_row_ref(key, entry);
    if !satisfies_row(query, &row) {
        return;
    }
    let prefix = OrderPrefix::of_row(&row, &query.order_by);
    topk.offer(prefix, row.id, || TopKItem::Hot(key, entry));
}

pub(in super::super) fn offer_projected_row<S: QuerySink>(
    query: &Query,
    row: &RowRef<'_>,
    topk: &mut BoundedTopK<TopKItem<'_, S::TopKRow>>,
    sink: &S,
) {
    if !satisfies_row(query, row) {
        return;
    }
    let prefix = OrderPrefix::of_row(row, &query.order_by);
    if !topk.may_accept(&prefix, row.id) {
        return;
    }
    if let Some(projected) = sink.project_topk_row(query, row) {
        topk.offer(prefix, row.id, || TopKItem::Projected(projected));
    }
}

fn visit_member_entries<'a>(
    members: &'a Members,
    (lo, hi): (u64, u64),
    reverse: bool,
    mut visit: impl FnMut((u64, u64), &'a Key),
) {
    let full = lo == 0 && hi == u64::MAX;
    match (full, reverse) {
        (true, false) => {
            for (&slot, key) in members.iter() {
                visit(slot, key);
            }
        }
        (true, true) => {
            for (&slot, key) in members.iter().rev() {
                visit(slot, key);
            }
        }
        (false, false) => {
            for (&slot, key) in members.range((lo, 0)..=(hi, u64::MAX)) {
                visit(slot, key);
            }
        }
        (false, true) => {
            for (&slot, key) in members.range((lo, 0)..=(hi, u64::MAX)).rev() {
                visit(slot, key);
            }
        }
    }
}

pub(in super::super) fn visit_plan_keys<'a>(
    sets: &[&'a Members],
    bounds: (u64, u64),
    needs_dedup: bool,
    reverse: bool,
    mut visit: impl FnMut(&'a Key),
) {
    let mut seen: Option<Set<u64>> = needs_dedup.then(Set::default);
    for &members in sets {
        visit_member_entries(members, bounds, reverse, |slot, key| {
            if let Some(dedup) = seen.as_mut()
                && !dedup.insert(slot.1)
            {
                return;
            }
            visit(key);
        });
    }
}
