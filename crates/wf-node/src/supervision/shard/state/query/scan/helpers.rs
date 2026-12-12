//! Shared traversal order, reverse-scan detection, and deferred hot-row
//! top-k projection helpers for [`super`] and [`super::super::stub`].

use wf_application::commands::flow::query::Query;
use wf_application::commands::flow::query::eval::{
    BoundedTopK, OrderPrefix, RowRef, SmallSortKey, project_row, satisfies_row,
};
use wf_application::commands::flow::query::field::Field;
use wf_application::commands::flow::query::fql::Direction;
use wf_application::commands::flow::term::Term;

use super::super::super::attr_index::Set;
use super::super::super::catalog::Members;
use super::super::super::{Entry, Key};
use super::super::entry_row_ref;

/// A winning candidate stored in [`BoundedTopK`]: hot rows stay borrowed and
/// defer [`project_row`] until only the final `<= limit` page winners remain.
pub(in super::super) enum TopKItem<'a> {
    Hot(&'a Key, &'a Entry),
    Projected(Term),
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

pub(in super::super) fn offer_hot_row<'a>(
    query: &Query,
    key: &'a Key,
    entry: &'a Entry,
    topk: &mut BoundedTopK<TopKItem<'a>>,
) {
    let row = entry_row_ref(key, entry);
    if !satisfies_row(query, &row) {
        return;
    }
    let prefix = OrderPrefix::of_row(&row, &query.order_by);
    topk.offer(prefix, row.id, || TopKItem::Hot(key, entry));
}

pub(in super::super) fn offer_projected_row(
    query: &Query,
    row: &RowRef<'_>,
    topk: &mut BoundedTopK<TopKItem<'_>>,
) {
    if !satisfies_row(query, row) {
        return;
    }
    let prefix = OrderPrefix::of_row(row, &query.order_by);
    topk.offer(prefix, row.id, || {
        TopKItem::Projected(project_row(row, query.projection.as_deref()))
    });
}

pub(in super::super) fn materialize_topk(
    query: &Query,
    selected: Vec<(SmallSortKey, TopKItem<'_>)>,
) -> Vec<(SmallSortKey, Term)> {
    let limit = query.limit.unwrap_or(1);
    let projection = query.projection.as_deref();
    selected
        .into_iter()
        .enumerate()
        .map(|(idx, (sort_key, item))| {
            let term = match item {
                TopKItem::Hot(..) if idx >= limit => Term::Nil,
                TopKItem::Hot(key, entry) => project_row(&entry_row_ref(key, entry), projection),
                TopKItem::Projected(term) => term,
            };
            (sort_key, term)
        })
        .collect()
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
