//! In-RAM stub-only top-k selection for non-native `FLOW.QUERY` collection
//! queries (e.g. `ORDER BY priority DESC LIMIT 50`), reading cold disk images
//! ONLY for the `<= limit + 1` winning rows.

use wf_application::commands::flow::query::eval::{
    BoundedTopK, OrderPrefix, SmallSortKey, finish_page, project_row, satisfies_row, satisfies_stub,
};
use wf_application::commands::flow::query::{Failure, Query};
use wf_application::commands::flow::term::Term;
use wf_storage::cold::Location;

use super::super::super::image::project::scan_query_row;
use super::super::catalog::Members;
use super::super::records::Placed;
use super::super::{Key, ShardState};
use super::entry_row_ref;
use super::scan::visit_members;

enum StubWinner<'a> {
    Hot(&'a Key),
    Cold(Location),
}

impl ShardState {
    fn visit_stub_topk_key<'a>(
        &'a self,
        query: &Query,
        key: &'a Key,
        topk: &mut BoundedTopK<StubWinner<'a>>,
        scanned: &mut usize,
    ) {
        match self.records.get(key) {
            Some(Placed::Hot(entry) | Placed::Warm(entry, _)) => {
                *scanned = scanned.saturating_add(1);
                let row = entry_row_ref(key, entry);
                if satisfies_row(query, &row) {
                    let prefix = OrderPrefix::of_row(&row, &query.order_by);
                    topk.offer(prefix, row.id, || StubWinner::Hot(key));
                }
            }
            Some(Placed::Cold(stub)) => {
                *scanned = scanned.saturating_add(1);
                if let Some(srow) = self.stub_row(key, stub)
                    && satisfies_stub(query, &srow)
                {
                    let prefix = OrderPrefix::of_stub(&srow, &query.order_by);
                    let loc = stub.location();
                    topk.offer(prefix, srow.id, || StubWinner::Cold(loc));
                }
            }
            None => {}
        }
    }

    fn project_hot_winner(
        &self,
        query: &Query,
        key: &Key,
        sort_key: SmallSortKey,
    ) -> Option<(SmallSortKey, Term)> {
        let entry = self.hot(key)?;
        Some((
            sort_key,
            project_row(&entry_row_ref(key, entry), query.projection.as_deref()),
        ))
    }

    fn read_cold_winners(
        &self,
        query: &Query,
        cold_locs: &[Location],
        cold_slots: &[(usize, SmallSortKey)],
        projected: &mut [Option<(SmallSortKey, Term)>],
    ) -> usize {
        let mut decoded = 0_usize;
        let mut reader = self.cold.reader.borrow_mut();
        reader.read_batch_best_effort(cold_locs, |idx, bytes| {
            let Ok(row) = scan_query_row(bytes) else {
                return;
            };
            let Some(&(slot, sort_key)) = cold_slots.get(idx) else {
                return;
            };
            if let Some(out) = projected.get_mut(slot) {
                *out = Some((sort_key, project_row(&row, query.projection.as_deref())));
                decoded = decoded.saturating_add(1);
            }
        });
        decoded
    }

    /// Selects the top `limit + 1` winners 100% in RAM over hot entries and
    /// cold stubs, then batch-reads ONLY the `<= limit + 1` winning cold Flows.
    /// Returns `None` only if a winning cold file was corrupt/unreadable.
    pub(super) fn scan_stub_topk(
        &self,
        query: &Query,
        sets: &[&Members],
        bounds: (u64, u64),
        now: u64,
    ) -> Result<Option<Term>, Failure> {
        let mut topk = BoundedTopK::<StubWinner<'_>>::new(query, &self.cursor_key, now)?;
        let mut scanned = 0_usize;
        for &members in sets {
            visit_members(members, bounds, |key| {
                self.visit_stub_topk_key(query, key, &mut topk, &mut scanned);
            });
        }
        let selected = topk.into_sorted_vec();
        let mut projected: Vec<Option<(SmallSortKey, Term)>> = Vec::with_capacity(selected.len());
        let (mut cold_locs, mut cold_slots) = (Vec::new(), Vec::new());
        for (sort_key, winner) in selected {
            match winner {
                StubWinner::Hot(key) => {
                    projected.push(self.project_hot_winner(query, key, sort_key));
                }
                StubWinner::Cold(loc) => {
                    let slot = projected.len();
                    projected.push(None);
                    cold_locs.push(loc);
                    cold_slots.push((slot, sort_key));
                }
            }
        }
        if !cold_locs.is_empty()
            && self.read_cold_winners(query, &cold_locs, &cold_slots, &mut projected)
                != cold_locs.len()
        {
            return Ok(None);
        }
        let winners: Vec<(SmallSortKey, Term)> = projected.into_iter().flatten().collect();
        Ok(Some(finish_page(
            query,
            winners,
            (&self.cursor_key, now),
            scanned,
        )))
    }
}
