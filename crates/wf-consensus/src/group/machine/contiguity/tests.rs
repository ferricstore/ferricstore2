//! `Contiguity::take` against its proven twin in `wf-proofs` (ADR-040): the
//! real rule must take and refuse exactly the entries the twin does, and
//! keep the same last index.

use super::Contiguity;
use crate::group::testing::runs;

/// Indexes a take can meet: the log's start, the top of `u64`, and some
/// between.
const EDGES: [u64; 9] = [0, 1, 2, 3, 7, 1 << 32, u64::MAX - 2, u64::MAX - 1, u64::MAX];

#[test]
fn takes_an_entry_exactly_when_its_proven_twin_does() {
    use wf_proofs::contiguity::Contiguity as Twin;
    for last in [None].into_iter().chain(EDGES.map(Some)) {
        for index in EDGES {
            let mut real = Contiguity { last };
            let mut twin = Twin { last };
            let taken = real.take(index).is_ok();
            assert_eq!(taken, twin.take(index), "after {last:?}, entry {index}");
            assert_eq!(real.last, twin.last, "after {last:?}, entry {index}");
        }
    }
}

#[test]
fn every_run_of_entries_is_taken_as_its_proven_twin_takes_it() {
    use wf_proofs::contiguity::Contiguity as Twin;
    // From no entry, from the log's start and from near the top of `u64`:
    // every run of five indexes among those around it.
    let top = u64::MAX;
    for (last, indexes) in [
        (None, [0, 1, 2, 3, 5]),
        (Some(0), [0, 1, 2, 3, 5]),
        (Some(top - 3), [top - 3, top - 2, top - 1, top, 0]),
    ] {
        runs(&indexes, 5, &mut Vec::new(), &mut |run| {
            let mut real = Contiguity { last };
            let mut twin = Twin { last };
            for &index in run {
                let taken = real.take(index).is_ok();
                assert_eq!(taken, twin.take(index), "after {last:?}, {run:?}");
                assert_eq!(real.last, twin.last, "after {last:?}, {run:?}");
            }
        });
    }
}
