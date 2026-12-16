use wf_storage::cold::Location;

use super::{GONE_FLOOR, Listed};

fn leaving(removal: u64) -> (u64, Location) {
    let location = Location {
        file: 1,
        offset: removal,
        length: 40,
    };
    (removal, location)
}

fn removals(listed: &Listed) -> Vec<u64> {
    listed.gone.iter().map(|(removal, _)| *removal).collect()
}

/// A stub that left with a removal at or after the earliest still
/// scheduled stays named: a snapshot would restore it from its stub file.
#[test]
fn pruning_keeps_the_stubs_that_left_from_the_earliest_removal_on() {
    let mut listed = Listed {
        gone: [10, 49, 50, 900].map(leaving).to_vec(),
        ..Listed::default()
    };
    listed.prune_gone(50);
    assert_eq!(removals(&listed), vec![50, 900]);
    assert_eq!(listed.gone_limit, GONE_FLOOR);
}

/// What pruning dropped is remembered as one past its highest removal,
/// which only rises, and nothing dropped leaves it alone.
#[test]
fn pruning_remembers_one_past_the_highest_removal_it_dropped() {
    let mut listed = Listed {
        gone: [10, 49, 50].map(leaving).to_vec(),
        ..Listed::default()
    };
    listed.prune_gone(50);
    assert_eq!(listed.pruned_below, 50);
    listed.prune_gone(50);
    assert_eq!(listed.pruned_below, 50, "nothing was dropped");
    listed.gone = vec![leaving(5)];
    listed.prune_gone(6);
    assert_eq!(listed.pruned_below, 50, "a lower removal does not lower it");
    listed.gone = vec![leaving(80)];
    listed.prune_gone(100);
    assert_eq!(listed.pruned_below, 81);
}

/// Nothing scheduled means every stub that left is behind: all go.
#[test]
fn pruning_with_nothing_scheduled_drops_them_all() {
    let mut listed = Listed {
        gone: [10, 900].map(leaving).to_vec(),
        ..Listed::default()
    };
    listed.prune_gone(u64::MAX);
    assert_eq!(removals(&listed), Vec::<u64>::new());
}

/// What pruning cannot drop is not pruned again at every stub that
/// leaves: the next pruning waits for twice as many entries.
#[test]
fn the_next_pruning_waits_for_twice_what_one_left() {
    let mut listed = Listed {
        gone: (1_000..1_300_u64).map(leaving).collect(),
        ..Listed::default()
    };
    listed.prune_gone(0);
    assert_eq!(listed.gone.len(), 300);
    assert_eq!(listed.gone_limit, 600);
}

/// After a burst of stubs expires and is pruned, `Listed::gone` releases its
/// oversized backing buffer instead of keeping peak capacity forever.
#[test]
fn pruning_gone_shrinks_oversized_backing_buffer() {
    let mut listed = Listed {
        gone: (0..4_000_u64).map(leaving).collect(),
        ..Listed::default()
    };
    assert!(listed.gone.capacity() >= 4_000);
    listed.prune_gone(5_000);
    assert_eq!(listed.gone.len(), 0);
    assert!(
        listed.gone.capacity() <= GONE_FLOOR * 2,
        "capacity {} stayed oversized after prune_gone",
        listed.gone.capacity()
    );
}
