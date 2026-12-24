use std::collections::BTreeMap;
use std::ops::Bound;

use super::{CHUNK, Ordered, OrderedMap, Set};

/// A small deterministic generator, so a failure repeats.
struct Steps(u64);

impl Steps {
    fn next(&mut self, below: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % below
    }
}

fn same(ordered: &Ordered<u64, u64>, model: &BTreeMap<u64, u64>) -> bool {
    ordered.len() == model.len()
        && ordered.iter().eq(model.iter())
        && ordered.iter().rev().eq(model.iter().rev())
        && ordered.first_key_value() == model.first_key_value()
}

/// Inserts and removals anywhere read as a sorted map does.
#[test]
fn reads_as_a_sorted_map_through_any_changes() {
    let mut ordered = Ordered::default();
    let mut model = BTreeMap::new();
    let mut steps = Steps(7);
    for round in 0..20_000 {
        let key = steps.next(3_000);
        if steps.next(3) == 0 {
            assert_eq!(ordered.remove(&key), model.remove(&key), "round {round}");
        } else {
            assert_eq!(
                ordered.insert(key, round),
                model.insert(key, round),
                "round {round}"
            );
        }
        assert_eq!(ordered.get(&key), model.get(&key));
    }
    assert!(same(&ordered, &model));
    for (low, high) in [
        (0, 3_000),
        (10, 10),
        (500, 499),
        (1_234, 2_345),
        (2_999, 5_000),
    ] {
        let bounds = [
            (Bound::Included(low), Bound::Included(high)),
            (Bound::Included(low), Bound::Excluded(high)),
            (Bound::Excluded(low), Bound::Unbounded),
            (Bound::Unbounded, Bound::Excluded(high)),
        ];
        for range in bounds {
            if low > high && !matches!(range, (Bound::Unbounded, _) | (_, Bound::Unbounded)) {
                assert_eq!(ordered.range(range).count(), 0);
                continue;
            }
            assert!(ordered.range(range).eq(model.range(range)), "{range:?}");
            assert!(
                ordered.range(range).rev().eq(model.range(range).rev()),
                "{range:?}"
            );
        }
    }
    let keys: Vec<u64> = model.keys().copied().collect();
    for key in keys {
        assert_eq!(ordered.remove(&key), model.remove(&key));
    }
    assert!(same(&ordered, &model));
    assert!(ordered.is_empty());
    assert_eq!(ordered.chunk_count(), 0);
}

/// An index growing at its end, as the removal schedule does, fills its
/// chunks: about its entries' size an entry (ADR-026).
#[test]
fn entries_added_at_the_end_fill_whole_chunks() {
    let mut ordered = Ordered::default();
    for key in 0..10_000_u64 {
        ordered.insert(key, key);
    }
    assert_eq!(ordered.chunk_count(), 10_000_usize.div_ceil(CHUNK));
}

/// Entries of the same millisecond land a little before the end, as
/// Flows finished together do in a catalog set: chunks stay mostly full.
#[test]
fn entries_added_near_the_end_keep_chunks_mostly_full() {
    let mut ordered = Ordered::default();
    let mut steps = Steps(11);
    for number in 0..20_000_u64 {
        ordered.insert((number / 19, steps.next(1 << 40)), ());
    }
    // Three quarters full or more.
    assert!(
        ordered.chunk_count() * CHUNK * 3 < ordered.len() * 4,
        "{} chunks for {} entries",
        ordered.chunk_count(),
        ordered.len()
    );
}

/// Removing from the front, as the retention sweep does, gives chunks back.
#[test]
fn a_sweep_from_the_front_frees_its_chunks() {
    let mut ordered = Ordered::default();
    for key in 0..1_000_u64 {
        ordered.insert(key, ());
    }
    for key in 0..990_u64 {
        assert_eq!(ordered.remove(&key), Some(()));
    }
    assert_eq!(ordered.chunk_count(), 1);
    assert!(ordered.range(..990).next().is_none());
    assert_eq!(ordered.first_key_value(), Some((&990, &())));
}

/// A restore that added entries out of order leaves full chunks once
/// packed.
#[test]
fn packing_fills_the_chunks() {
    let mut ordered = Ordered::default();
    let mut steps = Steps(3);
    let mut model = BTreeMap::new();
    for _ in 0..5_000 {
        let key = steps.next(1 << 30);
        ordered.insert(key, key);
        model.insert(key, key);
    }
    ordered.pack();
    assert!(same(&ordered, &model));
    assert_eq!(ordered.chunk_count(), model.len().div_ceil(CHUNK));
    assert_eq!(ordered.insert(7, 7), model.insert(7, 7));
    assert!(same(&ordered, &model));
}

/// A catalog set is a B-tree while few and chunks once many, and reads the
/// same either way (ADR-026).
#[test]
fn a_set_moves_to_chunks_when_many_and_back_when_few() {
    let mut set = Set::default();
    let mut model = std::collections::BTreeSet::new();
    let mut steps = Steps(5);
    for _ in 0..6_000 {
        let key = steps.next(1 << 40);
        assert_eq!(set.insert(key), model.insert(key));
    }
    assert!(matches!(set, Set::Many(_)));
    assert!(set.iter().eq(model.iter()));
    assert!(set.range(1 << 39..).rev().eq(model.range(1 << 39..).rev()));
    let keys: Vec<u64> = model.iter().copied().collect();
    for key in keys.iter().skip(200) {
        assert_eq!(set.remove(key), model.remove(key));
    }
    assert!(matches!(set, Set::Few(_)));
    assert_eq!(set.len(), 200);
    assert!(set.iter().rev().eq(model.iter().rev()));
    assert!(!set.remove(&u64::MAX));
}

/// `OrderedMap` behaves identically to `BTreeMap` across `Few` (`VecDeque`)
/// and `Many` (chunked) transitions, including front-drains and ranges.
#[test]
fn ordered_map_matches_btreemap_through_transitions() {
    let mut map = OrderedMap::default();
    let mut model = BTreeMap::new();
    let mut steps = Steps(19);
    for round in 0..8_000_u64 {
        let key = steps.next(1_500);
        if steps.next(3) == 0 {
            assert_eq!(map.remove(&key), model.remove(&key), "round {round}");
        } else {
            assert_eq!(
                map.insert(key, round),
                model.insert(key, round),
                "round {round}"
            );
        }
        assert_eq!(map.first_key_value(), model.first_key_value());
    }
    assert!(matches!(map, OrderedMap::Many(_)));
    assert!(map.iter().eq(model.iter()));
    assert!(map.iter().rev().eq(model.iter().rev()));
    assert!(map.range(200..900).eq(model.range(200..900)));
    assert!(map.range(200..900).rev().eq(model.range(200..900).rev()));
    assert_eq!(
        map.range((Bound::Included(900), Bound::Excluded(200)))
            .count(),
        0
    );
    // Drain from the front all the way back through `Few` to empty.
    let keys: Vec<u64> = model.keys().copied().collect();
    for key in keys {
        assert_eq!(map.remove(&key), model.remove(&key));
    }
    assert!(matches!(map, OrderedMap::Few(_)));
    assert!(map.is_empty());
    assert_eq!(map.first_key_value(), None);
}

/// Out-of-order completions within the same millisecond (high-concurrency
/// `(updated_at, creation_seq)` pattern) stay compact and match `BTreeMap`,
/// and `replace` updates existing keys in place without inserting absent ones.
#[test]
fn same_millisecond_out_of_order_inserts_match_btreemap_and_stay_compact() {
    let mut ordered = Ordered::default();
    let mut model = BTreeMap::new();
    let mut steps = Steps(42);
    for ms in 0_u64..50 {
        for _ in 0..200 {
            let seq = steps.next(1_000_000);
            let key = (ms, seq);
            assert_eq!(ordered.insert(key, seq), model.insert(key, seq));
        }
    }
    assert!(ordered.iter().eq(model.iter()));
    assert!(ordered.iter().rev().eq(model.iter().rev()));
    assert_eq!(ordered.first_key_value(), model.first_key_value());
    assert!(
        ordered.chunk_count() * CHUNK * 3 < ordered.len() * 4,
        "{} chunks for {} entries",
        ordered.chunk_count(),
        ordered.len()
    );
    // Replace existing values in both closed chunks and tail; absent keys stay None.
    let mut map = OrderedMap::default();
    let mut expected = BTreeMap::new();
    for key in 0_u64..700 {
        map.insert(key, key);
        expected.insert(key, key);
    }
    for key in [0_u64, 127, 128, 350, 699] {
        assert_eq!(map.replace(&key, key + 1_000), Some(key));
        expected.insert(key, key + 1_000);
    }
    assert_eq!(map.replace(&9_999, 1), None);
    assert!(map.iter().eq(expected.iter()));
}

/// A restart restores the Flows that finished last first, from the image, and
/// then the others in order from stub files: each goes before the last chunks.
#[test]
fn an_ordered_run_before_later_entries_fills_its_chunks() {
    let mut ordered = Ordered::default();
    for key in 20_000..20_300_u64 {
        ordered.insert(key, ());
    }
    for key in 0..12_800_u64 {
        ordered.insert(key, ());
    }
    assert_eq!(ordered.len(), 13_100);
    let chunks = ordered.chunk_count();
    assert!(chunks <= 13_100 / CHUNK + 4, "{chunks} chunks");
    let keys: Vec<u64> = ordered.into_entries().map(|(key, ())| key).collect();
    assert!(keys.is_sorted());
}
