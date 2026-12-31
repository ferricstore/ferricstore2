//! Which pieces of packs stay, and which packs are not asked for.

use std::sync::Arc;
use std::time::{Duration, Instant};

use super::{BESIDE, Cache, GONE, Known, Shelf};

fn of(shelf: &mut Shelf<u8>, names: &[&str]) -> Vec<Option<u8>> {
    names
        .iter()
        .map(|name| shelf.get(name).map(|what| *what))
        .collect()
}

#[test]
fn what_nobody_asked_for_the_longest_goes_first() {
    let mut shelf = Shelf::new(3 * (BESIDE + 100));
    for (name, what) in [("a", 1), ("b", 2), ("c", 3)] {
        shelf.put(name, &Arc::new(what), 100);
    }
    assert_eq!(of(&mut shelf, &["a"]), [Some(1)]);
    shelf.put("d", &Arc::new(4), 100);
    let names = ["a", "b", "c", "d"];
    assert_eq!(of(&mut shelf, &names), [Some(1), None, Some(3), Some(4)]);
    // Two have to go for one that is twice as long.
    shelf.put("e", &Arc::new(5), 2 * 100 + BESIDE);
    let names = ["a", "c", "d", "e"];
    assert_eq!(of(&mut shelf, &names), [None, None, Some(4), Some(5)]);
}

/// The same one again counts once, and one that is too long leaves the others.
#[test]
fn a_shelf_knows_what_it_holds() {
    let mut shelf = Shelf::new(2 * (BESIDE + 100));
    shelf.put("a", &Arc::new(1), 100);
    for what in 2..9 {
        shelf.put("b", &Arc::new(what), 100);
    }
    shelf.put("c", &Arc::new(9), 3 * (BESIDE + 100));
    let names = ["a", "b", "c"];
    assert_eq!(of(&mut shelf, &names), [Some(1), Some(8), None]);
    assert_eq!(shelf.weight, 2 * (BESIDE + 100));
    assert_eq!(shelf.order.len(), shelf.kept.len());
}

#[test]
fn a_pack_that_is_gone_is_asked_for_again_after_a_while() {
    let mut cache = Cache::default();
    let now = Instant::now();
    let known = |cache: &mut Cache, after: Duration| {
        let known = cache.known(|cache| &mut cache.filters, "a", now + after);
        known.map(|known| matches!(known, Known::Gone))
    };
    assert_eq!(known(&mut cache, Duration::ZERO), None);
    cache.gone("a", now);
    assert_eq!(known(&mut cache, Duration::ZERO), Some(true));
    let almost = GONE.saturating_sub(Duration::from_millis(1));
    assert_eq!(known(&mut cache, almost), Some(true));
    assert_eq!(known(&mut cache, GONE), None);
}
