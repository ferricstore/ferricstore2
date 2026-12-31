//! Which pieces of packs stay, and which packs are not asked for.

use std::sync::Arc;
use std::time::{Duration, Instant};

use wf_archive::pack::{About, Filter, Flow, Index, Packer};

use super::{AGE, BESIDE, Cache, GONE, Known, Shelf};

type Checked = Result<(), Box<dyn std::error::Error>>;

fn of(shelf: &mut Shelf<u8>, names: &[&str], now: Instant) -> Vec<Option<u8>> {
    names
        .iter()
        .map(|name| shelf.get(name, now).map(|what| *what))
        .collect()
}

#[test]
fn what_nobody_asked_for_the_longest_goes_first() {
    let now = Instant::now();
    let mut shelf = Shelf::new(3 * (BESIDE + 100));
    for (name, what) in [("a", 1), ("b", 2), ("c", 3)] {
        shelf.put(name, (&Arc::new(what), 100), now);
    }
    assert_eq!(of(&mut shelf, &["a"], now), [Some(1)]);
    shelf.put("d", (&Arc::new(4), 100), now);
    let names = ["a", "b", "c", "d"];
    assert_eq!(
        of(&mut shelf, &names, now),
        [Some(1), None, Some(3), Some(4)]
    );
    // Two have to go for one that is twice as long.
    shelf.put("e", (&Arc::new(5), 2 * 100 + BESIDE), now);
    let names = ["a", "c", "d", "e"];
    assert_eq!(of(&mut shelf, &names, now), [None, None, Some(4), Some(5)]);
}

/// The same one again counts once, and one that is too long leaves the others.
#[test]
fn a_shelf_knows_what_it_holds() {
    let now = Instant::now();
    let mut shelf = Shelf::new(2 * (BESIDE + 100));
    shelf.put("a", (&Arc::new(1), 100), now);
    for what in 2..9 {
        shelf.put("b", (&Arc::new(what), 100), now);
    }
    shelf.put("c", (&Arc::new(9), 3 * (BESIDE + 100)), now);
    let names = ["a", "b", "c"];
    assert_eq!(of(&mut shelf, &names, now), [Some(1), Some(8), None]);
    assert_eq!(shelf.weight, 2 * (BESIDE + 100));
    assert_eq!(shelf.order.len(), shelf.kept.len());
}

#[test]
fn a_pack_that_is_gone_is_asked_for_again_after_a_while() {
    let mut cache = Cache::default();
    let now = Instant::now();
    let known = |cache: &mut Cache, after: Duration| {
        let known = cache.known(|cache| &mut cache.filters, "a", now + after);
        known.map(|known| matches!(known, Known::Gone(_)))
    };
    assert_eq!(known(&mut cache, Duration::ZERO), None);
    cache.gone("a", now);
    assert_eq!(known(&mut cache, Duration::ZERO), Some(true));
    let almost = GONE.saturating_sub(Duration::from_millis(1));
    assert_eq!(known(&mut cache, almost), Some(true));
    assert_eq!(known(&mut cache, GONE), None);
}

/// The filter and the index of a pack of one Flow.
fn pieces() -> Result<(Arc<Filter>, Arc<Index>), Box<dyn std::error::Error>> {
    let mut packer = Packer::new();
    packer.add(&Flow {
        partition: b"p",
        id: b"a",
        about: About {
            flow_type: b"t",
            state: b"completed",
            created_at_ms: 0,
            finished_at_ms: 1,
            version: 3,
        },
        body: b"a body",
    })?;
    let made = packer.finish()?;
    let (filter, index) = (Filter::read(&made.index)?, Index::read(&made.index)?);
    Ok((Arc::new(filter), Arc::new(index)))
}

/// Once it may be asked for again, what was read of it before is not told.
#[test]
fn what_is_kept_of_a_pack_goes_with_it() -> Checked {
    let (filter, index) = pieces()?;
    let mut cache = Cache::default();
    let now = Instant::now();
    cache.filters.put("a", (&filter, 1), now);
    cache.indexes.put("a", (&index, 1), now);
    cache.gone("a", now);
    let later = now + GONE;
    let filter = cache.known(|cache| &mut cache.filters, "a", later);
    assert!(filter.is_none());
    let index = cache.known(|cache| &mut cache.indexes, "a", later);
    assert!(index.is_none());
    Ok(())
}

/// A rule of the bucket deletes packs for years, and nobody asks for each again.
#[test]
fn packs_that_are_gone_are_not_remembered_for_ever() {
    let mut cache = Cache::default();
    let now = Instant::now();
    for number in 0..100 {
        cache.gone(&number.to_string(), now);
    }
    cache.gone("0", now + GONE / 2);
    cache.gone("later", now + GONE);
    let names: Vec<_> = cache.gone.keys().collect();
    assert_eq!(names, ["0", "later"]);
    assert_eq!(cache.seen.len(), 2);
}

/// A list that is asked for all the time tells what was deleted no longer.
#[test]
fn what_is_kept_is_read_again_after_an_hour() {
    let mut shelf = Shelf::new(3 * (BESIDE + 100));
    let now = Instant::now();
    shelf.put("a", (&Arc::new(1), 100), now);
    let almost = now + AGE.saturating_sub(Duration::from_millis(1));
    assert_eq!(of(&mut shelf, &["a"], almost), [Some(1)]);
    assert_eq!(of(&mut shelf, &["a"], now + AGE), [None]);
    assert_eq!((shelf.weight, shelf.order.len()), (0, 0));
}
