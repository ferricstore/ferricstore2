//! A map in pages is the map a `BTreeMap` is, and says how two copies differ.

use std::sync::Arc;

use super::{MOST, Weigh};
use model::{Map, Model, Numbers, change, check, key, told};

#[cfg(test)]
mod model {
    use std::collections::BTreeMap;

    use super::super::{MOST, Pages};

    pub(super) type Model = BTreeMap<Vec<u8>, Vec<u8>>;
    pub(super) type Map = Pages<Vec<u8>, Vec<u8>>;

    /// Numbers that look random and are the same in every run.
    pub(super) struct Numbers(pub(super) u64);

    impl Numbers {
        pub(super) fn below(&mut self, most: u64) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0 % most
        }
    }

    pub(super) fn key(n: u64) -> Vec<u8> {
        format!("k{n:05}").into_bytes()
    }

    /// One change of both, of a key below `keys`.
    pub(super) fn change(numbers: &mut Numbers, keys: u64, (map, model): (&mut Map, &mut Model)) {
        let name = key(numbers.below(keys));
        let bytes = vec![b'v'; usize::try_from(numbers.below(40)).unwrap_or(0)];
        match numbers.below(5) {
            0 | 1 => assert_eq!(map.remove(&name), model.remove(&name)),
            2 => {
                let longer = |value: &mut Vec<u8>| value.push(b'l');
                assert_eq!(
                    map.update(&name, longer),
                    model.get_mut(&name).map(|value| value.push(b'l'))
                );
            }
            _ => assert_eq!(
                map.insert(name.clone(), bytes.clone()),
                model.insert(name, bytes)
            ),
        }
    }

    /// What `new` has that `old` had not, told by a look at every entry.
    pub(super) fn told<'a>(
        new: &'a Model,
        old: &'a Model,
    ) -> Vec<(&'a Vec<u8>, Option<&'a Vec<u8>>)> {
        let mut changes: Vec<_> = new
            .iter()
            .filter(|(key, value)| old.get(*key) != Some(value))
            .map(|(key, value)| (key, Some(value)))
            .chain(
                old.keys()
                    .filter(|key| !new.contains_key(*key))
                    .map(|key| (key, None)),
            )
            .collect();
        changes.sort();
        changes
    }

    pub(super) fn check(map: &Map, model: &Model) {
        assert!(map.iter().eq(model), "{map:?} is not {model:?}");
        assert_eq!((map.len(), map.is_empty()), (model.len(), model.is_empty()));
        let weights = (
            model.keys().map(Vec::len).sum(),
            model.values().map(Vec::len).sum(),
        );
        assert_eq!(map.weight(), weights);
        assert_eq!(map.last(), model.last_key_value());
        assert!(
            map.pages()
                .iter()
                .all(|page| !page.is_empty() && page.len() <= MOST)
        );
    }
}

#[test]
fn it_is_the_map_a_btree_is_through_random_changes() {
    for (seed, keys) in [(1, 30), (2, 300), (3, 3_000)] {
        let mut numbers = Numbers(seed);
        let (mut map, mut model) = (Map::new(), Model::new());
        for _ in 0..6_000 {
            change(&mut numbers, keys, (&mut map, &mut model));
        }
        check(&map, &model);
        for n in 0..keys {
            let name = key(n);
            assert_eq!(map.get(&name), model.get(&name));
            let before = model.range(..=name.clone()).next_back();
            assert_eq!(map.up_to(&name), before);
        }
        // Down to nothing again.
        for n in 0..keys {
            assert_eq!(map.remove(&key(n)), model.remove(&key(n)));
        }
        check(&map, &model);
    }
}

#[test]
fn a_copy_stays_as_it_was_and_the_changes_since_are_told() {
    for (seed, keys, each) in [(4, 40, 3), (5, 900, 1), (6, 900, 60), (7, 5_000, 7)] {
        let mut numbers = Numbers(seed);
        let (mut map, mut model) = (Map::new(), Model::new());
        for _ in 0..3_000 {
            change(&mut numbers, keys, (&mut map, &mut model));
        }
        for _ in 0..200 {
            let (was, was_model) = (map.clone(), model.clone());
            for _ in 0..each {
                change(&mut numbers, keys, (&mut map, &mut model));
            }
            assert_eq!(map.changes(&was), told(&model, &was_model));
            assert_eq!(was.changes(&map), told(&was_model, &model));
            check(&was, &was_model);
            assert_eq!(map == was, model == was_model);
        }
        check(&map, &model);
    }
}

#[test]
fn a_change_copies_one_page_and_no_other() {
    let mut map: Map = (0..5_000).map(|n| (key(n), b"v".to_vec())).collect();
    let was = map.clone();
    map.insert(key(2_500), b"other".to_vec());
    let shared = |page: &&super::Page<Vec<u8>, Vec<u8>>| {
        was.pages().iter().any(|had| Arc::ptr_eq(had, page))
    };
    let own = map.pages().iter().filter(|page| !shared(page)).count();
    assert_eq!(own, 1);
}

#[test]
fn keys_that_come_in_order_fill_their_pages() {
    let map: Map = (0..6_400).map(|n| (key(n), Vec::new())).collect();
    assert_eq!(map.pages().len(), 6_400 / MOST);
}

#[test]
fn an_empty_map_takes_one_pointer() {
    assert_eq!(size_of::<Map>(), size_of::<usize>());
    assert_eq!(b"abc".to_vec().weight(), 3);
}
