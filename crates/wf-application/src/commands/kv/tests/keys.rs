//! Commands over several keys, from Elixir's string suites.

use super::{Store, int, nil, ok, refused, reply, value};

#[test]
fn del_and_unlink_count_live_keys_once() {
    let mut store = Store::new();
    store.put("a", "1", None);
    store.put("b", "2", None);
    assert_eq!(store.run(&["DEL", "a"]), int(1));
    assert_eq!(store.run(&["DEL", "a"]), int(0));
    store.put("a", "1", None);
    assert_eq!(store.run(&["DEL", "a", "b", "c"]), int(2));
    store.put("a", "1", None);
    assert_eq!(store.run(&["UNLINK", "a", "a"]), int(1));
    assert_eq!(
        store.run(&["DEL"]),
        refused("ERR wrong number of arguments for 'del' command")
    );
}

#[test]
fn exists_counts_each_key_named() {
    let mut store = Store::new();
    store.put("a", "1", None);
    store.put("b", "2", None);
    assert_eq!(store.run(&["EXISTS", "a"]), int(1));
    assert_eq!(store.run(&["EXISTS", "missing"]), int(0));
    assert_eq!(store.run(&["EXISTS", "a", "b", "c"]), int(2));
    assert_eq!(store.run(&["EXISTS", "a", "a"]), int(2));
    assert_eq!(
        store.run(&["EXISTS"]),
        refused("ERR wrong number of arguments for 'exists' command")
    );
}

#[test]
fn mget_answers_values_with_nil_for_missing() {
    use crate::commands::flow::Term;
    let mut store = Store::new();
    store.put("a", "1", None);
    store.put("c", "3", None);
    assert_eq!(
        store.run(&["MGET", "a", "b", "c"]),
        reply(Term::List(vec![
            super::bin("1"),
            Term::Nil,
            super::bin("3")
        ]))
    );
    assert_eq!(
        store.run(&["MGET", "a"]),
        reply(Term::List(vec![super::bin("1")]))
    );
    assert_eq!(
        store.run(&["MGET"]),
        refused("ERR wrong number of arguments for 'mget' command")
    );
}

#[test]
fn mset_sets_every_pair_and_clears_expiries() {
    let mut store = Store::new();
    store.put("a", "old", Some(1_000));
    assert_eq!(store.run(&["MSET", "a", "1", "b", "2", "a", "3"]), ok());
    assert_eq!(store.run(&["GET", "a"]), value("3"));
    assert_eq!(store.run(&["GET", "b"]), value("2"));
    assert_eq!(store.run(&["TTL", "a"]), int(-1));
    let arity = "ERR wrong number of arguments for 'mset' command";
    assert_eq!(store.run(&["MSET"]), refused(arity));
    assert_eq!(store.run(&["MSET", "a"]), refused(arity));
    assert_eq!(store.run(&["MSET", "a", "1", "b"]), refused(arity));
    assert_eq!(
        store.run(&["MSET", "x", "1", "", "2"]),
        refused("ERR key too large or empty")
    );
    assert_eq!(store.run(&["GET", "x"]), nil());
}

#[test]
fn msetnx_sets_all_or_none() {
    let mut store = Store::new();
    assert_eq!(store.run(&["MSETNX", "a", "1", "b", "2"]), int(1));
    assert_eq!(store.run(&["MSETNX", "b", "9", "c", "3"]), int(0));
    assert_eq!(store.run(&["GET", "b"]), value("2"));
    assert_eq!(store.run(&["GET", "c"]), nil());
    assert_eq!(
        store.run(&["MSETNX", "a"]),
        refused("ERR wrong number of arguments for 'msetnx' command")
    );
    let long = "k".repeat(65_536);
    assert_eq!(
        store.run(&["MSETNX", &long, "1"]),
        refused("ERR key too large or empty")
    );
}
