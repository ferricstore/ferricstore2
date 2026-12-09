//! Native `GET`, `SET`, `DEL`, `MGET`, `MSET` and `CAS` payloads, as
//! Elixir's native handlers read them.

use super::super::{KvCommand, Value, native};
use super::{Answer, NOW, Store, bad, bin, int, nil, ok, payload, refused, reply};
use crate::commands::flow::Term;

#[test]
fn native_set_answers_ok_or_with_nx_a_boolean() {
    let mut store = Store::new();
    let set = |extra: Vec<(&'static str, Term)>| {
        let mut fields = vec![("key", bin("k")), ("value", bin("v"))];
        fields.extend(extra);
        fields
    };
    assert_eq!(store.native("SET", set(vec![])), ok());
    assert_eq!(
        store.native("SET", set(vec![("nx", Term::Bool(true))])),
        reply(Term::Bool(false))
    );
    assert_eq!(
        store.native("DEL", vec![("keys", Term::List(vec![bin("k")]))]),
        int(1)
    );
    assert_eq!(
        store.native("SET", set(vec![("nx", Term::Bool(true))])),
        reply(Term::Bool(true))
    );
    assert_eq!(
        store.native("SET", set(vec![("get", Term::Bool(true))])),
        reply(bin("v"))
    );
    assert_eq!(
        store.native(
            "SET",
            vec![
                ("key", bin("x")),
                ("value", bin("v")),
                ("xx", Term::Bool(true))
            ]
        ),
        nil()
    );
}

#[test]
fn native_set_expiry_options() {
    let mut store = Store::new();
    let set = |key: &str, field: &'static str, value: i64| {
        vec![
            ("key", bin(key)),
            ("value", bin("v")),
            (field, Term::Int(value)),
        ]
    };
    assert_eq!(store.native("SET", set("a", "ttl", 1_500)), ok());
    assert_eq!(store.run(&["PTTL", "a"]), int(1_500));
    assert_eq!(store.native("SET", set("b", "ttl", 0)), ok());
    assert_eq!(store.run(&["TTL", "b"]), int(-1));
    assert_eq!(store.native("SET", set("c", "exat", 1_800_000_000)), ok());
    assert_eq!(store.run(&["PEXPIRETIME", "c"]), int(1_800_000_000_000));
    assert_eq!(
        store.native("SET", set("d", "pxat", 1_800_000_000_001)),
        ok()
    );
    assert_eq!(store.run(&["PEXPIRETIME", "d"]), int(1_800_000_000_001));
    store.put("e", "old", Some(3_000));
    let keep = vec![
        ("key", bin("e")),
        ("value", bin("new")),
        ("keepttl", Term::Bool(true)),
    ];
    assert_eq!(store.native("SET", keep), ok());
    assert_eq!(store.run(&["PTTL", "e"]), int(3_000));
}

#[test]
fn native_set_refuses_malformed_fields_as_bad_requests() {
    let mut store = Store::new();
    let base = || vec![("key", bin("k")), ("value", bin("v"))];
    let with = |field: &'static str, value: Term| {
        let mut fields = base();
        fields.push((field, value));
        fields
    };
    assert_eq!(
        store.native("SET", vec![("key", Term::Int(1)), ("value", bin("v"))]),
        bad("ERR native field key must be binary")
    );
    assert_eq!(
        store.native("SET", vec![("key", bin("k"))]),
        bad("ERR native field value is required")
    );
    assert_eq!(
        store.native("SET", with("ttl", Term::Int(-1))),
        bad("ERR native field ttl must be a non-negative integer")
    );
    assert_eq!(
        store.native("SET", with("exat", Term::Int(0))),
        bad("ERR native field exat must be a positive integer")
    );
    assert_eq!(
        store.native("SET", with("nx", bin("yes"))),
        bad("ERR native field nx must be boolean")
    );
    let mut both = with("nx", Term::Bool(true));
    both.push(("xx", Term::Bool(true)));
    assert_eq!(
        store.native("SET", both),
        bad("ERR XX and NX options at the same time are not compatible")
    );
    let mut two = with("ttl", Term::Int(5));
    two.push(("pxat", Term::Int(5)));
    assert_eq!(store.native("SET", two), bad("ERR syntax error"));
    let mut zero_and_keep = with("ttl", Term::Int(0));
    zero_and_keep.push(("keepttl", Term::Bool(true)));
    assert_eq!(store.native("SET", zero_and_keep), bad("ERR syntax error"));
    assert_eq!(
        store.native("SET", vec![("key", bin("")), ("value", bin("v"))]),
        refused("ERR empty key")
    );
    assert_eq!(store.run(&["GET", "k"]), nil());
}

#[test]
fn a_native_term_value_reads_back_as_the_term() {
    let mut store = Store::new();
    let stored = Term::Map(vec![(b"n".to_vec(), Term::Int(7))]);
    assert_eq!(
        store.native("SET", vec![("key", bin("t")), ("value", stored.clone())]),
        ok()
    );
    assert_eq!(
        store.native("GET", vec![("key", bin("t"))]),
        reply(stored.clone())
    );
    let text = store.run(&["GET", "t"]);
    let Answer::Reply(Term::Bin(encoded)) = text else {
        return assert_eq!(text, nil(), "text GET answers bytes");
    };
    assert_eq!(
        Term::decode(&encoded).map(|(term, _)| term),
        Some(stored.clone())
    );
    assert_eq!(
        store.native(
            "MGET",
            vec![("keys", Term::List(vec![bin("t"), bin("none")]))]
        ),
        reply(Term::List(vec![stored, Term::Nil]))
    );
    assert_eq!(
        Value::of_term(&bin("raw")),
        Some(Value::bytes(b"raw".to_vec()))
    );
}

#[test]
fn native_get_del_and_mget_read_key_lists() {
    let mut store = Store::new();
    store.put("a", "1", None);
    assert_eq!(
        store.native("GET", vec![("key", bin("a"))]),
        reply(bin("1"))
    );
    assert_eq!(
        store.native("GET", vec![("key", Term::Nil)]),
        bad("ERR native field key must be binary")
    );
    assert_eq!(
        store.native("DEL", vec![("keys", Term::List(Vec::new()))]),
        int(0)
    );
    assert_eq!(
        store.native("DEL", vec![("keys", bin("a"))]),
        bad("ERR native field keys must be a binary list")
    );
    assert_eq!(
        store.native("MGET", vec![("keys", Term::List(vec![Term::Int(1)]))]),
        bad("ERR native field keys must be a binary list")
    );
    assert_eq!(
        store.native("MGET", vec![("keys", Term::List(Vec::new()))]),
        reply(Term::List(Vec::new()))
    );
}

#[test]
fn native_mset_takes_maps_and_pairs() {
    let mut store = Store::new();
    let pairs = Term::List(vec![
        payload(vec![("key", bin("{u}a")), ("value", bin("1"))]),
        Term::List(vec![bin("{u}b"), Term::Int(2)]),
    ]);
    assert_eq!(store.native("MSET", vec![("pairs", pairs)]), ok());
    assert_eq!(store.run(&["GET", "{u}a"]), reply(bin("1")));
    assert_eq!(store.native("GET", vec![("key", bin("{u}b"))]), int(2));
    assert_eq!(
        store.native("MSET", vec![("pairs", bin("x"))]),
        bad("ERR native field pairs must be a list")
    );
    assert_eq!(
        store.native(
            "MSET",
            vec![("pairs", Term::List(vec![Term::List(vec![bin("a")])]))]
        ),
        bad("ERR native mset pairs must be maps or [key, value] arrays")
    );
    assert_eq!(
        store.native(
            "MSET",
            vec![(
                "pairs",
                Term::List(vec![Term::List(vec![bin(""), bin("v")])])
            )]
        ),
        refused("ERR key too large or empty")
    );
    let crossing = native::parse(
        "MSET",
        &payload(vec![(
            "pairs",
            Term::List(vec![
                Term::List(vec![bin("a"), bin("1")]),
                Term::List(vec![bin("b"), bin("2")]),
            ]),
        )]),
    );
    assert!(matches!(crossing, Ok(KvCommand::MSet { .. })));
    assert!(crossing.is_ok_and(|command| command.one_slot().is_err()));
}

#[test]
fn native_cas_swaps_only_the_expected_value() {
    let mut store = Store::new();
    let cas = |expected: &str, value: &str, ttl: Option<i64>| {
        let mut fields = vec![
            ("key", bin("k")),
            ("expected", bin(expected)),
            ("value", bin(value)),
        ];
        if let Some(ttl) = ttl {
            fields.push(("ttl", Term::Int(ttl)));
        }
        fields
    };
    assert_eq!(store.native("CAS", cas("a", "b", None)), nil());
    store.put("k", "a", Some(8_000));
    assert_eq!(
        store.native("CAS", cas("x", "b", None)),
        reply(Term::Bool(false))
    );
    assert_eq!(
        store.native("CAS", cas("a", "b", None)),
        reply(Term::Bool(true))
    );
    assert_eq!(store.run(&["GET", "k"]), reply(bin("b")));
    assert_eq!(store.run(&["PTTL", "k"]), int(8_000));
    assert_eq!(
        store.native("CAS", cas("b", "c", Some(500))),
        reply(Term::Bool(true))
    );
    assert_eq!(
        store.stored("k").and_then(|entry| entry.expires_at),
        Some(NOW + 500)
    );
    assert_eq!(
        store.native("CAS", cas("c", "d", Some(0))),
        refused("ERR value is not an integer or out of range")
    );
    let mut text_ttl = cas("c", "d", None);
    text_ttl.push(("ttl", bin("5")));
    assert_eq!(
        store.native("CAS", text_ttl),
        bad("ERR native field ttl must be an integer")
    );
    assert_eq!(
        store.native("CAS", vec![("key", bin("k")), ("value", bin("v"))]),
        bad("ERR native field expected is required")
    );
}
