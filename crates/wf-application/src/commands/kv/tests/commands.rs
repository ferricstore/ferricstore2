//! Counters, from Elixir's `strings_incr_test` and the edge-case suites;
//! and what the node reads off a command: its keys, slot and parts.

use super::super::{Change, KvCommand, Value};
use super::{Store, int, refused, value};
use crate::commands::flow::Term;
use crate::commands::queue::slot_for_key;

#[test]
fn incr_and_decr_count_from_zero_and_keep_the_expiry() {
    let mut store = Store::new();
    assert_eq!(store.run(&["INCR", "n"]), int(1));
    assert_eq!(store.run(&["INCRBY", "n", "41"]), int(42));
    assert_eq!(store.run(&["DECR", "n"]), int(41));
    assert_eq!(store.run(&["DECRBY", "n", "-9"]), int(50));
    assert_eq!(store.run(&["GET", "n"]), value("50"));
    store.put("t", "10", Some(4_000));
    assert_eq!(store.run(&["INCR", "t"]), int(11));
    assert_eq!(store.run(&["PTTL", "t"]), int(4_000));
}

#[test]
fn counters_refuse_values_and_results_out_of_range() {
    let mut store = Store::new();
    let not_integer = "ERR value is not an integer or out of range";
    store.put("text", "abc", None);
    store.put("spaced", " 1", None);
    store.put("float", "1.5", None);
    store.put("max", "9223372036854775807", None);
    store.put("min", "-9223372036854775808", None);
    assert_eq!(store.run(&["INCR", "text"]), refused(not_integer));
    assert_eq!(store.run(&["INCR", "spaced"]), refused(not_integer));
    assert_eq!(store.run(&["INCR", "float"]), refused(not_integer));
    let overflow = "ERR increment or decrement would overflow";
    assert_eq!(store.run(&["INCR", "max"]), refused(overflow));
    assert_eq!(store.run(&["DECR", "min"]), refused(overflow));
    assert_eq!(store.run(&["GET", "max"]), value("9223372036854775807"));
    assert_eq!(store.run(&["INCRBY", "n", "1.5"]), refused(not_integer));
    assert_eq!(store.run(&["DECRBY", "n", "1.5"]), refused(not_integer));
    assert_eq!(
        store.run(&["DECRBY", "n", "-9223372036854775808"]),
        refused("ERR decrement would overflow")
    );
    for (words, name) in [
        (&["INCR"][..], "incr"),
        (&["INCR", "a", "b"], "incr"),
        (&["DECR"], "decr"),
        (&["INCRBY", "a"], "incrby"),
        (&["INCRBY", "a", "1", "2"], "incrby"),
        (&["DECRBY", "a", "1", "2"], "decrby"),
        (&["INCRBYFLOAT", "a", "1", "2"], "incrbyfloat"),
    ] {
        let text = format!("ERR wrong number of arguments for '{name}' command");
        assert_eq!(store.run(words), refused(&text), "{words:?}");
    }
}

#[test]
fn incrbyfloat_writes_the_shortest_plain_digits() {
    let mut store = Store::new();
    store.put("f", "10.50", None);
    assert_eq!(store.run(&["INCRBYFLOAT", "f", "0.1"]), value("10.6"));
    assert_eq!(store.run(&["GET", "f"]), value("10.6"));
    assert_eq!(store.run(&["INCRBYFLOAT", "new", "5.0e3"]), value("5000"));
    assert_eq!(store.run(&["INCRBYFLOAT", "new", "-5000"]), value("0"));
    store.put("int", "3", Some(2_000));
    assert_eq!(store.run(&["INCRBYFLOAT", "int", "1.5"]), value("4.5"));
    assert_eq!(store.run(&["PTTL", "int"]), int(2_000));
}

#[test]
fn incrbyfloat_refuses_what_is_not_a_finite_float() {
    let mut store = Store::new();
    let invalid = "ERR value is not a valid float";
    for delta in [
        "inf",
        "-inf",
        "nan",
        "abc",
        &format!("1{}", "0".repeat(400)),
    ] {
        assert_eq!(
            store.run(&["INCRBYFLOAT", "f", delta]),
            refused(invalid),
            "{delta}"
        );
    }
    store.put("text", "abc", None);
    assert_eq!(store.run(&["INCRBYFLOAT", "text", "1"]), refused(invalid));
    store.put("huge", "1.7e308", None);
    assert_eq!(
        store.run(&["INCRBYFLOAT", "huge", "1.7e308"]),
        refused("ERR increment would produce NaN or Infinity")
    );
}

fn keys(words: &[&str]) -> KvCommand {
    let args: Vec<Term> = words.iter().skip(1).map(|word| super::bin(word)).collect();
    let name = words.first().copied().unwrap_or_default();
    super::super::text::parse(name, &args).unwrap_or(KvCommand::Type { key: Vec::new() })
}

#[test]
fn a_command_names_its_keys_in_request_order() {
    let command = keys(&["MSET", "a", "1", "b", "2"]);
    assert_eq!(command.keys(), vec![&b"a"[..], b"b"]);
    assert_eq!(keys(&["DEL", "x", "y"]).keys(), vec![&b"x"[..], b"y"]);
    assert_eq!(keys(&["SET", "k", "v"]).keys(), vec![&b"k"[..]]);
}

#[test]
fn mset_needs_one_slot_and_other_commands_split() {
    let crossing = keys(&["MSET", "a", "1", "b", "2"]);
    assert_ne!(slot_for_key(b"a"), slot_for_key(b"b"));
    assert_eq!(
        crossing.one_slot(),
        Err(crate::commands::queue::ServiceError::Rejected(
            "CROSSSLOT Keys in request don't hash to the same slot".to_owned()
        ))
    );
    let tagged = keys(&["MSETNX", "{u}a", "1", "{u}b", "2"]);
    assert_eq!(tagged.one_slot(), Ok(Some(slot_for_key(b"u"))));
    let deletes = keys(&["DEL", "a", "b", "c"]);
    assert_eq!(deletes.one_slot(), Ok(Some(slot_for_key(b"a"))));
    assert_eq!(
        deletes.part(&[2, 0]),
        Some(KvCommand::Del {
            keys: vec![b"c".to_vec(), b"a".to_vec()]
        })
    );
    assert_eq!(keys(&["SET", "a", "1"]).part(&[0]), None);
    assert_eq!(KvCommand::Del { keys: Vec::new() }.one_slot(), Ok(None));
}

#[test]
fn reads_are_told_apart_from_writes() {
    for words in [
        &["GET", "k"][..],
        &["MGET", "k"],
        &["EXISTS", "k"],
        &["STRLEN", "k"],
        &["GETRANGE", "k", "0", "1"],
        &["TTL", "k"],
        &["PEXPIRETIME", "k"],
        &["TYPE", "k"],
        &["GETEX", "k"],
    ] {
        assert!(keys(words).reads_only(), "{words:?}");
    }
    for words in [
        &["SET", "k", "v"][..],
        &["DEL", "k"],
        &["INCR", "k"],
        &["GETEX", "k", "PERSIST"],
        &["GETDEL", "k"],
        &["EXPIRE", "k", "1"],
        &["PERSIST", "k"],
    ] {
        assert!(!keys(words).reads_only(), "{words:?}");
    }
}

#[test]
fn a_change_names_its_key() {
    let set = Change::Set {
        key: b"a".to_vec(),
        value: Value::bytes(Vec::new()),
        expires_at: None,
    };
    assert_eq!(set.key(), b"a");
    assert_eq!(Change::Remove { key: b"b".to_vec() }.key(), b"b");
    let expiry = Change::Expiry {
        key: b"c".to_vec(),
        expires_at: Some(1),
    };
    assert_eq!(expiry.key(), b"c");
}
