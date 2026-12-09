//! String commands, from Elixir's string suites.

use super::{NOW, Store, int, nil, ok, refused, value};

#[test]
fn set_then_get_answers_the_value_and_a_missing_key_nil() {
    let mut store = Store::new();
    assert_eq!(store.run(&["SET", "key", "value"]), ok());
    assert_eq!(store.run(&["GET", "key"]), value("value"));
    assert_eq!(store.run(&["GET", "missing"]), nil());
}

#[test]
fn set_ex_and_px_set_the_expiry() {
    let mut store = Store::new();
    assert_eq!(store.run(&["SET", "a", "v", "EX", "10"]), ok());
    assert_eq!(
        store.stored("a").and_then(|entry| entry.expires_at),
        Some(NOW + 10_000)
    );
    assert_eq!(store.run(&["SET", "b", "v", "px", "1500"]), ok());
    assert_eq!(store.run(&["PTTL", "b"]), int(1_500));
    assert_eq!(store.run(&["SET", "c", "v", "EXAT", "1800000000"]), ok());
    assert_eq!(store.run(&["PEXPIRETIME", "c"]), int(1_800_000_000_000));
    assert_eq!(store.run(&["SET", "d", "v", "PXAT", "1800000000123"]), ok());
    assert_eq!(store.run(&["PEXPIRETIME", "d"]), int(1_800_000_000_123));
}

#[test]
fn set_nx_and_xx_follow_the_key_being_there() {
    let mut store = Store::new();
    assert_eq!(store.run(&["SET", "k", "1", "NX"]), ok());
    assert_eq!(store.run(&["SET", "k", "2", "nx"]), nil());
    assert_eq!(store.run(&["GET", "k"]), value("1"));
    assert_eq!(store.run(&["SET", "k", "3", "XX"]), ok());
    assert_eq!(store.run(&["SET", "absent", "3", "XX"]), nil());
    assert_eq!(store.run(&["GET", "absent"]), nil());
    assert_eq!(store.run(&["SET", "fresh", "v", "EX", "5", "NX"]), ok());
    assert_eq!(store.run(&["SET", "fresh", "w", "EX", "5", "NX"]), nil());
}

#[test]
fn set_refuses_bad_options_with_elixir_texts() {
    let mut store = Store::new();
    let invalid = "ERR invalid expire time in 'set' command";
    let not_integer = "ERR value is not an integer or out of range";
    assert_eq!(store.run(&["SET", "k", "v", "EX", "0"]), refused(invalid));
    assert_eq!(store.run(&["SET", "k", "v", "EX", "-1"]), refused(invalid));
    assert_eq!(store.run(&["SET", "k", "v", "PX", "0"]), refused(invalid));
    assert_eq!(store.run(&["SET", "k", "v", "PX", "-1"]), refused(invalid));
    assert_eq!(
        store.run(&["SET", "k", "v", "EX", "abc"]),
        refused(not_integer)
    );
    assert_eq!(
        store.run(&["SET", "k", "v", "EX", "9223372036854775807"]),
        refused(not_integer)
    );
    for options in [
        &["NX", "XX"][..],
        &["EX", "10", "PX", "100"],
        &["KEEPTTL", "EX", "10"],
        &["EX", "10", "KEEPTTL"],
        &["BOGUS"],
        &["EX"],
        &["IFEQ"],
    ] {
        let mut words = vec!["SET", "k", "v"];
        words.extend_from_slice(options);
        assert_eq!(
            store.run(&words),
            refused("ERR syntax error"),
            "{options:?}"
        );
    }
    assert_eq!(store.run(&["GET", "k"]), nil());
}

#[test]
fn set_and_get_check_arity_and_keys() {
    let mut store = Store::new();
    let set_arity = "ERR wrong number of arguments for 'set' command";
    assert_eq!(store.run(&["SET"]), refused(set_arity));
    assert_eq!(store.run(&["SET", "key"]), refused(set_arity));
    let get_arity = "ERR wrong number of arguments for 'get' command";
    assert_eq!(store.run(&["GET"]), refused(get_arity));
    assert_eq!(store.run(&["GET", "a", "b"]), refused(get_arity));
    assert_eq!(store.run(&["SET", "", "v"]), refused("ERR empty key"));
    assert_eq!(store.run(&["GET", ""]), refused("ERR empty key"));
    let long = "k".repeat(65_536);
    assert_eq!(
        store.run(&["SET", &long, "v"]),
        refused("ERR key too large")
    );
    assert_eq!(store.run(&["GET", &long]), refused("ERR key too large"));
    let longest = "k".repeat(65_535);
    assert_eq!(store.run(&["SET", &longest, "v"]), ok());
}

#[test]
fn values_and_keys_keep_every_byte_up_to_the_value_limit() {
    let mut store = Store::new();
    assert_eq!(store.run(&["SET", "nul\0key", "a\0b\0c"]), ok());
    assert_eq!(store.run(&["GET", "nul\0key"]), value("a\0b\0c"));
    let big = "x".repeat(100 * 1_024);
    assert_eq!(store.run(&["SET", "big", &big]), ok());
    assert_eq!(store.run(&["STRLEN", "big"]), int(102_400));
    let over = "x".repeat(1_048_577);
    assert_eq!(
        store.run(&["SET", "over", &over]),
        refused("ERR value too large (1048577 bytes, max 1048576 bytes)")
    );
}

#[test]
fn set_overwrites_and_clears_the_expiry_unless_keepttl() {
    let mut store = Store::new();
    store.put("k", "old", Some(5_000));
    assert_eq!(store.run(&["SET", "k", "new", "KEEPTTL"]), ok());
    assert_eq!(store.run(&["PTTL", "k"]), int(5_000));
    assert_eq!(store.run(&["SET", "k", "newer"]), ok());
    assert_eq!(store.run(&["GET", "k"]), value("newer"));
    assert_eq!(store.run(&["TTL", "k"]), int(-1));
}

#[test]
fn set_get_answers_the_old_value() {
    let mut store = Store::new();
    assert_eq!(store.run(&["SET", "k", "1", "GET"]), nil());
    assert_eq!(store.run(&["SET", "k", "2", "GET"]), value("1"));
    assert_eq!(store.run(&["SET", "k", "3", "NX", "GET"]), value("2"));
    assert_eq!(store.run(&["GET", "k"]), value("2"));
}

#[test]
fn set_ifeq_and_ifne_compare_the_current_value() {
    let mut store = Store::new();
    assert_eq!(store.run(&["SET", "k", "v", "IFEQ", "x"]), nil());
    assert_eq!(store.run(&["GET", "k"]), nil());
    assert_eq!(store.run(&["SET", "k", "v", "IFNE", "x"]), ok());
    assert_eq!(store.run(&["SET", "k", "w", "IFEQ", "v"]), ok());
    assert_eq!(store.run(&["SET", "k", "z", "IFNE", "w"]), nil());
    assert_eq!(
        store.run(&["SET", "k", "z", "IFEQ", "w", "GET"]),
        value("w")
    );
    assert_eq!(
        store.run(&["SET", "k", "q", "IFEQ", "a", "IFNE", "b"]),
        refused("ERR syntax error")
    );
}

#[test]
fn a_set_expiring_in_the_past_leaves_no_key() {
    let mut store = Store::new();
    store.put("k", "old", None);
    assert_eq!(store.run(&["SET", "k", "v", "PXAT", "1000"]), ok());
    assert!(store.stored("k").is_none());
    assert_eq!(store.run(&["SET", "gone", "v", "EXAT", "1"]), ok());
    assert!(store.stored("gone").is_none());
}

#[test]
fn an_expired_key_reads_as_missing() {
    let mut store = Store::new();
    assert_eq!(store.run(&["SET", "k", "v", "PX", "100"]), ok());
    store.now += 99;
    assert_eq!(store.run(&["GET", "k"]), value("v"));
    store.now += 1;
    assert_eq!(store.run(&["GET", "k"]), nil());
    assert_eq!(store.run(&["EXISTS", "k"]), int(0));
    assert_eq!(store.run(&["DEL", "k"]), int(0));
    assert_eq!(store.run(&["TYPE", "k"]), value("none"));
    assert_eq!(store.run(&["SET", "k", "w", "NX"]), ok());
}

#[test]
fn getset_getdel_and_setnx() {
    let mut store = Store::new();
    assert_eq!(store.run(&["GETSET", "k", "1"]), nil());
    assert_eq!(store.run(&["PEXPIRE", "k", "5000"]), int(1));
    assert_eq!(store.run(&["GETSET", "k", "2"]), value("1"));
    assert_eq!(store.run(&["TTL", "k"]), int(-1));
    assert_eq!(store.run(&["GETDEL", "k"]), value("2"));
    assert_eq!(store.run(&["GETDEL", "k"]), nil());
    assert_eq!(store.run(&["SETNX", "k", "a"]), int(1));
    assert_eq!(store.run(&["SETNX", "k", "b"]), int(0));
    assert_eq!(store.run(&["GET", "k"]), value("a"));
}

#[test]
fn setex_and_psetex_need_a_positive_span() {
    let mut store = Store::new();
    assert_eq!(store.run(&["SETEX", "k", "10", "v"]), ok());
    assert_eq!(store.run(&["TTL", "k"]), int(10));
    assert_eq!(store.run(&["PSETEX", "p", "1500", "v"]), ok());
    assert_eq!(store.run(&["PTTL", "p"]), int(1_500));
    assert_eq!(
        store.run(&["SETEX", "k", "0", "v"]),
        refused("ERR invalid expire time in 'setex' command")
    );
    assert_eq!(
        store.run(&["PSETEX", "k", "-5", "v"]),
        refused("ERR invalid expire time in 'psetex' command")
    );
    assert_eq!(
        store.run(&["SETEX", "k", "ten", "v"]),
        refused("ERR value is not an integer or out of range")
    );
    assert_eq!(
        store.run(&["SETEX", "k", "10", "v", "extra"]),
        refused("ERR wrong number of arguments for 'setex' command")
    );
    assert_eq!(
        store.run(&["PSETEX", "k", "10"]),
        refused("ERR wrong number of arguments for 'psetex' command")
    );
}

#[test]
fn append_and_strlen() {
    let mut store = Store::new();
    assert_eq!(store.run(&["APPEND", "k", "Hello"]), int(5));
    assert_eq!(store.run(&["PEXPIRE", "k", "9000"]), int(1));
    assert_eq!(store.run(&["APPEND", "k", " World"]), int(11));
    assert_eq!(store.run(&["GET", "k"]), value("Hello World"));
    assert_eq!(store.run(&["PTTL", "k"]), int(9_000));
    assert_eq!(store.run(&["STRLEN", "k"]), int(11));
    assert_eq!(store.run(&["STRLEN", "missing"]), int(0));
    store.put("big", &"x".repeat(1_048_576), None);
    assert_eq!(
        store.run(&["APPEND", "big", "y"]),
        refused("ERR value too large (1048577 bytes, max 1048576 bytes)")
    );
}

#[test]
fn getrange_reads_indexes_as_redis_does() {
    let mut store = Store::new();
    store.put("k", "Hello World", None);
    store.put("one", "a", None);
    store.put("empty", "", None);
    for (start, end, expected) in [
        ("0", "4", "Hello"),
        ("-5", "-1", "World"),
        ("0", "-1", "Hello World"),
        ("6", "100", "World"),
        ("5", "2", ""),
        ("-100", "2", "Hel"),
        ("20", "30", ""),
        ("-1", "-5", ""),
    ] {
        assert_eq!(
            store.run(&["GETRANGE", "k", start, end]),
            value(expected),
            "{start} {end}"
        );
    }
    assert_eq!(store.run(&["GETRANGE", "one", "0", "0"]), value("a"));
    assert_eq!(store.run(&["GETRANGE", "empty", "0", "-1"]), value(""));
    assert_eq!(store.run(&["GETRANGE", "missing", "0", "-1"]), value(""));
    assert_eq!(
        store.run(&["GETRANGE", "k", "a", "1"]),
        refused("ERR value is not an integer or out of range")
    );
    assert_eq!(
        store.run(&["GETRANGE", "k", "0", "1", "2"]),
        refused("ERR wrong number of arguments for 'getrange' command")
    );
}

#[test]
fn setrange_overwrites_and_pads_with_zero_bytes() {
    let mut store = Store::new();
    store.put("k", "Hello World", None);
    assert_eq!(store.run(&["SETRANGE", "k", "6", "Redis"]), int(11));
    assert_eq!(store.run(&["GET", "k"]), value("Hello Redis"));
    assert_eq!(store.run(&["SETRANGE", "pad", "3", "ab"]), int(5));
    assert_eq!(store.run(&["GET", "pad"]), value("\0\0\0ab"));
    assert_eq!(store.run(&["SETRANGE", "k", "20", ""]), int(11));
    assert_eq!(store.run(&["SETRANGE", "none", "5", ""]), int(0));
    assert!(store.stored("none").is_none());
    assert_eq!(
        store.run(&["SETRANGE", "k", "-1", "x"]),
        refused("ERR offset is out of range")
    );
    assert_eq!(
        store.run(&["SETRANGE", "k", "536870912", "x"]),
        refused("ERR string exceeds maximum allowed size (proto-max-bulk-len)")
    );
    assert_eq!(
        store.run(&["SETRANGE", "k", "1048576", "x"]),
        refused("ERR value too large (1048577 bytes, max 1048576 bytes)")
    );
    assert_eq!(
        store.run(&["SETRANGE", "k", "1", "x", "y"]),
        refused("ERR wrong number of arguments for 'setrange' command")
    );
}

#[test]
fn type_answers_string_or_none() {
    let mut store = Store::new();
    store.put("k", "v", None);
    assert_eq!(store.run(&["TYPE", "k"]), value("string"));
    assert_eq!(store.run(&["TYPE", "missing"]), value("none"));
    assert_eq!(
        store.run(&["TYPE"]),
        refused("ERR wrong number of arguments for 'type' command")
    );
}
