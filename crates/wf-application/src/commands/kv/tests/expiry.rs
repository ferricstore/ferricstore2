//! Expiry commands, from Elixir's `expiry_test`, `redis_compat_expiry_test`
//! and `commands_edge_cases_expiry_test`.

use super::{NOW, Store, int, nil, refused, value};

#[test]
fn expire_sets_a_ttl_on_a_live_key_only() {
    let mut store = Store::new();
    store.put("k", "v", None);
    assert_eq!(store.run(&["EXPIRE", "k", "10"]), int(1));
    assert_eq!(store.run(&["TTL", "k"]), int(10));
    assert_eq!(store.run(&["PEXPIRE", "k", "2500"]), int(1));
    assert_eq!(store.run(&["PTTL", "k"]), int(2_500));
    assert_eq!(store.run(&["EXPIRE", "missing", "10"]), int(0));
    assert!(store.stored("missing").is_none());
}

#[test]
fn expireat_and_pexpireat_set_an_absolute_time() {
    let mut store = Store::new();
    store.put("k", "v", None);
    assert_eq!(store.run(&["EXPIREAT", "k", "1800000000"]), int(1));
    assert_eq!(store.run(&["EXPIRETIME", "k"]), int(1_800_000_000));
    assert_eq!(store.run(&["PEXPIREAT", "k", "1800000000499"]), int(1));
    assert_eq!(store.run(&["PEXPIRETIME", "k"]), int(1_800_000_000_499));
    assert_eq!(store.run(&["EXPIRETIME", "k"]), int(1_800_000_000));
    assert_eq!(store.run(&["PEXPIREAT", "k", "1800000000500"]), int(1));
    assert_eq!(store.run(&["EXPIRETIME", "k"]), int(1_800_000_001));
}

#[test]
fn an_expiry_in_the_past_removes_the_key() {
    for words in [
        &["EXPIRE", "k", "0"][..],
        &["EXPIRE", "k", "-1"],
        &["PEXPIRE", "k", "-100"],
        &["EXPIREAT", "k", "1"],
        &["PEXPIREAT", "k", "0"],
    ] {
        let mut store = Store::new();
        store.put("k", "v", None);
        assert_eq!(store.run(words), int(1), "{words:?}");
        assert!(store.stored("k").is_none(), "{words:?}");
        assert_eq!(store.run(&["GET", "k"]), nil());
    }
}

#[test]
fn ttl_and_pttl_answer_minus_two_minus_one_or_the_time_left() {
    let mut store = Store::new();
    assert_eq!(store.run(&["TTL", "missing"]), int(-2));
    assert_eq!(store.run(&["PTTL", "missing"]), int(-2));
    assert_eq!(store.run(&["EXPIRETIME", "missing"]), int(-2));
    assert_eq!(store.run(&["PEXPIRETIME", "missing"]), int(-2));
    store.put("k", "v", None);
    assert_eq!(store.run(&["TTL", "k"]), int(-1));
    assert_eq!(store.run(&["PTTL", "k"]), int(-1));
    assert_eq!(store.run(&["EXPIRETIME", "k"]), int(-1));
    store.put("t", "v", Some(1_500));
    assert_eq!(store.run(&["TTL", "t"]), int(2));
    store.now += 1;
    assert_eq!(store.run(&["TTL", "t"]), int(1));
    assert_eq!(store.run(&["PTTL", "t"]), int(1_499));
    store.now += 1_499;
    assert_eq!(store.run(&["TTL", "t"]), int(-2));
    assert_eq!(
        store.run(&["TTL"]),
        refused("ERR wrong number of arguments for 'ttl' command")
    );
    assert_eq!(
        store.run(&["PEXPIRETIME", "a", "b"]),
        refused("ERR wrong number of arguments for 'pexpiretime' command")
    );
}

#[test]
fn persist_clears_an_expiry() {
    let mut store = Store::new();
    store.put("k", "v", Some(5_000));
    assert_eq!(store.run(&["PERSIST", "k"]), int(1));
    assert_eq!(store.run(&["TTL", "k"]), int(-1));
    assert_eq!(store.run(&["PERSIST", "k"]), int(0));
    assert_eq!(store.run(&["PERSIST", "missing"]), int(0));
    assert_eq!(
        store.run(&["PERSIST"]),
        refused("ERR wrong number of arguments for 'persist' command")
    );
}

#[test]
fn expire_flags_compare_with_the_current_expiry() {
    let mut store = Store::new();
    store.put("none", "v", None);
    store.put("ttl", "v", Some(10_000));
    let cases = [
        (&["EXPIRE", "none", "100", "NX"][..], 1),
        (&["EXPIRE", "ttl", "100", "NX"], 0),
        (&["EXPIRE", "none", "100", "XX"], 0),
        (&["EXPIRE", "ttl", "100", "XX"], 1),
        (&["EXPIRE", "none", "100", "GT"], 0),
        (&["EXPIRE", "ttl", "5", "GT"], 0),
        (&["EXPIRE", "ttl", "50", "gt"], 1),
        (&["EXPIRE", "none", "100", "LT"], 1),
        (&["EXPIRE", "ttl", "5", "LT"], 1),
        (&["EXPIRE", "ttl", "50", "LT"], 0),
        (&["EXPIRE", "ttl", "500", "LT"], 0),
        (&["EXPIRE", "ttl", "500", "XX", "GT"], 1),
        (&["EXPIRE", "ttl", "500", "GT", "GT"], 1),
        (&["EXPIRE", "ttl", "5", "XX", "LT"], 1),
    ];
    for (words, expected) in cases {
        let mut store = Store::new();
        store.put("none", "v", None);
        store.put("ttl", "v", Some(10_000));
        assert_eq!(store.run(words), int(expected), "{words:?}");
    }
    assert_eq!(store.run(&["EXPIRE", "ttl", "-1", "GT"]), int(0));
    assert!(store.stored("ttl").is_some());
}

#[test]
fn expire_refuses_bad_flags_and_times() {
    let mut store = Store::new();
    store.put("k", "v", None);
    assert_eq!(
        store.run(&["EXPIRE", "k", "10", "NX", "XX"]),
        refused("ERR NX and XX, GT or LT options at the same time are not compatible")
    );
    assert_eq!(
        store.run(&["EXPIRE", "k", "10", "GT", "LT"]),
        refused("ERR GT and LT options at the same time are not compatible")
    );
    assert_eq!(
        store.run(&["EXPIRE", "k", "10", "FOO"]),
        refused("ERR Unsupported option FOO")
    );
    assert_eq!(
        store.run(&["EXPIRE", "k", "ten"]),
        refused("ERR value is not an integer or out of range")
    );
    assert_eq!(
        store.run(&["EXPIRE", "k", "9223372036854775807"]),
        refused("ERR invalid expire time in 'expire' command")
    );
    assert_eq!(
        store.run(&["PEXPIREAT", "k", "99999999999999999999"]),
        refused("ERR value is not an integer or out of range")
    );
    assert_eq!(
        store.run(&["EXPIREAT", "k", "9223372036854775807"]),
        refused("ERR invalid expire time in 'expireat' command")
    );
    assert_eq!(
        store.run(&["PEXPIRE", "k"]),
        refused("ERR wrong number of arguments for 'pexpire' command")
    );
    assert_eq!(store.run(&["TTL", "k"]), int(-1));
}

#[test]
fn getex_reads_and_changes_the_expiry() {
    let mut store = Store::new();
    store.put("k", "v", Some(9_000));
    assert_eq!(store.run(&["GETEX", "k"]), value("v"));
    assert_eq!(store.run(&["PTTL", "k"]), int(9_000));
    assert_eq!(store.run(&["GETEX", "k", "EX", "100"]), value("v"));
    assert_eq!(store.run(&["TTL", "k"]), int(100));
    assert_eq!(store.run(&["GETEX", "k", "px", "250"]), value("v"));
    assert_eq!(store.run(&["PTTL", "k"]), int(250));
    assert_eq!(store.run(&["GETEX", "k", "PERSIST"]), value("v"));
    assert_eq!(store.run(&["TTL", "k"]), int(-1));
    assert_eq!(
        store.run(&["GETEX", "k", "PXAT", &(NOW + 700).to_string()]),
        value("v")
    );
    assert_eq!(store.run(&["PTTL", "k"]), int(700));
    assert_eq!(store.run(&["GETEX", "k", "EXAT", "1"]), value("v"));
    assert!(store.stored("k").is_none());
    assert_eq!(store.run(&["GETEX", "missing", "EX", "10"]), nil());
}

#[test]
fn getex_checks_syntax_then_the_key_then_the_value() {
    let mut store = Store::new();
    store.put("k", "v", None);
    let syntax = "ERR syntax error";
    assert_eq!(store.run(&["GETEX", "k", "BOGUS"]), refused(syntax));
    assert_eq!(store.run(&["GETEX", "missing", "BOGUS"]), refused(syntax));
    assert_eq!(store.run(&["GETEX", "k", "EX"]), refused(syntax));
    assert_eq!(
        store.run(&["GETEX", "k", "EX", "1", "PX", "2"]),
        refused(syntax)
    );
    let invalid = "ERR invalid expire time in 'getex' command";
    assert_eq!(store.run(&["GETEX", "missing", "EX", "0"]), nil());
    assert_eq!(store.run(&["GETEX", "k", "EX", "0"]), refused(invalid));
    assert_eq!(store.run(&["GETEX", "k", "PX", "-1"]), refused(invalid));
    assert_eq!(
        store.run(&["GETEX", "k", "EX", "abc"]),
        refused("ERR value is not an integer or out of range")
    );
    assert_eq!(store.run(&["GETEX", "missing", "EX", "abc"]), nil());
    assert_eq!(
        store.run(&["GETEX"]),
        refused("ERR wrong number of arguments for 'getex' command")
    );
    assert_eq!(store.run(&["TTL", "k"]), int(-1));
}
