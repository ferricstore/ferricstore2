//! What the commands of a pool's workers read and answer (ADR-067).

mod keys;
mod text;

use super::super::{FlowCommand, parse as parse_flow};
use super::rank::{name, rank};
use super::*;

type Entry = (&'static str, Term);

fn bin(text: &str) -> Term {
    Term::text(text)
}

fn list(names: &[&str]) -> Term {
    Term::List(names.iter().map(|name| bin(name)).collect())
}

fn names(names: &[&str]) -> Vec<Vec<u8>> {
    names.iter().map(|name| name.as_bytes().to_vec()).collect()
}

fn run(command: &str, options: &[Entry]) -> Result<Command, String> {
    let entries = options.iter().cloned();
    let entries = entries.map(|(key, value)| (key.as_bytes().to_vec(), value));
    match parse_flow(command, &Term::Map(entries.collect())) {
        Ok(FlowCommand::Workers(command)) => Ok(*command),
        Ok(other) => Err(format!("{other:?}")),
        Err(error) => Err(error.to_string()),
    }
}

/// A heartbeat of worker `w1` in pool `gpu` for partition `a`, with `changed`
/// in place of its option of that name or added; nil takes it away.
fn beat(changed: Entry) -> Result<Command, String> {
    let mut options = vec![
        ("pool", bin("gpu")),
        ("worker", bin("w1")),
        ("ttl_ms", Term::Int(9_000)),
        ("partition_keys", list(&["a"])),
    ];
    options.retain(|(key, _)| *key != changed.0);
    if changed.1 != Term::Nil {
        options.push(changed);
    }
    run("FLOW.WORKER_HEARTBEAT", &options)
}

fn heartbeat(ttl_ms: u64, partitions: &[&str]) -> Command {
    Command::Heartbeat(Heartbeat {
        pool: b"gpu".to_vec(),
        worker: b"w1".to_vec(),
        ttl_ms,
        partitions: names(partitions),
    })
}

#[test]
fn a_heartbeat_names_its_partitions_once_and_in_order() {
    assert_eq!(
        beat(("partition_keys", list(&["b", "a", "b", "c"]))),
        Ok(heartbeat(9_000, &["b", "a", "c"]))
    );
    let missing = beat(("ttl_ms", Term::Nil));
    assert_eq!(missing, Ok(heartbeat(DEFAULT_TTL_MS, &["a"])));
}

#[test]
fn a_heartbeat_holds_from_a_second_to_ten_minutes() {
    for held in [1_000, 600_000] {
        assert_eq!(
            beat(("ttl_ms", Term::int(held))),
            Ok(heartbeat(held, &["a"]))
        );
    }
    let outside = Err("ERR flow ttl_ms must be from 1000 to 600000".to_owned());
    for ttl in [1, 999, 600_001] {
        assert_eq!(beat(("ttl_ms", Term::Int(ttl))), outside, "{ttl}");
    }
    for ttl in [Term::Int(0), Term::Int(-1), bin("30000")] {
        assert_eq!(
            beat(("ttl_ms", ttl)),
            Err("ERR flow ttl_ms must be a positive integer".to_owned())
        );
    }
}

#[test]
fn a_heartbeat_names_1024_partitions_at_most() {
    let many = |count: usize| {
        let each = (0..count).map(|index| bin(&format!("p{index}")));
        Term::List(each.collect())
    };
    assert!(beat(("partition_keys", many(1_024))).is_ok());
    assert_eq!(
        beat(("partition_keys", many(1_025))),
        Err("ERR flow partition_keys exceeds maximum 1024".to_owned())
    );
}

#[test]
fn what_is_missing_empty_or_too_long_is_refused() {
    let long = "x".repeat(257);
    let refused = |changed| beat(changed).err().unwrap_or_default();
    for key in ["pool", "worker"] {
        let required = format!("ERR flow {key} is required");
        assert_eq!(refused((key, Term::Nil)), required);
        let empty = format!("ERR flow {key} must be a non-empty string");
        assert_eq!(refused((key, bin(""))), empty);
        assert_eq!(refused((key, Term::Int(1))), empty);
        let too_long = format!("ERR flow {key} is longer than 256 bytes");
        assert_eq!(refused((key, bin(&long))), too_long);
        assert!(beat((key, bin(&"x".repeat(256)))).is_ok(), "{key}");
    }
    let key = "partition_keys";
    for none in [Term::Nil, Term::List(Vec::new()), bin("a")] {
        assert_eq!(
            refused((key, none)),
            "ERR flow partition_keys must be a non-empty list"
        );
    }
    for item in [bin(""), Term::Int(1)] {
        assert_eq!(
            refused((key, Term::List(vec![item]))),
            "ERR flow partition_keys must contain non-empty strings"
        );
    }
    assert_eq!(
        refused((key, list(&[&long]))),
        "ERR flow partition_keys must contain names of at most 256 bytes"
    );
    assert_eq!(
        refused(("colour", bin("red"))),
        "ERR native unknown flow option colour"
    );
}

/// As before there were pools: a word a command does not know is refused.
#[test]
fn no_other_command_takes_a_pool() {
    let flow = [("id", bin("x")), ("type", bin("t")), ("pool", bin("gpu"))];
    assert_eq!(
        run("FLOW.CREATE", &flow),
        Err("ERR native unknown flow option pool".to_owned())
    );
}

#[test]
fn a_worker_leaves_and_a_pool_is_listed() {
    let who = [("pool", bin("gpu")), ("worker", bin("w1"))];
    let leave = Leave {
        pool: b"gpu".to_vec(),
        worker: b"w1".to_vec(),
    };
    assert_eq!(run("FLOW.WORKER_LEAVE", &who), Ok(Command::Leave(leave)));
    let [pool, _] = who.clone();
    assert_eq!(
        run("FLOW.WORKER_LEAVE", std::slice::from_ref(&pool)),
        Err("ERR flow worker is required".to_owned())
    );
    let listing = |limit: Option<i64>| {
        let limit = limit.map(|limit| ("limit", Term::Int(limit)));
        let options: Vec<Entry> = [pool.clone()].into_iter().chain(limit).collect();
        run("FLOW.WORKERS", &options)
    };
    let all = |limit| {
        Ok(Command::List(List {
            pool: b"gpu".to_vec(),
            limit,
        }))
    };
    assert_eq!(listing(None), all(100));
    assert_eq!(listing(Some(1)), all(1));
    assert_eq!(listing(Some(1_000)), all(1_000));
    assert_eq!(
        listing(Some(1_001)),
        Err("ERR flow limit exceeds maximum 1000".to_owned())
    );
}

#[test]
fn the_answers_tell_the_pool_and_what_was_asked() -> Result<(), String> {
    let told = Told {
        epoch: 1_767_139_200_000,
        workers: 3,
        settling: true,
    };
    let field = |answer: &Term, key: &str| answer.get(key.as_bytes()).cloned();
    let mine = assigned(told, names(&["b", "a"]));
    assert_eq!(field(&mine, "assigned_partitions"), Some(list(&["b", "a"])));
    let one = Live {
        worker: b"w1".to_vec(),
        expires_in_ms: 20_000,
        assigned: 2,
    };
    let pool = listed(told, vec![one]);
    let Some(Term::List(workers)) = field(&pool, "workers") else {
        return Err(format!("{pool:?}"));
    };
    let [first] = workers.as_slice() else {
        return Err(format!("{workers:?}"));
    };
    assert_eq!(field(first, "worker"), Some(bin("w1")));
    assert_eq!(field(first, "expires_in_ms"), Some(Term::Int(20_000)));
    assert_eq!(field(first, "assigned"), Some(Term::Int(2)));
    assert_eq!(field(&mine, "workers"), Some(Term::Int(3)));
    assert_eq!(field(&pool, "count"), Some(Term::Int(3)));
    for answer in [&mine, &pool] {
        assert_eq!(field(answer, "epoch"), Some(Term::Int(1_767_139_200_000)));
        assert_eq!(field(answer, "settling"), Some(Term::Bool(true)));
    }
    Ok(())
}

/// Computed apart from this code, in Python. A member of another release must
/// come to the same.
#[test]
fn the_rank_never_changes() {
    for (worker, partition, expected) in [
        (&b"w1"[..], &b"model-a"[..], 0xe207_3485_3443_3914),
        (b"w2", b"model-a", 0xd972_5064_fded_f1d6),
        (b"", b"", 0x979b_58e3_9043_fbd3),
        (b"worker-17", b"tenant-a:gpu", 0x646d_5a62_166b_d6f0),
        (b"\xff\x00", b"\xc3\xa9", 0x6593_7073_adbe_1b8b),
    ] {
        assert_eq!(rank(name(worker), name(partition)), expected, "{worker:?}");
    }
}
