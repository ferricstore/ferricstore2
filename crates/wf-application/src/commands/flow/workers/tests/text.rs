//! The commands as text.

use super::super::super::text::{self, Parsed};
use super::*;

fn said(words: &str) -> Result<Command, String> {
    let words: Vec<Term> = words.split(' ').map(bin).collect();
    let Some((name, args)) = words.split_first() else {
        return Err("nothing".to_owned());
    };
    let Term::Bin(name) = name else {
        return Err("no name".to_owned());
    };
    match text::parse(name, args) {
        Ok(Parsed::Command(FlowCommand::Workers(command))) => Ok(*command),
        Ok(other) => Err(format!("{other:?}")),
        Err(error) => Err(error.to_string()),
    }
}

#[test]
fn each_has_a_text_form() {
    assert_eq!(
        said("FLOW.WORKER_HEARTBEAT gpu w1 TTL 9000 PARTITIONS 2 b a"),
        Ok(heartbeat(9_000, &["b", "a"]))
    );
    assert_eq!(
        said("flow.worker_heartbeat gpu w1 partitions 1 a ttl_ms 9000"),
        Ok(heartbeat(9_000, &["a"]))
    );
    assert_eq!(
        said("FLOW.WORKER_LEAVE gpu w1"),
        Ok(Command::Leave(Leave {
            pool: b"gpu".to_vec(),
            worker: b"w1".to_vec(),
        }))
    );
    assert_eq!(
        said("FLOW.WORKERS gpu LIMIT 5"),
        Ok(Command::List(List {
            pool: b"gpu".to_vec(),
            limit: 5,
        }))
    );
}

#[test]
fn what_is_not_the_form_is_refused() {
    let arity = "ERR wrong number of arguments for 'flow.worker_heartbeat' command";
    for (words, refusal) in [
        ("FLOW.WORKER_HEARTBEAT gpu", arity),
        ("FLOW.WORKER_HEARTBEAT gpu w1 SHARE 2", "ERR syntax error"),
        (
            "FLOW.WORKER_HEARTBEAT gpu w1 PARTITIONS 3 a b",
            "ERR flow partition_keys count mismatch",
        ),
        (
            "FLOW.WORKER_HEARTBEAT gpu w1",
            "ERR flow partition_keys must be a non-empty list",
        ),
        ("FLOW.WORKER_LEAVE gpu w1 TTL 9000", "ERR syntax error"),
        // What a claim or a read takes beside its partitions.
        (
            "FLOW.WORKER_HEARTBEAT gpu w1 FULL NOPAYLOAD PARTITIONS 1 a",
            "ERR syntax error",
        ),
        (
            "FLOW.WORKER_HEARTBEAT gpu w1 PARTITIONS 1 a ATTRIBUTE k v",
            "ERR syntax error",
        ),
        (
            "FLOW.WORKER_HEARTBEAT gpu w1 PARTITIONS 1 a PREFER_PARTITIONS 1 a",
            "ERR syntax error",
        ),
    ] {
        assert_eq!(said(words), Err(refusal.to_owned()), "{words}");
    }
}
