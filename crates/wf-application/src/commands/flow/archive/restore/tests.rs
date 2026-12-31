//! The options of a restore, in both forms, and who may send it.

use super::super::super::archive::Command;
use super::super::super::text::{self, Parsed};
use super::super::super::{FlowCommand, parse as typed};
use super::*;
use crate::authorization::keys::{Access, access, flow};
use crate::authorization::touched::Touched;

const NAME: &str = "FLOW.ARCHIVE.RESTORE";

fn asked(options: &[(&str, Term)]) -> Result<FlowCommand, String> {
    let options = options.iter();
    let options = options.map(|(key, value)| (key.as_bytes().to_vec(), value.clone()));
    typed(NAME, &Term::Map(options.collect())).map_err(|error| error.to_string())
}

fn said(line: &str) -> Result<FlowCommand, String> {
    let words: Vec<Term> = line.split(' ').map(Term::text).collect();
    match text::parse(NAME.as_bytes(), &words) {
        Ok(Parsed::Command(command)) => Ok(command),
        Ok(other) => Err(format!("{other:?}")),
        Err(error) => Err(error.to_string()),
    }
}

fn restoring(restore: Restore) -> FlowCommand {
    FlowCommand::Archive(Command::Restore(Box::new(restore)))
}

fn of(id: &str) -> Restore {
    Restore {
        id: id.as_bytes().to_vec(),
        partition_key: None,
        finished: Span {
            from: 0,
            to: u64::MAX,
        },
        retention_ttl_ms: None,
        reader: None,
    }
}

#[test]
fn both_forms_name_a_flow_and_how_long_it_stays() {
    let plain = Ok(restoring(of("order-1")));
    assert_eq!(asked(&[("id", Term::text("order-1"))]), plain);
    assert_eq!(said("order-1"), plain);
    let whole = Ok(restoring(Restore {
        partition_key: Some(b"acme".to_vec()),
        finished: Span { from: 5, to: 9 },
        retention_ttl_ms: Some(60_000),
        ..of("order-1")
    }));
    let options = [
        ("id", Term::text("order-1")),
        ("partition_key", Term::text("acme")),
        ("from_ms", Term::Int(5)),
        ("to_ms", Term::Int(9)),
        ("retention_ttl_ms", Term::Int(60_000)),
    ];
    assert_eq!(asked(&options), whole);
    let line = "order-1 PARTITION acme FROM 5 TO 9 RETENTION_TTL_MS 60000";
    assert_eq!(said(line), whole);
}

#[test]
fn what_makes_no_sense_is_refused() {
    let id = ("id", Term::text("a"));
    for (options, why) in [
        (vec![], "ERR flow id must be a non-empty string"),
        (
            vec![id.clone(), ("retention_ttl_ms", Term::Int(0))],
            "ERR flow retention_ttl_ms must be a positive integer",
        ),
        (
            vec![
                id.clone(),
                ("from_ms", Term::Int(2)),
                ("to_ms", Term::Int(1)),
            ],
            "ERR flow from_ms must be <= to_ms",
        ),
        (
            vec![id, ("history", Term::Int(1))],
            "ERR native unknown flow option history",
        ),
        // A schedule's own Flow is not a client's to change.
        (
            vec![("id", Term::text("__ferricstore_schedule__:nightly"))],
            "ERR flow id is reserved for internal use",
        ),
    ] {
        assert_eq!(asked(&options), Err(why.to_owned()), "{options:?}");
    }
}

/// It makes a Flow, and its answer tells what that is: so it is for who may do
/// both in the partition, and only the leader does it.
#[test]
fn a_restore_is_for_who_may_read_and_write_the_partition() {
    assert_eq!(access(NAME), Access::ReadWrite);
    for (named, key) in [(Some(b"acme".to_vec()), &b"acme"[..]), (None, b"*")] {
        let asked = restoring(Restore {
            partition_key: named,
            ..of("a")
        });
        assert!(!asked.reads_only());
        assert_eq!(flow(&asked), [key].to_vec());
        let mut visited = Vec::new();
        let seen = asked.keys(&mut |key| {
            visited.push(key.to_vec());
            Ok(())
        });
        assert_eq!((seen, visited), (Ok(()), vec![key.to_vec()]));
    }
}

/// Which type the Flow has, its pack tells.
#[test]
fn a_restore_names_no_type() {
    let mut acts = Vec::new();
    let seen = restoring(of("a")).acts(&mut |act| {
        acts.push(format!("{act:?}"));
        Ok(())
    });
    assert_eq!((seen, acts), (Ok(()), vec!["Freely".to_owned()]));
}
