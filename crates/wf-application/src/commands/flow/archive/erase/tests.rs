//! The options of an erase, in both forms, who may send it, and its answer.

use super::super::super::archive::Command;
use super::super::super::text::{self, Parsed};
use super::super::super::{FlowCommand, parse as typed};
use super::*;
use crate::authorization::keys::{Access, access, flow};
use crate::authorization::touched::Touched;

const NAME: &str = "FLOW.ARCHIVE.ERASE";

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

fn erasing(erase: Erase) -> FlowCommand {
    FlowCommand::Archive(Command::Erase(Box::new(erase)))
}

fn of(id: &str) -> Erase {
    Erase {
        id: id.as_bytes().to_vec(),
        partition_key: None,
        finished: Span {
            from: 0,
            to: u64::MAX,
        },
    }
}

#[test]
fn both_forms_name_a_flow_and_when_it_finished() {
    let plain = Ok(erasing(of("order-1")));
    assert_eq!(asked(&[("id", Term::text("order-1"))]), plain);
    assert_eq!(said("order-1"), plain);
    let whole = Ok(erasing(Erase {
        partition_key: Some(b"acme".to_vec()),
        finished: Span { from: 5, to: 9 },
        ..of("order-1")
    }));
    let options = [
        ("id", Term::text("order-1")),
        ("partition_key", Term::text("acme")),
        ("from_ms", Term::Int(5)),
        ("to_ms", Term::Int(9)),
    ];
    assert_eq!(asked(&options), whole);
    assert_eq!(said("order-1 PARTITION acme FROM 5 TO 9"), whole);
}

#[test]
fn what_makes_no_sense_is_refused() {
    let id = ("id", Term::text("a"));
    for (options, why) in [
        (vec![], "ERR flow id must be a non-empty string"),
        (
            vec![
                id.clone(),
                ("from_ms", Term::Int(2)),
                ("to_ms", Term::Int(1)),
            ],
            "ERR flow from_ms must be <= to_ms",
        ),
        // Other commands pass over what is an option elsewhere. Who names a state
        // here means only that.
        (
            vec![id.clone(), ("state", Term::text("failed"))],
            "ERR FLOW.ARCHIVE.ERASE has no option state",
        ),
        (
            vec![id, ("sure", Term::Bool(true))],
            "ERR native unknown flow option sure",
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

/// Only the leader does it, and it is in the partition.
#[test]
fn an_erase_is_a_change_of_its_partition() {
    assert_eq!(access(NAME), Access::ReadWrite);
    for (named, key) in [(Some(b"acme".to_vec()), &b"acme"[..]), (None, b"*")] {
        let asked = erasing(Erase {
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

#[test]
fn its_answer_says_what_the_node_still_has() {
    let told = |node| {
        let erased = Erased {
            flows: 3,
            packs: 2,
            node,
        };
        erased.told()
    };
    for (node, says) in [
        (None, Term::Nil),
        (Some(OnNode::Finished), Term::text("finished")),
        (Some(OnNode::Running), Term::text("running")),
    ] {
        let expected = map(vec![
            ("flows", Term::Int(3)),
            ("node", says),
            ("packs", Term::Int(2)),
        ]);
        assert_eq!(told(node), expected);
    }
}
