//! The options of the archive's reads, in both forms, and who may send them.

use super::super::super::archive::Command;
use super::super::super::text::{self, Parsed};
use super::super::super::{FlowCommand, parse as typed};
use super::*;
use crate::authorization::keys::{Access, access, flow};
use crate::authorization::touched::{Acts, Touched};

const PACK: &str = "01a2c965-7800-7000-8000-000000000000";

fn map(entries: &[(&str, Term)]) -> Term {
    let entries = entries.iter();
    Term::Map(
        entries
            .map(|(key, value)| (key.as_bytes().to_vec(), value.clone()))
            .collect(),
    )
}

fn words(line: &str) -> Vec<Term> {
    line.split(' ').map(Term::text).collect()
}

fn asked(name: &str, options: &[(&str, Term)]) -> Result<FlowCommand, String> {
    typed(name, &map(options)).map_err(|error| error.to_string())
}

fn said(name: &str, line: &str) -> Result<FlowCommand, String> {
    match text::parse(name.as_bytes(), &words(line)) {
        Ok(Parsed::Command(command)) => Ok(command),
        Ok(other) => Err(format!("{other:?}")),
        Err(error) => Err(error.to_string()),
    }
}

fn get_of(id: &str) -> Get {
    Get {
        id: id.as_bytes().to_vec(),
        partition_key: None,
        finished: Span {
            from: 0,
            to: u64::MAX,
        },
        events: 0,
        max_bytes: u64::MAX,
        reader: None,
    }
}

fn list_of(flow_type: &str) -> List {
    List {
        flow_type: flow_type.as_bytes().to_vec(),
        partition_key: None,
        state: None,
        finished: Span {
            from: 0,
            to: u64::MAX,
        },
        limit: 100,
        after: None,
    }
}

fn getting(get: Get) -> FlowCommand {
    FlowCommand::Archive(Command::Get(Box::new(get)))
}

fn listing(list: List) -> FlowCommand {
    FlowCommand::Archive(Command::List(Box::new(list)))
}

#[test]
fn both_forms_read_one_flow() {
    let name = "FLOW.ARCHIVE.GET";
    let plain = Ok(getting(get_of("order-1")));
    assert_eq!(asked(name, &[("id", Term::text("order-1"))]), plain);
    assert_eq!(said(name, "order-1"), plain);
    let whole = Ok(getting(Get {
        partition_key: Some(b"acme".to_vec()),
        finished: Span {
            from: 1_000,
            to: 2_000,
        },
        events: 20,
        max_bytes: 0,
        ..get_of("order-1")
    }));
    let options = [
        ("id", Term::text("order-1")),
        ("partition_key", Term::text("acme")),
        ("from_ms", Term::Int(1_000)),
        ("to_ms", Term::Int(2_000)),
        ("history", Term::Int(20)),
        ("max_bytes", Term::Int(0)),
    ];
    assert_eq!(asked(name, &options), whole);
    let line = "order-1 PARTITION acme FROM 1000 TO 2000 HISTORY 20 MAXBYTES 0";
    assert_eq!(said(name, line), whole);
}

#[test]
fn both_forms_list_a_type() {
    let name = "FLOW.ARCHIVE.LIST";
    let plain = Ok(listing(list_of("order")));
    assert_eq!(asked(name, &[("type", Term::text("order"))]), plain);
    assert_eq!(said(name, "order"), plain);
    let after = Cursor {
        pack: PACK.to_owned(),
        told: 30,
    };
    let whole = Ok(listing(List {
        partition_key: Some(b"acme".to_vec()),
        state: Some(b"failed".to_vec()),
        finished: Span {
            from: 5,
            to: u64::MAX,
        },
        limit: 1_000,
        after: Some(after.clone()),
        ..list_of("order")
    }));
    let options = [
        ("type", Term::text("order")),
        ("partition_key", Term::text("acme")),
        ("state", Term::text("failed")),
        ("from_ms", Term::Int(5)),
        ("limit", Term::Int(1_000)),
        ("cursor", Term::text(&after.text())),
    ];
    assert_eq!(asked(name, &options), whole);
    let line = format!(
        "order PARTITION acme STATE failed FROM 5 LIMIT 1000 CURSOR {}",
        after.text()
    );
    assert_eq!(said(name, &line), whole);
}

#[test]
fn what_makes_no_sense_is_refused() {
    let id = ("id", Term::text("a"));
    let flow_type = ("type", Term::text("t"));
    for (name, options, why) in [
        ("GET", vec![], "ERR flow id must be a non-empty string"),
        (
            "GET",
            vec![("id", Term::text(""))],
            "ERR flow id must be a non-empty string",
        ),
        (
            "GET",
            vec![
                id.clone(),
                ("from_ms", Term::Int(2)),
                ("to_ms", Term::Int(1)),
            ],
            "ERR flow from_ms must be <= to_ms",
        ),
        (
            "GET",
            vec![id.clone(), ("history", Term::Int(10_001))],
            "ERR flow history exceeds maximum 10000",
        ),
        (
            "GET",
            vec![id, ("class", Term::text("audit"))],
            "ERR native unknown flow option class",
        ),
        ("LIST", vec![], "ERR flow type must be a non-empty string"),
        (
            "LIST",
            vec![flow_type.clone(), ("limit", Term::Int(1_001))],
            "ERR flow limit exceeds maximum 1000",
        ),
        (
            "LIST",
            vec![flow_type.clone(), ("limit", Term::Int(0))],
            "ERR flow limit must be a positive integer",
        ),
        (
            "LIST",
            vec![flow_type, ("cursor", Term::text("3"))],
            "ERR flow cursor is not one that FLOW.ARCHIVE.LIST gave",
        ),
    ] {
        let refused = asked(&format!("FLOW.ARCHIVE.{name}"), &options);
        assert_eq!(refused, Err(why.to_owned()), "{name} {options:?}");
    }
}

#[test]
fn a_cursor_reads_back() {
    for told in [0, 7, usize::MAX] {
        let cursor = Cursor {
            pack: PACK.to_owned(),
            told,
        };
        assert_eq!(Cursor::read(cursor.text().as_bytes()), Some(cursor));
    }
    for text in ["", ":", "a:1", &format!("{PACK}:"), &format!("{PACK}:-1")] {
        assert_eq!(Cursor::read(text.as_bytes()), None, "{text}");
    }
}

#[test]
fn a_span_has_its_ends() {
    let span = Span { from: 10, to: 20 };
    for (at, has) in [(9, false), (10, true), (20, true), (21, false)] {
        assert_eq!(span.has(at), has, "{at}");
    }
    for (times, meets) in [
        ((1, 9), false),
        ((1, 10), true),
        ((12, 13), true),
        ((20, 30), true),
        ((21, 30), false),
        ((1, 99), true),
    ] {
        assert_eq!(span.meets(times), meets, "{times:?}");
    }
}

/// As `FLOW.GET` and `FLOW.QUERY` are: a Flow by its partition, and one without
/// by every key; every member answers them.
#[test]
fn reads_are_for_who_may_read_the_partition() {
    let named = Some(b"acme".to_vec());
    let get = |partition_key| Get {
        partition_key,
        ..get_of("a")
    };
    let list = |partition_key| List {
        partition_key,
        ..list_of("t")
    };
    for (name, asked, key) in [
        ("GET", getting(get(named.clone())), &b"acme"[..]),
        ("GET", getting(get(None)), b"*"),
        ("LIST", listing(list(named)), b"acme"),
        ("LIST", listing(list(None)), b"*"),
    ] {
        assert_eq!(access(&format!("FLOW.ARCHIVE.{name}")), Access::Read);
        assert!(asked.reads_only(), "{name}");
        assert_eq!(flow(&asked), [key].to_vec(), "{name}");
        let mut visited = Vec::new();
        let seen = asked.keys(&mut |key| {
            visited.push(key.to_vec());
            Ok(())
        });
        assert_eq!((seen, visited), (Ok(()), vec![key.to_vec()]), "{name}");
    }
}

/// A list names its type; which type the Flow of a read has, the pack tells.
#[test]
fn a_list_acts_on_the_type_it_names() {
    let acts = |asked: FlowCommand| {
        let mut acts = Vec::new();
        let seen = asked.acts(&mut |act| {
            acts.push(format!("{act:?}"));
            Ok(())
        });
        assert_eq!(seen, Ok(()));
        acts
    };
    assert_eq!(
        acts(listing(list_of("t"))),
        [format!("{:?}", Acts::OnType(b"t"))]
    );
    assert_eq!(acts(getting(get_of("a"))), ["Freely"]);
}
