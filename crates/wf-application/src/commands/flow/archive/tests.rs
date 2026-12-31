//! The archive's command, its answer, and the stored form of a pack.

use super::super::text::{self, Parsed};
use super::super::{FlowCommand, parse as typed};
use super::pack::{NAMED_TYPES, Pack, Stored, Totals};
use super::*;
use crate::authorization::keys::{Access, access, flow};
use crate::authorization::touched::{Acts, Touched};

fn stored() -> Stored {
    Stored {
        flows: 3,
        raw_bytes: 9_000,
        data_bytes: 2_000,
        index_bytes: 300,
        filter_bytes: 40,
        finished_ms: (1_000, 5_000),
        types: Some(vec![b"order".to_vec(), b"\xffmail".to_vec()]),
    }
}

fn pack(class: &str, stored: Option<Stored>) -> Pack {
    Pack {
        stored,
        ..Pack::begin(class, 7_000)
    }
}

#[test]
fn status_takes_one_option() {
    let none = Term::Map(Vec::new());
    let asked = FlowCommand::Archive(Command::Status { objects: false });
    assert_eq!(typed("FLOW.ARCHIVE.STATUS", &none), Ok(asked.clone()));
    assert_eq!(
        text::parse(b"flow.archive.status", &[]),
        Ok(Parsed::Command(asked.clone()))
    );
    assert!(!asked.reads_only(), "only the leader knows what waits");
    assert_eq!(asked.target(), None);
    let more = Term::Map(vec![(b"class".to_vec(), Term::text("audit"))]);
    let refused = typed("FLOW.ARCHIVE.STATUS", &more).map_err(|error| error.to_string());
    assert_eq!(
        refused,
        Err("ERR native unknown flow option class".to_owned())
    );
    assert!(text::parse(b"FLOW.ARCHIVE.STATUS", &[Term::text("audit")]).is_err());
    let asked = FlowCommand::Archive(Command::Status { objects: true });
    let objects = |value| Term::Map(vec![(b"objects".to_vec(), value)]);
    let named = objects(Term::Bool(true));
    assert_eq!(typed("FLOW.ARCHIVE.STATUS", &named), Ok(asked.clone()));
    let words = [Term::text("OBJECTS"), Term::text("true")];
    let text = text::parse(b"FLOW.ARCHIVE.STATUS", &words);
    assert_eq!(text, Ok(Parsed::Command(asked)));
    assert!(typed("FLOW.ARCHIVE.STATUS", &objects(Term::Int(1))).is_err());
    assert!(typed("FLOW.ARCHIVE.OTHER", &none).is_err());
}

#[test]
fn an_answer_tells_each_class_and_what_failed() -> Result<(), String> {
    let mut kept = Totals::default();
    kept.add(&pack("audit", Some(stored())));
    let busy = Class {
        kept,
        waiting: Waiting {
            flows: 2,
            bytes: 800,
            since: Some(6_000),
        },
        unreadable: 1,
    };
    let status = Status {
        configured: true,
        classes: [
            ("audit".to_owned(), busy),
            ("b".to_owned(), Class::default()),
        ]
        .into(),
        failed: Some((8_000, "the store answered 503".to_owned())),
        objects: None,
    };
    let mut named = told(Status {
        objects: Some(vec!["p/a.fpi".to_owned()]),
        ..status.clone()
    });
    let objects = Term::List(vec![Term::text("p/a.fpi")]);
    assert_eq!(named.get(b"objects"), Some(&objects));
    if let Term::Map(pairs) = &mut named {
        pairs.retain(|(key, _)| key != b"objects");
    }
    assert_eq!(named, told(status.clone()));
    let told = told(status);
    let number = |of: &Term, key: &str| of.get(key.as_bytes()).cloned();
    assert_eq!(number(&told, "configured"), Some(Term::Bool(true)));
    assert_eq!(
        number(&told, "last_error"),
        Some(Term::text("the store answered 503"))
    );
    assert_eq!(number(&told, "last_error_at_ms"), Some(Term::Int(8_000)));
    let Some(Term::List(classes)) = told.get(b"classes") else {
        return Err(format!("{told:?}"));
    };
    let [audit, idle] = classes.as_slice() else {
        return Err(format!("{classes:?}"));
    };
    for (key, value, none) in [
        ("class", Term::text("audit"), Term::text("b")),
        ("packs", Term::Int(1), Term::Int(0)),
        ("begun", Term::Int(0), Term::Int(0)),
        ("flows", Term::Int(3), Term::Int(0)),
        ("bytes", Term::Int(2_300), Term::Int(0)),
        ("raw_bytes", Term::Int(9_000), Term::Int(0)),
        ("finished_from_ms", Term::Int(1_000), Term::Nil),
        ("finished_to_ms", Term::Int(5_000), Term::Nil),
        ("waiting", Term::Int(2), Term::Int(0)),
        ("waiting_bytes", Term::Int(800), Term::Int(0)),
        ("waiting_since_ms", Term::Int(6_000), Term::Nil),
        ("unreadable", Term::Int(1), Term::Int(0)),
    ] {
        assert_eq!(number(audit, key), Some(value), "{key}");
        assert_eq!(number(idle, key), Some(none), "{key}");
    }
    let well = super::told(Status::default());
    assert_eq!(number(&well, "last_error"), Some(Term::Nil));
    assert_eq!(number(&well, "last_error_at_ms"), Some(Term::Nil));
    assert_eq!(number(&well, "configured"), Some(Term::Bool(false)));
    Ok(())
}

#[test]
fn a_pack_reads_back_as_it_was_stored() {
    let many = Stored {
        types: None,
        ..stored()
    };
    let none = Stored {
        types: Some(Vec::new()),
        ..stored()
    };
    for pack in [
        pack("audit", None),
        pack("audit", Some(stored())),
        pack(&"a".repeat(32), Some(many)),
        pack("b", Some(none)),
        // One that is being deleted, stored or not.
        Pack {
            given_up: true,
            ..pack("audit", None)
        },
    ] {
        let bytes = pack.encode();
        assert_eq!(Pack::decode(&bytes), Some(pack.clone()));
        for short in 0..bytes.len() {
            assert_eq!(Pack::decode(bytes.get(..short).unwrap_or_default()), None);
        }
        let longer = [bytes.as_slice(), b"x"].concat();
        assert_eq!(Pack::decode(&longer), None);
        // A form of a later release.
        let mut later = bytes;
        if let Some(first) = later.first_mut() {
            *first = 9;
        }
        assert_eq!(Pack::decode(&later), None);
    }
}

#[test]
fn a_record_names_a_few_types_and_stays_small() {
    let named = |count: usize| {
        let types = (0..count).map(|number| format!("type-{number}").into_bytes());
        Stored::naming(stored(), types.collect())
    };
    assert_eq!(named(NAMED_TYPES).types.map(|types| types.len()), Some(16));
    assert_eq!(named(NAMED_TYPES + 1).types, None);
    // A name may be as long as a type's may, which is no small record.
    let long = Stored::naming(stored(), vec![vec![b'x'; 60_000]]);
    assert_eq!(long.types, None);
    assert!(pack("audit", Some(named(NAMED_TYPES))).encode().len() < 300);
}

#[test]
fn totals_count_what_is_stored_and_what_is_begun() {
    let later = Stored {
        finished_ms: (400, 4_000),
        ..stored()
    };
    let mut totals = Totals::default();
    for pack in [
        pack("a", Some(stored())),
        pack("a", None),
        pack("a", Some(later)),
    ] {
        totals.add(&pack);
    }
    let sum = Totals {
        packs: 2,
        begun: 1,
        flows: 6,
        raw_bytes: 18_000,
        bytes: 4_600,
        finished_ms: Some((400, 5_000)),
    };
    assert_eq!(totals, sum);
}

/// It tells of every tenant's Flows together, as a count over all does.
#[test]
fn status_is_for_who_may_count_every_flow() {
    let asked = FlowCommand::Archive(Command::Status { objects: true });
    assert_eq!(access("FLOW.ARCHIVE.STATUS"), Access::Read);
    assert_eq!(flow(&asked), [b"*"].to_vec());
    let mut visited = Vec::new();
    let seen = asked.keys(&mut |key| {
        visited.push(key.to_vec());
        Ok(())
    });
    assert_eq!((seen, visited), (Ok(()), vec![b"*".to_vec()]));
    let mut acts = Vec::new();
    let seen = asked.acts(&mut |act| {
        acts.push(act == Acts::Freely);
        Ok(())
    });
    assert_eq!((seen, acts), (Ok(()), vec![true]));
}
