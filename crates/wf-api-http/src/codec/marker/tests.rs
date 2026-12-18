use wf_application::commands::flow::{Term, term};

use super::unwrap;
use crate::codec::json;

fn bin(text: &str) -> Term {
    Term::text(text)
}

fn read(text: &str) -> Option<Term> {
    json::read(text.as_bytes()).and_then(unwrap)
}

#[test]
fn markers_become_binaries_and_maps() {
    assert_eq!(
        read(
            r#"["FLOW.CREATE",{"$ferricstore_bytes":"/wA="},7,{"$ferricstore_map":[["k",{"$ferricstore_bytes":"dg=="}],[{"$ferricstore_bytes":"/w=="},[null]]]}]"#
        ),
        Some(Term::List(vec![
            bin("FLOW.CREATE"),
            Term::Bin(vec![0xff, 0x00]),
            Term::Int(7),
            Term::Map(vec![
                (b"k".to_vec(), bin("v")),
                (vec![0xff], Term::List(vec![Term::Nil])),
            ]),
        ]))
    );
}

#[test]
fn a_map_marker_keeps_the_order_and_every_entry_given() {
    assert_eq!(
        read(r#"{"$ferricstore_map":[["z",1],["a",2],["z",3]]}"#),
        Some(Term::Map(vec![
            (b"z".to_vec(), Term::Int(1)),
            (b"a".to_vec(), Term::Int(2)),
            (b"z".to_vec(), Term::Int(3)),
        ]))
    );
}

#[test]
fn a_plain_object_keeps_its_text_keys() {
    assert_eq!(
        read(r#"{"command":"PING","payload":{"$ferricstore_map":[]},"opcode":3}"#),
        Some(term::map(vec![
            ("command", bin("PING")),
            ("opcode", Term::Int(3)),
            ("payload", Term::Map(Vec::new())),
        ]))
    );
    // A marker's name beside another key is an ordinary key.
    assert_eq!(
        read(r#"{"$ferricstore_bytes":"AA==","other":1}"#),
        Some(term::map(vec![
            ("$ferricstore_bytes", bin("AA==")),
            ("other", Term::Int(1)),
        ]))
    );
}

#[test]
fn a_malformed_marker_is_refused() {
    for bad in [
        r#"{"$ferricstore_bytes":"not base64"}"#,
        r#"{"$ferricstore_bytes":"AA"}"#,
        r#"{"$ferricstore_bytes":7}"#,
        r#"{"$ferricstore_bytes":null}"#,
        r#"{"$ferricstore_map":{}}"#,
        r#"{"$ferricstore_map":"x"}"#,
        r#"{"$ferricstore_map":[["only-a-key"]]}"#,
        r#"{"$ferricstore_map":[["k","v","more"]]}"#,
        r#"{"$ferricstore_map":["k"]}"#,
        r#"{"$ferricstore_map":[[1,"an integer key"]]}"#,
        r#"{"$ferricstore_map":[[null,"a nil key"]]}"#,
        r#"{"$ferricstore_map":[[["a list key"],1]]}"#,
        r#"[[{"$ferricstore_bytes":"*"}]]"#,
        r#"{"plain":{"$ferricstore_bytes":"*"}}"#,
    ] {
        assert_eq!(read(bad), None, "{bad}");
    }
}
