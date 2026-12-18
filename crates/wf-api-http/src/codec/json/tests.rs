use wf_application::commands::flow::{Term, term};

use super::{plain, read, safe, string};

fn bin(text: &str) -> Term {
    Term::text(text)
}

fn written(write: impl FnOnce(&mut Vec<u8>) -> Option<()>) -> Option<String> {
    let mut out = Vec::new();
    write(&mut out)?;
    String::from_utf8(out).ok()
}

fn plain_text(value: &Term) -> Option<String> {
    written(|out| plain(out, value))
}

fn safe_text(value: &Term) -> String {
    let mut out = Vec::new();
    safe(&mut out, value);
    String::from_utf8_lossy(&out).into_owned()
}

#[test]
fn a_request_reads_into_terms() {
    let body = br#" {"commands":[["PING","a\u00e9\n"],{"n":-3,"f":1.5,"t":true,"z":null}],"big":9223372036854775807} "#;
    assert_eq!(
        read(body),
        Some(term::map(vec![
            ("big", Term::Int(i64::MAX)),
            (
                "commands",
                Term::List(vec![
                    Term::List(vec![bin("PING"), bin("a\u{e9}\n")]),
                    term::map(vec![
                        ("f", Term::Float(1.5)),
                        ("n", Term::Int(-3)),
                        ("t", Term::Bool(true)),
                        ("z", Term::Nil),
                    ]),
                ]),
            ),
        ]))
    );
}

#[test]
fn a_repeated_key_keeps_its_last_value_as_jason_does() {
    assert_eq!(
        read(br#"{"a":1,"a":2}"#),
        Some(term::map(vec![("a", Term::Int(2))]))
    );
}

#[test]
fn floats_read_back_exactly() {
    // The first five read one bit off without `serde_json`'s
    // `float_roundtrip` (its own samples).
    for text in [
        "51.248178375505404",
        "-93.31137037688033",
        "-36.57399484275344",
        "52.314008204106244",
        "97.45365320034685",
        "0.1",
        "1e23",
        "5e-324",
    ] {
        let expected: f64 = text.parse().unwrap_or(f64::NAN);
        assert_eq!(read(text.as_bytes()), Some(Term::Float(expected)), "{text}");
    }
    assert_eq!(read(b"1E2"), Some(Term::Float(100.0)));
    assert_eq!(read(b"-0.0"), Some(Term::Float(-0.0)));
}

#[test]
fn what_is_not_json_or_does_not_fit_a_term_is_refused() {
    for bad in [
        &b""[..],
        b"{",
        b"[1,]",
        b"{\"a\":1} x",
        b"'single'",
        b"NaN",
        b"\"\xff\"",             // not UTF-8
        b"\"\\ud800\"",          // a lone surrogate
        b"9223372036854775808",  // past i64
        b"18446744073709551615", // u64::MAX
        b"\"a\nb\"",             // a raw control character
        b"01",
    ] {
        assert_eq!(read(bad), None, "{:?}", String::from_utf8_lossy(bad));
    }
    let deep = format!("{}{}", "[".repeat(200), "]".repeat(200));
    assert_eq!(read(deep.as_bytes()), None);
}

#[test]
fn strings_escape_as_jason_escapes_them() {
    let text = "q\"b\\s/ \u{8}\u{c}\n\r\t\u{1}\u{1f}\u{7f}\u{e9}\u{2028}\u{1f600}";
    assert_eq!(
        written(|out| string(out, text.as_bytes())).as_deref(),
        Some("\"q\\\"b\\\\s/ \\b\\f\\n\\r\\t\\u0001\\u001F\u{7f}\u{e9}\u{2028}\u{1f600}\"")
    );
    assert_eq!(written(|out| string(out, &[0xff])), None);
}

#[test]
fn the_plain_form_writes_binaries_as_strings_and_maps_as_objects() {
    let value = term::map(vec![
        ("id", bin("f-1")),
        ("n", Term::Int(-7)),
        ("ratio", Term::Float(0.5)),
        ("whole", Term::Float(3.0)),
        ("big", Term::Float(1e300)),
        ("tiny", Term::Float(1.5e-10)),
        ("ok", Term::Bool(true)),
        ("none", Term::Nil),
        ("list", Term::List(vec![Term::Int(1), bin("x")])),
        ("empty", Term::Map(Vec::new())),
    ]);
    let text = plain_text(&value);
    assert_eq!(
        text.as_deref(),
        Some(
            r#"{"id":"f-1","n":-7,"ratio":0.5,"whole":3.0,"big":1e300,"tiny":1.5e-10,"ok":true,"none":null,"list":[1,"x"],"empty":{}}"#
        )
    );
    // What is written reads back.
    assert_eq!(
        read(text.unwrap_or_default().as_bytes()).map(|term| term.get(b"big").cloned()),
        Some(Some(Term::Float(1e300)))
    );
}

#[test]
fn the_plain_form_cannot_carry_bytes_that_are_not_text() {
    assert_eq!(plain_text(&Term::Bin(vec![0xff])), None);
    assert_eq!(
        plain_text(&Term::List(vec![Term::Map(vec![(vec![0xff], Term::Nil)])])),
        None
    );
}

#[test]
fn a_float_that_json_cannot_carry_is_null() {
    assert_eq!(plain_text(&Term::Float(f64::NAN)).as_deref(), Some("null"));
    assert_eq!(safe_text(&Term::Float(f64::INFINITY)), "null");
    assert_eq!(safe_text(&Term::Float(f64::NEG_INFINITY)), "null");
}

#[test]
fn the_safe_form_marks_binaries_and_maps() {
    let value = term::map(vec![
        ("id", Term::Bin(vec![0xff, 0x00])),
        ("list", Term::List(vec![bin("a"), Term::Int(1), Term::Nil])),
    ]);
    assert_eq!(
        safe_text(&value),
        concat!(
            r#"{"$ferricstore_map":[[{"$ferricstore_bytes":"aWQ="},{"$ferricstore_bytes":"/wA="}],"#,
            r#"[{"$ferricstore_bytes":"bGlzdA=="},[{"$ferricstore_bytes":"YQ=="},1,null]]]}"#
        )
    );
    assert_eq!(
        safe_text(&Term::Map(Vec::new())),
        r#"{"$ferricstore_map":[]}"#
    );
    assert_eq!(safe_text(&bin("")), r#"{"$ferricstore_bytes":""}"#);
}
