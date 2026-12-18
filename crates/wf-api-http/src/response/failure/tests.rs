use wf_application::commands::flow::{Term, term};
use wf_application::commands::gateway::failure::{self, Failure, Status};
use wf_application::commands::queue::ServiceError;

use super::normalized;

fn bin(text: &str) -> Term {
    Term::text(text)
}

fn of(status: Status, details: Term) -> Term {
    normalized(&Failure { status, details })
}

fn plain(code: &str, message: &str) -> Term {
    term::map(vec![("code", bin(code)), ("message", bin(message))])
}

#[test]
fn a_native_error_map_keeps_its_bounded_fields_in_key_order() {
    assert_eq!(
        normalized(&failure::of(&ServiceError::Reroute)),
        term::map(vec![
            ("code", bin("reroute")),
            ("message", bin(&ServiceError::Reroute.to_string())),
            ("retry_after_ms", Term::Int(0)),
            ("retryable", Term::Bool(true)),
            ("safe_to_retry", Term::Bool(true)),
        ])
    );
    assert_eq!(
        normalized(&failure::of(&ServiceError::BadRequest(
            "ERR bad".to_owned()
        ))),
        term::map(vec![
            ("code", bin("bad_request")),
            ("message", bin("ERR bad")),
            ("retry_after_ms", Term::Int(0)),
            ("retryable", Term::Bool(false)),
            ("safe_to_retry", Term::Bool(false)),
        ])
    );
}

#[test]
fn a_sign_in_or_permission_refusal_is_named_by_its_status() {
    for (error, code) in [
        (
            ServiceError::NoAuth("NOAUTH Authentication required.".to_owned()),
            "auth",
        ),
        (ServiceError::NoPerm("NOPERM no".to_owned()), "noperm"),
    ] {
        assert_eq!(
            normalized(&failure::of(&error)).get(b"code"),
            Some(&bin(code)),
            "{error:?}"
        );
    }
    // A code of its own stays.
    assert_eq!(
        of(Status::NoPerm, plain("forbidden", "no")).get(b"code"),
        Some(&bin("forbidden"))
    );
}

#[test]
fn a_query_failure_keeps_its_diagnostic() {
    let position = term::map(vec![
        ("byte", Term::Int(9)),
        ("column", Term::Int(9)),
        ("line", Term::Int(1)),
    ]);
    let context = term::map(vec![
        ("expected", Term::List(vec![bin("WHERE"), bin("LIMIT")])),
        ("found", bin("WHEN")),
        ("depth", Term::Int(2)),
        ("strict", Term::Bool(true)),
        ("near", Term::Nil),
        ("inner", term::map(vec![("k", bin("v"))])),
    ]);
    let details = term::map(vec![
        ("context", context.clone()),
        ("detail", bin("unexpected token")),
        ("hint", bin("did you mean WHERE?")),
        ("position", position.clone()),
        ("code", bin("fql_syntax_error")),
        ("message", bin("ERR invalid query")),
        ("retry_after_ms", Term::Int(0)),
        ("retryable", Term::Bool(false)),
        ("safe_to_retry", Term::Bool(false)),
        ("internal", bin("dropped")),
    ]);
    assert_eq!(
        of(Status::BadRequest, details),
        term::map(vec![
            ("code", bin("fql_syntax_error")),
            ("context", context),
            ("detail", bin("unexpected token")),
            ("hint", bin("did you mean WHERE?")),
            ("message", bin("ERR invalid query")),
            ("position", position),
            ("retry_after_ms", Term::Int(0)),
            ("retryable", Term::Bool(false)),
            ("safe_to_retry", Term::Bool(false)),
        ])
    );
}

#[test]
fn a_field_outside_its_bounds_is_left_out() {
    let long = "x".repeat(1_025);
    let base = |extra: (&str, Term)| {
        of(
            Status::Error,
            term::map(vec![("code", bin("c")), ("message", bin("m")), extra]),
        )
    };
    let bad_position = |entries| base(("position", term::map(entries)));
    for answer in [
        base(("detail", bin(&long))),
        base(("hint", Term::Bin(vec![0xff]))),
        base(("detail", Term::Int(1))),
        base(("retryable", bin("true"))),
        base(("safe_to_retry", Term::Nil)),
        base(("retry_after_ms", Term::Int(-1))),
        base(("retry_after_ms", Term::Float(1.0))),
        bad_position(vec![("byte", Term::Int(1)), ("line", Term::Int(1))]),
        bad_position(vec![
            ("byte", Term::Int(0)),
            ("column", Term::Int(1)),
            ("line", Term::Int(1)),
        ]),
        bad_position(vec![
            ("byte", Term::Int(1)),
            ("column", Term::Int(1)),
            ("line", Term::Int(1)),
            ("more", Term::Int(1)),
        ]),
        base(("context", Term::Map(Vec::new()))),
        base(("context", bin("text"))),
        base(("context", term::map(vec![("ratio", Term::Float(0.5))]))),
        base(("context", term::map(vec![("", Term::Int(1))]))),
        base(("context", term::map(vec![("k", bin(&long))]))),
        base(("context", Term::Map(vec![(vec![0xff], Term::Int(1))]))),
        base((
            "context",
            Term::Map(
                (0..17_u8)
                    .map(|n| (vec![b'k', b'a'.saturating_add(n)], Term::Nil))
                    .collect(),
            ),
        )),
        base((
            "context",
            term::map(vec![("list", Term::List(vec![Term::Nil; 33]))]),
        )),
    ] {
        assert_eq!(answer, plain("c", "m"));
    }
}

#[test]
fn a_context_is_bounded_in_depth_and_size() {
    let nested = |depth: usize| {
        let mut value = Term::Int(1);
        for _ in 0..depth {
            value = term::map(vec![("k", value)]);
        }
        value
    };
    let kept = |context: Term| {
        of(
            Status::Error,
            term::map(vec![
                ("code", bin("c")),
                ("message", bin("m")),
                ("context", context),
            ]),
        )
        .get(b"context")
        .is_some()
    };
    // Six levels of maps hold a value; a seventh does not.
    assert!(kept(nested(6)));
    assert!(!kept(nested(7)));
    // 512 values in all.
    let wide = |lists: usize, items: usize| {
        term::map(vec![(
            "lists",
            Term::List(vec![Term::List(vec![Term::Nil; items]); lists]),
        )])
    };
    assert!(kept(wide(15, 32)));
    assert!(!kept(wide(16, 32)));
}

#[test]
fn a_message_is_always_text_within_the_bound() {
    let long = "é".repeat(600);
    let answer = of(Status::Error, plain("c", &long));
    let Some(Term::Bin(message)) = answer.get(b"message") else {
        return assert_eq!(answer, Term::Nil);
    };
    assert_eq!(message.len(), 1_024);
    assert_eq!(
        std::str::from_utf8(message).ok(),
        Some("é".repeat(512).as_str())
    );
    assert_eq!(
        of(
            Status::Error,
            term::map(vec![
                ("code", bin("c")),
                ("message", Term::Bin(vec![b'a', 0xff]))
            ])
        ),
        plain("c", "a\u{fffd}")
    );
}

#[test]
fn an_error_without_a_usable_code_or_message_is_named_by_its_status() {
    for (status, name) in [
        (Status::Error, "error"),
        (Status::Auth, "auth"),
        (Status::NoPerm, "noperm"),
        (Status::Busy, "busy"),
        (Status::Reroute, "reroute"),
        (Status::BadRequest, "bad_request"),
    ] {
        assert_eq!(
            of(status, Term::Nil),
            plain(name, "FerricStore command failed")
        );
        assert_eq!(
            of(status, term::map(vec![("code", bin(&"c".repeat(129)))])),
            plain(name, "FerricStore command failed")
        );
        assert_eq!(
            of(
                status,
                term::map(vec![("code", Term::Int(7)), ("message", bin("m"))])
            ),
            plain(name, "m")
        );
    }
}
