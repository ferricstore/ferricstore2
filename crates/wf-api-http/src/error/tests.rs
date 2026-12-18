use wf_application::commands::flow::{Term, term};

use super::Refusal;

fn bin(text: &str) -> Term {
    Term::text(text)
}

fn error(entries: Vec<(&str, Term)>) -> Term {
    term::map(vec![("error", term::map(entries))])
}

#[test]
fn a_refused_body_has_ferricstore_https_status_code_and_fields() {
    for (refusal, status, body) in [
        (
            Refusal::MalformedJson,
            400,
            error(vec![("code", bin("malformed_json"))]),
        ),
        (
            Refusal::MalformedMsgPack,
            400,
            error(vec![("code", bin("malformed_msgpack"))]),
        ),
        (
            Refusal::MalformedEnvelope,
            400,
            error(vec![("code", bin("malformed_envelope"))]),
        ),
        (
            Refusal::MalformedBinaryEnvelope,
            400,
            error(vec![("code", bin("malformed_binary_envelope"))]),
        ),
        (
            Refusal::MalformedCommand { index: 3 },
            400,
            error(vec![
                ("code", bin("malformed_command")),
                ("index", Term::Int(3)),
            ]),
        ),
        (
            Refusal::UnsupportedCommand {
                index: 1,
                command: "AUTH".to_owned(),
            },
            400,
            error(vec![
                ("code", bin("unsupported_command")),
                ("command", bin("AUTH")),
                ("index", Term::Int(1)),
            ]),
        ),
        (
            Refusal::TooManyCommands { max: 1_000 },
            413,
            error(vec![
                ("code", bin("too_many_commands")),
                ("max", Term::Int(1_000)),
            ]),
        ),
        (
            Refusal::BodyTooLarge,
            413,
            error(vec![("code", bin("body_too_large"))]),
        ),
        (
            Refusal::RequestTimeout,
            408,
            error(vec![("code", bin("request_timeout"))]),
        ),
    ] {
        assert_eq!(refusal.status(), status, "{refusal:?}");
        assert_eq!(refusal.body(), body, "{refusal:?}");
    }
}

#[test]
fn a_refused_caller_has_ferricstore_https_status_code_and_fields() {
    for (refusal, status, body) in [
        (
            Refusal::Unauthenticated,
            401,
            error(vec![("code", bin("unauthenticated"))]),
        ),
        (
            Refusal::RateLimited {
                retry_after_ms: 1_500,
            },
            429,
            error(vec![("code", bin("rate_limited"))]),
        ),
        (
            Refusal::AuthenticationUnavailable,
            503,
            error(vec![("code", bin("authentication_unavailable"))]),
        ),
        (
            Refusal::ServerOverloaded,
            503,
            error(vec![("code", bin("server_overloaded"))]),
        ),
        (
            Refusal::MethodNotAllowed { allow: "POST" },
            405,
            error(vec![("code", bin("method_not_allowed"))]),
        ),
        (
            Refusal::Forbidden {
                message: "DENIED not from here",
            },
            403,
            error(vec![
                ("code", bin("forbidden")),
                ("message", bin("DENIED not from here")),
            ]),
        ),
        (
            Refusal::NotFound,
            404,
            error(vec![("code", bin("not_found"))]),
        ),
        (
            Refusal::Internal,
            500,
            error(vec![("code", bin("internal_error"))]),
        ),
    ] {
        assert_eq!(refusal.status(), status, "{refusal:?}");
        assert_eq!(refusal.body(), body, "{refusal:?}");
    }
}

#[test]
fn a_refusal_is_never_cached_and_names_what_to_do_next() {
    let headers = |refusal: Refusal| refusal.headers();
    assert_eq!(
        headers(Refusal::MalformedJson),
        vec![("cache-control", "no-store".to_owned())]
    );
    assert_eq!(
        headers(Refusal::Unauthenticated),
        vec![
            ("cache-control", "no-store".to_owned()),
            ("www-authenticate", "Basic realm=\"FerricStore\"".to_owned()),
        ]
    );
    assert_eq!(
        headers(Refusal::ServerOverloaded),
        vec![
            ("cache-control", "no-store".to_owned()),
            ("retry-after", "1".to_owned()),
        ]
    );
    assert_eq!(
        headers(Refusal::MethodNotAllowed { allow: "GET, HEAD" }),
        vec![
            ("cache-control", "no-store".to_owned()),
            ("allow", "GET, HEAD".to_owned()),
        ]
    );
    // Whole seconds, rounded up, as `ferricstore-http` sends them.
    for (wait_ms, seconds) in [
        (0, "0"),
        (1, "1"),
        (1_000, "1"),
        (1_001, "2"),
        (59_999, "60"),
    ] {
        assert_eq!(
            headers(Refusal::RateLimited {
                retry_after_ms: wait_ms
            }),
            vec![
                ("cache-control", "no-store".to_owned()),
                ("retry-after", seconds.to_owned()),
            ]
        );
    }
}

#[test]
fn a_refusal_reads_as_its_code() {
    let refusal = Refusal::MalformedCommand { index: 3 };
    assert_eq!(refusal.to_string(), "malformed_command");
    let error: Box<dyn std::error::Error> = Box::new(Refusal::Unauthenticated);
    assert_eq!(error.to_string(), "unauthenticated");
}
