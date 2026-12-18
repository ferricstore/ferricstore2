use wf_application::commands::flow::{Term, term};
use wf_application::commands::gateway::failure::{self, Failure};
use wf_application::commands::queue::ServiceError;

use super::{Reply, Results, refused};
use crate::codec::msgpack;
use crate::error::Refusal;
use crate::request::{Encoding, Wire};

fn bin(text: &str) -> Term {
    Term::text(text)
}

fn body(reply: &Reply) -> String {
    String::from_utf8_lossy(&reply.body).into_owned()
}

fn failed(error: &ServiceError) -> Result<Term, Failure> {
    Err(failure::of(error))
}

fn answer(wire: Wire, encoding: Encoding, outcomes: Vec<Result<Term, Failure>>) -> Reply {
    let mut results = Results::new(wire, encoding, outcomes.len(), 1 << 20);
    for outcome in outcomes {
        results.push(outcome);
    }
    results.finish()
}

#[test]
fn the_binary_safe_envelope_answers_in_kind() {
    let reply = answer(
        Wire::Json,
        Encoding::JsonV1,
        vec![
            Ok(bin("PONG")),
            Ok(term::map(vec![("id", Term::Bin(vec![0xff]))])),
            failed(&ServiceError::rejected("ERR flow not found".to_owned())),
        ],
    );
    assert_eq!(reply.status, 200);
    assert_eq!(
        reply.headers,
        vec![("content-type", "application/json; charset=utf-8".to_owned())]
    );
    assert_eq!(
        body(&reply),
        concat!(
            r#"{"encoding":"ferricstore-json-v1","results":["#,
            r#"{"status":"ok","value":{"$ferricstore_bytes":"UE9ORw=="}},"#,
            r#"{"status":"ok","value":{"$ferricstore_map":[[{"$ferricstore_bytes":"aWQ="},{"$ferricstore_bytes":"/w=="}]]}},"#,
            r#"{"error":{"code":"error","message":"ERR flow not found","retry_after_ms":0,"retryable":false,"safe_to_retry":false},"status":"error"}"#,
            r#"]}"#
        )
    );
}

#[test]
fn the_plain_envelope_answers_text_as_text() {
    let reply = answer(
        Wire::Json,
        Encoding::Plain,
        vec![
            Ok(bin("PONG")),
            Ok(Term::List(vec![Term::Int(1), Term::Nil])),
        ],
    );
    assert_eq!(
        body(&reply),
        r#"{"results":[{"status":"ok","value":"PONG"},{"status":"ok","value":[1,null]}]}"#
    );
    assert_eq!(
        body(&answer(Wire::Json, Encoding::Plain, Vec::new())),
        r#"{"results":[]}"#
    );
}

#[test]
fn a_value_the_plain_envelope_cannot_carry_answers_an_error_in_its_place() {
    let reply = answer(
        Wire::Json,
        Encoding::Plain,
        vec![Ok(bin("a")), Ok(Term::Bin(vec![0xff])), Ok(bin("c"))],
    );
    assert_eq!(reply.status, 200);
    assert_eq!(
        body(&reply),
        concat!(
            r#"{"results":[{"status":"ok","value":"a"},"#,
            r#"{"error":{"code":"binary_reply","message":"ERR reply is not valid UTF-8; use the ferricstore-json-v1 or ferricstore-msgpack-v1 encoding","retryable":false,"safe_to_retry":false},"status":"error"},"#,
            r#"{"status":"ok","value":"c"}]}"#
        )
    );
}

#[test]
fn the_messagepack_envelope_answers_in_kind() {
    let reply = answer(
        Wire::MsgPack,
        Encoding::MsgPackV1,
        vec![Ok(Term::Bin(vec![0xff])), failed(&ServiceError::Busy)],
    );
    assert_eq!(
        reply.headers,
        vec![(
            "content-type",
            "application/vnd.ferricstore.commands+msgpack".to_owned()
        )]
    );
    assert_eq!(
        msgpack::decode(&reply.body),
        Some(term::map(vec![
            ("encoding", bin("ferricstore-msgpack-v1")),
            (
                "results",
                Term::List(vec![
                    term::map(vec![
                        ("status", bin("ok")),
                        ("value", Term::Bin(vec![0xff]))
                    ]),
                    term::map(vec![
                        (
                            "error",
                            term::map(vec![
                                ("code", bin("busy")),
                                ("message", bin(&ServiceError::Busy.to_string())),
                                ("retry_after_ms", Term::Int(100)),
                                ("retryable", Term::Bool(true)),
                                ("safe_to_retry", Term::Bool(true)),
                            ]),
                        ),
                        ("status", bin("error")),
                    ]),
                ]),
            ),
        ]))
    );
    // The plain envelope over MessagePack has no encoding.
    let reply = answer(Wire::MsgPack, Encoding::Plain, vec![Ok(Term::Int(1))]);
    assert_eq!(
        msgpack::decode(&reply.body),
        Some(term::map(vec![(
            "results",
            Term::List(vec![term::map(vec![
                ("status", bin("ok")),
                ("value", Term::Int(1))
            ])]),
        )]))
    );
}

#[test]
fn a_reply_past_the_limit_answers_an_error_in_its_place() {
    let big = Term::Bin(vec![b'x'; 4_000]);
    let mut results = Results::new(Wire::Json, Encoding::Plain, 3, 1_000);
    results.push(Ok(bin("first")));
    results.push(Ok(big));
    results.push(Ok(bin("third")));
    assert_eq!(
        body(&results.finish()),
        concat!(
            r#"{"results":[{"status":"ok","value":"first"},"#,
            r#"{"error":{"code":"bad_request","message":"ERR reply exceeds the response limit","retryable":false,"safe_to_retry":false},"status":"error"},"#,
            r#"{"status":"ok","value":"third"}]}"#
        )
    );
    let mut results = Results::new(Wire::MsgPack, Encoding::MsgPackV1, 1, 100);
    results.push(Ok(Term::Bin(vec![0; 4_000])));
    let reply = results.finish();
    assert!(reply.body.len() < 300, "{}", reply.body.len());
    let decoded = msgpack::decode(&reply.body);
    let entry = decoded
        .as_ref()
        .and_then(|envelope| envelope.get(b"results"))
        .and_then(|results| match results {
            Term::List(items) => items.first(),
            _ => None,
        });
    assert_eq!(
        entry.and_then(|entry| entry.get(b"status")),
        Some(&bin("error"))
    );
}

#[test]
fn a_refusal_answers_in_the_requests_wire_form() {
    let reply = refused(Wire::Json, &Refusal::MalformedCommand { index: 2 });
    assert_eq!(reply.status, 400);
    assert_eq!(
        reply.headers,
        vec![
            ("content-type", "application/json; charset=utf-8".to_owned()),
            ("cache-control", "no-store".to_owned()),
        ]
    );
    assert_eq!(
        body(&reply),
        r#"{"error":{"code":"malformed_command","index":2}}"#
    );
    let reply = refused(Wire::MsgPack, &Refusal::Unauthenticated);
    assert_eq!(reply.status, 401);
    assert_eq!(
        reply.headers,
        vec![
            (
                "content-type",
                "application/vnd.ferricstore.commands+msgpack".to_owned()
            ),
            ("cache-control", "no-store".to_owned()),
            ("www-authenticate", "Basic realm=\"FerricStore\"".to_owned()),
        ]
    );
    assert_eq!(
        msgpack::decode(&reply.body),
        Some(term::map(vec![(
            "error",
            term::map(vec![("code", bin("unauthenticated"))])
        )]))
    );
}
