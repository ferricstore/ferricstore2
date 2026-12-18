//! Requests refused whole, with `ferricstore-http`'s statuses and codes:
//! nothing of their batch ran.

use wf_api_http::server::Settings;

use super::client::{ALICE, DEFAULT, JSON, MSGPACK, WRONG};
use super::node::Scripted;
use super::{Running, TestResult, WAITING_CLAIM, eventually};

#[test]
fn only_post_reaches_the_commands() -> TestResult {
    let running = Running::start(Settings::default())?;
    let mut client = running.client()?;
    for method in ["GET", "PUT", "DELETE"] {
        let answer = client.request(method, "/v1/commands", &[("Authorization", DEFAULT)], b"")?;
        assert_eq!(answer.status, 405, "{method}");
        assert_eq!(answer.header("allow"), Some("POST"));
        assert_eq!(answer.header("cache-control"), Some("no-store"));
        assert_eq!(answer.text(), r#"{"error":{"code":"method_not_allowed"}}"#);
    }
    // In the form the request names.
    let answer = client.request("GET", "/v1/commands", &[("Content-Type", MSGPACK)], b"")?;
    assert_eq!(answer.status, 405);
    assert_eq!(answer.header("content-type"), Some(MSGPACK));
    let mut expected = vec![0x81, 0xa5];
    expected.extend_from_slice(b"error");
    expected.extend_from_slice(&[0x81, 0xa4]);
    expected.extend_from_slice(b"code");
    expected.push(0xb2);
    expected.extend_from_slice(b"method_not_allowed");
    assert_eq!(answer.body, expected);
    Ok(())
}

#[test]
fn a_body_that_is_no_batch_is_refused_before_anything_runs() -> TestResult {
    let settings = Settings {
        max_batch_commands: 2,
        ..Settings::default()
    };
    let running = Running::start(settings)?;
    let mut client = running.client()?;
    let get = r#"["FLOW.GET","f1"]"#;
    let cases = [
        ("not json".to_owned(), 400, r#"{"error":{"code":"malformed_json"}}"#),
        ("[]".to_owned(), 400, r#"{"error":{"code":"malformed_json"}}"#),
        (String::new(), 400, r#"{"error":{"code":"malformed_json"}}"#),
        ("{}".to_owned(), 400, r#"{"error":{"code":"malformed_envelope"}}"#),
        (
            r#"{"commands":"PING"}"#.to_owned(),
            400,
            r#"{"error":{"code":"malformed_envelope"}}"#,
        ),
        (
            r#"{"encoding":"ferricstore-json-v1","commands":[["PING",{"$ferricstore_bytes":"*"}]]}"#
                .to_owned(),
            400,
            r#"{"error":{"code":"malformed_binary_envelope"}}"#,
        ),
        (
            format!(r#"{{"commands":[{get},[]]}}"#),
            400,
            r#"{"error":{"code":"malformed_command","index":1}}"#,
        ),
        (
            format!(r#"{{"commands":[{get},["auth","x"]]}}"#),
            400,
            r#"{"error":{"code":"unsupported_command","command":"AUTH","index":1}}"#,
        ),
        (
            format!(r#"{{"commands":[{get},{get},{get}]}}"#),
            413,
            r#"{"error":{"code":"too_many_commands","max":2}}"#,
        ),
    ];
    for (body, status, expected) in cases {
        let answer = client.post(&body)?;
        assert_eq!(
            (answer.status, answer.text().as_str()),
            (status, expected),
            "{body}"
        );
        assert_eq!(answer.header("cache-control"), Some("no-store"));
        assert_eq!(
            answer.header("content-type"),
            Some("application/json; charset=utf-8")
        );
    }
    assert!(running.node.asked().is_empty(), "nothing ran");
    // A body that is not `MessagePack` is refused in `MessagePack`.
    let answer = client.post_as(DEFAULT, MSGPACK, b"{}")?;
    assert_eq!(answer.status, 400);
    let mut expected = vec![0x81, 0xa5];
    expected.extend_from_slice(b"error");
    expected.extend_from_slice(&[0x81, 0xa4]);
    expected.extend_from_slice(b"code");
    expected.push(0xb1);
    expected.extend_from_slice(b"malformed_msgpack");
    assert_eq!(answer.body, expected);
    Ok(())
}

#[test]
fn a_body_past_the_limit_is_refused() -> TestResult {
    let settings = Settings {
        max_body_bytes: 64,
        ..Settings::default()
    };
    let running = Running::start(settings)?;
    let too_large = r#"{"error":{"code":"body_too_large"}}"#;
    // Exactly the limit is taken.
    let padding = " ".repeat(64_usize.saturating_sub(r#"{"commands":[["PING"]]}"#.len()));
    let body = format!(r#"{{"commands":[["PING"]]}}{padding}"#);
    assert_eq!(body.len(), 64);
    assert_eq!(running.client()?.post(&body)?.status, 200);
    // One byte more is refused by its declared length, before it is read.
    let answer = running.client()?.post(&format!("{body} "))?;
    assert_eq!((answer.status, answer.text().as_str()), (413, too_large));
    assert_eq!(answer.header("cache-control"), Some("no-store"));
    // And a body of no declared length once it grows past the limit.
    let mut client = running.client()?;
    let mut request = format!(
        "POST /v1/commands HTTP/1.1\r\nHost: test.local\r\nAuthorization: {DEFAULT}\r\n\
         Transfer-Encoding: chunked\r\n\r\n"
    );
    for _ in 0..5 {
        request.push_str("10\r\n                \r\n");
    }
    request.push_str("0\r\n\r\n");
    client.send(request.as_bytes())?;
    let answer = client.answer()?;
    assert_eq!((answer.status, answer.text().as_str()), (413, too_large));
    Ok(())
}

#[test]
fn a_chunked_body_within_the_limit_is_read() -> TestResult {
    let running = Running::start(Settings::default())?;
    let mut client = running.client()?;
    let request = format!(
        "POST /v1/commands HTTP/1.1\r\nHost: test.local\r\nAuthorization: {DEFAULT}\r\n\
         Transfer-Encoding: chunked\r\n\r\n\
         d\r\n{{\"commands\":[\r\n9\r\n[\"PING\"]]\r\n1\r\n}}\r\n0\r\n\r\n"
    );
    client.send(request.as_bytes())?;
    let answer = client.answer()?;
    assert_eq!(answer.status, 200, "{}", answer.text());
    assert_eq!(
        answer.text(),
        r#"{"results":[{"status":"ok","value":"PONG"}]}"#
    );
    Ok(())
}

#[test]
fn a_request_carries_the_credentials_of_a_user() -> TestResult {
    let node = Scripted::open();
    node.user("alice", &["on", "#pbkdf2-sha256$1$AA$AA", "+@all", "~*"])?;
    let running = Running::start_with(node, Settings::default(), None)?;
    let mut client = running.client()?;
    let ping = br#"{"commands":[["ACL","WHOAMI"]]}"#;
    let unauthenticated = r#"{"error":{"code":"unauthenticated"}}"#;

    // None at all, also on a node whose `default` has no password.
    let answer = client.request("POST", "/v1/commands", &[("Content-Type", JSON)], ping)?;
    assert_eq!(
        (answer.status, answer.text().as_str()),
        (401, unauthenticated)
    );
    assert_eq!(
        answer.header("www-authenticate"),
        Some(r#"Basic realm="FerricStore""#)
    );
    assert_eq!(answer.header("cache-control"), Some("no-store"));
    // A wrong password, and a user there is not.
    let answer = client.post_as(WRONG, JSON, ping)?;
    assert_eq!(
        (answer.status, answer.text().as_str()),
        (401, unauthenticated)
    );
    // "nobody:x".
    let answer = client.post_as("Basic bm9ib2R5Ong=", JSON, ping)?;
    assert_eq!(answer.status, 401);

    let answer = client.post_as(ALICE, JSON, ping)?;
    assert_eq!(
        answer.text(),
        r#"{"results":[{"status":"ok","value":"alice"}]}"#
    );
    let answer = client.post_as(DEFAULT, JSON, ping)?;
    assert_eq!(
        answer.text(),
        r#"{"results":[{"status":"ok","value":"default"}]}"#
    );
    Ok(())
}

#[test]
fn too_many_wrong_passwords_are_rate_limited() -> TestResult {
    let node = Scripted::open();
    node.user("alice", &["on", "#pbkdf2-sha256$1$AA$AA", "+@all", "~*"])?;
    let running = Running::start_with(node, Settings::default(), None)?;
    let mut client = running.client()?;
    let ping = br#"{"commands":[["PING"]]}"#;
    for _ in 0..10 {
        assert_eq!(client.post_as(WRONG, JSON, ping)?.status, 401);
    }
    let answer = client.post_as(WRONG, JSON, ping)?;
    assert_eq!(answer.status, 429);
    assert_eq!(answer.text(), r#"{"error":{"code":"rate_limited"}}"#);
    assert_eq!(answer.header("cache-control"), Some("no-store"));
    let wait: u64 = answer
        .header("retry-after")
        .ok_or("no retry-after")?
        .parse()?;
    assert!((1..=60).contains(&wait), "{wait}");
    Ok(())
}

#[test]
fn a_user_s_rules_hold_for_each_command() -> TestResult {
    let node = Scripted::open();
    node.user(
        "alice",
        &["on", "#pbkdf2-sha256$1$AA$AA", "+@all", "-flow.get", "~*"],
    )?;
    let running = Running::start_with(node, Settings::default(), None)?;
    let mut client = running.client()?;
    let answer = client.post_as(ALICE, JSON, br#"{"commands":[["FLOW.GET","f1"],["PING"]]}"#)?;
    assert_eq!(answer.status, 200, "{}", answer.text());
    let results = answer.json()?;
    assert_eq!(results["results"][0]["status"], "error");
    assert_eq!(results["results"][0]["error"]["code"], "noperm");
    assert_eq!(results["results"][1]["value"], "PONG");
    assert_eq!(running.node.asked(), Vec::<String>::new());
    // A changed rule holds on the next request, though her session is kept.
    running.node.user("alice", &["+flow.get"])?;
    let answer = client.post_as(ALICE, JSON, br#"{"commands":[["FLOW.GET","f1"]]}"#)?;
    assert_eq!(answer.json()?["results"][0]["status"], "ok");
    Ok(())
}

#[test]
fn a_request_from_another_site_is_refused() -> TestResult {
    let running = Running::start(Settings::default())?;
    let mut client = running.client()?;
    let ping = br#"{"commands":[["FLOW.GET","f1"]]}"#;
    let from = |origin: &'static str| {
        [
            ("Host", "localhost"),
            ("Authorization", DEFAULT),
            ("Content-Type", "text/plain"),
            ("Origin", origin),
        ]
    };
    for origin in ["https://evil.example", "null", "http://localhost:8080"] {
        let answer = client.request("POST", "/v1/commands", &from(origin), ping)?;
        assert_eq!(answer.status, 403, "{origin}");
        assert_eq!(answer.header("cache-control"), Some("no-store"));
        assert_eq!(answer.header("access-control-allow-origin"), None);
        let error = &answer.json()?["error"];
        assert_eq!(error["code"], "forbidden");
        assert!(
            error["message"]
                .as_str()
                .is_some_and(|text| text.contains("Origin"))
        );
    }
    assert!(running.node.asked().is_empty(), "nothing ran");
    // The page's own site is let through.
    let answer = client.request("POST", "/v1/commands", &from("http://localhost"), ping)?;
    assert_eq!(answer.status, 200, "{}", answer.text());
    assert_eq!(answer.header("access-control-allow-origin"), None);
    Ok(())
}

#[test]
fn more_batches_at_once_than_the_node_takes_are_refused_as_overload() -> TestResult {
    let settings = Settings {
        max_in_flight: 1,
        ..Settings::default()
    };
    let running = Running::start(settings)?;
    // One batch waits in a claim.
    let mut waiting = running.client()?;
    waiting.begin_post(WAITING_CLAIM)?;
    eventually(|| running.node.parked().0 == 1)?;

    let mut client = running.client()?;
    let answer = client.post(r#"{"commands":[["PING"]]}"#)?;
    assert_eq!(answer.status, 503);
    assert_eq!(answer.text(), r#"{"error":{"code":"server_overloaded"}}"#);
    assert_eq!(answer.header("retry-after"), Some("1"));
    assert_eq!(answer.header("cache-control"), Some("no-store"));
    // The probes still answer.
    assert_eq!(client.request("GET", "/health", &[], b"")?.status, 200);
    // Once the batch ends, the next one runs.
    waiting.hang_up()?;
    eventually(|| running.node.parked() == (1, 1))?;
    eventually(|| {
        client
            .post(r#"{"commands":[["PING"]]}"#)
            .is_ok_and(|answer| answer.status == 200)
    })
}
