//! The node's HTTP listener (ADR-038) through the binary: switched on, it
//! names its port on the `READY` line, runs commands for a signed-in user
//! and answers the probes; a stopping node answers the request in flight
//! before it exits.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::process::Child;
use std::time::Duration;

use super::{TestResult, data_dir, exited_within, ready, signal};

/// "default:", the user every node has, with no password.
pub(super) const DEFAULT: &str = "Basic ZGVmYXVsdDo=";

/// The listener on, on a free port.
const ON: [(&str, &str); 2] = [
    ("FERRICSTORE_HTTP_ENABLED", "true"),
    ("FERRICSTORE_HTTP_PORT", "0"),
];

/// The `http_port` a `READY` line names.
pub(super) fn http_port(line: &str) -> Option<u16> {
    line.split_whitespace()
        .find_map(|field| field.strip_prefix("http_port="))
        .and_then(|port| port.parse().ok())
}

/// Runs `check` against a node started with `settings` and the HTTP port
/// its `READY` line names, and stops the node whatever `check` found.
fn with_node(
    tag: &str,
    settings: &[(&str, &str)],
    check: impl FnOnce(&mut Child, u16) -> TestResult,
) -> TestResult {
    let dir = data_dir(tag)?;
    let (mut node, line) = ready(&dir, false, settings)?;
    let checked = match http_port(&line) {
        Some(port) => check(&mut node, port),
        None => Err(format!("no http_port in {line:?}").into()),
    };
    let _killed = node.kill();
    let _waited = node.wait();
    std::fs::remove_dir_all(dir)?;
    checked
}

/// One request on its own connection, closed after its answer: the
/// answer's status and body.
fn exchange(port: u16, request: &str) -> TestResult<(u16, String)> {
    let mut stream = TcpStream::connect(("127.0.0.1", port))?;
    stream.set_read_timeout(Some(Duration::from_secs(20)))?;
    stream.write_all(request.as_bytes())?;
    let mut answer = String::new();
    stream.read_to_string(&mut answer)?;
    let (head, body) = answer
        .split_once("\r\n\r\n")
        .ok_or_else(|| format!("no head in {answer:?}"))?;
    let status = head.split(' ').nth(1).ok_or("no status")?.parse()?;
    Ok((status, body.to_owned()))
}

pub(super) fn get(port: u16, path: &str) -> TestResult<(u16, String)> {
    exchange(
        port,
        &format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
    )
}

/// Posts the JSON `body` to `/v1/commands` with `authorization`.
pub(super) fn post(
    port: u16,
    authorization: Option<&str>,
    body: &str,
) -> TestResult<(u16, String)> {
    let credentials =
        authorization.map_or_else(String::new, |value| format!("Authorization: {value}\r\n"));
    exchange(
        port,
        &format!(
            "POST /v1/commands HTTP/1.1\r\nHost: localhost\r\n{credentials}\
             Content-Type: application/json\r\nContent-Length: {}\r\n\
             Connection: close\r\n\r\n{body}",
            body.len()
        ),
    )
}

#[test]
fn the_http_listener_is_off_unless_asked_for() -> TestResult {
    let dir = data_dir("http-off")?;
    let (mut node, line) = ready(&dir, false, &[])?;
    let _killed = node.kill();
    let _waited = node.wait();
    std::fs::remove_dir_all(dir)?;
    assert_eq!(http_port(&line), None, "{line:?}");
    Ok(())
}

#[test]
fn a_node_asked_to_serves_http_on_the_port_its_ready_line_names() -> TestResult {
    with_node("http-on", &ON, |_node, port| {
        assert_eq!(
            get(port, "/health")?,
            (200, r#"{"status":"ok"}"#.to_owned())
        );
        assert_eq!(
            get(port, "/ready")?,
            (200, r#"{"status":"ready"}"#.to_owned())
        );
        // A node on its own leads.
        assert_eq!(
            get(port, "/leader")?,
            (200, r#"{"status":"leader"}"#.to_owned())
        );
        let (status, body) = post(
            port,
            Some(DEFAULT),
            r#"{"commands":[["FLOW.CREATE","o-1","TYPE","orders","STATE","queued"],["FLOW.GET","o-1"],["PING"]]}"#,
        )?;
        assert_eq!(status, 200, "{body}");
        for part in [
            r#""id":"o-1""#,
            r#""type":"orders""#,
            r#""state":"queued""#,
            r#"{"status":"ok","value":"PONG"}]}"#,
        ] {
            assert!(body.contains(part), "no {part} in {body}");
        }
        assert!(!body.contains(r#""status":"error""#), "{body}");
        // Every request signs in.
        let (status, body) = post(port, None, r#"{"commands":[["PING"]]}"#)?;
        assert_eq!(
            (status, body.as_str()),
            (401, r#"{"error":{"code":"unauthenticated"}}"#)
        );
        Ok(())
    })
}

#[test]
fn a_node_serves_the_console_only_when_asked_to() -> TestResult {
    with_node("http-console-off", &ON, |_node, port| {
        assert_eq!(get(port, "/console")?.0, 404);
        Ok(())
    })?;
    let on = [ON[0], ON[1], ("FERRICSTORE_HTTP_CONSOLE_ENABLED", "true")];
    with_node("http-console-on", &on, |_node, port| {
        let (status, page) = get(port, "/console")?;
        assert_eq!(status, 200, "{page}");
        assert!(
            page.contains("<title>FerricStore console</title>"),
            "{page}"
        );
        // The page's entry and the opcodes it reads are served beside it.
        assert_eq!(get(port, "/console/main.mjs")?.0, 200);
        let (status, operations) = get(port, "/console/operations.json")?;
        assert_eq!(status, 200, "{operations}");
        assert!(operations.contains("\"FLOW.GET\":514"), "{operations}");
        Ok(())
    })
}

/// Posts a batch as a browser's page opened at `http://host` does: the
/// page's name is both the request's `Host` and its `Origin`.
fn post_from_page(port: u16, host: &str) -> TestResult<(u16, String)> {
    let body = r#"{"commands":[["PING"]]}"#;
    exchange(
        port,
        &format!(
            "POST /v1/commands HTTP/1.1\r\nHost: {host}\r\nOrigin: http://{host}\r\n\
             Authorization: {DEFAULT}\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ),
    )
}

/// The owner of a name can point it at the node (DNS rebinding), so a
/// page reaches a listener without TLS only by address, as `localhost`, or
/// under a name the node was told.
#[test]
fn a_page_reaches_the_node_only_under_a_name_it_was_told() -> TestResult {
    const PONG: &str = r#"{"results":[{"status":"ok","value":"PONG"}]}"#;
    with_node("http-hosts-none", &ON, |_node, port| {
        let (status, body) = post_from_page(port, &format!("console.example:{port}"))?;
        assert_eq!(status, 403, "{body}");
        assert!(body.contains(r#""code":"forbidden""#), "{body}");
        assert!(body.contains("FERRICSTORE_HTTP_ALLOWED_HOSTS"), "{body}");
        for host in [format!("127.0.0.1:{port}"), format!("localhost:{port}")] {
            assert_eq!(
                post_from_page(port, &host)?,
                (200, PONG.to_owned()),
                "{host}"
            );
        }
        Ok(())
    })?;
    let told = [
        ON[0],
        ON[1],
        (
            "FERRICSTORE_HTTP_ALLOWED_HOSTS",
            "db.internal, console.example",
        ),
    ];
    with_node("http-hosts-told", &told, |_node, port| {
        let host = format!("Console.Example:{port}");
        assert_eq!(post_from_page(port, &host)?, (200, PONG.to_owned()));
        let (status, body) = post_from_page(port, &format!("other.example:{port}"))?;
        assert_eq!(status, 403, "{body}");
        Ok(())
    })
}

/// A claim that waits for work ends when the node stops (ADR-033): its
/// request is answered, and the node exits within its grace.
#[test]
fn a_stopping_node_answers_its_waiting_http_claim_and_exits_cleanly() -> TestResult {
    with_node("http-stop", &ON, |node, port| {
        // Its password is known by then: to check it may take longer than
        // the claim is given to begin to wait.
        let ping = r#"{"commands":[["PING"]]}"#;
        assert_eq!(post(port, Some(DEFAULT), ping)?.0, 200);
        let waiting = std::thread::spawn(move || {
            post(
                port,
                Some(DEFAULT),
                r#"{"commands":[["FLOW.CLAIM_DUE","orders","WORKER","w1","BLOCK","30000"]]}"#,
            )
            .map_err(|error| error.to_string())
        });
        // The claim is waiting by now.
        std::thread::sleep(Duration::from_millis(500));
        signal(node, "TERM")?;
        let status = exited_within(node, Duration::from_secs(10))?;
        let answered = waiting.join().map_err(|_| "the request panicked")??;
        assert_eq!(
            answered,
            (
                200,
                r#"{"results":[{"status":"ok","value":[]}]}"#.to_owned()
            )
        );
        assert_eq!(
            status.map(|status| status.success()),
            Some(true),
            "{status:?}"
        );
        Ok(())
    })
}
