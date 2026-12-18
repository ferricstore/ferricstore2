//! `/health`, `/ready` and `/leader`, and the paths that are no route.

use wf_api_http::server::Settings;

use super::{Running, TestResult};

const JSON_TYPE: Option<&str> = Some("application/json; charset=utf-8");

#[test]
fn health_answers_while_the_node_runs() -> TestResult {
    let running = Running::start(Settings::default())?;
    let mut client = running.client()?;
    let answer = client.request("GET", "/health", &[], b"")?;
    assert_eq!(
        (answer.status, answer.text().as_str()),
        (200, r#"{"status":"ok"}"#)
    );
    assert_eq!(answer.header("content-type"), JSON_TYPE);
    // A node that takes no work is still running.
    running.node.set_ready(false);
    running.node.set_leader(false);
    assert_eq!(client.request("GET", "/health", &[], b"")?.status, 200);
    // `HEAD` answers the same head and no body.
    let answer = client.request("HEAD", "/health", &[], b"")?;
    assert_eq!((answer.status, answer.body.len()), (200, 0));
    assert_eq!(answer.header("content-length"), Some("15"));
    // The connection goes on after it.
    assert_eq!(client.request("GET", "/health", &[], b"")?.status, 200);
    Ok(())
}

#[test]
fn ready_and_leader_follow_the_node() -> TestResult {
    let running = Running::start(Settings::default())?;
    let mut client = running.client()?;
    let mut probe = |path: &str| -> TestResult<(u16, String)> {
        let answer = client.request("GET", path, &[], b"")?;
        assert_eq!(answer.header("content-type"), JSON_TYPE);
        Ok((answer.status, answer.text()))
    };
    assert_eq!(probe("/ready")?, (200, r#"{"status":"ready"}"#.to_owned()));
    assert_eq!(
        probe("/leader")?,
        (200, r#"{"status":"leader"}"#.to_owned())
    );
    running.node.set_ready(false);
    assert_eq!(
        probe("/ready")?,
        (503, r#"{"status":"not_ready"}"#.to_owned())
    );
    assert_eq!(
        probe("/leader")?,
        (200, r#"{"status":"leader"}"#.to_owned())
    );
    running.node.set_leader(false);
    assert_eq!(
        probe("/leader")?,
        (503, r#"{"status":"not_leader"}"#.to_owned())
    );
    // A query is not part of the path.
    assert_eq!(probe("/ready?verbose=1")?.0, 503);
    Ok(())
}

#[test]
fn a_probe_takes_get_and_head_only() -> TestResult {
    let running = Running::start(Settings::default())?;
    let mut client = running.client()?;
    for path in ["/health", "/ready", "/leader"] {
        let answer = client.request("POST", path, &[], b"")?;
        assert_eq!(answer.status, 405, "{path}");
        assert_eq!(answer.header("allow"), Some("GET, HEAD"));
        assert_eq!(answer.header("cache-control"), Some("no-store"));
        assert_eq!(answer.text(), r#"{"error":{"code":"method_not_allowed"}}"#);
    }
    Ok(())
}

#[test]
fn a_path_that_is_no_route_is_not_found() -> TestResult {
    let running = Running::start(Settings::default())?;
    let mut client = running.client()?;
    for path in [
        "/",
        "/nope",
        "/v1",
        "/v1/commands/",
        "/V1/COMMANDS",
        "/health/live",
    ] {
        for method in ["GET", "POST"] {
            let answer = client.request(method, path, &[], b"")?;
            assert_eq!(answer.status, 404, "{method} {path}");
            assert_eq!(answer.header("content-type"), JSON_TYPE);
            assert_eq!(answer.header("cache-control"), Some("no-store"));
            assert_eq!(answer.text(), r#"{"error":{"code":"not_found"}}"#);
        }
    }
    Ok(())
}
