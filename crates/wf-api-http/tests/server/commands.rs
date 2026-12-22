//! `POST /v1/commands`: a batch in each envelope, answered in order, as
//! `ferricstore-http` answers it.

use wf_api_http::server::Settings;
use wf_wire::operation;

use super::client::{DEFAULT, MSGPACK};
use super::{Running, TestResult};

#[test]
fn a_plain_batch_answers_each_command_in_order() -> TestResult {
    let running = Running::start(Settings::default())?;
    let mut client = running.client()?;
    let answer = client.post(
        r#"{"commands":[["PING"],["ping","hi"],["FLOW.GET","f1"],["FLOW.GET","missing"]]}"#,
    )?;
    assert_eq!(answer.status, 200, "{}", answer.text());
    assert_eq!(
        answer.header("content-type"),
        Some("application/json; charset=utf-8")
    );
    assert_eq!(answer.header("cache-control"), None);
    assert_eq!(
        answer.text(),
        concat!(
            r#"{"results":[{"status":"ok","value":"PONG"},{"status":"ok","value":"hi"},"#,
            r#"{"status":"ok","value":{"id":"f1","state":"queued","version":3}},"#,
            r#"{"status":"ok","value":null}]}"#
        )
    );
    assert_eq!(running.node.asked(), ["f1", "missing"]);
    // An empty batch answers no results.
    let answer = client.post(r#"{"commands":[]}"#)?;
    assert_eq!(
        (answer.status, answer.text().as_str()),
        (200, r#"{"results":[]}"#)
    );
    Ok(())
}

#[test]
fn the_json_v1_envelope_carries_binaries_and_maps() -> TestResult {
    let running = Running::start(Settings::default())?;
    let mut client = running.client()?;
    // `FLOW.GET bin`, `PING 0xff00` and `FLOW.GET f1`.
    let answer = client.post(concat!(
        r#"{"encoding":"ferricstore-json-v1","commands":["#,
        r#"["FLOW.GET",{"$ferricstore_bytes":"Ymlu"}],"#,
        r#"["PING",{"$ferricstore_bytes":"/wA="}],"#,
        r#"[{"$ferricstore_bytes":"RkxPVy5HRVQ="},"f1"]]}"#
    ))?;
    assert_eq!(answer.status, 200, "{}", answer.text());
    assert_eq!(
        answer.text(),
        concat!(
            r#"{"encoding":"ferricstore-json-v1","results":["#,
            r#"{"status":"ok","value":{"$ferricstore_bytes":"/wD+"}},"#,
            r#"{"status":"ok","value":{"$ferricstore_bytes":"/wA="}},"#,
            r#"{"status":"ok","value":{"$ferricstore_map":["#,
            r#"[{"$ferricstore_bytes":"aWQ="},{"$ferricstore_bytes":"ZjE="}],"#,
            r#"[{"$ferricstore_bytes":"c3RhdGU="},{"$ferricstore_bytes":"cXVldWVk"}],"#,
            r#"[{"$ferricstore_bytes":"dmVyc2lvbg=="},3]]}}]}"#
        )
    );
    Ok(())
}

/// `MessagePack` for a short text.
fn text(value: &str) -> Vec<u8> {
    let length = u8::try_from(value.len()).unwrap_or(u8::MAX);
    let mut out = if length < 32 {
        vec![0xa0 | length]
    } else {
        vec![0xd9, length]
    };
    out.extend_from_slice(value.as_bytes());
    out
}

/// `MessagePack` for a list of up to fifteen encoded items.
fn list(items: &[Vec<u8>]) -> Vec<u8> {
    let mut out = vec![0x90 | u8::try_from(items.len()).unwrap_or(0)];
    out.extend(items.iter().flatten());
    out
}

/// `MessagePack` for a map of up to fifteen encoded entries.
fn map(entries: &[(&str, Vec<u8>)]) -> Vec<u8> {
    let mut out = vec![0x80 | u8::try_from(entries.len()).unwrap_or(0)];
    for (key, value) in entries {
        out.extend(text(key));
        out.extend(value);
    }
    out
}

#[test]
fn a_messagepack_batch_answers_in_messagepack() -> TestResult {
    let running = Running::start(Settings::default())?;
    let mut client = running.client()?;
    let body = map(&[
        (
            "commands",
            list(&[
                list(&[text("PING")]),
                list(&[text("FLOW.GET"), text("f1")]),
                // A binary argument, as `bin` carries it: 0xff 0x00.
                list(&[text("PING"), vec![0xc4, 2, 0xff, 0x00]]),
            ]),
        ),
        ("encoding", text("ferricstore-msgpack-v1")),
    ]);
    let answer = client.post_as(DEFAULT, MSGPACK, &body)?;
    assert_eq!(answer.status, 200, "{}", answer.text());
    assert_eq!(answer.header("content-type"), Some(MSGPACK));
    let ok = |value: Vec<u8>| map(&[("status", text("ok")), ("value", value)]);
    let expected = map(&[
        ("encoding", text("ferricstore-msgpack-v1")),
        (
            "results",
            list(&[
                ok(text("PONG")),
                ok(map(&[
                    ("id", text("f1")),
                    ("state", text("queued")),
                    ("version", vec![3]),
                ])),
                ok(vec![0xc4, 2, 0xff, 0x00]),
            ]),
        ),
    ]);
    assert_eq!(answer.body, expected);
    // The content type may carry parameters and any case.
    let headers = [
        ("Authorization", DEFAULT),
        (
            "Content-Type",
            "Application/VND.ferricstore.commands+MSGPACK; v=1",
        ),
    ];
    let body = map(&[("commands", list(&[list(&[text("PING")])]))]);
    let answer = client.request("POST", "/v1/commands", &headers, &body)?;
    assert_eq!(answer.status, 200);
    assert_eq!(
        answer.body,
        map(&[("results", list(&[ok(text("PONG"))]))]),
        "the plain envelope names no encoding"
    );
    Ok(())
}

#[test]
fn a_descriptor_runs_as_its_opcode_s_typed_frame() -> TestResult {
    let running = Running::start(Settings::default())?;
    let mut client = running.client()?;
    let get = operation::flow_code("FLOW.GET");
    let exec = operation::COMMAND_EXEC;
    let answer = client.post(&format!(
        concat!(
            r#"{{"commands":["#,
            r#"{{"command":"FLOW.GET","opcode":{get},"payload":{{"id":"f1"}}}},"#,
            r#"{{"command":"flow.get","opcode":{get},"payload":{{"id":"missing"}}}},"#,
            r#"{{"command":"COMMAND_EXEC","opcode":{exec},"payload":{{"command":"PING","args":["x"]}}}},"#,
            r#"{{"command":"FLOW.GET","opcode":{get},"payload":{{"id":7}}}}]}}"#
        ),
        get = get,
        exec = exec
    ))?;
    assert_eq!(answer.status, 200, "{}", answer.text());
    let results = answer.json()?;
    assert_eq!(results["results"][0]["value"]["id"], "f1");
    assert_eq!(results["results"][1]["value"], serde_json::Value::Null);
    assert_eq!(results["results"][2]["value"], "x");
    // Its options are read as the native frame's are: a bad one fails the
    // command in its place.
    assert_eq!(results["results"][3]["status"], "error");
    assert_eq!(running.node.asked(), ["f1", "missing"]);
    Ok(())
}

#[test]
fn a_failed_command_answers_in_its_place_and_the_rest_run() -> TestResult {
    let running = Running::start(Settings::default())?;
    let mut client = running.client()?;
    let answer = client.post(
        r#"{"commands":[["FLOW.GET","busy"],["GET","key"],["FLOW.GET","reroute"],["PING"]]}"#,
    )?;
    assert_eq!(answer.status, 200, "{}", answer.text());
    assert_eq!(
        answer.text(),
        concat!(
            r#"{"results":["#,
            r#"{"error":{"code":"busy","message":"BUSY flow shards are overloaded, retry later","#,
            r#""retry_after_ms":100,"retryable":true,"safe_to_retry":true},"status":"error"},"#,
            r#"{"error":{"code":"error","message":"ERR command GET is not supported by this server","#,
            r#""retry_after_ms":0,"retryable":false,"safe_to_retry":false},"status":"error"},"#,
            r#"{"error":{"code":"reroute","message":"REROUTE this member does not lead the slot; refresh SHARDS","#,
            r#""retry_after_ms":0,"retryable":true,"safe_to_retry":true},"status":"error"},"#,
            r#"{"status":"ok","value":"PONG"}]}"#
        )
    );
    Ok(())
}

#[test]
fn a_query_s_parameters_may_be_numbers_or_their_text() -> TestResult {
    let running = Running::start(Settings::default())?;
    let mut client = running.client()?;
    // The Go and Java SDKs send a query as a list, its whole numbers as
    // JSON numbers.
    let ask = |from: &str| {
        format!(
            r#"["FLOW.QUERY","FQL1","FROM runs WHERE partition_key = @p AND type = @t AND updated_at_ms BETWEEN @from AND @until ORDER BY updated_at_ms DESC LIMIT 10 RETURN RECORDS","p","a","t","order","from",{from},"until",9000000000000]"#
        )
    };
    let batch = format!(r#"{{"commands":[{},{}]}}"#, ask("0"), ask(r#""0""#));
    let answer = client.post(&batch)?;
    assert_eq!(answer.status, 200, "{}", answer.text());
    assert_eq!(
        answer.text(),
        r#"{"results":[{"status":"ok","value":"OK"},{"status":"ok","value":"OK"}]}"#
    );
    Ok(())
}

#[test]
fn a_batch_s_commands_run_one_after_another() -> TestResult {
    let running = Running::start(Settings::default())?;
    let mut client = running.client()?;
    let answer = client.post(
        r#"{"commands":[["FLOW.GET","slow"],["FLOW.GET","f1"],["FLOW.GET","slow"],["FLOW.GET","f2"]]}"#,
    )?;
    assert_eq!(answer.status, 200, "{}", answer.text());
    assert_eq!(running.node.asked(), ["slow", "f1", "slow", "f2"]);
    assert_eq!(
        running.node.most_at_once(),
        1,
        "each waited for the one before it"
    );
    Ok(())
}

#[test]
fn a_value_the_plain_envelope_cannot_carry_answers_an_error_in_its_place() -> TestResult {
    let running = Running::start(Settings::default())?;
    let mut client = running.client()?;
    let answer = client.post(r#"{"commands":[["FLOW.GET","bin"],["PING"]]}"#)?;
    assert_eq!(answer.status, 200, "{}", answer.text());
    let results = answer.json()?;
    assert_eq!(results["results"][0]["status"], "error");
    assert_eq!(results["results"][0]["error"]["code"], "binary_reply");
    assert_eq!(results["results"][1]["value"], "PONG");
    Ok(())
}

#[test]
fn a_reply_past_the_response_limit_answers_an_error_in_its_place() -> TestResult {
    let settings = Settings {
        max_response_bytes: 4_096,
        ..Settings::default()
    };
    let running = Running::start(settings)?;
    let mut client = running.client()?;
    let answer = client.post(r#"{"commands":[["PING"],["FLOW.GET","big"],["PING"]]}"#)?;
    assert_eq!(answer.status, 200, "{}", answer.text());
    assert_eq!(
        answer.text(),
        concat!(
            r#"{"results":[{"status":"ok","value":"PONG"},"#,
            r#"{"error":{"code":"bad_request","message":"ERR reply exceeds the response limit","#,
            r#""retryable":false,"safe_to_retry":false},"status":"error"},"#,
            r#"{"status":"ok","value":"PONG"}]}"#
        )
    );
    Ok(())
}

#[test]
fn a_large_answer_arrives_whole() -> TestResult {
    let running = Running::start(Settings::default())?;
    let mut client = running.client()?;
    let batch = format!(
        r#"{{"commands":[{}]}}"#,
        vec![r#"["FLOW.GET","big"]"#; 20].join(",")
    );
    let answer = client.post(&batch)?;
    assert_eq!(answer.status, 200);
    assert!(answer.body.len() > 2_000_000, "{}", answer.body.len());
    let results = answer.json()?;
    let values = results["results"].as_array().ok_or("no results")?;
    assert_eq!(values.len(), 20);
    assert!(
        values
            .iter()
            .all(|result| result["value"].as_str().map(str::len) == Some(100_000))
    );
    Ok(())
}
