//! Flow commands beyond the queue fast path (ADR-014): the typed-map body is
//! handed to the service as options and its term reply is encoded as a
//! typed value.

use super::typed::{Typed, at, bin, encode, map, reply};
use super::{Client, TestResult, start};

const GET: u16 = 0x0202;
const CLAIM_DUE: u16 = 0x0203;
const RECLAIM: u16 = 0x0215;

fn ok(value: &Typed) -> TestResult<Vec<u8>> {
    let mut body = 0_u16.to_be_bytes().to_vec();
    body.extend(encode(value)?);
    Ok(body)
}

#[test]
fn flow_get_replies_with_the_service_term() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    let request = encode(&map(&[("id", bin("f1")), ("partition_key", bin("p1"))]))?;
    let reply = client.call(GET, 1, 0, &request)?;
    assert_eq!(
        reply.body,
        ok(&map(&[("id", bin("f1")), ("partition_key", bin("p1"))]))?
    );
    let missing = client.call(GET, 1, 0, &encode(&map(&[("id", bin("none1"))]))?)?;
    assert_eq!(missing.body, ok(&Typed::Nil)?);
    Ok(())
}

#[test]
fn flow_get_options_are_read_by_the_application() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    let request = encode(&map(&[("id", bin("f1")), ("bogus", Typed::Int(1))]))?;
    let reply = client.call(GET, 1, 0, &request)?;
    assert_eq!(
        reply.body,
        wf_api_tcp::response::error(
            wf_api_tcp::response::STATUS_ERROR,
            "ERR native unknown flow option bogus"
        )?
    );
    Ok(())
}

#[test]
fn a_typed_map_claim_replies_in_the_requested_shape() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    let request = encode(&map(&[
        ("type", bin("jobs")),
        ("worker", bin("w")),
        ("return", bin("jobs_compact")),
    ]))?;
    let reply = client.call(CLAIM_DUE, 1, 0, &request)?;
    let job = Typed::List(vec![
        bin("f1"),
        bin("__flow_auto__:7"),
        bin("w:1:1"),
        Typed::Int(1),
    ]);
    assert_eq!(reply.body, ok(&Typed::List(vec![job]))?);
    Ok(())
}

#[test]
fn reclaim_claims_running_flows_as_records() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    let request = encode(&map(&[("type", bin("jobs")), ("worker", bin("w"))]))?;
    let reply = client.call(RECLAIM, 1, 0, &request)?;
    let record = map(&[
        ("fencing_token", Typed::Int(1)),
        ("id", bin("f1")),
        ("lease_token", bin("w:1:1")),
        ("partition_key", bin("__flow_auto__:7")),
        ("state", bin("running")),
    ]);
    // The scripted service echoes the claimed states as the record's state.
    assert_eq!(reply.body, ok(&Typed::List(vec![record]))?);
    Ok(())
}

#[test]
fn every_single_flow_mutation_opcode_reaches_the_service() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    let guard = [
        ("lease_token", bin("w:1:1")),
        ("fencing_token", Typed::Int(1)),
    ];
    let states = [("from_state", bin("a")), ("to_state", bin("b"))];
    for (opcode, id, extra) in [
        (0x0204_u16, "complete", &[][..]),
        (0x0205, "transition", &states[..]),
        (0x0206, "retry", &[][..]),
        (0x0207, "fail", &[][..]),
        (0x0208, "cancel", &[][..]),
        (0x0209, "extend", &[][..]),
        (0x0222, "step", &states[..]),
    ] {
        let mut entries = vec![("id", bin(id))];
        entries.extend(guard.iter().cloned());
        entries.extend(extra.iter().cloned());
        let reply = client.call(opcode, 1, 0, &encode(&map(&entries))?)?;
        // The scripted service answers a mutation with its Flow id.
        assert_eq!(reply.body, ok(&bin(id))?, "opcode {opcode:#06x}");
    }
    let stale = encode(&map(&[
        ("id", bin("stale1")),
        ("lease_token", bin("w:1:1")),
        ("fencing_token", Typed::Int(1)),
    ]))?;
    let refused = client.call(0x0206, 1, 0, &stale)?;
    assert_eq!(
        refused.body,
        wf_api_tcp::response::error(wf_api_tcp::response::STATUS_ERROR, "ERR stale flow lease")?
    );
    Ok(())
}

#[test]
fn a_typed_pipeline_reports_each_command_in_order() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    let command = |opcode: i64, request: i64, body: Typed| {
        map(&[
            ("opcode", Typed::Int(opcode)),
            ("lane_id", Typed::Int(1)),
            ("request_id", Typed::Int(request)),
            ("body", body),
        ])
    };
    let request = encode(&map(&[
        ("atomicity", bin("none")),
        ("return", bin("compact")),
        (
            "commands",
            Typed::List(vec![
                command(0x0202, 1, map(&[("id", bin("none1"))])),
                command(0x0201, 2, map(&[("id", bin("dup1")), ("type", bin("t"))])),
                command(0x0100, 3, map(&[])),
            ]),
        ),
    ]))?;
    // `return: compact` answers Elixir's `[status, value]` pairs, the
    // fallback of its compact codec, which this server does not offer
    // (audit gap G59).
    let reply = client.call(0x000E, 1, 0, &request)?;
    let pair = |status: &str, value: Typed| Typed::List(vec![bin(status), value]);
    assert_eq!(
        reply.body,
        ok(&Typed::List(vec![
            pair("ok", Typed::Nil),
            pair("error", bin("ERR flow already exists")),
            pair("error", bin("ERR native field command must be binary")),
        ]))?
    );
    // Without `return` each outcome is its map.
    let maps = encode(&map(&[
        ("atomicity", bin("none")),
        (
            "commands",
            Typed::List(vec![command(0x0202, 1, map(&[("id", bin("none1"))]))]),
        ),
    ]))?;
    let reply = client.call(0x000E, 1, 0, &maps)?;
    assert_eq!(
        reply.body,
        ok(&Typed::List(vec![map(&[
            ("lane_id", Typed::Int(1)),
            ("opcode", Typed::Int(0x0202)),
            ("request_id", Typed::Int(1)),
            ("status", bin("ok")),
            ("value", Typed::Nil),
        ])]))?
    );
    Ok(())
}

#[test]
fn count_and_discovery_opcodes_reach_the_service() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    for (opcode, flow_type, extra) in [
        (0x021C_u16, "info", None),
        (0x022D, "stats", None),
        (0x022E, "attributes", None),
        (0x022F, "values", Some(("attribute", bin("tenant")))),
    ] {
        let mut entries = vec![("type", bin(flow_type))];
        entries.extend(extra);
        let reply = client.call(opcode, 1, 0, &encode(&map(&entries))?)?;
        // The scripted service answers a read with its type.
        assert_eq!(reply.body, ok(&bin(flow_type))?, "opcode {opcode:#06x}");
    }
    Ok(())
}

#[test]
fn flow_query_reaches_the_service_and_bad_requests_keep_their_status() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    let query = "FROM runs WHERE run_id = 'a' RETURN RECORD";
    let request = encode(&map(&[("version", bin("FQL1")), ("query", bin(query))]))?;
    let reply = client.call(0x0231, 1, 0, &request)?;
    // The scripted service answers a query with its text.
    assert_eq!(reply.body, ok(&bin(query))?);
    let bogus = encode(&map(&[
        ("version", bin("FQL1")),
        ("query", bin(query)),
        ("bogus", Typed::Int(1)),
    ]))?;
    let refused = client.call(0x0231, 1, 0, &bogus)?;
    let mut expected = 6_u16.to_be_bytes().to_vec();
    expected.extend(encode(&map(&[
        ("code", bin("bad_request")),
        (
            "message",
            bin("ERR native FLOW.QUERY contains unsupported fields"),
        ),
        ("retry_after_ms", Typed::Int(0)),
        ("retryable", Typed::Bool(false)),
        ("safe_to_retry", Typed::Bool(false)),
    ]))?);
    assert_eq!(refused.body, expected);
    let unsupported = encode(&map(&[("version", bin("FQL2")), ("query", bin(query))]))?;
    let version = client.call(0x0231, 1, 0, &unsupported)?;
    assert_eq!(version.body.get(..2), Some(&6_u16.to_be_bytes()[..]));
    Ok(())
}

#[test]
fn schedule_opcodes_reach_the_service() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    let one = map(&[("id", bin("s"))]);
    let created = map(&[("id", bin("s")), ("target", map(&[("type", bin("t"))]))]);
    for (opcode, body) in [
        (0x0225_u16, &created),
        (0x0226, &one),
        (0x0227, &one),
        (0x0228, &map(&[])),
        (0x0229, &map(&[])),
        (0x022A, &one),
        (0x022B, &one),
        (0x022C, &one),
    ] {
        let reply = client.call(opcode, 1, 0, &encode(body)?)?;
        // The scripted service answers every schedule command alike.
        assert_eq!(reply.body, ok(&bin("schedule"))?, "opcode {opcode:#06x}");
    }
    Ok(())
}

#[test]
fn fork_opcodes_reach_the_service() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    let fork = map(&[
        ("id", bin("page")),
        ("to_event", bin("1-1")),
        ("group", bin("bench")),
        ("arm", bin("a")),
    ]);
    let group = map(&[("group", bin("bench"))]);
    for (opcode, body, answer) in [
        (0x0259_u16, &fork, "page"),
        (0x025A, &group, "bench"),
        (0x025B, &group, "bench"),
    ] {
        let reply = client.call(opcode, 1, 0, &encode(body)?)?;
        assert_eq!(reply.body, ok(&bin(answer))?, "opcode {opcode:#06x}");
    }
    Ok(())
}

#[test]
fn effect_opcodes_reach_the_service_and_refusals_are_maps() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    let lease = |id: &str| {
        map(&[
            ("id", bin(id)),
            ("effect_key", bin("k")),
            ("effect_type", bin("t")),
        ])
    };
    let read = map(&[("id", bin("f")), ("effect_key", bin("k"))]);
    for (opcode, body) in [
        (0x0240_u16, lease("f")),
        (0x0241, read.clone()),
        (0x0242, read.clone()),
        (0x0243, read.clone()),
        (0x0244, read),
        (0x0245, map(&[("id", bin("f"))])),
    ] {
        let reply = client.call(opcode, 1, 0, &encode(&body)?)?;
        assert_eq!(reply.body, ok(&bin("effect"))?, "opcode {opcode:#06x}");
    }
    let refused = client.call(0x0240, 1, 0, &encode(&lease("denied"))?)?;
    let (status, value) = super::typed::reply(&refused.body)?;
    assert_eq!(status, 1);
    // The decision's code once, with its fields; no retry hint.
    assert_eq!(
        value,
        map(&[
            ("code", bin("GOVERNANCE_CONFLICT")),
            ("message", bin("Effect is already terminal")),
            ("reason", bin("governance_conflict")),
            ("policy", bin("effect_lifecycle")),
            ("current_status", bin("confirmed")),
            ("retryable", Typed::Bool(false)),
            ("safe_to_retry", Typed::Bool(false)),
        ])
    );
    Ok(())
}

#[test]
fn a_pipeline_runs_batches_and_pings_as_alone() -> TestResult {
    // The TypeScript SDK's "completes acknowledged jobs and claims
    // replacements in one native pipeline" (audit gap G58) and "keeps native
    // control commands out of explicit and automatic pipelines" (G57):
    // typed-map batches and PING run in a pipeline as they do alone, and a
    // PING with a message answers it, as Elixir's `do_execute(@op_ping)`.
    let running = start()?;
    let mut client = Client::connect(&running)?;
    let command = |opcode: i64, request: i64, body: Typed| {
        map(&[
            ("opcode", Typed::Int(opcode)),
            ("lane_id", Typed::Int(1)),
            ("request_id", Typed::Int(request)),
            ("body", body),
        ])
    };
    let item = map(&[
        ("id", bin("m1")),
        ("lease_token", bin("w:1:1")),
        ("fencing_token", Typed::Int(1)),
    ]);
    let request = encode(&map(&[
        ("atomicity", bin("none")),
        (
            "commands",
            Typed::List(vec![
                command(
                    0x0210,
                    1,
                    map(&[
                        ("partition_key", bin("p")),
                        ("items", Typed::List(vec![item])),
                    ]),
                ),
                command(
                    0x020F,
                    2,
                    map(&[
                        ("partition_key", bin("p")),
                        ("type", bin("t")),
                        ("items", Typed::List(vec![map(&[("id", bin("c1"))])])),
                    ]),
                ),
                command(0x0003, 3, map(&[("message", bin("three"))])),
                command(0x0003, 4, map(&[])),
            ]),
        ),
    ]))?;
    let answer = client.call(0x000E, 1, 0, &request)?;
    let (status, items) = reply(&answer.body)?;
    assert_eq!(status, 0);
    let Typed::List(items) = items else {
        return Err(format!("a list expected, got {items:?}").into());
    };
    let statuses: Vec<&Typed> = items
        .iter()
        .map(|item| at(item, &["status"]))
        .collect::<Result<_, _>>()?;
    assert_eq!(statuses, [&bin("ok"), &bin("ok"), &bin("ok"), &bin("ok")]);
    assert_eq!(at(&items[2], &["value"])?, &bin("three"));
    assert_eq!(at(&items[3], &["value"])?, &bin("PONG"));
    let echoed = client.call(0x0003, 1, 0, &encode(&map(&[("message", bin("one"))]))?)?;
    assert_eq!(echoed.body, ok(&bin("one"))?);
    Ok(())
}

/// A refusal reply with its status and code, as Elixir's native errors.
fn refusal(status: u16, code: &str, message: &str) -> TestResult<Vec<u8>> {
    let mut body = status.to_be_bytes().to_vec();
    body.extend(encode(&map(&[
        ("code", bin(code)),
        ("message", bin(message)),
        ("retry_after_ms", Typed::Int(0)),
        ("retryable", Typed::Bool(false)),
        ("safe_to_retry", Typed::Bool(false)),
    ]))?);
    Ok(body)
}

/// Every request may carry `deadline_ms`, a time on the server's clock
/// after which it must not run (Elixir's `check_deadline`; the Elixir SDK
/// sends it with every command, audit gap G62): zero or a time not yet
/// passed runs the command, a passed one is refused before it runs, and
/// anything but a non-negative integer is a bad request.
#[test]
fn a_request_runs_before_its_deadline_and_is_refused_after_it() -> TestResult {
    const COMMAND_EXEC: u16 = 0x0100;
    let running = start()?;
    let mut client = Client::connect(&running)?;
    let now = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis(),
    )?;
    let get = |deadline: Typed| {
        encode(&map(&[
            ("id", bin("f1")),
            ("partition_key", bin("p1")),
            ("deadline_ms", deadline),
        ]))
    };
    let found = ok(&map(&[("id", bin("f1")), ("partition_key", bin("p1"))]))?;
    for deadline in [Typed::Int(now + 60_000), Typed::Int(0)] {
        assert_eq!(client.call(GET, 1, 0, &get(deadline)?)?.body, found);
    }
    let late = refusal(
        1,
        "deadline_exceeded",
        "ERR native request deadline exceeded",
    )?;
    assert_eq!(client.call(GET, 1, 0, &get(Typed::Int(1))?)?.body, late);
    let invalid = refusal(
        6,
        "invalid_deadline",
        "ERR native request deadline must be a non-negative integer",
    )?;
    for deadline in [Typed::Int(-5), bin("soon")] {
        assert_eq!(client.call(GET, 1, 0, &get(deadline)?)?.body, invalid);
    }
    let claim = encode(&map(&[
        ("type", bin("jobs")),
        ("worker", bin("w")),
        ("deadline_ms", Typed::Int(1)),
    ]))?;
    assert_eq!(client.call(CLAIM_DUE, 1, 0, &claim)?.body, late);
    let text = encode(&map(&[
        ("command", bin("FLOW.GET")),
        ("args", Typed::List(vec![bin("f1")])),
        ("deadline_ms", Typed::Int(1)),
    ]))?;
    assert_eq!(client.call(COMMAND_EXEC, 1, 0, &text)?.body, late);
    Ok(())
}

/// A claim or reclaim in a typed pipeline answers as it does alone, and
/// each of a pipeline's commands is held to its own deadline (G62).
#[test]
fn a_pipeline_claims_as_alone_and_holds_each_command_to_its_deadline() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    let claim = |deadline: i64| {
        map(&[
            ("type", bin("jobs")),
            ("worker", bin("w")),
            ("deadline_ms", Typed::Int(deadline)),
        ])
    };
    let alone = |opcode: u16, client: &mut Client| -> TestResult<Typed> {
        Ok(reply(&client.call(opcode, 1, 0, &encode(&claim(0))?)?.body)?.1)
    };
    let claimed = alone(CLAIM_DUE, &mut client)?;
    let reclaimed = alone(RECLAIM, &mut client)?;
    let command = |opcode: i64, request: i64, body: Typed| {
        map(&[
            ("opcode", Typed::Int(opcode)),
            ("lane_id", Typed::Int(1)),
            ("request_id", Typed::Int(request)),
            ("body", body),
        ])
    };
    let request = encode(&map(&[
        ("atomicity", bin("none")),
        ("return", bin("pairs")),
        (
            "commands",
            Typed::List(vec![
                command(i64::from(CLAIM_DUE), 1, claim(0)),
                command(i64::from(RECLAIM), 2, claim(0)),
                command(i64::from(CLAIM_DUE), 3, claim(1)),
                command(
                    i64::from(GET),
                    4,
                    map(&[("id", bin("f1")), ("deadline_ms", Typed::Int(1))]),
                ),
            ]),
        ),
    ]))?;
    let late = Typed::List(vec![
        bin("error"),
        bin("ERR native request deadline exceeded"),
    ]);
    assert_eq!(
        reply(&client.call(0x000E, 1, 0, &request)?.body)?,
        (
            0,
            Typed::List(vec![
                Typed::List(vec![bin("ok"), claimed]),
                Typed::List(vec![bin("ok"), reclaimed]),
                late.clone(),
                late,
            ])
        )
    );
    Ok(())
}
