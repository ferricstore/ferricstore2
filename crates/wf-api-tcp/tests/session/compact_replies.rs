//! Compact `flow_query_result_v1` (`0xA0`, opcode `0x0231`) and
//! `flow_record_v1` (`0x84`, opcode `0x0202`) reply wire tests, including
//! typed fallbacks (`EXPLAIN` / `EXPLAIN ANALYZE` and missing `FLOW.GET`),
//! plus direct `0x9D` `FLOW.VALUE.MGET` framing.

use std::sync::Arc;

use wf_api_tcp::frame::FLAG_CUSTOM_PAYLOAD;
use wf_application::commands::flow::{FlowCommand, FlowService, Term};
use wf_application::commands::queue::{
    ClaimFlows, ClaimedFlow, CompleteFlow, CreateFlows, ItemOutcome, QueueService, Reply,
};

use super::typed::{Typed, bin, encode, map, reply};
use super::{Client, TestResult, serving_service};

const STARTUP: u16 = 0x000C;
const FLOW_GET: u16 = 0x0202;
const FLOW_QUERY: u16 = 0x0231;
const VALUE_MGET: u16 = 0x020C;

struct CompactService;

impl wf_application::authorization::AccessService for CompactService {}

impl QueueService for CompactService {
    fn create(&self, request: CreateFlows, reply: Reply<Vec<ItemOutcome>>) {
        reply(Ok(vec![Ok(()); request.flows.len()]));
    }

    fn claim(&self, _request: ClaimFlows, reply: Reply<Vec<ClaimedFlow>>) {
        reply(Ok(Vec::new()));
    }

    fn complete(&self, completions: Vec<CompleteFlow>, reply: Reply<Vec<ItemOutcome>>) {
        reply(Ok(vec![Ok(()); completions.len()]));
    }
}

fn usage_term(scanned: i64, results: i64) -> Term {
    Term::Map(vec![
        (b"duplicate_entries".to_vec(), Term::Int(0)),
        (b"hydrated_records".to_vec(), Term::Int(0)),
        (b"memory_high_water_bytes".to_vec(), Term::Int(0)),
        (b"range_pages".to_vec(), Term::Int(i64::from(scanned > 0))),
        (b"range_seeks".to_vec(), Term::Int(1)),
        (b"residual_checks".to_vec(), Term::Int(0)),
        (b"response_bytes".to_vec(), Term::Int(0)),
        (b"result_records".to_vec(), Term::Int(results)),
        (b"scanned_bytes".to_vec(), Term::Int(0)),
        (b"scanned_entries".to_vec(), Term::Int(scanned)),
        (b"wall_time_us".to_vec(), Term::Int(0)),
    ])
}

fn quality_term(pagination: &str) -> Term {
    Term::Map(vec![
        (b"coverage".to_vec(), Term::text("complete")),
        (b"exactness".to_vec(), Term::text("authoritative")),
        (b"freshness".to_vec(), Term::text("current")),
        (b"pagination".to_vec(), Term::text(pagination)),
    ])
}

impl FlowService for CompactService {
    fn execute(&self, command: FlowCommand, reply: Reply<Term>) {
        match command {
            FlowCommand::Get(get) if get.id == b"missing" => reply(Ok(Term::Nil)),
            FlowCommand::Get(get) => reply(Ok(Term::Map(vec![
                (b"id".to_vec(), Term::Bin(get.id)),
                (b"type".to_vec(), Term::text("orders")),
                (b"state".to_vec(), Term::text("queued")),
                (b"version".to_vec(), Term::Int(3)),
                (
                    b"attributes".to_vec(),
                    Term::Map(vec![(b"tier".to_vec(), Term::text("gold"))]),
                ),
                (
                    b"state_meta".to_vec(),
                    Term::Map(vec![(b"step".to_vec(), Term::Int(2))]),
                ),
            ]))),
            FlowCommand::Query(query)
                if query.mode != wf_application::commands::flow::query::fql::Mode::Execute =>
            {
                reply(Ok(Term::Map(vec![
                    (b"status".to_vec(), Term::text("planned")),
                    (b"version".to_vec(), Term::text("ferric.flow.explain/v1")),
                ])));
            }
            FlowCommand::Query(query)
                if query.shape == wf_application::commands::flow::query::fql::Shape::Count =>
            {
                reply(Ok(Term::Map(vec![
                    (b"quality".to_vec(), quality_term("none")),
                    (
                        b"result".to_vec(),
                        Term::Map(vec![
                            (b"kind".to_vec(), Term::text("count")),
                            (b"value".to_vec(), Term::Int(42)),
                        ]),
                    ),
                    (b"usage".to_vec(), usage_term(42, 1)),
                    (
                        b"version".to_vec(),
                        Term::text("ferric.flow.query.result/v1"),
                    ),
                ])));
            }
            FlowCommand::Query(_) => reply(Ok(Term::Map(vec![
                (
                    b"page".to_vec(),
                    Term::Map(vec![
                        (b"cursor".to_vec(), Term::text("fqc1_0123456789abcdef")),
                        (b"has_more".to_vec(), Term::Bool(true)),
                    ]),
                ),
                (b"quality".to_vec(), quality_term("live_seek")),
                (
                    b"records".to_vec(),
                    Term::List(vec![Term::Map(vec![
                        (b"id".to_vec(), Term::text("flow-1")),
                        (b"state".to_vec(), Term::text("queued")),
                        (b"version".to_vec(), Term::Int(5)),
                    ])]),
                ),
                (b"usage".to_vec(), usage_term(2, 1)),
                (
                    b"version".to_vec(),
                    Term::text("ferric.flow.query.result/v1"),
                ),
            ]))),
            FlowCommand::ValueMget(read) => reply(Ok(Term::List(vec![
                Term::int(read.max_bytes),
                Term::List(read.refs.into_iter().map(Term::Bin).collect()),
            ]))),
            _ => reply(Ok(Term::text("OK"))),
        }
    }
}

fn negotiate(client: &mut Client, codecs: &[&str]) -> TestResult {
    let body = encode(&map(&[
        ("compact_flow_responses", Typed::Bool(true)),
        (
            "compact_response_codecs",
            Typed::List(codecs.iter().map(|name| bin(name)).collect()),
        ),
    ]))?;
    let (status, _) = reply(&client.call(STARTUP, 0, 0, &body)?.body)?;
    assert_eq!(status, 0);
    Ok(())
}

#[test]
fn compact_flow_query_result_encodes_records_count_and_falls_back_for_explain() -> TestResult {
    let running = serving_service(Arc::new(CompactService))?;
    let mut client = Client::connect(&running)?;
    negotiate(&mut client, &["flow_query_result_v1"])?;

    // Records page with cursor -> compact 0xA0, FLAG_CUSTOM_PAYLOAD set.
    let req = encode(&map(&[
        ("version", bin("FQL1")),
        (
            "query",
            bin(
                "FROM runs WHERE partition_key = 'p' ORDER BY updated_at_ms DESC LIMIT 10 RETURN RECORDS",
            ),
        ),
    ]))?;
    let frame = client.call(FLOW_QUERY, 1, 0, &req)?;
    assert_eq!(frame.flags & FLAG_CUSTOM_PAYLOAD, FLAG_CUSTOM_PAYLOAD);
    assert_eq!(frame.body.get(..4), Some(&[0x00, 0x00, 0xA0, 0x00][..]));
    // quality = [authoritative=0, current=0, complete=0, live_seek=3]
    assert_eq!(frame.body.get(4..8), Some(&[0, 0, 0, 3][..]));
    // response_bytes at payload_start (2) + 70 = 72..80 equals payload length (body.len() - 2)
    let payload_len = u64::try_from(frame.body.len() - 2)?;
    let recorded_len = u64::from_be_bytes(
        frame
            .body
            .get(72..80)
            .ok_or("missing response_bytes")?
            .try_into()?,
    );
    assert_eq!(recorded_len, payload_len);
    // Page starts at byte 2 + 1 + 1 + 4 + 11*8 = 96: has_more=1, cursor len=21
    assert_eq!(frame.body.get(96), Some(&1));
    let cursor_len = u32::from_be_bytes(
        frame
            .body
            .get(97..101)
            .ok_or("missing cursor len")?
            .try_into()?,
    );
    assert_eq!(cursor_len, 21);
    assert_eq!(
        frame.body.get(101..122),
        Some(b"fqc1_0123456789abcdef".as_slice())
    );
    // Record count = 1, bitmap has bits 0 (id), 2 (state), 3 (version) -> 0b1101 = 13.
    assert_eq!(frame.body.get(122..126), Some(&1_u32.to_be_bytes()[..]));
    assert_eq!(frame.body.get(126..130), Some(&13_u32.to_be_bytes()[..]));

    // Count result -> compact 0xA0 kind=1, FLAG_CUSTOM_PAYLOAD set.
    let count_req = encode(&map(&[
        ("version", bin("FQL1")),
        (
            "query",
            bin("FROM runs WHERE partition_key = 'p' RETURN COUNT"),
        ),
    ]))?;
    let count_frame = client.call(FLOW_QUERY, 1, 0, &count_req)?;
    assert_eq!(count_frame.flags & FLAG_CUSTOM_PAYLOAD, FLAG_CUSTOM_PAYLOAD);
    assert_eq!(
        count_frame.body.get(..8),
        Some(&[0x00, 0x00, 0xA0, 0x01, 0, 0, 0, 0][..])
    );
    assert_eq!(count_frame.body.len(), 2 + 94 + 8);
    let count_val = u64::from_be_bytes(
        count_frame
            .body
            .get(96..104)
            .ok_or("missing count value")?
            .try_into()?,
    );
    assert_eq!(count_val, 42);
    let count_resp_bytes = u64::from_be_bytes(
        count_frame
            .body
            .get(72..80)
            .ok_or("missing count response_bytes")?
            .try_into()?,
    );
    assert_eq!(count_resp_bytes, 102);

    // EXPLAIN -> falls back cleanly to standard typed Term with flags = 0.
    let explain_req = encode(&map(&[
        ("version", bin("FQL1")),
        (
            "query",
            bin("EXPLAIN FROM runs WHERE partition_key = 'p' RETURN COUNT"),
        ),
    ]))?;
    let explain_frame = client.call(FLOW_QUERY, 1, 0, &explain_req)?;
    assert_eq!(explain_frame.flags & FLAG_CUSTOM_PAYLOAD, 0);
    let (status, val) = reply(&explain_frame.body)?;
    assert_eq!(status, 0);
    assert_eq!(
        val,
        map(&[
            ("status", bin("planned")),
            ("version", bin("ferric.flow.explain/v1")),
        ])
    );
    Ok(())
}

#[test]
fn compact_flow_record_encodes_hits_with_inline_extensions_and_typed_nil_for_misses() -> TestResult
{
    let running = serving_service(Arc::new(CompactService))?;
    let mut client = Client::connect(&running)?;
    negotiate(&mut client, &["flow_record_v1"])?;

    let req = encode(&map(&[("id", bin("f-hit"))]))?;
    let frame = client.call(FLOW_GET, 1, 0, &req)?;
    assert_eq!(frame.flags & FLAG_CUSTOM_PAYLOAD, FLAG_CUSTOM_PAYLOAD);
    // [status: 0, 0], [tag: 0x84], [count: 6]
    assert_eq!(
        frame.body.get(..7),
        Some(&[0x00, 0x00, 0x84, 0, 0, 0, 6][..])
    );
    // First entry: id = 1, value = Typed::Bin("f-hit") -> [0x01, 0x04, 0, 0, 0, 5, b"f-hit"]
    assert_eq!(
        frame.body.get(7..18),
        Some(&[1, 0x04, 0, 0, 0, 5, b'f', b'-', b'h', b'i', b't'][..])
    );
    // Last entry is inline extension key `state_meta` (field_id = 0, len = 10, b"state_meta").
    assert!(frame.body.windows(15).any(|w| w
        == [
            0, 0, 0, 0, 10, b's', b't', b'a', b't', b'e', b'_', b'm', b'e', b't', b'a'
        ]));

    // Missing Flow -> Term::Nil encoded as standard typed reply with flags = 0.
    let miss_req = encode(&map(&[("id", bin("missing"))]))?;
    let miss_frame = client.call(FLOW_GET, 1, 0, &miss_req)?;
    assert_eq!(miss_frame.flags & FLAG_CUSTOM_PAYLOAD, 0);
    let (status, val) = reply(&miss_frame.body)?;
    assert_eq!((status, val), (0, Typed::Nil));
    Ok(())
}

#[test]
fn compact_value_mget_request_decodes_directly_over_tcp() -> TestResult {
    let running = serving_service(Arc::new(CompactService))?;
    let mut client = Client::connect(&running)?;

    let mut body = vec![0x9D];
    body.extend_from_slice(&512_i64.to_be_bytes());
    body.extend_from_slice(&2_u32.to_be_bytes());
    body.extend_from_slice(&2_u32.to_be_bytes());
    body.extend_from_slice(b"r1");
    body.extend_from_slice(&2_u32.to_be_bytes());
    body.extend_from_slice(b"r2");

    let frame = client.call(VALUE_MGET, 1, FLAG_CUSTOM_PAYLOAD, &body)?;
    let (status, val) = reply(&frame.body)?;
    assert_eq!(
        (status, val),
        (
            0,
            Typed::List(vec![
                Typed::Int(512),
                Typed::List(vec![bin("r1"), bin("r2")]),
            ])
        )
    );
    Ok(())
}

#[test]
fn compact_value_mget_refuses_a_negative_limit_as_the_typed_request_does() -> TestResult {
    let running = serving_service(Arc::new(CompactService))?;
    let mut client = Client::connect(&running)?;
    let mut body = vec![0x9D];
    body.extend_from_slice(&(-1_i64).to_be_bytes());
    body.extend_from_slice(&1_u32.to_be_bytes());
    body.extend_from_slice(&2_u32.to_be_bytes());
    body.extend_from_slice(b"r1");
    let compact = client.call(VALUE_MGET, 1, FLAG_CUSTOM_PAYLOAD, &body)?;
    let typed_body = encode(&map(&[
        ("refs", Typed::List(vec![bin("r1")])),
        ("max_bytes", Typed::Int(-1)),
    ]))?;
    let typed = client.call(VALUE_MGET, 2, 0, &typed_body)?;
    assert_eq!(compact.body, typed.body);
    assert_ne!(reply(&typed.body)?.0, 0);
    Ok(())
}

#[test]
fn listed_codecs_activate_even_when_compact_flow_responses_is_false() -> TestResult {
    let running = serving_service(Arc::new(CompactService))?;
    let mut client = Client::connect(&running)?;
    let offer = encode(&map(&[
        ("compact_flow_responses", Typed::Bool(false)),
        (
            "compact_response_codecs",
            Typed::List(vec![
                bin("flow_claim_jobs_v1"),
                bin("flow_query_result_v1"),
                bin("flow_record_v1"),
                bin("ok_list_v1"),
            ]),
        ),
    ]))?;
    let (status, _) = reply(&client.call(STARTUP, 0, 0, &offer)?.body)?;
    assert_eq!(status, 0);

    let q_req = encode(&map(&[
        ("version", bin("FQL1")),
        (
            "query",
            bin("FROM runs WHERE partition_key = 'p' RETURN COUNT"),
        ),
    ]))?;
    let q_frame = client.call(FLOW_QUERY, 1, 0, &q_req)?;
    assert_eq!(q_frame.flags & FLAG_CUSTOM_PAYLOAD, FLAG_CUSTOM_PAYLOAD);
    assert_eq!(q_frame.body.get(..4), Some(&[0x00, 0x00, 0xA0, 0x01][..]));

    let g_req = encode(&map(&[("id", bin("f-hit"))]))?;
    let g_frame = client.call(FLOW_GET, 1, 0, &g_req)?;
    assert_eq!(g_frame.flags & FLAG_CUSTOM_PAYLOAD, FLAG_CUSTOM_PAYLOAD);
    assert_eq!(g_frame.body.get(..3), Some(&[0x00, 0x00, 0x84][..]));

    let cm_req = encode(&map(&[
        ("type", bin("orders")),
        ("state", bin("queued")),
        ("independent", Typed::Bool(true)),
        (
            "items",
            Typed::List(vec![
                Typed::List(vec![bin("a"), bin("p"), Typed::Nil]),
                Typed::List(vec![bin("b"), bin("p"), Typed::Nil]),
            ]),
        ),
    ]))?;
    let cm_frame = client.call(0x020F, 1, 0, &cm_req)?;
    assert_eq!(cm_frame.flags & FLAG_CUSTOM_PAYLOAD, FLAG_CUSTOM_PAYLOAD);
    assert_eq!(
        cm_frame.body,
        vec![0x00, 0x00, 0x81, 0x00, 0x00, 0x00, 0x02]
    );
    Ok(())
}
