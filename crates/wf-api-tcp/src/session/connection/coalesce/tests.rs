use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};
use wf_application::authorization::{AccessService, Session};
use wf_application::commands::flow::get::GetFlow;
use wf_application::commands::flow::history::HistoryQuery;
use wf_application::commands::flow::query::Query;
use wf_application::commands::flow::query::eval::EncodedQuery;
use wf_application::commands::flow::{
    EncodedGetReply, EncodedHistoryReply, EncodedQueryReply, FlowCommand, FlowService, Term,
};
use wf_application::commands::queue::{
    Cancellation, ClaimFlows, ClaimedFlow, CompleteFlow, CreateFlows, ItemOutcome, QueueService,
    Reply,
};

use crate::codec::Value;
use crate::frame::Opcode;
use crate::session::auth::Limiter;
use crate::session::budget::Node;
use crate::session::connection::tls::run_stream;
use crate::session::dispatch::Context;
use crate::session::stop::Stop;
use crate::session::watchers::Watching;
use crate::session::{ClientRules, Connections, InFlight, ServerInfo};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

#[derive(Default)]
struct Counters {
    get_batches: AtomicUsize,
    get_items: AtomicUsize,
    history_batches: AtomicUsize,
    history_items: AtomicUsize,
    query_batches: AtomicUsize,
    query_items: AtomicUsize,
    flow_batches: AtomicUsize,
    flow_items: AtomicUsize,
}

struct CountingService {
    counts: Arc<Counters>,
}

impl QueueService for CountingService {
    fn create(&self, _: CreateFlows, reply: Reply<Vec<ItemOutcome>>) {
        reply(Ok(Vec::new()));
    }

    fn claim(&self, _: ClaimFlows, reply: Reply<Vec<ClaimedFlow>>) {
        reply(Ok(Vec::new()));
    }

    fn complete(&self, _: Vec<CompleteFlow>, reply: Reply<Vec<ItemOutcome>>) {
        reply(Ok(Vec::new()));
    }
}

impl FlowService for CountingService {
    fn execute(&self, _: FlowCommand, reply: Reply<Term>) {
        reply(Ok(Term::text("OK")));
    }

    fn execute_batch(&self, commands: Vec<(FlowCommand, Reply<Term>)>) {
        self.counts.flow_batches.fetch_add(1, Ordering::Relaxed);
        self.counts
            .flow_items
            .fetch_add(commands.len(), Ordering::Relaxed);
        for (_, reply) in commands {
            reply(Ok(Term::text("OK")));
        }
    }

    fn get_encoded_batch(&self, gets: Vec<(GetFlow, EncodedGetReply)>) {
        self.counts.get_batches.fetch_add(1, Ordering::Relaxed);
        self.counts
            .get_items
            .fetch_add(gets.len(), Ordering::Relaxed);
        for (_, reply) in gets {
            reply(Ok(None));
        }
    }

    fn history_encoded_batch(&self, histories: Vec<(HistoryQuery, EncodedHistoryReply)>) {
        self.counts.history_batches.fetch_add(1, Ordering::Relaxed);
        self.counts
            .history_items
            .fetch_add(histories.len(), Ordering::Relaxed);
        for (_, reply) in histories {
            reply(Ok(Arc::from([5_u8, 0, 0, 0, 0].as_slice())));
        }
    }

    fn query_encoded_batch(&self, queries: Vec<(Box<Query>, bool, EncodedQueryReply)>) {
        self.counts.query_batches.fetch_add(1, Ordering::Relaxed);
        self.counts
            .query_items
            .fetch_add(queries.len(), Ordering::Relaxed);
        for (_, _, reply) in queries {
            reply(Ok(EncodedQuery {
                compact: false,
                bytes: Arc::from([0_u8].as_slice()),
            }));
        }
    }
}

impl AccessService for CountingService {}

fn make_context(counts: Arc<Counters>) -> Context {
    let guards = Connections::default();
    Context {
        service: Arc::new(CountingService { counts }),
        info: Arc::new(ServerInfo {
            node: "test".into(),
            host: "127.0.0.1".into(),
            port: 0,
            shard_count: 1,
            client_clock: false,
            in_flight: InFlight::default(),
            members: BTreeMap::new(),
            connections: guards,
            health: false,
            tls_port: None,
            clients: ClientRules::default(),
        }),
        client_id: 1,
        closed: Cancellation::new(),
        node: Node::new(&guards),
        session: Session::default(),
        peer: IpAddr::V4(Ipv4Addr::LOCALHOST),
        limiter: Arc::new(Limiter::default()),
        stop: Stop::never(),
        subscriptions: None,
        watching: Watching::new(Arc::default()),
        _place: None,
    }
}

fn push_frame(out: &mut Vec<u8>, opcode: Opcode, id: u64, body: &[u8]) -> TestResult {
    out.extend_from_slice(b"FSNP");
    out.extend_from_slice(&[0x01, 0]);
    out.extend_from_slice(&0_u32.to_be_bytes());
    out.extend_from_slice(&opcode.code().to_be_bytes());
    out.extend_from_slice(&id.to_be_bytes());
    out.extend_from_slice(&u32::try_from(body.len())?.to_be_bytes());
    out.extend_from_slice(body);
    Ok(())
}

fn encode_map(entries: Vec<(&str, Value)>) -> TestResult<Vec<u8>> {
    let map = Value::Map(
        entries
            .into_iter()
            .map(|(k, v)| (k.as_bytes().to_vec(), v))
            .collect(),
    );
    let mut out = Vec::new();
    map.encode(&mut out).map_err(|_| "encode map failed")?;
    Ok(out)
}

async fn read_reply(client: &mut tokio::io::DuplexStream) -> TestResult<(u64, Vec<u8>)> {
    let mut hdr = [0_u8; 24];
    client.read_exact(&mut hdr).await?;
    let got_id = u64::from_be_bytes(hdr.get(12..20).ok_or("short id")?.try_into()?);
    let len = usize::try_from(u32::from_be_bytes(
        hdr.get(20..24).ok_or("short len")?.try_into()?,
    ))?;
    let mut body = vec![0_u8; len];
    client.read_exact(&mut body).await?;
    Ok((got_id, body))
}

#[test]
fn pipelined_flow_gets_coalesce_into_get_encoded_batch() -> TestResult {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;
    rt.block_on(async {
        let counts = Arc::new(Counters::default());
        let (mut client, server) = duplex(64 * 1024);
        let conn = tokio::spawn(run_stream(server, make_context(Arc::clone(&counts)), None));

        let mut burst = Vec::new();
        for i in 1_u64..=4 {
            let body = encode_map(vec![("id", Value::Bin(format!("f{i}").into_bytes()))])?;
            push_frame(&mut burst, Opcode::Flow("FLOW.GET"), i, &body)?;
        }
        client.write_all(&burst).await?;
        for expected_id in 1_u64..=4 {
            let (got_id, body) = read_reply(&mut client).await?;
            assert_eq!(got_id, expected_id);
            assert_eq!(body, [0, 0, 0]);
        }
        drop(client);
        tokio::time::timeout(Duration::from_secs(2), conn)
            .await
            .map_err(|_| "connection did not exit")??;
        assert_eq!(counts.get_batches.load(Ordering::Relaxed), 1);
        assert_eq!(counts.get_items.load(Ordering::Relaxed), 4);
        Ok(())
    })
}

#[test]
fn pipelined_flow_creates_and_queries_coalesce_into_batches() -> TestResult {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;
    rt.block_on(async {
        let counts = Arc::new(Counters::default());
        let (mut client, server) = duplex(64 * 1024);
        let conn = tokio::spawn(run_stream(server, make_context(Arc::clone(&counts)), None));

        let mut burst = Vec::new();
        for i in 1_u64..=3 {
            let body = encode_map(vec![
                ("id", Value::Bin(format!("c{i}").into_bytes())),
                ("type", Value::Bin(b"jobs".to_vec())),
            ])?;
            push_frame(&mut burst, Opcode::Flow("FLOW.CREATE"), i, &body)?;
        }
        for i in 4_u64..=5 {
            let body = encode_map(vec![
                ("version", Value::Bin(b"FQL1".to_vec())),
                (
                    "query",
                    Value::Bin(b"FROM runs WHERE partition_key = 'p' RETURN COUNT".to_vec()),
                ),
            ])?;
            push_frame(&mut burst, Opcode::Flow("FLOW.QUERY"), i, &body)?;
        }
        client.write_all(&burst).await?;
        for expected_id in 1_u64..=5 {
            let (got_id, _) = read_reply(&mut client).await?;
            assert_eq!(got_id, expected_id);
        }
        drop(client);
        tokio::time::timeout(Duration::from_secs(2), conn)
            .await
            .map_err(|_| "connection did not exit")??;
        assert_eq!(counts.flow_batches.load(Ordering::Relaxed), 1);
        assert_eq!(counts.flow_items.load(Ordering::Relaxed), 3);
        assert_eq!(counts.query_batches.load(Ordering::Relaxed), 1);
        assert_eq!(counts.query_items.load(Ordering::Relaxed), 2);
        Ok(())
    })
}

#[test]
fn pipeline_flow_queries_route_through_query_encoded_batch() -> TestResult {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;
    rt.block_on(async {
        let counts = Arc::new(Counters::default());
        let (mut client, server) = duplex(64 * 1024);
        let conn = tokio::spawn(run_stream(server, make_context(Arc::clone(&counts)), None));

        let query_item = |req_id: i64| -> Value {
            let inner = Value::Map(vec![
                (b"version".to_vec(), Value::Bin(b"FQL1".to_vec())),
                (
                    b"query".to_vec(),
                    Value::Bin(b"FROM runs WHERE partition_key = 'p' RETURN COUNT".to_vec()),
                ),
            ]);
            Value::Map(vec![
                (b"lane_id".to_vec(), Value::Int(0)),
                (
                    b"opcode".to_vec(),
                    Value::Int(i64::from(Opcode::Flow("FLOW.QUERY").code())),
                ),
                (b"request_id".to_vec(), Value::Int(req_id)),
                (b"body".to_vec(), inner),
            ])
        };
        let body = encode_map(vec![
            (
                "commands",
                Value::Arr(vec![query_item(1), query_item(2), query_item(3)]),
            ),
            ("result_format", Value::Bin(b"pairs".to_vec())),
        ])?;
        let mut frame = Vec::new();
        push_frame(&mut frame, Opcode::Pipeline, 99, &body)?;
        client.write_all(&frame).await?;
        let (got_id, _) = read_reply(&mut client).await?;
        assert_eq!(got_id, 99);
        drop(client);
        tokio::time::timeout(Duration::from_secs(2), conn)
            .await
            .map_err(|_| "connection did not exit")??;
        assert_eq!(counts.query_batches.load(Ordering::Relaxed), 1);
        assert_eq!(counts.query_items.load(Ordering::Relaxed), 3);
        Ok(())
    })
}

#[test]
fn pipelined_and_pipeline_flow_histories_coalesce_into_history_encoded_batch() -> TestResult {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;
    rt.block_on(async {
        let counts = Arc::new(Counters::default());
        let (mut client, server) = duplex(64 * 1024);
        let conn = tokio::spawn(run_stream(server, make_context(Arc::clone(&counts)), None));

        let mut burst = Vec::new();
        for i in 1_u64..=3 {
            let body = encode_map(vec![("id", Value::Bin(format!("h{i}").into_bytes()))])?;
            push_frame(&mut burst, Opcode::Flow("FLOW.HISTORY"), i, &body)?;
        }
        let hist_item = |req_id: i64| -> Value {
            let inner = Value::Map(vec![(b"id".to_vec(), Value::Bin(b"h-pipe".to_vec()))]);
            Value::Map(vec![
                (b"lane_id".to_vec(), Value::Int(0)),
                (
                    b"opcode".to_vec(),
                    Value::Int(i64::from(Opcode::Flow("FLOW.HISTORY").code())),
                ),
                (b"request_id".to_vec(), Value::Int(req_id)),
                (b"body".to_vec(), inner),
            ])
        };
        let pipe_body = encode_map(vec![
            ("commands", Value::Arr(vec![hist_item(10), hist_item(11)])),
            ("result_format", Value::Bin(b"pairs".to_vec())),
        ])?;
        push_frame(&mut burst, Opcode::Pipeline, 4, &pipe_body)?;
        client.write_all(&burst).await?;
        for expected_id in 1_u64..=4 {
            let (got_id, _) = read_reply(&mut client).await?;
            assert_eq!(got_id, expected_id);
        }
        drop(client);
        tokio::time::timeout(Duration::from_secs(2), conn)
            .await
            .map_err(|_| "connection did not exit")??;
        assert_eq!(counts.history_batches.load(Ordering::Relaxed), 2);
        assert_eq!(counts.history_items.load(Ordering::Relaxed), 5);
        Ok(())
    })
}
