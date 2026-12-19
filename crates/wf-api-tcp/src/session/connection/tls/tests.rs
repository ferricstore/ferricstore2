use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName};
use rustls::{ClientConfig, RootCertStore};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex};
use tokio_rustls::TlsConnector;
use wf_application::authorization::{AccessService, Session};
use wf_application::commands::flow::{FlowCommand, FlowService, Term};
use wf_application::commands::queue::{
    Cancellation, ClaimFlows, ClaimedFlow, CompleteFlow, CreateFlows, ItemOutcome, QueueService,
    Reply,
};

use crate::frame::Opcode;

use super::super::super::auth::Limiter;
use super::super::super::budget::Node;
use super::super::super::dispatch::Context;
use super::super::super::stop::Stop;
use super::super::super::watchers::Watching;
use super::super::super::{ClientRules, Connections, InFlight, ServerInfo, Tls};
use super::run_tls;

mod admit;
mod idle;
mod no_reply;
mod plain;
mod quiet;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

struct EchoService;

impl QueueService for EchoService {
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

impl FlowService for EchoService {
    fn execute(&self, _: FlowCommand, reply: Reply<Term>) {
        reply(Ok(Term::Nil));
    }
}

impl AccessService for EchoService {}

fn fixture(name: &str) -> TestResult<PathBuf> {
    Ok(PathBuf::from(std::env::var("CARGO_MANIFEST_DIR")?)
        .join("tests/session/fixtures/tls")
        .join(name))
}

fn tls_pair() -> TestResult<(Tls, TlsConnector)> {
    let server = Tls::from_files(&fixture("server.crt")?, &fixture("server.key")?, None)?;
    let mut roots = RootCertStore::empty();
    for cert in CertificateDer::pem_file_iter(fixture("ca.crt")?)? {
        roots.add(cert?)?;
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let client_cfg = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok((server, TlsConnector::from(Arc::new(client_cfg))))
}

fn make_context(in_flight: InFlight, connections: Connections) -> Context {
    make_context_with(Arc::new(EchoService), in_flight, connections)
}

fn make_context_with(
    service: Arc<dyn super::super::super::NodeService>,
    in_flight: InFlight,
    connections: Connections,
) -> Context {
    Context {
        service,
        info: Arc::new(ServerInfo {
            node: "tls-test".into(),
            host: "127.0.0.1".into(),
            port: 0,
            shard_count: 1,
            client_clock: false,
            in_flight,
            members: BTreeMap::new(),
            connections,
            health: false,
            tls_port: Some(1),
            clients: ClientRules::default(),
        }),
        client_id: 1,
        closed: Cancellation::new(),
        node: Node::new(&connections),
        session: Session::default(),
        peer: IpAddr::V4(Ipv4Addr::LOCALHOST),
        limiter: Arc::new(Limiter::default()),
        stop: Stop::never(),
        subscriptions: None,
        watching: Watching::new(Arc::default()),
        _place: None,
    }
}

fn ping_frame(id: u64, msg: &[u8]) -> TestResult<Vec<u8>> {
    // Map { "message": Bin(msg) }
    let mut body = vec![6, 0, 0, 0, 1, 0, 0, 0, 7];
    body.extend_from_slice(b"message");
    body.push(4);
    body.extend_from_slice(&u32::try_from(msg.len())?.to_be_bytes());
    body.extend_from_slice(msg);
    let mut frame = Vec::with_capacity(24_usize.saturating_add(body.len()));
    frame.extend_from_slice(b"FSNP\x01\x00");
    frame.extend_from_slice(&0_u32.to_be_bytes());
    frame.extend_from_slice(&Opcode::Ping.code().to_be_bytes());
    frame.extend_from_slice(&id.to_be_bytes());
    frame.extend_from_slice(&u32::try_from(body.len())?.to_be_bytes());
    frame.extend_from_slice(&body);
    Ok(frame)
}

async fn read_reply<R: AsyncReadExt + Unpin>(reader: &mut R) -> TestResult<(u64, Vec<u8>)> {
    let mut hdr = [0_u8; 24];
    reader.read_exact(&mut hdr).await?;
    let id = u64::from_be_bytes(hdr.get(12..20).ok_or("short id")?.try_into()?);
    let len = usize::try_from(u32::from_be_bytes(
        hdr.get(20..24).ok_or("short len")?.try_into()?,
    ))?;
    let mut body = vec![0_u8; len];
    reader.read_exact(&mut body).await?;
    Ok((id, body))
}

async fn connect_duplex(
    cap: usize,
    in_flight: InFlight,
    connections: Connections,
) -> TestResult<(
    tokio_rustls::client::TlsStream<DuplexStream>,
    tokio::task::JoinHandle<()>,
)> {
    let (tls, connector) = tls_pair()?;
    let (client_io, server_io) = duplex(cap);
    let srv_handle = tokio::spawn(async move {
        if let Ok(stream) = tls.acceptor().accept(server_io).await {
            run_tls(stream, make_context(in_flight, connections), None).await;
        }
    });
    let client = connector
        .connect(ServerName::try_from("localhost")?, client_io)
        .await?;
    Ok((client, srv_handle))
}

#[test]
fn tls_backpressure_flushes_pending_ciphertext_over_small_duplex() -> TestResult {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;
    rt.block_on(async {
        // 4 KiB duplex guarantees TcpStream/Duplex poll_write hits WouldBlock
        // mid-reply while ciphertext sits in rustls's sendable_tls buffer.
        let (client, server) =
            connect_duplex(4 * 1024, InFlight::default(), Connections::default()).await?;
        let (mut cr, mut cw) = tokio::io::split(client);
        let msg = vec![b'z'; 24 * 1024];
        let frame = ping_frame(42, &msg)?;
        let writer = tokio::spawn(async move {
            cw.write_all(&frame).await?;
            cw.flush().await?;
            Ok::<_, std::io::Error>(cw)
        });
        // Give the server time to encrypt the reply and stall on the 4 KiB duplex.
        tokio::time::sleep(Duration::from_millis(30)).await;
        let (id, body) = tokio::time::timeout(Duration::from_secs(2), read_reply(&mut cr))
            .await
            .map_err(|_| "TLS reply stalled in sendable_tls without poll_flush")??;
        assert_eq!(id, 42);
        assert!(body.len() > 24 * 1024);
        let cw = writer.await??;
        drop((cr, cw));
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .map_err(|_| "run_tls did not exit")??;
        Ok(())
    })
}

#[test]
fn tls_in_flight_backpressure_and_large_body_drain_without_deadlock() -> TestResult {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;
    rt.block_on(async {
        let in_flight = InFlight {
            requests: 1,
            ..InFlight::default()
        };
        let (client, server) = connect_duplex(16 * 1024, in_flight, Connections::default()).await?;
        let (mut cr, mut cw) = tokio::io::split(client);
        // 4 pipelined frames with in_flight.requests == 1, including one > 64 KiB scratch body.
        let frames = [
            ping_frame(1, b"a")?,
            ping_frame(2, &vec![b'b'; 80 * 1024])?,
            ping_frame(3, b"c")?,
            ping_frame(4, b"d")?,
        ];
        let writer = tokio::spawn(async move {
            for f in frames {
                cw.write_all(&f).await?;
            }
            cw.flush().await?;
            Ok::<_, std::io::Error>(cw)
        });
        for expected in 1_u64..=4 {
            let (id, body) = tokio::time::timeout(Duration::from_secs(3), read_reply(&mut cr))
                .await
                .map_err(|_| "in-flight backpressure deadlocked run_tls")??;
            assert_eq!(id, expected);
            if expected == 2 {
                assert!(body.len() > 80 * 1024);
            }
        }
        let cw = writer.await??;
        drop((cr, cw));
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .map_err(|_| "run_tls did not exit")??;
        Ok(())
    })
}

#[test]
fn tls_slow_client_closes_after_send_timeout() -> TestResult {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;
    rt.block_on(async {
        let connections = Connections {
            send_timeout: Duration::from_millis(60),
            ..Connections::default()
        };
        let (mut client, server) =
            connect_duplex(4 * 1024, InFlight::default(), connections).await?;
        let frame = ping_frame(9, &vec![b'q'; 24 * 1024])?;
        client.write_all(&frame).await?;
        client.flush().await?;
        // Never read: server must close after send_timeout.
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .map_err(|_| "run_tls did not close slow client after send_timeout")??;
        Ok(())
    })
}

struct ReorderService {
    replies: Mutex<Vec<Reply<Term>>>,
}

impl QueueService for ReorderService {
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

impl FlowService for ReorderService {
    fn execute(&self, _: FlowCommand, reply: Reply<Term>) {
        if let Ok(mut slots) = self.replies.lock() {
            slots.push(reply);
        }
    }
}

impl AccessService for ReorderService {}

fn flow_get_frame(id: u64, flow_id: &[u8]) -> TestResult<Vec<u8>> {
    // Map { "id": Bin(flow_id) }
    let mut body = vec![6, 0, 0, 0, 1, 0, 0, 0, 2, b'i', b'd', 4];
    body.extend_from_slice(&u32::try_from(flow_id.len())?.to_be_bytes());
    body.extend_from_slice(flow_id);
    let mut frame = Vec::with_capacity(24_usize.saturating_add(body.len()));
    frame.extend_from_slice(b"FSNP\x01\x00");
    frame.extend_from_slice(&0_u32.to_be_bytes());
    frame.extend_from_slice(&0x0202_u16.to_be_bytes());
    frame.extend_from_slice(&id.to_be_bytes());
    frame.extend_from_slice(&u32::try_from(body.len())?.to_be_bytes());
    frame.extend_from_slice(&body);
    Ok(frame)
}

#[test]
fn tls_out_of_order_replies_wake_without_idle_timer_stall() -> TestResult {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()?;
    rt.block_on(async {
        let service = Arc::new(ReorderService {
            replies: Mutex::new(Vec::new()),
        });
        let (tls, connector) = tls_pair()?;
        let (client_io, server_io) = duplex(16 * 1024);
        let srv_service = Arc::clone(&service);
        let server = tokio::spawn(async move {
            if let Ok(stream) = tls.acceptor().accept(server_io).await {
                let ctx =
                    make_context_with(srv_service, InFlight::default(), Connections::default());
                run_tls(stream, ctx, None).await;
            }
        });
        let mut client = connector
            .connect(ServerName::try_from("localhost")?, client_io)
            .await?;

        let mut reqs = flow_get_frame(10, b"first")?;
        reqs.extend_from_slice(&flow_get_frame(11, b"second")?);
        client.write_all(&reqs).await?;
        client.flush().await?;

        // Let the server dispatch both frames and park waiting for replies.
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        let (first_reply, second_reply) = {
            let mut slots = service.replies.lock().map_err(|_| "poisoned")?;
            assert_eq!(slots.len(), 2, "both FLOW.GETs should be dispatched");
            let second = slots.pop().ok_or("missing second")?;
            let first = slots.pop().ok_or("missing first")?;
            (first, second)
        };

        // Deliver reply #11 asynchronously first so TlsOut buffers it in lanes.
        second_reply(Ok(Term::text("second")));
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }

        // Now deliver reply #10; TlsOut MUST wake immediately without waiting
        // for the idle shrink timer.
        let before = tokio::time::Instant::now();
        first_reply(Ok(Term::text("first")));

        let (id1, _) = tokio::time::timeout(Duration::from_secs(1), read_reply(&mut client))
            .await
            .map_err(|_| "first reply timed out")??;
        let (id2, _) = tokio::time::timeout(Duration::from_secs(1), read_reply(&mut client))
            .await
            .map_err(|_| "second reply timed out")??;
        let elapsed = before.elapsed();
        assert_eq!((id1, id2), (10, 11));
        assert_eq!(
            elapsed,
            Duration::ZERO,
            "out-of-order reply lost wakeup and waited {elapsed:?} for idle timer"
        );
        drop(client);
        tokio::time::timeout(Duration::from_secs(1), server)
            .await
            .map_err(|_| "run_tls did not exit")??;
        Ok(())
    })
}
