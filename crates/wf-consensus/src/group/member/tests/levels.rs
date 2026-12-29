//! What a member learns of the format levels its group's members read
//! (ADR-047).

use std::collections::BTreeMap;
use std::net::{SocketAddr, TcpListener};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::runtime::Runtime;
use tokio::sync::Notify;
use wf_ports::consensus::log::{ConsensusLog, SnapshotStore};
use wf_storage::log::{EntryLog, GroupLogLimits};
use wf_storage::snapshot::files::group::GroupSnapshots;

use super::super::super::MAX_FRAME_BYTES;
use super::super::super::level::{NEWEST, OLDEST, Reads};
use super::super::super::testing::{Machine, Root, TestResult, runtime};
use super::super::super::wire::{Request, Response, decode_request, encode_response};
use super::super::{ELECTION_TIMEOUT, Member, MemberConfig};

/// Reads one request from `stream` and answers it with `response`.
async fn answer(stream: &mut TcpStream, response: &[u8]) -> std::io::Result<()> {
    let length = usize::try_from(stream.read_u32().await?).map_err(std::io::Error::other)?;
    stream.read_exact(&mut vec![0; length]).await?;
    let size = u32::try_from(response.len()).map_err(std::io::Error::other)?;
    stream.write_u32(size).await?;
    stream.write_all(response).await
}

/// Answers every request `stream` brings with `response`.
async fn serve(mut stream: TcpStream, response: Vec<u8>) {
    while answer(&mut stream, &response).await.is_ok() {}
}

/// A member on `runtime`, at an address of its own, that answers every
/// request with `response`; its address. Each connection has a task of its
/// own, so one kept open for votes does not hold up a question.
fn answering(runtime: &Runtime, response: &Response) -> TestResult<String> {
    let listener = runtime.block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))?;
    let address = listener.local_addr()?.to_string();
    let response = encode_response(response)?;
    runtime.spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(serve(stream, response.clone()));
        }
    });
    Ok(address)
}

/// An address nothing listens at.
fn nobody() -> TestResult<SocketAddr> {
    Ok(TcpListener::bind("127.0.0.1:0")?.local_addr()?)
}

/// A member of this release reads its newest level, and one of a newer
/// release what it says; one that refuses the question, as a release from
/// before the gate refuses a kind it does not know, reads the oldest alone;
/// one that does not answer is unknown, so nothing is raised over its head.
#[test]
fn each_member_says_the_newest_level_it_reads() -> TestResult {
    let root = Root::new();
    let runtime = runtime()?;
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let refusal = Response::Failed("malformed peer message".to_owned());
    let peers = BTreeMap::from([
        (1, listener.local_addr()?.to_string()),
        (2, answering(&runtime, &refusal)?),
        (3, nobody()?.to_string()),
        (4, answering(&runtime, &Response::Level(7))?),
    ]);
    let member = start_member(&root, &runtime, listener, peers)?;
    let (answered, answers) = mpsc::channel();
    member.levels(Box::new(move |levels| {
        let _sent = answered.send(levels);
    }));
    let levels = answers.recv_timeout(Duration::from_secs(20))?;
    member.shutdown();
    assert_eq!(
        levels,
        BTreeMap::from([
            (1, Reads::Upto(NEWEST)),
            (2, Reads::Upto(OLDEST)),
            (3, Reads::Unknown),
            (4, Reads::Upto(7)),
        ])
    );
    Ok(())
}

/// Starts member 1 on `runtime` over `peers`, bound to `listener`.
fn start_member(
    root: &Root,
    runtime: &Runtime,
    listener: TcpListener,
    peers: BTreeMap<u64, String>,
) -> TestResult<Member> {
    let store = Arc::new(GroupSnapshots::open(&root.path().join("snapshots"))?);
    let log = Arc::new(EntryLog::open(
        &root.path().join("log"),
        GroupLogLimits::default(),
    )?);
    let config = MemberConfig {
        id: 1,
        peers,
        voter: true,
        listener,
        snapshot_every: 0,
        keep_logs: 10,
        max_frame_bytes: MAX_FRAME_BYTES,
        election_timeout: ELECTION_TIMEOUT,
        reserves: Arc::new(wf_ports::consensus::reserves::Ample),
    };
    let stores: (Arc<dyn ConsensusLog>, Arc<dyn SnapshotStore>) = (log, store);
    let (member, _proposer) = Member::start(runtime.handle(), config, stores, Arc::new(Machine))?;
    Ok(member)
}

/// Only `"malformed peer message"` indicates an older release that predates
/// `Request::Level`; other refusals (such as wrong group or wrong member) and
/// invalid levels below `OLDEST` must be treated as unknown.
#[test]
fn non_malformed_failures_and_zero_level_are_unknown() -> TestResult {
    let root = Root::new();
    let runtime = runtime()?;
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let peers = BTreeMap::from([
        (1, listener.local_addr()?.to_string()),
        (
            2,
            answering(&runtime, &Response::Failed("wrong group".to_owned()))?,
        ),
        (
            3,
            answering(&runtime, &Response::Failed("wrong member".to_owned()))?,
        ),
        (4, answering(&runtime, &Response::Level(0))?),
        (
            5,
            answering(
                &runtime,
                &Response::Failed("malformed peer message".to_owned()),
            )?,
        ),
    ]);
    let member = start_member(&root, &runtime, listener, peers)?;
    let (answered, answers) = mpsc::channel();
    member.levels(Box::new(move |levels| {
        let _sent = answered.send(levels);
    }));
    let levels = answers.recv_timeout(Duration::from_secs(20))?;
    member.shutdown();
    assert_eq!(
        levels,
        BTreeMap::from([
            (1, Reads::Upto(NEWEST)),
            (2, Reads::Unknown),
            (3, Reads::Unknown),
            (4, Reads::Unknown),
            (5, Reads::Upto(OLDEST)),
        ])
    );
    Ok(())
}

/// Serves one connection for [`gated_level_peer`], counting and gating only
/// `Request::Level` probes so background Raft/status traffic is unaffected.
async fn serve_gated_level(
    mut stream: TcpStream,
    level_reply: Vec<u8>,
    other_reply: Vec<u8>,
    hits: Arc<AtomicUsize>,
    arrived: mpsc::Sender<()>,
    release: Arc<Notify>,
) {
    loop {
        let Ok(length) = stream.read_u32().await else {
            return;
        };
        let Ok(length) = usize::try_from(length) else {
            return;
        };
        let mut body = vec![0; length];
        if stream.read_exact(&mut body).await.is_err() {
            return;
        }
        let reply = if matches!(decode_request(&body), Ok((_, Request::Level))) {
            hits.fetch_add(1, Ordering::SeqCst);
            let _sent = arrived.send(());
            release.notified().await;
            &level_reply
        } else {
            &other_reply
        };
        let Ok(size) = u32::try_from(reply.len()) else {
            return;
        };
        if stream.write_u32(size).await.is_err() || stream.write_all(reply).await.is_err() {
            return;
        }
    }
}

/// A mock peer that counts `Request::Level` probes and holds each one until
/// `release` is notified.
struct GatedPeer {
    address: String,
    hits: Arc<AtomicUsize>,
    arrived: mpsc::Receiver<()>,
    release: Arc<Notify>,
}

fn gated_level_peer(runtime: &Runtime) -> TestResult<GatedPeer> {
    let listener = runtime.block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))?;
    let address = listener.local_addr()?.to_string();
    let level_reply = encode_response(&Response::Level(NEWEST))?;
    let other_reply = encode_response(&Response::Failed("ignored".to_owned()))?;
    let hits = Arc::new(AtomicUsize::new(0));
    let (arrived_tx, arrived) = mpsc::channel();
    let release = Arc::new(Notify::new());
    let (hits_bg, release_bg) = (Arc::clone(&hits), Arc::clone(&release));
    runtime.spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(serve_gated_level(
                stream,
                level_reply.clone(),
                other_reply.clone(),
                Arc::clone(&hits_bg),
                arrived_tx.clone(),
                Arc::clone(&release_bg),
            ));
        }
    });
    Ok(GatedPeer {
        address,
        hits,
        arrived,
        release,
    })
}

/// Concurrent `Member::levels` calls coalesce into one peer probe, and a
/// subsequent call after completion starts a fresh flight cleanly.
#[test]
fn concurrent_level_probes_coalesce_into_one_flight() -> TestResult {
    let root = Root::new();
    let runtime = runtime()?;
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let peer = gated_level_peer(&runtime)?;
    let peers = BTreeMap::from([(1, listener.local_addr()?.to_string()), (2, peer.address)]);
    let member = start_member(&root, &runtime, listener, peers)?;

    let mut receivers = Vec::new();
    let (tx0, rx0) = mpsc::channel();
    member.levels(Box::new(move |levels| {
        let _sent = tx0.send(levels);
    }));
    receivers.push(rx0);
    // Wait until the first probe has reached the peer so every subsequent call
    // joins the in-flight probe deterministically.
    peer.arrived.recv_timeout(Duration::from_secs(5))?;
    for _ in 0..7 {
        let (tx, rx) = mpsc::channel();
        member.levels(Box::new(move |levels| {
            let _sent = tx.send(levels);
        }));
        receivers.push(rx);
    }
    peer.release.notify_one();

    let expected = BTreeMap::from([(1, Reads::Upto(NEWEST)), (2, Reads::Upto(NEWEST))]);
    for rx in receivers {
        assert_eq!(rx.recv_timeout(Duration::from_secs(5))?, expected);
    }
    assert_eq!(peer.hits.load(Ordering::SeqCst), 1);

    // After the flight completes, the next probe starts a new flight.
    let (tx_next, rx_next) = mpsc::channel();
    member.levels(Box::new(move |levels| {
        let _sent = tx_next.send(levels);
    }));
    peer.arrived.recv_timeout(Duration::from_secs(5))?;
    peer.release.notify_one();
    assert_eq!(rx_next.recv_timeout(Duration::from_secs(5))?, expected);
    assert_eq!(peer.hits.load(Ordering::SeqCst), 2);

    member.shutdown();
    Ok(())
}

/// Dropping the member's runtime while a level probe is in flight wakes every
/// coalesced waiter with `Reads::Unknown` for every member rather than hanging.
#[test]
fn aborting_in_flight_level_probe_delivers_unknown_for_all_peers() -> TestResult {
    let root = Root::new();
    let probe_rt = runtime()?;
    let peer_rt = runtime()?;
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let peer = gated_level_peer(&peer_rt)?;
    let peers = BTreeMap::from([(1, listener.local_addr()?.to_string()), (2, peer.address)]);
    let member = start_member(&root, &probe_rt, listener, peers)?;

    let mut receivers = Vec::new();
    let (tx0, rx0) = mpsc::channel();
    member.levels(Box::new(move |levels| {
        let _sent = tx0.send(levels);
    }));
    receivers.push(rx0);
    peer.arrived.recv_timeout(Duration::from_secs(5))?;
    for _ in 0..3 {
        let (tx, rx) = mpsc::channel();
        member.levels(Box::new(move |levels| {
            let _sent = tx.send(levels);
        }));
        receivers.push(rx);
    }

    member.shutdown();
    drop(probe_rt);

    let expected = BTreeMap::from([(1, Reads::Unknown), (2, Reads::Unknown)]);
    for rx in receivers {
        assert_eq!(rx.recv_timeout(Duration::from_secs(5))?, expected);
    }
    Ok(())
}
