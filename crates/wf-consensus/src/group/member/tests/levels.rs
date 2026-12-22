//! What a member learns of the format levels its group's members read
//! (ADR-047).

use std::collections::BTreeMap;
use std::net::{SocketAddr, TcpListener};
use std::sync::Arc;
use std::sync::mpsc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::runtime::Runtime;
use wf_ports::consensus::log::{ConsensusLog, SnapshotStore};
use wf_storage::log::{EntryLog, GroupLogLimits};
use wf_storage::snapshot::files::group::GroupSnapshots;

use super::super::super::MAX_FRAME_BYTES;
use super::super::super::level::{NEWEST, OLDEST, Reads};
use super::super::super::testing::{Machine, Root, TestResult, runtime};
use super::super::super::wire::{Response, encode_response};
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
    let store = Arc::new(GroupSnapshots::open(&root.path().join("snapshots"))?);
    let log = Arc::new(EntryLog::open(
        &root.path().join("log"),
        GroupLogLimits::default(),
    )?);
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let refusal = Response::Failed("malformed peer message".to_owned());
    let peers = BTreeMap::from([
        (1, listener.local_addr()?.to_string()),
        (2, answering(&runtime, &refusal)?),
        (3, nobody()?.to_string()),
        (4, answering(&runtime, &Response::Level(7))?),
    ]);
    let config = MemberConfig {
        id: 1,
        peers,
        voter: true,
        listener,
        snapshot_every: 0,
        keep_logs: 10,
        max_frame_bytes: MAX_FRAME_BYTES,
        election_timeout: ELECTION_TIMEOUT,
    };
    let stores: (Arc<dyn ConsensusLog>, Arc<dyn SnapshotStore>) = (log, store);
    let (member, _proposer) = Member::start(runtime.handle(), config, stores, Arc::new(Machine))?;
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
