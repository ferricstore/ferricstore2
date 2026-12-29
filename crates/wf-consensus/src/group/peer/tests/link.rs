//! Error classification, cancel handling, and stream cleanup for [`Link`].

use std::io::Write;
use std::sync::Arc;
use std::time::{Duration, Instant};

use openraft::RPCTypes;
use openraft::errors::{RPCError, ReplicationClosed, StreamingError};
use openraft::impls::Vote;
use openraft::network::{RPCOption, RaftNetworkV2};
use openraft::raft::VoteRequest;
use openraft::{Snapshot, SnapshotMeta, StoredMembership};
use tokio::net::TcpListener;
use wf_ports::consensus::log::{ConsensusLogError, SnapshotSink, SnapshotSource, SnapshotStore};

use super::super::super::snapshot::Stored;
use super::super::super::supplies::Supplies;
use super::super::super::testing::Nonblocking;
use super::super::super::transport::Tcp;
use super::super::super::wire::{Recipient, Response, encode_response};
use super::super::{Link, Mirror};
use super::{LIMIT, TestResult, frame, newest, runtime};

const TARGET: Recipient = Recipient {
    group: 7,
    member: 2,
};

#[test]
fn link_timeout_maps_to_rpc_timeout_and_drops_stream() -> TestResult {
    runtime()?.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?.to_string();
        let server = tokio::spawn(async move {
            // Accept and hold open without answering.
            let Ok((_stream, _)) = listener.accept().await else {
                return;
            };
            tokio::time::sleep(Duration::from_secs(5)).await;
        });
        let mut link = Link::to(Tcp, address, TARGET, LIMIT);
        let request = VoteRequest::new(Vote::new(1, 1), None);
        let err = link
            .vote(request, RPCOption::new(Duration::from_millis(50)))
            .await;
        server.abort();
        match err {
            Err(RPCError::Timeout(timeout)) => {
                assert_eq!(timeout.action, RPCTypes::Vote);
                assert_eq!(timeout.target, TARGET.member);
                assert!(!link.connected());
            }
            other => return Err(format!("expected RPCError::Timeout, got {other:?}").into()),
        }
        Ok(())
    })
}

#[test]
fn link_mid_stream_eof_maps_to_rpc_network() -> TestResult {
    runtime()?.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?.to_string();
        let server = tokio::spawn(async move {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let _read = frame::read_frame(&mut stream, LIMIT).await;
            drop(stream);
        });
        let mut link = Link::to(Tcp, address, TARGET, LIMIT);
        let request = VoteRequest::new(Vote::new(1, 1), None);
        let err = link
            .vote(request, RPCOption::new(Duration::from_secs(5)))
            .await;
        let _joined = server.await;
        assert!(
            matches!(err, Err(RPCError::Network(_))),
            "expected RPCError::Network on mid-stream EOF, got {err:?}"
        );
        assert!(!link.connected());
        Ok(())
    })
}

#[test]
fn link_full_snapshot_honors_cancel_promptly() -> TestResult {
    let store: Arc<dyn SnapshotStore> = Arc::new(Nonblocking::new());
    let mut sink = store.create(1)?;
    sink.write_all(b"snapshot-body")?;
    let length = sink.finish()?;
    runtime()?.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?.to_string();
        let server = tokio::spawn(async move {
            let Ok((_stream, _)) = listener.accept().await else {
                return;
            };
            tokio::time::sleep(Duration::from_secs(10)).await;
        });
        let mut link = Link::to(Tcp, address, TARGET, LIMIT);
        let snapshot = Snapshot {
            meta: SnapshotMeta {
                last_log_id: None,
                last_membership: StoredMembership::default(),
            },
            snapshot: Stored::new(store, 1, length),
        };
        let started = Instant::now();
        let cancel = async {
            tokio::time::sleep(Duration::from_millis(30)).await;
            ReplicationClosed::new("cancelled")
        };
        let outcome = link
            .full_snapshot(
                Vote::new_committed(1, 1),
                snapshot,
                cancel,
                RPCOption::new(Duration::from_secs(10)),
            )
            .await;
        server.abort();
        assert!(
            matches!(outcome, Err(StreamingError::Closed(_))),
            "expected StreamingError::Closed, got {outcome:?}"
        );
        assert!(started.elapsed() < Duration::from_secs(2));
        assert!(!link.connected());
        Ok(())
    })
}

struct FailingCreateStore;

impl SnapshotStore for FailingCreateStore {
    fn blocks(&self) -> bool {
        false
    }

    fn create(&self, _id: u64) -> Result<Box<dyn SnapshotSink>, ConsensusLogError> {
        Err(ConsensusLogError::new("disk full".to_owned()))
    }

    fn adopt(&self, _id: u64) -> Result<(), ConsensusLogError> {
        Ok(())
    }

    fn newest(&self) -> Result<Option<u64>, ConsensusLogError> {
        Ok(None)
    }

    fn open(&self, _id: u64) -> Result<Box<dyn SnapshotSource>, ConsensusLogError> {
        Err(ConsensusLogError::new("none".to_owned()))
    }

    fn close(&self) {}
}

#[test]
fn newest_closes_link_when_store_create_fails() -> TestResult {
    runtime()?.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?.to_string();
        let meta = SnapshotMeta::default();
        let reply = encode_response(&Response::Newest(Some((meta, 16))))?;
        let server = tokio::spawn(async move {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let _read = frame::read_frame(&mut stream, LIMIT).await;
            let _wrote = frame::write_frame(&mut stream, &reply).await;
            tokio::time::sleep(Duration::from_secs(2)).await;
        });
        let mut link = Link::to(Tcp, address, TARGET, LIMIT);
        let store: Arc<dyn SnapshotStore> = Arc::new(FailingCreateStore);
        let mut mirror = Mirror::new();
        let res = newest(
            &mut link,
            (0, 10),
            (&store, &Supplies::default()),
            &mut mirror,
        )
        .await;
        server.abort();
        assert!(res.is_err());
        assert!(
            !link.connected(),
            "link stream must be dropped after store.create failure"
        );
        Ok(())
    })
}
