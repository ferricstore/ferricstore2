//! A member that may have lost its data takes no leader's entries, nor a
//! snapshot, before every other member answered it, and then only from a
//! leader at least as new as the newest vote another member holds: its
//! acknowledgment counts toward a commit as its vote toward an election
//! (ADR-042).

use std::io::Write;
use std::sync::Arc;

use openraft::impls::Vote;
use openraft::raft::AppendEntriesRequest;
use openraft::{SnapshotMeta, StoredMembership};
use wf_ports::consensus::log::EntryId;

use super::super::super::ballot::Ballot;
use super::super::super::transport::Tcp;
use super::super::super::wire::{self, Leader, Request, Response};
use super::super::super::{Config, codec, snapshot};
use super::super::Link;
use super::{LIMIT, Root, TestResult, runtime, served_with, store};

/// A heartbeat from member `member`, which leads `term`.
fn heartbeat(term: u64, member: u64) -> Request {
    Request::Append(AppendEntriesRequest::<Config> {
        vote: Vote::new_committed(term, member),
        prev_log_id: None,
        entries: Vec::new(),
        leader_commit: None,
    })
}

#[test]
fn a_member_that_lost_its_data_answers_only_a_leader_as_new_as_every_vote() -> TestResult {
    let root = Root::new();
    let sending = store(&root, "sending")?;
    let mut sink = sending.create(7)?;
    sink.write_all(&[1; 4096])?;
    let length = sink.finish()?;
    runtime()?.block_on(async {
        let ballot = Arc::new(Ballot::new(true));
        let served = served_with(&root, Arc::clone(&ballot)).await?;
        let own = served.own;
        let mut link = Link::to(Tcp, served.address.clone(), own, LIMIT);
        // Before every other member answered, not even the newest leader.
        let body = wire::encode_request(own, &heartbeat(9, 9))?;
        let answer = link.exchange(&body, None).await?;
        assert!(matches!(answer, Response::Failed(_)));
        // Then not a leader older than the newest vote: an older term, or
        // an earlier leader of its term.
        ballot.catch_up(Leader { term: 5, member: 3 });
        for (term, member) in [(4, 9), (5, 2)] {
            let body = wire::encode_request(own, &heartbeat(term, member))?;
            let answer = link.exchange(&body, None).await?;
            assert!(matches!(answer, Response::Failed(_)), "({term}, {member})");
        }
        // Nor its snapshot, whose bytes are read past.
        let meta = SnapshotMeta {
            last_log_id: Some(codec::log_id(EntryId {
                term: 5,
                node: 2,
                index: 7,
            })),
            last_membership: StoredMembership::default(),
        };
        let request = Request::Snapshot(Vote::new_committed(5, 2), meta.clone(), length);
        let body = wire::encode_request(own, &request)?;
        let answer = link.exchange(&body, Some((sending.open(7)?, true))).await?;
        assert!(matches!(answer, Response::Failed(_)));
        assert!(served.store.open(snapshot::id_of(&meta)).is_err());
        // The newest vote's leader and a later one reach the Raft (the
        // served member is member 1).
        for (term, member) in [(5, 3), (6, 2)] {
            let body = wire::encode_request(own, &heartbeat(term, member))?;
            let answer = link.exchange(&body, None).await?;
            assert!(matches!(answer, Response::Append(_)), "({term}, {member})");
        }
        served.stop().await
    })
}
