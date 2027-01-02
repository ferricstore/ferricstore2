//! What a member says it holds (ADR-019): the others form a group, and count
//! the votes a lost log took with it, on that answer, so it is never the one
//! of a member that has not looked at its own disk yet.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::super::super::ballot::Ballot;
use super::super::super::reads::ReadIndexCoalescer;
use super::super::super::transport::Tcp;
use super::super::super::wire::{Request, Response};
use super::{Answering, Root, TestResult, handle, served, started};

#[test]
fn a_member_that_just_started_says_what_its_log_holds() -> TestResult {
    let root = Root::new();
    // One thread, so nothing of the member runs until it is waited for.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let served = served(&root).await?;
        served.snapshot().await?;
        let (own, address) = (served.own, served.address.clone());
        served.stop().await?;
        let (raft, store) = started(&root, &BTreeMap::from([(1, address)])).await?;
        let answering = Answering {
            ballot: Arc::new(Ballot::new(false)),
            own,
            voter: true,
            read_index: ReadIndexCoalescer::for_raft(raft.clone()),
            peers: Arc::default(),
            transport: Tcp,
            supplies: Arc::default(),
            machine: None,
        };
        let (answer, _) = handle(&raft, &answering, Request::Status).await;
        let Response::Status(held) = answer else {
            return Err("no status".into());
        };
        assert!(held.last_log.is_some_and(|last| last > 0), "{held:?}");
        // It voted for itself in the first term, and on a slow machine it may
        // have stood again by now. One that did not look says term 0.
        assert!(held.vote.term >= 1, "{held:?}");
        assert_eq!(held.vote.member, 1, "{held:?}");
        raft.shutdown().await?;
        drop(store);
        Ok(())
    })
}
