//! A round's bytes are copied once into the log's file and once into each
//! member's request: the entry the log keeps, and the entries replication
//! and the machine read back, share the proposal's bytes.

use std::sync::Arc;

use openraft::impls::leader_id_adv::LeaderId;
use openraft::storage::{IOFlushed, RaftLogReader, RaftLogStorage};
use openraft::{EntryPayload, LogId};
use wf_consensus::group::{LogStore, Proposal};
use wf_storage::log::{EntryLog, GroupLogLimits};
use wf_test_support::resources::TestResources;

use super::{TestResult, runtime};

#[test]
fn an_entry_read_back_shares_the_bytes_it_was_proposed_with() -> TestResult {
    let resources = TestResources::new()?;
    let log = EntryLog::open(&resources.path().join("log"), GroupLogLimits::default())?;
    let mut store = LogStore::new(Arc::new(log));
    let proposal = Proposal::new(&[7; 4_096]);
    let entry = openraft::Entry {
        log_id: LogId::new(
            LeaderId {
                term: 1,
                node_id: 1,
            },
            1,
        ),
        payload: EntryPayload::Normal(proposal.clone()),
    };
    let read = runtime()?.block_on(async {
        store.append([entry], IOFlushed::noop()).await?;
        store.try_get_log_entries(1..2).await
    })?;
    let Some(EntryPayload::Normal(back)) = read.first().map(|entry| &entry.payload) else {
        return Err(format!("no proposal read back: {read:?}").into());
    };
    assert_eq!(back.bytes(), proposal.bytes());
    assert!(
        std::ptr::eq(back.bytes().as_ptr(), proposal.bytes().as_ptr()),
        "the entry read back is a copy of the proposal's bytes"
    );
    Ok(())
}
