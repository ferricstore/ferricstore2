//! A round's bytes are copied once into the log's file and once into each
//! member's request: the entry the log keeps, and the entries replication
//! and the machine read back, share the proposal's bytes.

use std::sync::Arc;

use openraft::impls::leader_id_adv::LeaderId;
use openraft::storage::{IOFlushed, RaftLogReader, RaftLogStorage};
use openraft::type_config::alias::EntryOf;
use openraft::{EntryPayload, LogId};
use wf_consensus::group::{Config, LogStore, Proposal};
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

/// A leader sends a member up to 4,096 entries a request (ADR-018): the
/// log store answers a read for one with entries up to 16 MiB of bytes,
/// at least one, so a request stays bounded however large its rounds.
#[test]
fn a_read_for_a_request_stops_at_its_byte_budget() -> TestResult {
    let resources = TestResources::new()?;
    let log = EntryLog::open(&resources.path().join("log"), GroupLogLimits::default())?;
    let mut store = LogStore::new(Arc::new(log));
    let round = vec![7; 1 << 20];
    let entries: Vec<_> = (1..=40)
        .map(|index| openraft::Entry {
            log_id: LogId::new(
                LeaderId {
                    term: 1,
                    node_id: 1,
                },
                index,
            ),
            payload: EntryPayload::Normal(Proposal::new(&round)),
        })
        .collect();
    let (budgeted, alone, small) = runtime()?.block_on(async {
        store.append(entries, IOFlushed::noop()).await?;
        let budgeted = store.limited_get_log_entries(1, 41).await?;
        let alone = store.limited_get_log_entries(40, 41).await?;
        let small = store.limited_get_log_entries(3, 5).await?;
        Ok::<_, std::io::Error>((budgeted, alone, small))
    })?;
    let indexes = |read: &[EntryOf<Config>]| -> Vec<u64> {
        read.iter().map(|entry| entry.log_id.index).collect()
    };
    assert_eq!(
        indexes(&budgeted),
        (1..=16).collect::<Vec<_>>(),
        "16 MiB of 1 MiB rounds"
    );
    assert_eq!(indexes(&alone), [40], "the last entry alone");
    assert_eq!(indexes(&small), [3, 4], "a range under the budget whole");
    Ok(())
}
