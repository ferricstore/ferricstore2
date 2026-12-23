use std::collections::BTreeSet;
use std::io;
use std::sync::{Arc, mpsc};
use std::time::Duration;

use futures_util::StreamExt;
use openraft::storage::RaftLogReader;
use openraft::{EntryPayload, Membership};
use wf_ports::consensus::log::{ConsensusLog, EntryId};
use wf_storage::log::{EntryLog, GroupLogLimits};

use super::{LogStore, codec};
use crate::group::machine;
use crate::group::testing::{Root, TestResult};

#[test]
fn entries_stream_for_member_substitutes_own_normal_entries_only() -> TestResult {
    let root = Root::new();
    std::fs::create_dir_all(root.path())?;
    let log: Arc<dyn ConsensusLog> = Arc::new(EntryLog::open(
        &root.path().join("log"),
        GroupLogLimits::default(),
    )?);
    let own_node = 1_u64;
    let own_epoch = 42_u64;
    let other_epoch = 99_u64;
    let own_prop = machine::wrap(own_epoch, b"own-round-payload");
    let old_prop = machine::wrap(other_epoch, b"previous-process-payload");
    let peer_prop = machine::wrap(own_epoch, b"peer-same-epoch-payload");
    let membership = Membership::new(vec![BTreeSet::from([1, 2])], BTreeSet::from([1, 2]))?;
    let raw_membership = codec::encode(&openraft::Entry {
        log_id: codec::log_id(EntryId {
            term: 1,
            node: own_node,
            index: 5,
        }),
        payload: EntryPayload::Membership(membership.clone()),
    })?;
    let rows = vec![
        (
            EntryId {
                term: 1,
                node: own_node,
                index: 1,
            },
            own_prop.entry().clone(),
        ),
        (
            EntryId {
                term: 1,
                node: own_node,
                index: 2,
            },
            old_prop.entry().clone(),
        ),
        (
            EntryId {
                term: 1,
                node: 2,
                index: 3,
            },
            peer_prop.entry().clone(),
        ),
        (
            EntryId {
                term: 1,
                node: own_node,
                index: 4,
            },
            wf_ports::consensus::log::EntryBytes::from_slice(&[0]),
        ),
        (
            EntryId {
                term: 1,
                node: own_node,
                index: 5,
            },
            raw_membership,
        ),
    ];
    let (sender, durable) = mpsc::channel();
    log.append(
        rows,
        Box::new(move |outcome| {
            let _sent = sender.send(outcome);
        }),
    )?;
    durable.recv_timeout(Duration::from_secs(10))??;

    let rt = crate::group::testing::runtime()?;
    let mut store = LogStore::for_member(Arc::clone(&log), own_node, own_epoch, true);
    let streamed: Vec<_> = rt.block_on(async {
        store
            .entries_stream(1..6)
            .await
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<io::Result<Vec<_>>>()
    })?;
    assert_eq!(streamed.len(), 5);
    // Entry 1: own node + own epoch -> stubbed to 8-byte epoch only.
    match &streamed[0].payload {
        EntryPayload::Normal(proposal) => {
            assert_eq!(proposal.bytes(), &own_epoch.to_be_bytes());
        }
        other => return Err(format!("expected Normal stub, got {other:?}").into()),
    }
    // Entry 2: same node, older epoch -> full payload preserved.
    assert_eq!(streamed[1].payload, EntryPayload::Normal(old_prop));
    // Entry 3: other node, same epoch -> full payload preserved.
    assert_eq!(streamed[2].payload, EntryPayload::Normal(peer_prop));
    // Entry 4: Blank -> preserved.
    assert_eq!(streamed[3].payload, EntryPayload::Blank);
    // Entry 5: Membership -> preserved.
    assert_eq!(streamed[4].payload, EntryPayload::Membership(membership));

    // Replication read paths still return full own payload.
    let replicated = rt.block_on(store.limited_get_log_entries(1, 2))?;
    assert_eq!(replicated.len(), 1);
    assert_eq!(replicated[0].payload, EntryPayload::Normal(own_prop));
    Ok(())
}

#[test]
fn entries_stream_for_member_fails_on_damaged_peer_cold_entry_and_substitutes_own() -> TestResult {
    let root = Root::new();
    let path = root.path().join("log");
    std::fs::create_dir_all(root.path())?;
    let log = Arc::new(EntryLog::open_keeping(
        &path,
        GroupLogLimits::default(),
        200,
    )?);
    let own_prop = machine::wrap(42, &[b'A'; 120]);
    let peer_prop = machine::wrap(42, &[b'B'; 120]);
    let hot_prop = machine::wrap(42, &[b'C'; 120]);
    for (index, node, prop) in [
        (1, 1, &own_prop),
        (2, 2, &peer_prop),
        (3, 1, &hot_prop),
        (4, 1, &hot_prop),
    ] {
        let (sender, durable) = mpsc::channel();
        log.append(
            vec![(
                EntryId {
                    term: 1,
                    node,
                    index,
                },
                prop.entry().clone(),
            )],
            Box::new(move |outcome| {
                let _sent = sender.send(outcome);
            }),
        )?;
        durable.recv_timeout(Duration::from_secs(10))??;
    }
    // Delete segment 0 holding evicted entries 1 (own) and 2 (peer).
    let seg0 = wf_storage::log::DirectoryStorage::open(&path)?.segment_path(0);
    std::fs::remove_file(seg0)?;
    let rt = crate::group::testing::runtime()?;
    let mut store = LogStore::for_member(Arc::clone(&log) as Arc<dyn ConsensusLog>, 1, 42, true);
    let items: Vec<_> = rt.block_on(async { store.entries_stream(1..5).await.collect().await });
    assert_eq!(items.len(), 2);
    assert!(
        items[0].is_ok(),
        "own cold entry 1 substitutes without disk"
    );
    assert!(
        items[1].is_err(),
        "peer cold entry 2 must fail on missing disk"
    );
    Ok(())
}

#[test]
fn request_budget_is_four_mib_and_blocking_ops_complete() -> TestResult {
    use openraft::impls::Vote;
    use openraft::storage::RaftLogStorage;

    assert_eq!(super::REQUEST_BYTES, 4 * 1024 * 1024);
    let root = Root::new();
    std::fs::create_dir_all(root.path())?;
    let log: Arc<dyn ConsensusLog> = Arc::new(EntryLog::open(
        &root.path().join("log"),
        GroupLogLimits::default(),
    )?);
    let mut store = LogStore::new(log);
    let rt = crate::group::testing::runtime()?;
    rt.block_on(async {
        let vote = Vote::new(3, 1);
        store.save_vote(&vote).await?;
        assert_eq!(store.read_vote().await?, Some(vote));
        store.truncate_after(None).await?;
        Ok::<_, io::Error>(())
    })?;
    Ok(())
}
