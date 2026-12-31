//! Atomic batches and what they log.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use wf_application::commands::flow::create::CreateFlow;
use wf_application::commands::flow::meta::Attributes;
use wf_application::commands::flow::mutate::{Change, Mutation};
use wf_application::commands::queue::Partition;
use wf_domain::workflow::FlowValue;
use wf_storage::cold::{ColdQueue, ColdStore};

use super::super::super::command::RoundLog;
use super::super::kept::unnamed::due;
use super::super::{ShardState, flow_key};
use super::Unit;

static NEXT: AtomicU64 = AtomicU64::new(0);

fn fresh_shard() -> Result<ShardState, String> {
    let dir = std::env::temp_dir().join(format!(
        "wf-batch-test-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    let store = ColdStore::open(&dir).map_err(|e| format!("{e:?}"))?;
    let queue = Arc::new(ColdQueue::spawn(&store).map_err(|e| format!("{e:?}"))?);
    Ok(ShardState::new(
        60_000,
        (store, queue, (16 * 1024, Duration::ZERO)),
    ))
}

fn plain_create(id: &[u8], payload: Vec<u8>) -> CreateFlow {
    CreateFlow {
        id: id.to_vec(),
        flow_type: b"jobs".to_vec(),
        state: b"queued".to_vec(),
        partition_key: Some(b"p1".to_vec()),
        payload: Some(payload),
        parent_flow_id: None,
        root_flow_id: None,
        correlation_id: None,
        idempotent: false,
        now_ms: None,
        run_at_ms: None,
        priority: 0,
        retention_ttl_ms: None,
        max_active_ms: None,
        history_hot_max_events: None,
        history_max_events: None,
        attributes: Attributes::new(),
        state_meta: BTreeMap::new(),
        values: BTreeMap::new(),
        value_refs: BTreeMap::new(),
        payload_ref: None,
        reader: None,
    }
}

fn transition_mutation(id: &[u8], from: &[u8], to: &[u8]) -> Mutation {
    Mutation {
        id: id.to_vec(),
        partition_key: Some(b"p1".to_vec()),
        now_ms: None,
        fence: 0,
        lease_token: None,
        attributes_merge: Attributes::new(),
        attributes_delete: Vec::new(),
        state_meta: BTreeMap::new(),
        values: BTreeMap::new(),
        value_refs: BTreeMap::new(),
        drop_values: Vec::new(),
        override_values: Vec::new(),
        payload_ref: None,
        change: Change::Transition {
            from: from.to_vec(),
            to: to.to_vec(),
            run_at_ms: None,
            priority: None,
            payload: None,
        },
        reader: None,
    }
}

#[test]
fn atomic_create_and_mutate_keep_round_log_pure_raw_and_preserve_payload_on_rollback()
-> Result<(), String> {
    let mut state = fresh_shard()?;
    let part = Partition::Named(b"p1".to_vec());
    let payload = vec![b'P'; 4_096];
    let payload2 = vec![b'Q'; 4_096];

    let mut create_log = RoundLog::default();
    let created = state.create_batch_into(
        1_000,
        vec![
            (0, plain_create(b"f1", payload.clone()), part.clone()),
            (1, plain_create(b"f2", payload2), part.clone()),
        ],
        Unit::Batch,
        &mut create_log,
    );
    assert!(created.iter().all(|(_, outcome)| outcome.is_ok()));
    assert_eq!(create_log.other.len(), 0);
    assert_eq!(create_log.raw_count, 2);

    // Atomic transition succeeds and stays pure-raw.
    let mut mut_log = RoundLog::default();
    let ok_replies = state.mutate_batch_into(
        1_100,
        vec![
            (
                0,
                transition_mutation(b"f1", b"queued", b"s2"),
                part.clone(),
            ),
            (
                1,
                transition_mutation(b"f2", b"queued", b"s2"),
                part.clone(),
            ),
        ],
        Unit::Batch,
        &mut mut_log,
    );
    assert!(ok_replies.iter().all(|(_, outcome)| outcome.is_ok()));
    assert_eq!(mut_log.other.len(), 0);
    assert_eq!(mut_log.raw_count, 2);

    // Atomic transition where item 2 fails rolls back item 1 AND preserves its 4KB payload.
    let mut fail_log = RoundLog::default();
    let err_replies = state.mutate_batch_into(
        1_200,
        vec![
            (0, transition_mutation(b"f1", b"s2", b"s3"), part.clone()),
            (1, transition_mutation(b"f2", b"wrong", b"s3"), part.clone()),
        ],
        Unit::Batch,
        &mut fail_log,
    );
    assert!(err_replies.iter().all(|(_, outcome)| outcome.is_err()));
    assert!(fail_log.is_empty());
    let entry = state
        .hot(&flow_key(part, b"f1".to_vec()))
        .ok_or("f1 missing after rollback")?;
    assert_eq!(entry.record.state(), b"s2");
    assert_eq!(
        entry.record.payload().and_then(FlowValue::bytes),
        Some(payload.as_slice())
    );
    Ok(())
}

/// A unit that is taken back has nothing looked through for it (ADR-069).
#[test]
fn a_unit_that_is_taken_back_frees_nothing() -> Result<(), String> {
    const EVENTS: u64 = 40;
    let mut state = fresh_shard()?;
    let part = Partition::Named(b"p1".to_vec());
    let key = flow_key(part.clone(), b"f1".to_vec());
    let create = CreateFlow {
        history_max_events: Some(EVENTS),
        ..plain_create(b"f1", b"payload 1".to_vec())
    };
    let mut log = RoundLog::default();
    let items = vec![(0, create, part.clone())];
    state.create_batch_into(1_000, items, Unit::Batch, &mut log);
    let pay = |state: &ShardState| {
        let entry = state.hot(&key)?;
        let to: &[u8] = if entry.record.state() == b"a" {
            b"b"
        } else {
            b"a"
        };
        let mut pay = transition_mutation(b"f1", entry.record.state(), to);
        if let Change::Transition { payload, .. } = &mut pay.change {
            *payload = Some(format!("payload {}", entry.record.version() + 1).into_bytes());
        }
        Some(pay)
    };
    let kept = |state: &ShardState| {
        let meta = state.hot(&key).and_then(|entry| entry.meta.as_deref());
        meta.map_or(0, |meta| meta.retained.len() as u64)
    };
    // Until it keeps more than its events name and looks at its next change.
    for version in 2.. {
        let items = vec![(0, pay(&state).ok_or("no Flow")?, part.clone())];
        let replies = state.mutate_batch_into(1_000, items, Unit::Batch, &mut log);
        assert!(replies.iter().all(|(_, reply)| reply.is_ok()));
        state.free_old_values(Some(&mut log));
        if version > EVENTS && kept(&state) >= EVENTS && due(version + 1, EVENTS) {
            break;
        }
        assert!(version < 1_000, "it never waits for a look");
    }
    let before = kept(&state);
    for ends_well in [false, true] {
        let mut items = vec![(0, pay(&state).ok_or("no Flow")?, part.clone())];
        if !ends_well {
            let missing = transition_mutation(b"missing", b"a", b"b");
            items.push((1, missing, part.clone()));
        }
        let replies = state.mutate_batch_into(1_000, items, Unit::Batch, &mut log);
        assert!(replies.iter().all(|(_, reply)| reply.is_ok() == ends_well));
        state.free_old_values(Some(&mut log));
        let after = if ends_well { EVENTS - 1 } else { before };
        assert_eq!(kept(&state), after, "ends well: {ends_well}");
    }
    Ok(())
}
