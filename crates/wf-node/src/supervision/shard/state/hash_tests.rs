//! A Flow's key is hashed once per Flow on every create path (KS-H1): the lookup that checks the
//! Flow is new and the key that stores it share one hash. Counted through `key::hash_calls`.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use wf_application::commands::flow::FlowCommand;
use wf_application::commands::flow::create::CreateFlow;
use wf_application::commands::flow::meta::Attributes;
use wf_application::commands::flow::start::StartAndClaim;
use wf_application::commands::queue::{ByteSpan, PackedCreateItem, Partition};
use wf_storage::cold::{ColdQueue, ColdStore};

use super::super::command::RoundLog;
use super::ShardState;
use super::batch::Unit;
use super::key::hash_calls;

static NEXT: AtomicU64 = AtomicU64::new(0);

fn fresh_shard() -> Result<ShardState, String> {
    let dir = std::env::temp_dir().join(format!(
        "wf-hash-once-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    let store = ColdStore::open(&dir).map_err(|e| format!("{e:?}"))?;
    let queue = Arc::new(ColdQueue::spawn(&store).map_err(|e| format!("{e:?}"))?);
    let mut state = ShardState::new(60_000, (store, queue, (16 * 1024, Duration::ZERO)));
    state.go_live();
    Ok(state)
}

/// A plain create (no metadata, no partition key): the shape the direct paths take.
fn plain(id: &[u8]) -> CreateFlow {
    CreateFlow {
        id: id.to_vec(),
        flow_type: b"jobs".to_vec(),
        state: b"queued".to_vec(),
        partition_key: None,
        payload: Some(b"payload".to_vec()),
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
    }
}

fn partition_of(id: &[u8]) -> Partition {
    Partition::for_new_flow(id, None)
}

fn expect_once(what: &str, hashes: usize, flows: usize) -> Result<(), String> {
    if hashes == flows {
        return Ok(());
    }
    Err(format!("{what}: {hashes} key hashes for {flows} Flows"))
}

#[test]
fn a_plain_flow_create_hashes_its_key_once() -> Result<(), String> {
    let mut state = fresh_shard()?;
    let mut log = RoundLog::default();
    let _ = hash_calls::take();
    for index in 0..3_u8 {
        let id = [b'f', index];
        let command = FlowCommand::Create(Box::new(plain(&id)));
        state
            .execute_into(1_000, command, partition_of(&id), &mut log)
            .map_err(|e| format!("{e:?}"))?;
    }
    expect_once("FLOW.CREATE", hash_calls::take(), 3)
}

#[test]
fn create_many_items_hash_their_key_once() -> Result<(), String> {
    let mut state = fresh_shard()?;
    let mut log = RoundLog::default();
    let items: Vec<_> = (0..3_u8)
        .map(|index| {
            let id = [b'm', index];
            (usize::from(index), plain(&id), partition_of(&id))
        })
        .collect();
    let _ = hash_calls::take();
    let replies = state.create_batch_into(1_000, items, Unit::Item, &mut log);
    if let Some((_, Err(error))) = replies.iter().find(|(_, reply)| reply.is_err()) {
        return Err(format!("{error:?}"));
    }
    expect_once("FLOW.CREATE_MANY item", hash_calls::take(), 3)
}

#[test]
fn a_plain_start_and_claim_hashes_its_key_once() -> Result<(), String> {
    let mut state = fresh_shard()?;
    let mut log = RoundLog::default();
    let _ = hash_calls::take();
    for index in 0..3_u8 {
        let id = [b's', index];
        let start = StartAndClaim {
            create: plain(&id),
            worker: b"worker".to_vec(),
            lease_ms: 30_000,
        };
        let command = FlowCommand::StartAndClaim(Box::new(start));
        state
            .execute_into(1_000, command, partition_of(&id), &mut log)
            .map_err(|e| format!("{e:?}"))?;
    }
    expect_once("FLOW.START_AND_CLAIM", hash_calls::take(), 3)
}

/// The packed create already hashed once: pinned so no change makes it two.
#[test]
fn a_packed_create_hashes_its_key_once() -> Result<(), String> {
    let mut state = fresh_shard()?;
    let mut log = RoundLog::default();
    let (data, ids) = (b"p0p1p2".to_vec(), [(0_u32, 2_u32), (2, 2), (4, 2)]);
    let _ = hash_calls::take();
    for (at, len) in ids {
        let item = PackedCreateItem {
            id: ByteSpan::new(at, len),
            partition: None,
            payload: None,
        };
        let id = data.get(at as usize..(at + len) as usize).ok_or("id")?;
        let shape = (b"jobs".as_slice(), b"queued".as_slice(), None, 0);
        state
            .create_packed_into(1_000, &data, shape, &item, partition_of(id), &mut log)
            .map_err(|e| format!("{e:?}"))?;
    }
    expect_once("packed create", hash_calls::take(), 3)
}
