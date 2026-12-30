//! A Flow's key is hashed once per Flow on every create path (KS-H1): the lookup that checks the
//! Flow is new and the key that stores it share one hash. An expiry (E1a) hashes none on the
//! leader, whose due list holds the keys with their hashes, and one per Flow on a replica, which
//! replays the keys it was sent. Counted through `key::hash_calls`.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use wf_application::commands::flow::FlowCommand;
use wf_application::commands::flow::create::CreateFlow;
use wf_application::commands::flow::meta::Attributes;
use wf_application::commands::flow::start::StartAndClaim;
use wf_application::commands::queue::{ByteSpan, PackedCreateItem, Partition};
use wf_storage::cold::{ColdQueue, ColdStore, Location};

use super::super::command::{Logged, RoundLog};
use super::super::image::StubImage;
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
        reader: None,
    }
}

fn partition_of(id: &[u8]) -> Partition {
    Partition::for_new_flow(id, None)
}

fn expect_hashes(what: &str, hashes: usize, expected: usize) -> Result<(), String> {
    if hashes == expected {
        return Ok(());
    }
    Err(format!("{what}: {hashes} key hashes, {expected} expected"))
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
    expect_hashes("FLOW.CREATE", hash_calls::take(), 3)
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
    expect_hashes("FLOW.CREATE_MANY item", hash_calls::take(), 3)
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
    expect_hashes("FLOW.START_AND_CLAIM", hash_calls::take(), 3)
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
    expect_hashes("packed create", hash_calls::take(), 3)
}

/// Three stubs removed at 100, 101 and 102, the Flows a shard keeps on disk after they finish.
fn with_stubs() -> Result<ShardState, String> {
    let mut state = fresh_shard()?;
    for index in 0..3_u8 {
        let image = StubImage {
            partition: Partition::Auto(3),
            id: vec![b'x', index],
            location: Location {
                file: 1,
                offset: u64::from(index) * 100,
                length: 40,
            },
            flow_type: b"jobs".to_vec(),
            state: b"completed".to_vec(),
            updated_at: 5,
            priority: 0,
            removal: 100 + u64::from(index),
            history: 2,
            values: 1,
        };
        state.restore_stub(image).ok_or("stub")?;
    }
    Ok(state)
}

/// Three Flows created finished, so they sit in memory until their retention ends.
fn with_hot_terminal() -> Result<ShardState, String> {
    let mut state = fresh_shard()?;
    let mut log = RoundLog::default();
    for index in 0..3_u8 {
        let id = [b'h', index];
        let mut create = plain(&id);
        create.state = b"completed".to_vec();
        let command = FlowCommand::Create(Box::new(create));
        state
            .execute_into(1_000, command, partition_of(&id), &mut log)
            .map_err(|e| format!("{e:?}"))?;
    }
    Ok(state)
}

/// What the leader logged for the sweep, and the key hashes the sweep took.
fn swept(state: &mut ShardState, now: u64) -> Result<(Vec<super::Parts>, usize), String> {
    let _ = hash_calls::take();
    let Some(Logged::Expire { keys, .. }) = state.sweep(now, 100) else {
        return Err("the sweep logged no expiry".into());
    };
    let hashes = hash_calls::take();
    if keys.len() != 3 || state.records.len() != 0 {
        return Err(format!(
            "{} keys swept, {} Flows left",
            keys.len(),
            state.records.len()
        ));
    }
    Ok((keys, hashes))
}

#[test]
fn a_leader_expires_stubs_without_hashing_their_keys() -> Result<(), String> {
    let (_, hashes) = swept(&mut with_stubs()?, 10_000)?;
    expect_hashes("stub expiry on the leader", hashes, 0)
}

#[test]
fn a_replica_expires_stubs_hashing_each_key_once() -> Result<(), String> {
    let (keys, _) = swept(&mut with_stubs()?, 10_000)?;
    let mut replica = with_stubs()?;
    let _ = hash_calls::take();
    replica.expire(&keys, None);
    expect_hashes("replayed stub expiry", hash_calls::take(), 3)?;
    if replica.records.len() != 0 {
        return Err("the replica kept a Flow".into());
    }
    Ok(())
}

#[test]
fn a_leader_expires_finished_flows_without_hashing_their_keys() -> Result<(), String> {
    let (_, hashes) = swept(&mut with_hot_terminal()?, 100_000)?;
    expect_hashes("hot expiry on the leader", hashes, 0)
}

#[test]
fn a_replica_expires_finished_flows_hashing_each_key_once() -> Result<(), String> {
    let (keys, _) = swept(&mut with_hot_terminal()?, 100_000)?;
    let mut replica = with_hot_terminal()?;
    let _ = hash_calls::take();
    replica.expire(&keys, None);
    expect_hashes("replayed hot expiry", hash_calls::take(), 3)?;
    if replica.records.len() != 0 {
        return Err("the replica kept a Flow".into());
    }
    Ok(())
}

#[test]
fn cleanup_and_expiry_with_active_value_holdings_do_not_rehash_keys() -> Result<(), String> {
    let mut state = with_hot_terminal()?;
    // Populate `self.held.by_flow` with an unrelated Flow so `release()` runs.
    let holder = super::flow_key(Partition::parse(b"other"), b"holder".to_vec());
    let shared_ref = b"vref:other:owner:payload".to_vec();
    state.hold(&holder, std::iter::once(&shared_ref));

    let _ = hash_calls::take();
    let (cleaned, _logged) = state.cleanup(100_000, 100_000, 100);
    let hashes = hash_calls::take();
    if cleaned.flows != 3 {
        return Err(format!("expected 3 cleaned flows, got {}", cleaned.flows));
    }
    expect_hashes("cleanup with active holdings", hashes, 0)
}

/// The leader logs an expiry naming every key it removes, and replicas remove them all: hashes that
/// do not match the keys in number must not make the leader keep them.
#[test]
fn an_expiry_with_mismatched_hashes_still_removes_every_key() -> Result<(), String> {
    let (keys, _) = swept(&mut with_stubs()?, 10_000)?;
    let mut state = with_stubs()?;
    state.expire_verified_hashed(&keys, &[], Some(10_000));
    if state.records.len() != 0 {
        return Err(format!("{} Flows kept", state.records.len()));
    }
    Ok(())
}
