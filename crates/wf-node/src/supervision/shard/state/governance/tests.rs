use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use wf_application::commands::flow::governance::limit::{self, Configuration, Fields, Op, Owner};
use wf_application::commands::flow::governance::{Command, Kind};
use wf_storage::cold::{ColdQueue, ColdStore};

use super::super::super::command::{Logged, RoundLog};
use super::super::ShardState;

static NEXT: AtomicU64 = AtomicU64::new(0);

fn empty_shard() -> Result<ShardState, String> {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    let directory = std::env::temp_dir().join(format!(
        "wf-gov-delta-{}-{nanos}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    let store = ColdStore::open(&directory).map_err(|error| format!("{error:?}"))?;
    let queue = Arc::new(ColdQueue::spawn(&store).map_err(|error| format!("{error:?}"))?);
    Ok(ShardState::new(
        60_000,
        (store, queue, (16 * 1024, Duration::ZERO)),
    ))
}

fn read_owner(state: &mut ShardState, scope: &[u8]) -> Result<Owner, String> {
    state
        .flush_dirty_limits()
        .ok_or("flush_dirty_limits failed")?;
    let bytes = state
        .governance
        .get(&(Kind::Limit, scope.to_vec()))
        .ok_or("missing encoded limit owner")?;
    Owner::decode(bytes).ok_or_else(|| "corrupt encoded limit owner".to_owned())
}

#[test]
fn limit_deltas_stay_pure_raw_and_replay_identically_via_decoded_and_borrowed() -> Result<(), String>
{
    let scope = b"flow-running:delta_q".to_vec();
    let mut live = empty_shard()?;
    let mut log = RoundLog::default();

    let cfg = Configuration {
        limit: Some(100),
        config_version: Some(1),
        policy_version: Some([0x33; 32]),
    };
    let lease_cmd = limit::Command::internal(
        Op::Lease,
        scope.clone(),
        2,
        Fields {
            amount: 20,
            ttl_ms: Some(30_000),
            now_ms: Some(1_000),
            configuration: cfg.clone(),
            ..Fields::default()
        },
        Configuration::default(),
    );
    let granted = live
        .limit_lease_fast_into(1_000, &lease_cmd, &mut log)
        .map_err(|e| format!("lease failed: {e:?}"))?;
    assert_eq!(granted, (20, 80));

    let spend_cmd = limit::Command::internal(
        Op::Spend,
        scope.clone(),
        2,
        Fields {
            amount: 5,
            ttl_ms: Some(30_000),
            now_ms: Some(1_050),
            ..Fields::default()
        },
        cfg,
    );
    let spent = live
        .limit_spend_fast_into(1_050, &spend_cmd, &mut log)
        .map_err(|e| format!("spend failed: {e:?}"))?;
    assert_eq!(spent.ids.len(), 5);
    assert_eq!(spent.lease_available, 15);

    let free_after = live
        .limit_release_batch_into(&scope, &[(2, spent.ids[..3].to_vec())], &mut log)
        .map_err(|e| format!("release failed: {e:?}"))?;
    assert_eq!(free_after, 80);

    // Pure-raw slab: zero flush to `other`, lazy governance not yet encoded.
    assert_eq!(log.other.len(), 0);
    assert_eq!(log.raw_count, 3);
    assert!(!live.governance.contains_key(&(Kind::Limit, scope.clone())));

    // Replay into two fresh shards: one via Logged::decode + apply, one via apply_raw_record.
    let mut decoded_replay = empty_shard()?;
    let mut raw_replay = empty_shard()?;
    for raw in log.raw_slices() {
        let logged = Logged::decode(raw).ok_or("decode failed")?;
        decoded_replay
            .apply(&logged)
            .map_err(|e| format!("decoded apply failed: {e:?}"))?;
        raw_replay
            .apply_raw_record(raw)
            .map_err(|e| format!("raw apply failed: {e:?}"))?;
    }

    // Listing via governance_select must flush dirty limit owners lazily.
    let list_cmd = Command::LimitList(limit::List {
        limit: 16,
        scopes: None,
        now_ms: None,
    });
    let listed = live.governance_select(&list_cmd, 1_100);
    assert_eq!(listed.len(), 1);

    let live_owner = read_owner(&mut live, &scope)?;
    let decoded_owner = read_owner(&mut decoded_replay, &scope)?;
    let raw_owner = read_owner(&mut raw_replay, &scope)?;
    assert_eq!(live_owner, decoded_owner);
    assert_eq!(live_owner, raw_owner);
    assert_eq!(
        live_owner.leases.get(&2).map(|l| (l.available, l.in_use)),
        Some((18, 2))
    );
    Ok(())
}

#[test]
fn mutating_limit_refusal_falls_back_to_full_governance_record() -> Result<(), String> {
    let scope = b"flow-running:refusal_q".to_vec();
    let mut live = empty_shard()?;
    let mut raw_replay = empty_shard()?;
    let mut log = RoundLog::default();
    let cfg = Configuration {
        limit: Some(100),
        config_version: Some(1),
        policy_version: None,
    };
    let lease_cmd = limit::Command::internal(
        Op::Lease,
        scope.clone(),
        2,
        Fields {
            amount: 100,
            ttl_ms: Some(30_000),
            now_ms: Some(1_000),
            configuration: cfg,
            ..Fields::default()
        },
        Configuration::default(),
    );
    let _ = live
        .limit_lease_fast_into(1_000, &lease_cmd, &mut log)
        .map_err(|e| format!("lease failed: {e:?}"))?;
    let denied_cmd = limit::Command::internal(
        Op::Lease,
        scope.clone(),
        4,
        Fields {
            amount: 10,
            ttl_ms: Some(30_000),
            now_ms: Some(1_210),
            ..Fields::default()
        },
        Configuration::default(),
    );
    let denied = live.limit_lease_fast_into(1_210, &denied_cmd, &mut log);
    assert!(denied.is_err());
    assert!(
        log.other
            .iter()
            .any(|item| matches!(item, Logged::Governance { .. })),
        "mutating refusal must fall back to full Logged::Governance"
    );
    for item in &log.other {
        let raw = item.encode().ok_or("encode failed")?;
        raw_replay
            .apply_raw_record(&raw)
            .map_err(|e| format!("replay after refusal failed: {e:?}"))?;
    }
    assert_eq!(
        read_owner(&mut live, &scope)?,
        read_owner(&mut raw_replay, &scope)?
    );
    Ok(())
}

#[test]
fn a_lease_that_starts_a_generation_while_in_use_is_logged_whole() -> Result<(), String> {
    // A member on an earlier version refuses to replay a spend past the bound
    // on a generation's reservations, so that spend is logged as its outcome.
    let scope = b"flow-running:busy".to_vec();
    let mut live = empty_shard()?;
    let mut log = RoundLog::default();
    let configuration = Configuration {
        limit: Some(2_000),
        config_version: Some(1),
        policy_version: None,
    };
    let fields = |amount: u64| Fields {
        amount,
        ttl_ms: Some(30_000),
        now_ms: Some(1_000),
        ..Fields::default()
    };
    let lease = Fields {
        configuration: configuration.clone(),
        ..fields(2_000)
    };
    let command = |op, fields, late| limit::Command::internal(op, scope.clone(), 0, fields, late);
    let failed = |error| format!("{error:?}");
    let lease = command(Op::Lease, lease, Configuration::default());
    live.limit_lease_fast_into(1_000, &lease, &mut log)
        .map_err(failed)?;
    let taking = |amount| command(Op::Spend, fields(amount), configuration.clone());
    live.limit_spend_fast_into(1_000, &taking(1), &mut log)
        .map_err(failed)?;
    for _ in 0..70 {
        let spent = live
            .limit_spend_fast_into(1_000, &taking(1_000), &mut log)
            .map_err(failed)?;
        live.limit_release_batch_into(&scope, &[(0, spent.ids)], &mut log)
            .map_err(failed)?;
    }
    let whole = |item: &&Logged| matches!(item, Logged::Governance { .. });
    assert_eq!(log.other.iter().filter(whole).count(), 1);
    assert_eq!(log.raw_count, 0);
    let mut replayed = empty_shard()?;
    for item in &log.other {
        let raw = item.encode().ok_or("encode failed")?;
        replayed.apply_raw_record(&raw).map_err(failed)?;
    }
    let live = read_owner(&mut live, &scope)?;
    assert_eq!(live, read_owner(&mut replayed, &scope)?);
    let held = live.leases.get(&0).ok_or("missing lease")?;
    assert_eq!((held.in_use, held.available), (1, 1_999));
    Ok(())
}
