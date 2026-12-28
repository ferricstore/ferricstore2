//! A node short of memory waits for no big value (ADR-054), and loses none of
//! the finished Flows that find no room on their way to disk (ADR-055).

use std::sync::Arc;
use std::time::Duration;

use wf_application::commands::queue::Partition;
use wf_domain::workflow::{FlowValue, ValueSlot};

use super::super::super::super::super::pressure::{Guard, KeepFree, Level, Pressure, Resource};
use super::super::super::records::Placed;
use super::{BIG, Logged, SETTLE, ShardState, TestResult, flow_key, shard, shard_waiting};

#[test]
fn a_big_value_does_not_wait_while_memory_is_short() -> TestResult {
    let mut shard = shard_waiting(Duration::from_secs(3_600))?;
    let partition = Partition::Auto(1);
    shard.apply(&Logged::Create {
        now: 1,
        partition: partition.clone(),
        id: b"f".to_vec(),
        flow_type: b"jobs".to_vec(),
        state: b"queued".to_vec(),
        run_at: None,
        payload: Some(vec![7; BIG]),
        priority: 0,
    })?;
    let mut on_disk = |short: bool| {
        shard
            .pressure()
            .mark(Resource::Memory, short.then_some(Level::Short));
        shard.cool();
        shard.settle_cold(SETTLE);
        matches!(
            shard.current_value((&partition, b"f"), ValueSlot::Payload),
            Some(FlowValue::OnDisk(_))
        )
    };
    assert!(!on_disk(false), "it waits an hour");
    assert!(on_disk(true));
    Ok(())
}

/// A Flow with a payload of 1 KiB, created and finished.
fn finished(shard: &mut ShardState, partition: &Partition, id: &[u8]) -> TestResult {
    shard.apply(&Logged::Create {
        now: 1,
        partition: partition.clone(),
        id: id.to_vec(),
        flow_type: b"jobs".to_vec(),
        state: b"queued".to_vec(),
        run_at: None,
        payload: Some(vec![7; 1_024]),
        priority: 0,
    })?;
    shard.apply(&Logged::Claim {
        now: 2,
        partition: partition.clone(),
        id: id.to_vec(),
        expected_state: b"queued".to_vec(),
        worker: b"w".to_vec(),
        token: b"t".to_vec(),
        lease_ms: 60_000,
        reclaim: false,
    })?;
    shard.apply(&Logged::Complete {
        now: 3,
        partition: partition.clone(),
        id: id.to_vec(),
        token: b"t".to_vec(),
        fence: 1,
        result: None,
    })?;
    Ok(())
}

#[test]
fn every_finished_flow_goes_to_disk_however_many_find_no_room_at_first() -> TestResult {
    let mut shard = shard()?;
    // A sixteenth of it may be on its way: some 1,000 of these at once.
    let guard = Guard {
        memory: Some(16 << 20),
        disk: KeepFree::Nothing,
    };
    shard.share_pressure(Arc::new(Pressure::new(&guard, 1)));
    let partition = Partition::Auto(1);
    let ids: Vec<Vec<u8>> = (0..6_000).map(|n| format!("f{n}").into_bytes()).collect();
    for id in &ids {
        finished(&mut shard, &partition, id)?;
    }
    for _ in 0..20 {
        shard.cool();
        shard.settle_cold(SETTLE);
    }
    let in_memory = ids
        .iter()
        .filter(|id| {
            let key = flow_key(partition.clone(), (*id).clone());
            !matches!(shard.records.get(&key), Some(Placed::Cold(_)))
        })
        .count();
    assert_eq!(in_memory, 0, "finished Flows stayed in memory");
    assert!(!shard.needs_cool());
    Ok(())
}
