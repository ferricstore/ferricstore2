//! A node short of memory waits for no big value (ADR-054).

use std::time::Duration;

use wf_application::commands::queue::Partition;
use wf_domain::workflow::{FlowValue, ValueSlot};

use super::super::super::super::super::pressure::Resource;
use super::{BIG, Logged, SETTLE, TestResult, shard_waiting};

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
    let mut on_disk = |short| {
        shard.pressure().mark(Resource::Memory, short);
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
