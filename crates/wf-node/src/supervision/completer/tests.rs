use std::sync::{Arc, Mutex, PoisonError};
use std::thread;

use wf_application::commands::queue::{BatchOutcomes, ServiceError};

use super::{OutcomeGather, OutcomeReply, ShardOutcomes};

type Captured = Arc<Mutex<Option<Result<BatchOutcomes, ServiceError>>>>;

fn collect_batch() -> (OutcomeReply, Captured) {
    let slot: Captured = Arc::new(Mutex::new(None));
    let capture = Arc::clone(&slot);
    let reply = OutcomeReply::Batch(Box::new(move |outcome| {
        *capture.lock().unwrap_or_else(PoisonError::into_inner) = Some(outcome);
    }));
    (reply, slot)
}

#[test]
fn concurrent_all_ok_parts_complete_without_mutex_contention() -> Result<(), String> {
    let (reply, slot) = collect_batch();
    let gather = Arc::new(OutcomeGather::new(64, 16, reply));
    let mut handles = Vec::with_capacity(16);
    for _ in 0..16 {
        let part = Arc::clone(&gather);
        handles.push(thread::spawn(move || {
            part.part(Ok(ShardOutcomes::AllOk(4)));
        }));
    }
    for handle in handles {
        handle.join().map_err(|_| "worker panicked".to_owned())?;
    }
    let result = slot.lock().unwrap_or_else(PoisonError::into_inner).take();
    assert!(matches!(result, Some(Ok(BatchOutcomes::AllOk(64)))));
    Ok(())
}

#[test]
fn sparse_item_errors_materialize_at_exact_positions() -> Result<(), String> {
    let (reply, slot) = collect_batch();
    let gather = Arc::new(OutcomeGather::new(5, 3, reply));
    gather.part(Ok(ShardOutcomes::AllOk(2)));
    gather.part(Ok(ShardOutcomes::WithErrors {
        count: 2,
        errors: vec![(3, ServiceError::rejected("dup".to_owned()))],
    }));
    gather.part(Ok(ShardOutcomes::AllOk(1)));
    let result = slot.lock().unwrap_or_else(PoisonError::into_inner).take();
    let Some(Ok(BatchOutcomes::Items(items))) = result else {
        return Err(format!("expected materialized items, got {result:?}"));
    };
    assert_eq!(items.len(), 5);
    assert!(items.first().is_some_and(Result::is_ok));
    assert!(items.get(1).is_some_and(Result::is_ok));
    assert!(items.get(2).is_some_and(Result::is_ok));
    assert!(items.get(3).is_some_and(Result::is_err));
    assert!(items.get(4).is_some_and(Result::is_ok));
    Ok(())
}

#[test]
fn shard_failure_overrides_other_ok_parts() {
    let (reply, slot) = collect_batch();
    let gather = Arc::new(OutcomeGather::new(4, 2, reply));
    gather.part(Ok(ShardOutcomes::AllOk(2)));
    gather.part(Err(ServiceError::Busy));
    let result = slot.lock().unwrap_or_else(PoisonError::into_inner).take();
    assert!(matches!(result, Some(Err(ServiceError::Busy))));
}
