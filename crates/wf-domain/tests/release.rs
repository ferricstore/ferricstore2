//! A release (ADR-048): the holder of a running Flow's lease hands it back
//! with its attempts, error and values as they were and its fence raised.

use wf_domain::history::EventKind;
use wf_domain::lease::{Lease, LeaseGuard, LeaseToken};
use wf_domain::value::{Counter, DomainError};
use wf_domain::workflow::admission::{AdmissionLimits, MAX_INLINE_BYTES};
use wf_domain::workflow::restoration::{WorkflowRecordData, restore_record};
use wf_domain::workflow::{
    FlowValue, MAX_EXACT_MILLIS, Release, WorkflowRecord, fenced_off, release,
};
use wf_types::identity::RecordId;
use wf_types::version::{Fence, TimestampMillis};

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn data() -> Result<WorkflowRecordData, Box<dyn std::error::Error>> {
    Ok(WorkflowRecordData {
        id: RecordId::new(b"f".to_vec())?,
        workflow_type: b"t".to_vec(),
        state: b"running".to_vec(),
        version: 7,
        fence: Fence::new(3),
        attempts: 2,
        created_at: TimestampMillis::new(1_000),
        updated_at: TimestampMillis::new(2_000),
        next_run_at: Some(TimestampMillis::new(9_000)),
        run_state: Some(b"work".to_vec()),
        lease: Some(Lease {
            worker: b"w".into(),
            token: LeaseToken::new(b"token".to_vec())?,
            deadline: TimestampMillis::new(9_000),
        }),
        payload: Some(FlowValue::Bytes(b"pay".to_vec())),
        result: None,
        error: Some(FlowValue::Bytes(b"earlier".to_vec())),
        latest_kind: EventKind::Claimed,
        latest_version: 7,
        latest_fence: Fence::new(3),
    })
}

fn restored(data: WorkflowRecordData) -> Result<WorkflowRecord, Box<dyn std::error::Error>> {
    let limits = AdmissionLimits::new(MAX_INLINE_BYTES, usize::MAX, 1)?;
    Ok(restore_record(data, limits)?)
}

fn asked(token: &[u8], fence: u64) -> Result<Release, Box<dyn std::error::Error>> {
    Ok(Release {
        guard: LeaseGuard {
            token: LeaseToken::new(token.to_vec())?,
            fence: Fence::new(fence),
        },
        now: TimestampMillis::new(3_000),
        run_at: None,
    })
}

#[test]
fn it_goes_back_to_the_state_it_ran_from_due_now() -> TestResult {
    let record = restored(data()?)?;
    let after = release(&record, &asked(b"token", 3)?)?;
    let expected = restored(WorkflowRecordData {
        state: b"work".to_vec(),
        version: 8,
        fence: Fence::new(4),
        updated_at: TimestampMillis::new(3_000),
        next_run_at: Some(TimestampMillis::new(3_000)),
        run_state: None,
        lease: None,
        latest_kind: EventKind::Transitioned,
        latest_version: 8,
        latest_fence: Fence::new(4),
        ..data()?
    })?;
    assert_eq!(after, expected);

    let later = Release {
        run_at: Some(TimestampMillis::new(8_000)),
        ..asked(b"token", 3)?
    };
    let after = release(&record, &later)?;
    assert_eq!(after.next_run_at(), Some(TimestampMillis::new(8_000)));
    assert_eq!(after.updated_at(), TimestampMillis::new(3_000));
    Ok(())
}

#[test]
fn only_the_running_lease_s_holder_releases() -> TestResult {
    let record = restored(data()?)?;
    for stale in [
        asked(b"other", 3)?,
        asked(b"token", 2)?,
        asked(b"token", 4)?,
    ] {
        assert_eq!(release(&record, &stale), Err(DomainError::StaleLease));
    }
    let released = release(&record, &asked(b"token", 3)?)?;
    for fence in [3, 4] {
        assert_eq!(
            release(&released, &asked(b"token", fence)?),
            Err(DomainError::StaleLease)
        );
    }
    Ok(())
}

#[test]
fn it_refuses_what_no_client_can_name_and_counters_that_ran_out() -> TestResult {
    let record = restored(data()?)?;
    let far = TimestampMillis::new(MAX_EXACT_MILLIS + 1);
    let now = Release {
        now: far,
        ..asked(b"token", 3)?
    };
    assert_eq!(release(&record, &now), Err(DomainError::NowTooLarge));
    let run_at = Release {
        run_at: Some(far),
        ..asked(b"token", 3)?
    };
    assert_eq!(release(&record, &run_at), Err(DomainError::RunAtTooLarge));
    assert_eq!(
        release(&record, &asked(b"token", MAX_EXACT_MILLIS + 1)?),
        Err(DomainError::FenceTooLarge)
    );
    let last = restored(WorkflowRecordData {
        version: u64::MAX,
        latest_version: u64::MAX,
        ..data()?
    })?;
    assert_eq!(
        release(&last, &asked(b"token", 3)?),
        Err(DomainError::CounterOverflow(Counter::Version))
    );
    Ok(())
}

/// Its latest event has the raised fence too: a stored record whose fence is
/// another is refused, and with it the log that holds it.
#[test]
fn a_record_fenced_off_is_the_same_but_for_a_raised_fence() -> TestResult {
    let after = fenced_off(restored(data()?)?)?;
    let mut raised = data()?;
    (raised.fence, raised.latest_fence) = (Fence::new(4), Fence::new(4));
    assert_eq!(after, restored(raised)?);

    let mut last = data()?;
    (last.fence, last.latest_fence) = (Fence::new(u64::MAX), Fence::new(u64::MAX));
    assert_eq!(
        fenced_off(restored(last)?),
        Err(DomainError::CounterOverflow(Counter::Fence))
    );
    Ok(())
}

#[test]
fn a_release_refuses_reserved_internal_schedule_ids() -> TestResult {
    let record = restored(WorkflowRecordData {
        id: RecordId::new(b"__ferricstore_schedule__:sched-1".to_vec())?,
        ..data()?
    })?;
    assert_eq!(
        release(&record, &asked(b"token", 3)?),
        Err(DomainError::ReservedId)
    );
    Ok(())
}
