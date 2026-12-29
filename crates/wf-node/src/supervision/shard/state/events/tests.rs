mod packed;
mod shared;
mod spill;
mod stored;

use wf_application::commands::flow::history::{HistoryEvent, LastLists};
use wf_application::commands::flow::record::FlowMeta;
use wf_application::commands::queue::Partition;
use wf_domain::history::EventKind;
use wf_domain::lease::{Lease, LeaseToken};
use wf_domain::workflow::admission::{AdmissionLimits, MAX_INLINE_BYTES};
use wf_domain::workflow::restoration::{WorkflowRecordData, restore_record};
use wf_domain::workflow::{FlowValue, WorkflowRecord};
use wf_types::identity::RecordId;
use wf_types::version::{Fence, TimestampMillis};

use super::super::tally::Tally;
use super::History;

struct RecSpec<'a> {
    state: &'a [u8],
    version: u64,
    fence: u64,
    attempts: u64,
    updated_at: u64,
    next_run_at: Option<u64>,
    lease: Option<(&'a [u8], u64)>,
    payload: bool,
    result: bool,
    error: bool,
    kind: EventKind,
}

fn make_record(spec: &RecSpec<'_>) -> Result<WorkflowRecord, String> {
    let limits = AdmissionLimits::new(MAX_INLINE_BYTES, usize::MAX, 1)
        .map_err(|err| format!("limits: {err:?}"))?;
    let lease = match spec.lease {
        None => None,
        Some((worker, deadline)) => Some(Lease {
            worker: worker.into(),
            token: LeaseToken::from_slice(b"tok-1").map_err(|err| format!("token: {err:?}"))?,
            deadline: TimestampMillis::new(deadline),
        }),
    };
    let data = WorkflowRecordData {
        id: RecordId::new(b"flow-1".to_vec()).map_err(|err| format!("id: {err:?}"))?,
        workflow_type: b"job".to_vec(),
        state: spec.state.to_vec(),
        version: spec.version,
        fence: Fence::new(spec.fence),
        attempts: spec.attempts,
        created_at: TimestampMillis::new(1_000),
        updated_at: TimestampMillis::new(spec.updated_at),
        next_run_at: spec.next_run_at.map(TimestampMillis::new),
        run_state: (spec.state == b"running").then(|| b"queued".to_vec()),
        lease,
        payload: spec.payload.then(|| FlowValue::Bytes(b"p".to_vec())),
        result: spec.result.then(|| FlowValue::Bytes(b"r".to_vec())),
        error: spec.error.then(|| FlowValue::Bytes(b"e".to_vec())),
        latest_kind: spec.kind,
        latest_version: spec.version,
        latest_fence: Fence::new(spec.fence),
    };
    restore_record(data, limits).map_err(|err| format!("restore_record: {err:?}"))
}

fn packed_bytes(history: &History) -> Vec<u8> {
    let mut out = Vec::with_capacity(history.estimate(false));
    history.encode_packed_into(&mut out);
    out
}

fn push_both(
    fast: &mut History,
    reference: &mut History,
    record: &WorkflowRecord,
    priority: u8,
    meta: Option<&FlowMeta>,
    cap: u64,
) {
    let partition = Partition::Auto(7);
    let mut tally = Tally::default();
    fast.push_record(
        record,
        priority,
        meta,
        (&partition, &LastLists::default()),
        tally.recording(cap),
    );
    let defaults = FlowMeta {
        history_max_events: cap,
        ..FlowMeta::default()
    };
    let event = HistoryEvent::of(
        record,
        priority,
        meta.unwrap_or(&defaults),
        (&partition, &LastLists::default()),
    );
    reference.push(&event, tally.recording(cap));
}

fn check_parity(fast: &History, reference: &History, label: &str) -> Result<(), String> {
    if fast.len() != reference.len() {
        return Err(format!(
            "{label}: len mismatch {} vs {}",
            fast.len(),
            reference.len()
        ));
    }
    let fast_packed = packed_bytes(fast);
    let ref_packed = packed_bytes(reference);
    if fast_packed != ref_packed {
        return Err(format!(
            "{label}: packed bytes mismatch ({} vs {} bytes)",
            fast_packed.len(),
            ref_packed.len()
        ));
    }
    if fast.events() != reference.events() {
        return Err(format!("{label}: events() mismatch"));
    }
    if fast.last() != reference.last() {
        return Err(format!("{label}: last() mismatch"));
    }
    for n in 0..=4 {
        if fast.last_n(n) != reference.last_n(n) {
            return Err(format!("{label}: last_n({n}) mismatch"));
        }
    }
    if fast != reference {
        return Err(format!(
            "{label}: PartialEq mismatch between inline/encoded"
        ));
    }
    if reference != fast {
        return Err(format!("{label}: symmetric PartialEq mismatch"));
    }
    let (count_b, rest) = fast_packed
        .split_first_chunk::<4>()
        .ok_or_else(|| format!("{label}: missing count"))?;
    let (last_b, stream) = rest
        .split_first_chunk::<4>()
        .ok_or_else(|| format!("{label}: missing last_start"))?;
    let round = History::from_packed(
        stream.to_vec(),
        u32::from_be_bytes(*count_b),
        u32::from_be_bytes(*last_b),
    )
    .ok_or_else(|| format!("{label}: from_packed failed"))?;
    if &round != fast || &round != reference {
        return Err(format!("{label}: from_packed round-trip mismatch"));
    }
    Ok(())
}

fn run_lifecycle_case(
    initial_state: &[u8],
    worker: &[u8],
    expect_inline: bool,
    label: &str,
) -> Result<(), String> {
    let mut fast = History::default();
    let mut reference = History::default();
    let create = make_record(&RecSpec {
        state: initial_state,
        version: 1,
        fence: 0,
        attempts: 0,
        updated_at: 10_000,
        next_run_at: Some(10_000),
        lease: None,
        payload: true,
        result: false,
        error: false,
        kind: EventKind::Created,
    })?;
    push_both(&mut fast, &mut reference, &create, 1, None, 1_000);
    check_parity(&fast, &reference, &format!("{label}/create"))?;

    let claim = make_record(&RecSpec {
        state: b"running",
        version: 2,
        fence: 1,
        attempts: 0,
        updated_at: 10_050,
        next_run_at: Some(40_050),
        lease: Some((worker, 40_050)),
        payload: true,
        result: false,
        error: false,
        kind: EventKind::Claimed,
    })?;
    push_both(&mut fast, &mut reference, &claim, 1, None, 1_000);
    check_parity(&fast, &reference, &format!("{label}/claim"))?;

    let complete = make_record(&RecSpec {
        state: b"completed",
        version: 3,
        fence: 1,
        attempts: 0,
        updated_at: 10_120,
        next_run_at: None,
        lease: None,
        payload: true,
        result: true,
        error: false,
        kind: EventKind::Completed,
    })?;
    push_both(&mut fast, &mut reference, &complete, 1, None, 1_000);
    check_parity(&fast, &reference, &format!("{label}/complete"))?;

    let is_inline = fast.is_inline();
    if is_inline != expect_inline {
        return Err(format!(
            "{label}: expected inline={expect_inline}, got inline={is_inline}"
        ));
    }
    Ok(())
}

#[test]
fn history_size_is_88_bytes() {
    assert_eq!(std::mem::size_of::<History>(), 88);
}

#[test]
fn inline_lifecycle_matches_eager_reference_byte_for_byte() -> Result<(), String> {
    check_parity(&History::default(), &History::default(), "empty")?;
    run_lifecycle_case(b"queued", b"worker-7", true, "builtin-short")?;
    run_lifecycle_case(
        b"queued",
        b"550e8400-e29b-41d4-a716-446655440000",
        true,
        "builtin-uuid-36",
    )?;
    run_lifecycle_case(b"pending", b"worker-01", true, "custom-state-inline")?;
    run_lifecycle_case(
        b"queued",
        b"py-sdk-bench-0123456789abcdef0123456789abcdef:worker:12",
        true,
        "sdk-worker-55-inline",
    )?;
    run_lifecycle_case(
        b"very_long_custom_state_name",
        b"worker-0123456789",
        false,
        "long-custom-state-spill",
    )?;

    // StartAndClaim -> Fail (with error ref), and Create (no run_at) -> Cancel.
    let mut fast = History::default();
    let mut reference = History::default();
    let sc = make_record(&RecSpec {
        state: b"running",
        version: 1,
        fence: 1,
        attempts: 0,
        updated_at: 2_000,
        next_run_at: Some(32_000),
        lease: Some((b"w1", 32_000)),
        payload: false,
        result: false,
        error: false,
        kind: EventKind::Claimed,
    })?;
    let fail = make_record(&RecSpec {
        state: b"failed",
        version: 2,
        fence: 1,
        attempts: 0,
        updated_at: 2_500,
        next_run_at: None,
        lease: None,
        payload: false,
        result: false,
        error: true,
        kind: EventKind::Failed,
    })?;
    push_both(&mut fast, &mut reference, &sc, 2, None, 1_000);
    push_both(&mut fast, &mut reference, &fail, 2, None, 1_000);
    check_parity(&fast, &reference, "start-and-claim-fail")?;
    assert!(fast.is_inline());

    let mut fast = History::default();
    let mut reference = History::default();
    let unsched = make_record(&RecSpec {
        state: b"waiting",
        version: 1,
        fence: 0,
        attempts: 0,
        updated_at: 3_000,
        next_run_at: None,
        lease: None,
        payload: false,
        result: false,
        error: false,
        kind: EventKind::Created,
    })?;
    let cancel = make_record(&RecSpec {
        state: b"cancelled",
        version: 2,
        fence: 0,
        attempts: 0,
        updated_at: 3_100,
        next_run_at: None,
        lease: None,
        payload: false,
        result: false,
        error: false,
        kind: EventKind::Cancelled,
    })?;
    push_both(&mut fast, &mut reference, &unsched, 0, None, 1_000);
    push_both(&mut fast, &mut reference, &cancel, 0, None, 1_000);
    check_parity(&fast, &reference, "unscheduled-cancel")?;
    assert!(fast.is_inline());
    Ok(())
}

#[test]
fn clock_regression_g23_matches_inline_and_spilled() -> Result<(), String> {
    let mut fast = History::default();
    let mut reference = History::default();
    let specs = [
        (
            b"queued".as_slice(),
            1,
            0,
            5_000,
            Some(5_000),
            None,
            EventKind::Created,
        ),
        (
            b"running",
            2,
            1,
            4_000,
            Some(15_000),
            Some((b"w1".as_slice(), 15_000)),
            EventKind::Claimed,
        ),
        (
            b"running",
            3,
            2,
            3_000,
            Some(20_000),
            Some((b"w2".as_slice(), 20_000)),
            EventKind::Claimed,
        ),
        (b"completed", 4, 2, 2_000, None, None, EventKind::Completed),
    ];
    for (idx, (state, version, fence, updated_at, next_run_at, lease, kind)) in
        specs.into_iter().enumerate()
    {
        let rec = make_record(&RecSpec {
            state,
            version,
            fence,
            attempts: 0,
            updated_at,
            next_run_at,
            lease,
            payload: true,
            result: kind == EventKind::Completed,
            error: false,
            kind,
        })?;
        push_both(&mut fast, &mut reference, &rec, 1, None, 1_000);
        check_parity(&fast, &reference, &format!("g23-step-{idx}"))?;
    }
    assert!(!fast.is_inline());
    Ok(())
}
