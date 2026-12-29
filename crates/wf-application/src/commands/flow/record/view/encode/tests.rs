use std::collections::BTreeMap;

use wf_domain::history::EventKind;
use wf_domain::lease::{Lease, LeaseToken};
use wf_domain::workflow::admission::{AdmissionLimits, MAX_INLINE_BYTES};
use wf_domain::workflow::restoration::{WorkflowRecordData, restore_record};
use wf_domain::workflow::{FlowValue, OnDisk, WorkflowRecord};
use wf_types::identity::RecordId;
use wf_types::version::{Fence, TimestampMillis};

use crate::commands::flow::create::MaxActive;
use crate::commands::flow::pages::Pages;
use crate::commands::flow::record::{FlowMeta, Include, NamedValue, Values, View};
use crate::commands::flow::term::Term;
use crate::commands::flow::value_codec;
use crate::routing::Partition;

fn check_matches_term(view: &View<'_>, include: &Include) -> Result<(), String> {
    let mut expected = Vec::new();
    view.term(include)
        .encode(&mut expected)
        .ok_or("term encode failed")?;
    let mut actual = Vec::new();
    view.encode_term_into(include, &mut actual)
        .ok_or("direct encode failed")?;
    if actual != expected {
        return Err(format!("mismatch: actual={actual:?} expected={expected:?}"));
    }
    Ok(())
}

fn sample_limits() -> Result<AdmissionLimits, String> {
    AdmissionLimits::new(MAX_INLINE_BYTES, usize::MAX, 1).map_err(|e| e.to_string())
}

fn sample_completed_record() -> Result<WorkflowRecord, String> {
    let term_payload = value_codec::store(&Term::Map(vec![(b"k".to_vec(), Term::Int(7))]))
        .ok_or("store failed")?;
    restore_record(
        WorkflowRecordData {
            id: RecordId::new(b"flow-99".to_vec()).map_err(|e| e.to_string())?,
            workflow_type: b"orders".to_vec(),
            state: b"completed".to_vec(),
            version: 4,
            fence: Fence::new(2),
            attempts: 1,
            created_at: TimestampMillis::new(10_000),
            updated_at: TimestampMillis::new(15_000),
            next_run_at: None,
            run_state: Some(b"step1".to_vec()),
            lease: None,
            payload: Some(FlowValue::Bytes(term_payload)),
            result: Some(FlowValue::Bytes(vec![b'R'; 128])),
            error: None,
            latest_kind: EventKind::Completed,
            latest_version: 4,
            latest_fence: Fence::new(2),
        },
        sample_limits()?,
    )
    .map_err(|e| e.to_string())
}

#[test]
fn direct_view_encoding_matches_plain_records() -> Result<(), String> {
    let term_payload = value_codec::store(&Term::Map(vec![(b"k".to_vec(), Term::Int(7))]))
        .ok_or("store failed")?;
    let running = restore_record(
        WorkflowRecordData {
            id: RecordId::new(b"flow-42".to_vec()).map_err(|e| e.to_string())?,
            workflow_type: b"orders".to_vec(),
            state: b"running".to_vec(),
            version: 3,
            fence: Fence::new(2),
            attempts: 2,
            created_at: TimestampMillis::new(10_000),
            updated_at: TimestampMillis::new(12_000),
            next_run_at: Some(TimestampMillis::new(40_000)),
            run_state: Some(b"step1".to_vec()),
            lease: Some(Lease {
                worker: b"w1".as_slice().into(),
                token: LeaseToken::from_slice(b"tok-1").map_err(|e| e.to_string())?,
                deadline: TimestampMillis::new(40_000),
            }),
            payload: Some(FlowValue::Bytes(term_payload)),
            result: None,
            error: Some(FlowValue::OnDisk(Box::new(OnDisk {
                file: 1,
                offset: 64,
                length: 100_000,
            }))),
            latest_kind: EventKind::Claimed,
            latest_version: 3,
            latest_fence: Fence::new(2),
        },
        sample_limits()?,
    )
    .map_err(|e| e.to_string())?;
    let completed = sample_completed_record()?;
    let partition = Partition::parse(b"tenant-a");
    let plain = FlowMeta::default();
    for record in [&running, &completed] {
        let view = View {
            record,
            partition: &partition,
            priority: 1,
            meta: &plain,
            indexed_state_meta: None,
        };
        for include in [
            Include::default(),
            Include {
                payload: true,
                max_bytes: 65_536,
                values: Values::None,
                value_max_bytes: None,
            },
            Include {
                payload: true,
                max_bytes: 64,
                values: Values::None,
                value_max_bytes: None,
            },
        ] {
            check_matches_term(&view, &include)?;
        }
    }
    Ok(())
}

#[test]
fn direct_view_encoding_matches_rich_meta() -> Result<(), String> {
    let completed = sample_completed_record()?;
    let partition = Partition::parse(b"tenant-a");
    let mut values = Pages::new();
    values.insert(b"v1".to_vec(), NamedValue::new(2, b"hello".to_vec()));
    let mut value_refs = Pages::new();
    value_refs.insert(b"ext".to_vec(), b"f:{fa:1}:v:s:abc:1".to_vec());
    let mut attrs = BTreeMap::new();
    attrs.insert("env".to_owned(), Term::text("prod"));
    let rich = FlowMeta {
        parent_flow_id: Some(b"parent-1".to_vec()),
        parent_partition_key: Some(b"tenant-a".to_vec()),
        root_flow_id: Some(b"root-1".to_vec()),
        correlation_id: Some(b"corr-1".to_vec()),
        retention_ttl_ms: 90_000,
        max_active_ms: Some(MaxActive::Ms(30_000)),
        ttl_ms: Some(5_000),
        rewound_to: Some(b"ev-1".to_vec()),
        indexed_attributes: vec!["env".to_owned()],
        attributes: attrs,
        values,
        value_refs,
        payload_ref: Some(b"f:{fa:1}:v:s:p1:1".to_vec()),
        ..FlowMeta::default()
    };
    let rich_view = View {
        record: &completed,
        partition: &partition,
        priority: 2,
        meta: &rich,
        indexed_state_meta: Some("phase"),
    };
    for include in [
        Include::default(),
        Include {
            payload: true,
            max_bytes: 65_536,
            values: Values::All,
            value_max_bytes: None,
        },
        Include {
            payload: true,
            max_bytes: 65_536,
            values: Values::Names(vec![b"v1".to_vec(), b"missing".to_vec()]),
            value_max_bytes: None,
        },
        Include {
            values: Values::All,
            value_max_bytes: Some(4),
            ..Include::default()
        },
    ] {
        check_matches_term(&rich_view, &include)?;
    }
    Ok(())
}
