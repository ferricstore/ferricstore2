mod corrupt;

use std::collections::BTreeMap;

use wf_application::commands::flow::Term;
use wf_application::commands::flow::children::{ChildGroup, Wait};
use wf_application::commands::flow::create::MaxActive;
use wf_application::commands::flow::effect::Governance;
use wf_application::commands::flow::history::{HistoryEvent, HistoryKind};
use wf_application::commands::flow::record::{FlowMeta, NamedValue, Retained};
use wf_application::commands::queue::Partition;
use wf_domain::history::{EventKind, RetryHistory};
use wf_domain::lease::{Lease, LeaseToken};
use wf_domain::policy::{Backoff, BackoffKind, RetryPolicy};
use wf_domain::retry::RetryDecision;
use wf_domain::workflow::admission::{AdmissionLimits, MAX_INLINE_BYTES};
use wf_domain::workflow::restoration::{WorkflowRecordData, restore_record};
use wf_domain::workflow::{FlowValue, OnDisk, WorkflowRecord};
use wf_storage::cold::Location;
use wf_types::identity::RecordId;
use wf_types::version::{Fence, TimestampMillis};

use super::super::{
    self as image, Kept, encode_governance, encode_holdings, encode_policies, encode_record,
    encode_shared, encode_stored, encode_stubs, listed,
};
use super::Checker;

/// Whether `bytes` are an image, checked as one block.
fn validate(bytes: &[u8]) -> bool {
    let mut checker = Checker::default();
    checker.block(bytes) && checker.whole()
}

fn check_image_parity(bytes: &[u8], expected: bool, label: &str) -> Result<(), String> {
    let valid = validate(bytes);
    let decoded = image::whole::decode(bytes).is_some();
    if valid != decoded || valid != expected {
        return Err(format!(
            "{label}: expected={expected}, validate={valid}, decode={decoded}"
        ));
    }
    Ok(())
}

fn check_chunk_parity(bytes: &[u8], expected: bool, label: &str) -> Result<(), String> {
    let valid = listed::validate_chunk(bytes);
    let decoded = listed::decode_chunk(bytes).is_some();
    if valid != decoded || valid != expected {
        return Err(format!(
            "{label}: expected={expected}, validate_chunk={valid}, decode_chunk={decoded}"
        ));
    }
    Ok(())
}

fn append_empty_sections(out: &mut Vec<u8>) {
    // shared(0), policies(0), governance(0), listed(low=0, gone=0), holdings(0), stored(0).
    for _ in 0..7 {
        out.extend_from_slice(&0_u64.to_be_bytes());
    }
}

fn valid_record(running: bool) -> Result<WorkflowRecord, String> {
    let limits = AdmissionLimits::new(MAX_INLINE_BYTES, usize::MAX, 1)
        .map_err(|err| format!("limits: {err:?}"))?;
    let lease = running.then(|| -> Result<Lease, String> {
        Ok(Lease {
            worker: b"worker-1".into(),
            token: LeaseToken::from_slice(b"tok-1").map_err(|err| format!("tok: {err:?}"))?,
            deadline: TimestampMillis::new(20_000),
        })
    });
    let lease = lease.transpose()?;
    let data = WorkflowRecordData {
        id: RecordId::new(b"f1".to_vec()).map_err(|err| format!("id: {err:?}"))?,
        workflow_type: b"order".to_vec(),
        state: if running {
            b"running".as_slice()
        } else {
            b"queued".as_slice()
        }
        .to_vec(),
        version: if running { 2 } else { 1 },
        fence: Fence::new(u64::from(running)),
        attempts: 0,
        created_at: TimestampMillis::new(1_000),
        updated_at: TimestampMillis::new(2_000),
        next_run_at: Some(TimestampMillis::new(if running { 20_000 } else { 2_000 })),
        run_state: running.then(|| b"queued".to_vec()),
        lease,
        payload: Some(if running {
            FlowValue::OnDisk(Box::new(OnDisk {
                file: 2,
                offset: 64,
                length: 128,
            }))
        } else {
            FlowValue::Bytes(b"hello".to_vec())
        }),
        result: None,
        error: None,
        latest_kind: if running {
            EventKind::Claimed
        } else {
            EventKind::Created
        },
        latest_version: if running { 2 } else { 1 },
        latest_fence: Fence::new(u64::from(running)),
    };
    restore_record(data, limits).map_err(|err| format!("restore: {err:?}"))
}

fn rich_meta(with_group: bool) -> FlowMeta {
    let mut meta = FlowMeta {
        parent_flow_id: Some(b"parent-1".to_vec()),
        correlation_id: Some(b"corr-1".to_vec()),
        max_active_ms: Some(if with_group {
            MaxActive::Infinity
        } else {
            MaxActive::Ms(60_000)
        }),
        ttl_ms: Some(10_000),
        rewound_to: Some(b"1000-1".to_vec()),
        indexed_attributes: vec![String::from("tier")],
        indexed_state_meta: Some(String::from("owner")),
        payload_ref: Some(b"ref:p".to_vec()),
        ..FlowMeta::default()
    };
    meta.attributes.insert(
        String::from("tier"),
        Term::List(vec![
            Term::Nil,
            Term::Bool(true),
            Term::Bool(false),
            Term::Int(-42),
            Term::Float(3.5),
            Term::Bin(b"gold".to_vec()),
        ]),
    );
    meta.state_meta.insert(
        String::from("queued"),
        BTreeMap::from([(String::from("owner"), Term::text("team-a"))]),
    );
    meta.values
        .insert(b"doc".to_vec(), NamedValue::new(1, b"val".to_vec()));
    meta.signal_keys.insert(b"k1".to_vec(), b"d1".to_vec());
    meta.value_refs.insert(b"r1".to_vec(), b"ref:1".to_vec());
    meta.retained
        .insert((1, b"doc".to_vec(), 1), Retained::Bytes(b"old".to_vec()));
    if with_group {
        let mut group = ChildGroup::new(Wait::All, true, false, b"done".to_vec(), b"err".to_vec());
        group.request_hash = b"h1".to_vec();
        group.children.insert(b"c1".to_vec(), b"c1".to_vec());
        group
            .child_partitions
            .insert(b"c1".to_vec(), b"p1".to_vec());
        group.sync_counts();
        meta.child_groups.insert(b"grp-1".to_vec(), group);
        meta.governance = Some(Box::new(Governance::default()));
    }
    meta
}

fn rich_events() -> Vec<HistoryEvent> {
    vec![HistoryEvent {
        kind: HistoryKind::Released,
        at: 2_000,
        version: 2,
        state: b"queued".to_vec(),
        fence: 1,
        attempts: 1,
        lease: Some((b"w1".to_vec(), 20_000)),
        next_run_at: Some(20_000),
        priority: 1,
        refs: [Some(1), None, Some(1)],
        retry: Some(RetryHistory {
            decision: RetryDecision::Exhausted,
            run_state: b"queued".to_vec(),
            next_run_at: Some(TimestampMillis::new(25_000)),
            policy: RetryPolicy {
                max_retries: 2,
                backoff: Backoff {
                    kind: BackoffKind::Linear,
                    base_ms: 50,
                    max_ms: 500,
                    jitter_pct: 5,
                },
                exhausted_to: b"failed".to_vec(),
            },
        }),
        extras: [
            Some(b"{}".to_vec().into()),
            None,
            Some(b"{}".to_vec().into()),
            None,
            None,
            None,
            Some(b"1000-1".to_vec().into()),
        ],
    }]
}

fn build_full_image() -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    let p_auto = Partition::Auto(3);
    let p_named = Partition::Named(b"tenant-a".to_vec());
    let r1 = valid_record(false)?;
    let r2 = valid_record(true)?;
    let m1 = rich_meta(false);
    // One counts releases beside its payload reference, one without any
    // (ADR-048).
    let m2 = FlowMeta {
        releases: 3,
        ..rich_meta(true)
    };
    let m3 = FlowMeta {
        releases: 0x0102_0304,
        ..FlowMeta::default()
    };
    let ev = rich_events();

    out.extend_from_slice(&4_u64.to_be_bytes());
    encode_record(
        &mut out,
        &p_auto,
        b"f1",
        1,
        (&r1, None, None),
        Kept::Resident,
    )
    .ok_or("encode r1")?;
    encode_record(
        &mut out,
        &p_named,
        b"f1",
        2,
        (&r2, Some(&m1), Some(ev.as_slice())),
        Kept::Resident,
    )
    .ok_or("encode r2")?;
    encode_record(
        &mut out,
        &p_auto,
        b"f1",
        0,
        (&r1, Some(&m2), None),
        Kept::Resident,
    )
    .ok_or("encode r3")?;
    encode_record(
        &mut out,
        &p_auto,
        b"f4",
        0,
        (&r1, Some(&m3), None),
        Kept::Resident,
    )
    .ok_or("encode r4")?;

    encode_shared(&mut out, &[(&p_auto, b"ref:s", b"bytes", Some(9_999))]).ok_or("shared")?;
    encode_policies(&mut out, &[(b"order", 1, b"pol".to_vec())]).ok_or("policies")?;
    encode_governance(
        &mut out,
        [(1_u8, b"g1".as_slice(), b"v1".as_slice())].into_iter(),
    )
    .ok_or("gov")?;
    let loc = Location {
        file: 1,
        offset: 10,
        length: 50,
    };
    listed::encode(&mut out, 500, &[(600, loc)]).ok_or("listed")?;
    let refs = vec![b"ref:s".to_vec()];
    encode_holdings(&mut out, &[((&p_auto, b"f1"), refs.as_slice())]).ok_or("holdings")?;
    let kept_key = (1_u8, b"doc".to_vec(), 1_u64);
    encode_stored(&mut out, &[((&p_auto, b"f1"), &kept_key, loc)]).ok_or("stored")?;
    Ok(out)
}

#[test]
fn valid_images_and_chunks_match_decode_parity() -> Result<(), String> {
    let mut empty_image = Vec::new();
    empty_image.extend_from_slice(&0_u64.to_be_bytes());
    append_empty_sections(&mut empty_image);
    check_image_parity(&empty_image, true, "empty-image")?;

    let full = build_full_image()?;
    check_image_parity(&full, true, "full-image")?;

    let p = Partition::Auto(1);
    let loc = Location {
        file: 4,
        offset: 128,
        length: 256,
    };
    let mut empty_chunk = Vec::new();
    encode_stubs(&mut empty_chunk, &[]).ok_or("empty chunk")?;
    check_chunk_parity(&empty_chunk, true, "empty-chunk")?;

    let mut chunk = Vec::new();
    encode_stubs(
        &mut chunk,
        &[
            (
                (&p, b"f1"),
                loc,
                (b"job", b"completed"),
                (10, 1, 90),
                (3, 1),
            ),
            ((&p, b"f2"), loc, (b"job", b"failed"), (20, 2, 95), (2, 2)),
        ],
    )
    .ok_or("multi chunk")?;
    check_chunk_parity(&chunk, true, "multi-chunk")?;
    Ok(())
}

#[test]
fn truncated_and_trailing_images_and_chunks_rejected_identically() -> Result<(), String> {
    let full = build_full_image()?;
    for cut in 0..full.len() {
        let prefix = full.get(..cut).ok_or("prefix")?;
        check_image_parity(prefix, false, &format!("image-trunc-{cut}"))?;
    }
    let mut trailing = full;
    trailing.push(0);
    check_image_parity(&trailing, false, "image-trailing")?;

    let p = Partition::Named(b"p1".to_vec());
    let loc = Location {
        file: 1,
        offset: 0,
        length: 32,
    };
    let mut chunk = Vec::new();
    encode_stubs(
        &mut chunk,
        &[((&p, b"id1"), loc, (b"t", b"completed"), (1, 0, 5), (3, 1))],
    )
    .ok_or("chunk")?;
    for cut in 0..chunk.len() {
        let prefix = chunk.get(..cut).ok_or("chunk prefix")?;
        check_chunk_parity(prefix, false, &format!("chunk-trunc-{cut}"))?;
    }
    let mut bad_len_chunk = chunk.clone();
    // Corrupt `location.length` high u32 word (offset: 8 + 4+2 + 4+3 + 16 = 37) to exceed u32::MAX.
    if let Some(byte) = bad_len_chunk.get_mut(37) {
        *byte = 1;
    }
    check_chunk_parity(&bad_len_chunk, false, "chunk-loc-len-overflow")?;
    chunk.push(0);
    check_chunk_parity(&chunk, false, "chunk-trailing")?;
    Ok(())
}

/// Every single-byte change of a full image and a stub chunk is accepted by
/// the validators exactly when the full decoders accept it, so snapshot
/// capture's check stays as strict as decoding (perf review, 10 Dec).
#[test]
fn every_single_byte_change_validates_as_it_decodes() -> Result<(), String> {
    let full = build_full_image()?;
    for at in 0..full.len() {
        for value in [0_u8, 1, 2, 3, 0x7F, 0x80, 0xFF] {
            let mut bytes = full.clone();
            if let Some(byte) = bytes.get_mut(at) {
                *byte = value;
            }
            let decoded = image::whole::decode(&bytes).is_some();
            check_image_parity(&bytes, decoded, &format!("image {at}={value}"))?;
        }
    }
    let p = Partition::Named(b"p1".to_vec());
    let loc = Location {
        file: 1,
        offset: 0,
        length: 32,
    };
    let mut chunk = Vec::new();
    encode_stubs(
        &mut chunk,
        &[
            ((&p, b"id1"), loc, (b"t", b"completed"), (1, 0, 5), (3, 1)),
            ((&p, b"id2"), loc, (b"t", b"failed"), (2, 1, 6), (2, 2)),
        ],
    )
    .ok_or("chunk")?;
    for at in 0..chunk.len() {
        for value in 0_u8..=255 {
            let mut bytes = chunk.clone();
            if let Some(byte) = bytes.get_mut(at) {
                *byte = value;
            }
            let decoded = listed::decode_chunk(&bytes).is_some();
            check_chunk_parity(&bytes, decoded, &format!("chunk {at}={value}"))?;
        }
    }
    Ok(())
}
