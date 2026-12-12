use std::collections::BTreeMap;

use wf_domain::history::EventKind;
use wf_domain::lease::{Lease, LeaseToken};
use wf_domain::workflow::admission::{AdmissionLimits, MAX_INLINE_BYTES};
use wf_domain::workflow::restoration::{WorkflowRecordData, restore_record};
use wf_domain::workflow::{FlowValue, OnDisk, WorkflowRecord};
use wf_types::identity::RecordId;
use wf_types::version::{Fence, TimestampMillis};

use crate::commands::flow::children::{ChildGroup, Wait};
use crate::commands::flow::create::MaxActive;
use crate::commands::flow::record::{FlowMeta, Include, NamedValue, Values, View};
use crate::commands::flow::term::Term;
use crate::commands::flow::value_codec;
use crate::routing::Partition;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn flip(&mut self) -> bool {
        self.next() & 1 == 1
    }

    fn pick(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }
}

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

fn rand_flow_value(rng: &mut Rng) -> Option<FlowValue> {
    match rng.pick(4) {
        0 => None,
        1 => Some(FlowValue::Bytes(vec![
            b'x';
            usize::try_from(rng.pick(160))
                .unwrap_or(0)
        ])),
        2 => {
            let term = if rng.flip() {
                Term::Map(vec![(
                    b"n".to_vec(),
                    Term::Int(i64::try_from(rng.pick(999)).unwrap_or(0)),
                )])
            } else {
                Term::List(vec![Term::Bool(rng.flip()), Term::Nil, Term::text("val")])
            };
            value_codec::store(&term).map(FlowValue::Bytes)
        }
        _ => Some(FlowValue::OnDisk(Box::new(OnDisk {
            file: 1 + rng.pick(8),
            offset: rng.pick(8192),
            length: u32::try_from(1 + rng.pick(100_000)).unwrap_or(1),
        }))),
    }
}

fn rand_record(rng: &mut Rng, idx: usize) -> Result<WorkflowRecord, String> {
    let limits =
        AdmissionLimits::new(MAX_INLINE_BYTES, usize::MAX, 1).map_err(|e| e.to_string())?;
    let mode = rng.pick(6);
    let (state, latest_kind, lease, result, error, next_run_at) = match mode {
        0 => (
            b"queued".as_slice(),
            EventKind::Created,
            None,
            None,
            None,
            rng.flip()
                .then(|| TimestampMillis::new(12_000 + rng.pick(5_000))),
        ),
        1 => {
            let deadline = TimestampMillis::new(20_000 + rng.pick(50_000));
            (
                b"running".as_slice(),
                EventKind::Claimed,
                Some(Lease {
                    worker: format!("w{}", rng.pick(9)).into_bytes().into(),
                    token: LeaseToken::from_slice(format!("tok-{idx}").as_bytes())
                        .map_err(|e| e.to_string())?,
                    deadline,
                }),
                None,
                if rng.flip() {
                    rand_flow_value(rng)
                } else {
                    None
                },
                Some(deadline),
            )
        }
        2 => (
            b"completed".as_slice(),
            EventKind::Completed,
            None,
            rand_flow_value(rng),
            None,
            None,
        ),
        3 => (
            b"failed".as_slice(),
            EventKind::Failed,
            None,
            None,
            rand_flow_value(rng),
            None,
        ),
        4 => (
            b"cancelled".as_slice(),
            EventKind::Cancelled,
            None,
            None,
            None,
            None,
        ),
        _ => (
            b"review".as_slice(),
            EventKind::Transitioned,
            None,
            rand_flow_value(rng),
            rand_flow_value(rng),
            rng.flip()
                .then(|| TimestampMillis::new(12_000 + rng.pick(5_000))),
        ),
    };
    let version = 1 + rng.pick(20);
    let fence = Fence::new(1 + rng.pick(5));
    restore_record(
        WorkflowRecordData {
            id: RecordId::new(format!("diff-{idx}").into_bytes()).map_err(|e| e.to_string())?,
            workflow_type: format!("t{}", rng.pick(4)).into_bytes(),
            state: state.to_vec(),
            version,
            fence,
            attempts: if mode == 0 { 0 } else { 1 + rng.pick(5) },
            created_at: TimestampMillis::new(1_000 + rng.pick(5_000)),
            updated_at: TimestampMillis::new(6_000 + rng.pick(5_000)),
            next_run_at,
            run_state: rng.flip().then(|| b"step-a".to_vec()),
            lease,
            payload: rand_flow_value(rng),
            result,
            error,
            latest_kind,
            latest_version: version,
            latest_fence: fence,
        },
        limits,
    )
    .map_err(|e| e.to_string())
}

fn rand_meta(rng: &mut Rng) -> FlowMeta {
    let mut meta = FlowMeta {
        parent_flow_id: rng.flip().then(|| b"par-1".to_vec()),
        parent_partition_key: rng.flip().then(|| b"pp-1".to_vec()),
        root_flow_id: rng.flip().then(|| b"root-1".to_vec()),
        correlation_id: rng.flip().then(|| b"corr-9".to_vec()),
        max_active_ms: match rng.pick(3) {
            0 => None,
            1 => Some(MaxActive::Ms(1_000 + rng.pick(60_000))),
            _ => Some(MaxActive::Infinity),
        },
        ttl_ms: rng.flip().then(|| 1_000 + rng.pick(90_000)),
        terminal_until: rng.flip().then(|| 90_000 + rng.pick(90_000)),
        rewound_to: rng.flip().then(|| b"ev-3".to_vec()),
        payload_ref: rng.flip().then(|| b"f:{fa:1}:v:s:p:1".to_vec()),
        ..FlowMeta::default()
    };
    if rng.flip() {
        meta.indexed_attributes = vec!["env".to_owned(), "tier".to_owned()];
        meta.attributes.insert("env".to_owned(), Term::text("prod"));
        meta.attributes.insert(
            "score".to_owned(),
            Term::Int(i64::try_from(rng.pick(100)).unwrap_or(0)),
        );
        meta.attributes
            .insert("flag".to_owned(), Term::Bool(rng.flip()));
    }
    if rng.flip() {
        let mut inner = BTreeMap::new();
        inner.insert("phase".to_owned(), Term::text("verify"));
        inner.insert("n".to_owned(), Term::Int(3));
        meta.state_meta.insert("running".to_owned(), inner);
    }
    if rng.flip() {
        meta.signal_keys.insert(b"sig-1".to_vec(), b"dgst".to_vec());
    }
    if rng.flip() {
        let mut group = ChildGroup {
            wait: [Wait::All, Wait::Any, Wait::None]
                .get(usize::try_from(rng.pick(3)).unwrap_or(0))
                .copied()
                .unwrap_or(Wait::All),
            fail_parent: rng.flip(),
            cancel_children: rng.flip(),
            success: b"done".to_vec(),
            failure: b"failed".to_vec(),
            request_hash: b"h1".to_vec(),
            children: BTreeMap::from([(b"c1".to_vec(), b"completed".to_vec())]),
            child_partitions: BTreeMap::from([(b"c1".to_vec(), b"p1".to_vec())]),
            results: BTreeMap::from([(
                b"c1".to_vec(),
                (b"completed".to_vec(), Some(b"ref-r".to_vec()), None),
            )]),
            resolved: rng.flip().then(|| b"success".to_vec()),
        };
        if rng.flip() {
            group.children.insert(b"c2".to_vec(), b"running".to_vec());
        }
        meta.child_groups.insert(b"g1".to_vec(), group);
    }
    if rng.flip() {
        meta.values.insert(
            b"a".to_vec(),
            NamedValue {
                version: 1,
                bytes: b"alpha".to_vec(),
            },
        );
        meta.values.insert(
            b"b".to_vec(),
            NamedValue {
                version: 2,
                bytes: value_codec::store(&Term::Int(42)).unwrap_or_default(),
            },
        );
    }
    if rng.flip() {
        meta.value_refs
            .insert(b"ext".to_vec(), b"f:{fa:1}:v:s:k:1".to_vec());
    }
    meta
}

#[test]
fn randomized_differential_encode_term_into_matches_view_term() -> Result<(), String> {
    let mut rng = Rng(0x5EED_10C0_CAFE_BABE);
    let max_opts = [0_u64, 32, 96, 65_536];
    for idx in 0..256 {
        let record = rand_record(&mut rng, idx)?;
        let meta = rand_meta(&mut rng);
        let partition = if rng.flip() {
            Partition::Auto(u8::try_from(rng.pick(64)).unwrap_or(0))
        } else {
            Partition::parse(format!("tenant-{}", rng.pick(8)).as_bytes())
        };
        let view = View {
            record: &record,
            partition: &partition,
            priority: u8::try_from(rng.pick(3)).unwrap_or(0),
            meta: &meta,
            indexed_state_meta: rng.flip().then_some("phase"),
        };
        let values = match rng.pick(3) {
            0 => Values::None,
            1 => Values::All,
            _ => Values::Names(vec![
                b"b".to_vec(),
                b"a".to_vec(),
                b"b".to_vec(),
                b"z".to_vec(),
            ]),
        };
        let include = Include {
            payload: rng.flip(),
            max_bytes: max_opts
                .get(usize::try_from(rng.pick(4)).unwrap_or(0))
                .copied()
                .unwrap_or(65_536),
            values,
        };
        check_matches_term(&view, &include)?;
    }
    Ok(())
}
