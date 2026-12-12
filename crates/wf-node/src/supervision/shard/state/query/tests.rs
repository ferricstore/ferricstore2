//! End-to-end Wave 2 tests over real cold-settled `ShardState` records:
//! zero-copy `image::project` parity, stub-only top-k & count, adaptive cold
//! native walk, `ColdCache` hit + corruption fault contract, cold
//! `FLOW.STATS`/`ATTRIBUTES`, cold `FLOW.VALUE.MGET` batching, and
//! `FROM events` cursor pagination.

mod cold_suite;
mod differential;
mod fast_paths;
mod hot_cold;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use wf_application::commands::flow::query::{self, Query, eval, run};
use wf_application::commands::flow::record::Include;
use wf_application::commands::flow::term::{Term, map};
use wf_application::commands::flow::value::ValueRef;
use wf_application::commands::flow::{FlowCommand, create, value};
use wf_application::commands::queue::Partition;
use wf_domain::workflow::Outcome;
use wf_storage::cold::{ColdQueue, ColdStore};

use super::super::super::command::Logged;
use super::super::super::image::project::{
    ExtractedValue, extract_cold_value, scan_attributes, scan_query_row,
};
use super::super::records::Placed;
use super::super::{ShardState, flow_key};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const SETTLE: Duration = Duration::from_secs(30);
static NEXT: AtomicU64 = AtomicU64::new(0);

fn open_cold_store(prefix: &str) -> TestResult<Arc<ColdStore>> {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    let dir = std::env::temp_dir().join(format!(
        "{prefix}-{}-{nanos}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    ColdStore::open(&dir).map_err(|error| format!("{error:?}").into())
}

fn shard() -> TestResult<ShardState> {
    let store = open_cold_store("wf-query-wave2")?;
    let queue = Arc::new(ColdQueue::spawn(&store).map_err(|error| format!("{error:?}"))?);
    Ok(ShardState::new(
        600_000,
        (store, queue, (64 * 1024, Duration::ZERO)),
    ))
}

fn parse_query(fql: &str, params: &[(Vec<u8>, Term)]) -> TestResult<Query> {
    let mut fields = vec![("version", Term::text("FQL1")), ("query", Term::text(fql))];
    if !params.is_empty() {
        fields.push(("params", Term::Map(params.to_vec())));
    }
    query::parse(&map(fields)).map_err(|failure| format!("parse {fql}: {failure:?}").into())
}

fn run_exec(
    shard: &mut ShardState,
    now: u64,
    cmd: FlowCommand,
    part: &Partition,
) -> TestResult<Term> {
    let (res, _) = shard.execute(now, cmd, part.clone());
    res.map_err(|error| format!("{error:?}").into())
}

fn apply_changed(shard: &mut ShardState, change: &Logged) -> TestResult {
    let outcome = shard.apply(change);
    if outcome != Ok(Outcome::Changed) {
        return Err(format!("{change:?} decided {outcome:?}").into());
    }
    Ok(())
}

fn create_rich_flow(
    shard: &mut ShardState,
    part: &Partition,
    (id, priority, now): (&str, u8, u64),
    attrs: &[(&str, Term)],
    complete_at: Option<u64>,
) -> TestResult {
    let attr_entries: Vec<(Vec<u8>, Term)> = attrs
        .iter()
        .map(|(k, v)| (k.as_bytes().to_vec(), v.clone()))
        .collect();
    let create_cmd = create::parse(&map(vec![
        ("id", Term::text(id)),
        ("type", Term::text("orders")),
        ("state", Term::text("queued")),
        ("priority", Term::Int(i64::from(priority))),
        ("partition_key", Term::Bin(part.name().to_vec())),
        ("payload", Term::text(&format!("pay-{id}"))),
        ("attributes", Term::Map(attr_entries)),
        (
            "values",
            Term::Map(vec![(b"doc".to_vec(), Term::text(&format!("v1-{id}")))]),
        ),
    ]))
    .map_err(|err| format!("{err:?}"))?;
    let _ = run_exec(shard, now, FlowCommand::Create(Box::new(create_cmd)), part)?;
    if let Some(done_at) = complete_at {
        let put_cmd = value::parse_put(&map(vec![
            ("owner_flow_id", Term::text(id)),
            ("partition_key", Term::Bin(part.name().to_vec())),
            ("name", Term::text("doc")),
            ("value", Term::text(&format!("v2-{id}"))),
            ("override", Term::Bool(true)),
        ]))
        .map_err(|err| format!("{err:?}"))?;
        let _ = run_exec(
            shard,
            now.saturating_add(1),
            FlowCommand::ValuePut(Box::new(put_cmd)),
            part,
        )?;
        let claim = Logged::Claim {
            now: now.saturating_add(2),
            partition: part.clone(),
            id: id.as_bytes().to_vec(),
            expected_state: b"queued".to_vec(),
            worker: b"w1".to_vec(),
            token: b"t1".to_vec(),
            lease_ms: 60_000,
            reclaim: false,
        };
        apply_changed(shard, &claim)?;
        let complete = Logged::Complete {
            now: done_at,
            partition: part.clone(),
            id: id.as_bytes().to_vec(),
            token: b"t1".to_vec(),
            fence: 1,
            result: Some(format!("res-{id}").into_bytes()),
        };
        apply_changed(shard, &complete)?;
    }
    Ok(())
}

fn create_fast_flow(shard: &mut ShardState, part: &Partition, id: &[u8], now: u64) -> TestResult {
    for change in [
        Logged::Create {
            now,
            partition: part.clone(),
            id: id.to_vec(),
            flow_type: b"jobs".to_vec(),
            state: b"queued".to_vec(),
            run_at: None,
            payload: Some(b"fast-pay".to_vec()),
            priority: 1,
        },
        Logged::Claim {
            now: now.saturating_add(1),
            partition: part.clone(),
            id: id.to_vec(),
            expected_state: b"queued".to_vec(),
            worker: b"w".to_vec(),
            token: b"t".to_vec(),
            lease_ms: 60_000,
            reclaim: false,
        },
        Logged::Complete {
            now: now.saturating_add(5),
            partition: part.clone(),
            id: id.to_vec(),
            token: b"t".to_vec(),
            fence: 1,
            result: Some(b"fast-res".to_vec()),
        },
    ] {
        apply_changed(shard, &change)?;
    }
    Ok(())
}

#[test]
fn cold_image_project_matches_decoded_view_and_extracts_retained_values() -> TestResult {
    let mut shard = shard()?;
    let part = Partition::parse(b"p0");
    create_rich_flow(
        &mut shard,
        &part,
        ("rich-1", 2, 1_000),
        &[("tier", Term::text("gold")), ("rare", Term::text("yes"))],
        Some(1_010),
    )?;
    create_fast_flow(&mut shard, &part, b"fast-1", 2_000)?;
    let defaults = shard.defaults();
    let rich_key = flow_key(part.clone(), b"rich-1".to_vec());
    let fast_key = flow_key(part, b"fast-1".to_vec());
    let expected_rich = run::row(
        shard
            .view(
                &rich_key,
                shard.hot(&rich_key).ok_or("missing hot rich-1")?,
                &defaults,
            )
            .term(&Include::default()),
    );
    let expected_fast = run::row(
        shard
            .view(
                &fast_key,
                shard.hot(&fast_key).ok_or("missing hot fast-1")?,
                &defaults,
            )
            .term(&Include::default()),
    );

    shard.cool();
    shard.settle_cold(SETTLE);
    for (key, expected) in [(&rich_key, expected_rich), (&fast_key, expected_fast)] {
        let Some(Placed::Cold(stub)) = shard.records.get(key) else {
            return Err(format!("expected cold stub for {:?}", key.1).into());
        };
        let bytes = shard.cold_store().read(stub.location())?;
        let scanned = scan_query_row(&bytes).map_err(|_| "scan_query_row failed")?;
        assert_eq!(eval::project_row(&scanned, None), expected);
    }

    let Some(Placed::Cold(rich_stub)) = shard.records.get(&rich_key) else {
        return Err("expected cold rich-1".into());
    };
    let rich_bytes = shard.cold_store().read(rich_stub.location())?;
    let (attrs, _) = scan_attributes(&rich_bytes).map_err(|_| "scan_attributes failed")?;
    assert_eq!(attrs.get("tier"), Some(&Term::text("gold")));
    assert_eq!(attrs.get("rare"), Some(&Term::text("yes")));

    let v2 = ValueRef::Named {
        owner: b"rich-1".to_vec(),
        name: b"doc".to_vec(),
        version: 2,
    };
    let v1 = ValueRef::Named {
        owner: b"rich-1".to_vec(),
        name: b"doc".to_vec(),
        version: 1,
    };
    let pay = ValueRef::Flow {
        kind: b'p',
        id: b"rich-1".to_vec(),
        version: 1,
    };
    assert!(matches!(
        extract_cold_value(&rich_bytes, shard.cold_store(), &v2, 1024),
        Some(ExtractedValue::Bytes(ref b)) if !b.is_empty()
    ));
    assert!(matches!(
        extract_cold_value(&rich_bytes, shard.cold_store(), &v1, 1024),
        Some(ExtractedValue::Bytes(ref b)) if !b.is_empty()
    ));
    assert!(matches!(
        extract_cold_value(&rich_bytes, shard.cold_store(), &pay, 3),
        Some(ExtractedValue::Omitted(_))
    ));
    Ok(())
}
