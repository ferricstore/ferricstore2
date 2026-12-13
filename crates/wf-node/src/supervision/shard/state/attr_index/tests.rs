//! Unit and integration tests for opt-in `policy.indexed_attributes`
//! [`AttrIndex`] across hot, in-place-claimed, cold-demoted, expired,
//! list-valued, pre-policy, and snapshot-restored Flows.

mod differential;
mod discovery;
mod plan;
mod restart;
mod upkeep;

use std::cell::RefCell;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use wf_application::commands::flow::info::{self, Kind, Read, Scope, StateFilter};
use wf_application::commands::flow::policy;
use wf_application::commands::flow::query::{self, Query};
use wf_application::commands::flow::term::{Term, map};
use wf_application::commands::flow::{FlowCommand, create};
use wf_application::commands::queue::Partition;
use wf_domain::workflow::Outcome;
use wf_storage::cold::{ColdQueue, ColdStore};

use super::super::super::command::Logged;
use super::super::policy::PolicyCommand;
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

fn shard_with_store(retention_ms: u64, store: Arc<ColdStore>) -> TestResult<ShardState> {
    let queue = Arc::new(ColdQueue::spawn(&store).map_err(|error| format!("{error:?}"))?);
    Ok(ShardState::new(
        retention_ms,
        (store, queue, (64 * 1024, Duration::ZERO)),
    ))
}

fn live_shard(retention_ms: u64) -> TestResult<ShardState> {
    let store = open_cold_store("wf-attr-index")?;
    let mut shard = shard_with_store(retention_ms, store)?;
    shard.go_live();
    Ok(shard)
}

fn set_indexed_policy(shard: &mut ShardState, flow_type: &str, attrs: &[&str]) -> TestResult {
    let list = Term::List(attrs.iter().map(|name| Term::text(name)).collect());
    let set = policy::parse_set(&map(vec![
        ("type", Term::text(flow_type)),
        ("indexed_attributes", list),
    ]))
    .map_err(|err| format!("{err:?}"))?;
    let (res, _) = shard.policy_command(PolicyCommand::Set(Box::new(set)));
    let _ = res.map_err(|err| format!("{err:?}"))?;
    Ok(())
}

fn create_flow(
    shard: &mut ShardState,
    part: &Partition,
    (id, flow_type, now): (&str, &str, u64),
    attrs: &[(&str, Term)],
) -> TestResult {
    let attr_entries: Vec<(Vec<u8>, Term)> = attrs
        .iter()
        .map(|(k, v)| (k.as_bytes().to_vec(), v.clone()))
        .collect();
    let cmd = create::parse(&map(vec![
        ("id", Term::text(id)),
        ("type", Term::text(flow_type)),
        ("state", Term::text("queued")),
        ("partition_key", Term::Bin(part.name().to_vec())),
        ("attributes", Term::Map(attr_entries)),
    ]))
    .map_err(|err| format!("{err:?}"))?;
    let (res, _) = shard.execute(now, FlowCommand::Create(Box::new(cmd)), part.clone());
    let _ = res.map_err(|err| format!("{err:?}"))?;
    Ok(())
}

fn apply_changed(shard: &mut ShardState, change: &Logged) -> TestResult {
    let outcome = shard.apply(change);
    if outcome != Ok(Outcome::Changed) {
        return Err(format!("{change:?} decided {outcome:?}").into());
    }
    Ok(())
}

fn claim_and_complete(
    shard: &mut ShardState,
    part: &Partition,
    id: &str,
    claim_at: u64,
    complete_at: Option<u64>,
) -> TestResult {
    let token = format!("tok-{id}").into_bytes();
    apply_changed(
        shard,
        &Logged::Claim {
            now: claim_at,
            partition: part.clone(),
            id: id.as_bytes().to_vec(),
            expected_state: b"queued".to_vec(),
            worker: b"w1".to_vec(),
            token: token.clone(),
            lease_ms: 60_000,
            reclaim: false,
        },
    )?;
    if let Some(done_at) = complete_at {
        apply_changed(
            shard,
            &Logged::Complete {
                now: done_at,
                partition: part.clone(),
                id: id.as_bytes().to_vec(),
                token,
                fence: 1,
                result: Some(b"done".to_vec()),
            },
        )?;
    }
    Ok(())
}

fn parse_query(fql: &str, params: &[(Vec<u8>, Term)]) -> TestResult<Query> {
    let mut fields = vec![("version", Term::text("FQL1")), ("query", Term::text(fql))];
    if !params.is_empty() {
        fields.push(("params", Term::Map(params.to_vec())));
    }
    query::parse(&map(fields)).map_err(|err| format!("parse {fql}: {err:?}").into())
}

fn stats_count(
    shard: &ShardState,
    scope: Scope,
    state: StateFilter,
    (attr, val): (&str, Term),
    now: u64,
) -> TestResult<u64> {
    let filters = std::collections::BTreeMap::from([(attr.to_owned(), val)]);
    let read = Read {
        flow_type: b"orders".to_vec(),
        scope,
        kind: Kind::Stats { state, filters },
    };
    match info::reply(&read, shard.tally(&read, now)).get(b"count") {
        Some(Term::Int(n)) => Ok(u64::try_from(*n)?),
        other => Err(format!("expected int count, got {other:?}").into()),
    }
}

fn query_count(shard: &ShardState, part: &Partition, fql: &str, now: u64) -> TestResult<i64> {
    let q = parse_query(fql, &[])?;
    let ans = shard
        .query(&q, part, now)
        .map_err(|err| format!("{err:?}"))?;
    match ans.get(b"result").and_then(|r| r.get(b"value")) {
        Some(Term::Int(n)) => Ok(*n),
        other => Err(format!("expected count result, got {other:?}").into()),
    }
}

fn record_ids(term: &Term) -> TestResult<Vec<String>> {
    let Some(Term::List(records)) = term.get(b"records") else {
        return Err(format!("expected records list, got {term:?}").into());
    };
    records
        .iter()
        .map(|rec| match rec.get(b"id") {
            Some(Term::Bin(id)) => Ok(String::from_utf8_lossy(id).into_owned()),
            other => Err(format!("missing id in {other:?}").into()),
        })
        .collect()
}

fn seed_indexed_orders(shard: &mut ShardState, part: &Partition) -> TestResult {
    let acme = ("tenant", Term::text("acme"));
    create_flow(
        shard,
        part,
        ("f-q", "orders", 1_000),
        &[acme.clone(), ("score", Term::Float(-0.0))],
    )?;
    create_flow(
        shard,
        part,
        ("f-r", "orders", 1_100),
        &[acme.clone(), ("score", Term::Float(0.0))],
    )?;
    claim_and_complete(shard, part, "f-r", 1_200, None)?;
    create_flow(
        shard,
        part,
        ("f-c1", "orders", 1_300),
        &[
            acme.clone(),
            (
                "tags",
                Term::List(vec![Term::text("vip"), Term::text("vip")]),
            ),
        ],
    )?;
    claim_and_complete(shard, part, "f-c1", 1_310, Some(1_400))?;
    create_flow(
        shard,
        part,
        ("f-c2", "orders", 1_500),
        &[acme, ("tags", Term::text("vip"))],
    )?;
    claim_and_complete(shard, part, "f-c2", 1_510, Some(1_600))?;
    create_flow(
        shard,
        part,
        ("f-b1", "orders", 1_700),
        &[("tenant", Term::text("beta"))],
    )?;
    claim_and_complete(shard, part, "f-b1", 1_710, Some(1_800))?;
    shard.cool();
    shard.settle_cold(SETTLE);
    Ok(())
}

#[test]
fn indexed_stats_and_query_answer_hot_claimed_and_cold_flows_without_cold_reads() -> TestResult {
    let mut shard = live_shard(600_000)?;
    set_indexed_policy(&mut shard, "orders", &["tenant", "tags", "score"])?;
    let part = Partition::parse(b"p1");
    seed_indexed_orders(&mut shard, &part)?;
    for cold_id in [b"f-c1".as_slice(), b"f-c2".as_slice()] {
        assert!(matches!(
            shard.records.get(&flow_key(part.clone(), cold_id.to_vec())),
            Some(Placed::Cold(_))
        ));
    }

    // Native walk DESC over hot + running + cold via AttrIndex postings.
    let fql =
        "FROM runs WHERE partition_key = 'p1' AND type = 'orders' AND attribute.tenant = 'acme'";
    let q1 = parse_query(
        &format!("{fql} ORDER BY updated_at_ms DESC LIMIT 2 RETURN RECORDS (run_id)"),
        &[],
    )?;
    let p1 = shard
        .query(&q1, &part, 2_000)
        .map_err(|e| format!("{e:?}"))?;
    assert_eq!(record_ids(&p1)?, vec!["f-c2", "f-c1"]);
    let cur = p1
        .get(b"page")
        .and_then(|p| p.get(b"cursor"))
        .cloned()
        .ok_or("cursor")?;
    let q2 = parse_query(
        &format!("{fql} ORDER BY updated_at_ms DESC LIMIT 2 CURSOR @c RETURN RECORDS (run_id)"),
        &[(b"c".to_vec(), cur)],
    )?;
    assert_eq!(
        record_ids(
            &shard
                .query(&q2, &part, 2_000)
                .map_err(|e| format!("{e:?}"))?
        )?,
        vec!["f-r", "f-q"]
    );

    // Swap in an empty ColdStore so ANY cold disk read would fail / drop data.
    shard.cold.reader = RefCell::new(open_cold_store("wf-attr-index-missing")?.reader_handle());
    let scope = Scope::Partition(part.clone());
    let stats = |st, k, v, t| stats_count(&shard, scope.clone(), st, (k, v), t);
    let acme_v = Term::text("acme");
    let running = StateFilter::Only(b"running".to_vec());
    let done = StateFilter::Only(b"completed".to_vec());
    assert_eq!(stats(StateFilter::Any, "tenant", acme_v.clone(), 2_000)?, 4);
    assert_eq!(stats(running, "tenant", acme_v.clone(), 2_000)?, 1);
    assert_eq!(stats(done, "tenant", acme_v.clone(), 2_000)?, 2);
    assert_eq!(
        stats(StateFilter::Any, "tags", Term::text("vip"), 2_000)?,
        2
    );
    assert_eq!(
        stats(StateFilter::Any, "score", Term::Float(0.0), 2_000)?,
        2
    );
    assert_eq!(
        query_count(&shard, &part, &format!("{fql} RETURN COUNT"), 2_000)?,
        4
    );
    let ranged = format!("{fql} AND updated_at_ms BETWEEN 1200 AND 1500 RETURN COUNT");
    assert_eq!(query_count(&shard, &part, &ranged, 2_000)?, 2);
    let miss = "FROM runs WHERE partition_key = 'p1' AND type = 'orders' AND attribute.tenant = 'nobody' RETURN COUNT";
    assert_eq!(query_count(&shard, &part, miss, 2_000)?, 0);
    // After retention expires (1400 + 600_000 = 601_400), STATS excludes expired cold Flow in RAM.
    assert_eq!(stats(StateFilter::Any, "tenant", acme_v, 601_500)?, 3);
    Ok(())
}

#[test]
fn pre_policy_write_falls_back_for_query_and_single_state_stats_while_state_any_stays_future_only()
-> TestResult {
    let mut shard = live_shard(600_000)?;
    let part = Partition::parse(b"p1");
    let acme = [("tenant", Term::text("acme"))];
    create_flow(&mut shard, &part, ("pre", "orders", 1_000), &acme)?;
    set_indexed_policy(&mut shard, "orders", &["tenant"])?;
    create_flow(&mut shard, &part, ("post", "orders", 1_100), &acme)?;

    let fql = "FROM runs WHERE partition_key = 'p1' AND type = 'orders' AND attribute.tenant = 'acme' RETURN COUNT";
    let scope = Scope::Partition(part.clone());
    let queued = StateFilter::Only(b"queued".to_vec());
    let pair = ("tenant", Term::text("acme"));
    assert_eq!(query_count(&shard, &part, fql, 2_000)?, 2);
    assert_eq!(
        stats_count(&shard, scope.clone(), queued, pair.clone(), 2_000)?,
        2
    );
    assert_eq!(
        stats_count(&shard, scope, StateFilter::Any, pair, 2_000)?,
        1
    );
    Ok(())
}

#[test]
fn restored_cold_flag_disables_attr_index_and_expiry_prunes_postings() -> TestResult {
    let mut shard = live_shard(1_000)?;
    set_indexed_policy(&mut shard, "orders", &["tenant"])?;
    let part = Partition::Auto(0);
    create_flow(
        &mut shard,
        &part,
        ("auto-1", "orders", 100),
        &[("tenant", Term::text("acme"))],
    )?;
    claim_and_complete(&mut shard, &part, "auto-1", 110, Some(200))?;
    shard.cool();
    shard.settle_cold(SETTLE);

    let auto_stats = |s: &ShardState, now| {
        stats_count(
            s,
            Scope::Auto,
            StateFilter::Any,
            ("tenant", Term::text("acme")),
            now,
        )
    };
    assert_eq!(auto_stats(&shard, 500)?, 1);
    shard.attr_index.mark_restored_cold();
    assert!(shard.attr_index.restored_cold());
    assert_eq!(auto_stats(&shard, 500)?, 1);
    assert!(shard.sweep(5_000, 16).is_some());
    shard.prune_empty_indexes();
    shard.pack_indexes();
    assert_eq!(auto_stats(&shard, 5_000)?, 0);
    Ok(())
}
