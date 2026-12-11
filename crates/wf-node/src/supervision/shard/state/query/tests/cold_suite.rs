//! Cold query, count, adaptive walk, stats, mget, cache, events, and fault
//! contract integration tests.

use std::cell::RefCell;
use std::collections::BTreeMap;

use wf_application::commands::flow::info::{self, Kind, Read, Scope, StateFilter};
use wf_application::commands::flow::term::{Term, map};
use wf_application::commands::flow::{FlowCommand, get, history, keys};
use wf_application::commands::queue::{Partition, ServiceError};

use super::super::super::records::Placed;
use super::super::super::{ShardState, flow_key};
use super::{SETTLE, TestResult, create_rich_flow, open_cold_store, parse_query, run_exec, shard};

fn record_ids(reply: &Term) -> Vec<String> {
    let Some(Term::List(records)) = reply.get(b"records") else {
        return Vec::new();
    };
    records
        .iter()
        .filter_map(|row| match row.get(b"id") {
            Some(Term::Bin(bytes)) => Some(String::from_utf8_lossy(bytes).into_owned()),
            _ => None,
        })
        .collect()
}

fn seed_twenty_mixed_flows(shard: &mut ShardState, part: &Partition) -> TestResult {
    for idx in 0_u64..20 {
        let id = format!("f-{idx:02}");
        let priority = u8::try_from(idx % 3).unwrap_or(0);
        let tier = if idx % 2 == 0 { "gold" } else { "silver" };
        let rare = if idx % 5 == 0 { "yes" } else { "no" };
        let done_at = (idx < 18).then(|| 10_000_u64.saturating_add(idx.saturating_mul(10)));
        create_rich_flow(
            shard,
            part,
            (&id, priority, 5_000_u64.saturating_add(idx)),
            &[("tier", Term::text(tier)), ("rare", Term::text(rare))],
            done_at,
        )?;
    }
    shard.cool();
    shard.settle_cold(SETTLE);
    Ok(())
}

#[test]
fn cold_stub_topk_count_adaptive_walk_stats_and_mget_work_end_to_end() -> TestResult {
    let mut shard = shard()?;
    let part = Partition::parse(b"p0");
    seed_twenty_mixed_flows(&mut shard, &part)?;

    // 1. Stub-only COUNT (priority = 0 -> indices 0,3,6,9,12,15,18 = 7 flows).
    let q_stub_count = parse_query(
        "FROM runs WHERE partition_key = 'p0' AND priority = 0 RETURN COUNT",
        &[],
    )?;
    let r_stub_count = shard.query(&q_stub_count, &part, 50_000)?;
    assert_eq!(
        r_stub_count.get(b"result").and_then(|r| r.get(b"value")),
        Some(&Term::Int(7))
    );

    // 2. Attribute COUNT (tier = 'gold' -> 10 flows).
    let q_attr_count = parse_query(
        "FROM runs WHERE partition_key = 'p0' AND attribute.tier = 'gold' RETURN COUNT",
        &[],
    )?;
    let r_attr_count = shard.query(&q_attr_count, &part, 50_000)?;
    assert_eq!(
        r_attr_count.get(b"result").and_then(|r| r.get(b"value")),
        Some(&Term::Int(10))
    );

    // 3. Stub-only ORDER BY priority DESC LIMIT 4 + cursor pagination.
    let q_prio1 = parse_query(
        "FROM runs WHERE partition_key = 'p0' ORDER BY priority DESC LIMIT 4 RETURN RECORDS (run_id, priority)",
        &[],
    )?;
    let p1 = shard.query(&q_prio1, &part, 50_000)?;
    let ids1 = record_ids(&p1);
    assert_eq!(ids1.len(), 4);
    let cursor = p1
        .get(b"page")
        .and_then(|p| p.get(b"cursor"))
        .cloned()
        .ok_or("expected cursor")?;
    let q_prio2 = parse_query(
        "FROM runs WHERE partition_key = 'p0' ORDER BY priority DESC LIMIT 4 CURSOR @c RETURN RECORDS (run_id, priority)",
        &[(b"c".to_vec(), cursor)],
    )?;
    let p2 = shard.query(&q_prio2, &part, 50_000)?;
    let ids2 = record_ids(&p2);
    assert_eq!(ids2.len(), 4);
    assert!(ids1.iter().all(|id| !ids2.contains(id)));

    // 4. Adaptive cold native walk with sparse attribute filter (rare = 'yes' -> 0,5,10,15).
    let q_rare1 = parse_query(
        "FROM runs WHERE partition_key = 'p0' AND attribute.rare = 'yes' ORDER BY updated_at_ms DESC LIMIT 2 RETURN RECORDS (run_id)",
        &[],
    )?;
    let rw1 = shard.query(&q_rare1, &part, 50_000)?;
    assert_eq!(record_ids(&rw1), vec!["f-15", "f-10"]);
    let rcursor = rw1
        .get(b"page")
        .and_then(|p| p.get(b"cursor"))
        .cloned()
        .ok_or("expected rare cursor")?;
    let q_rare2 = parse_query(
        "FROM runs WHERE partition_key = 'p0' AND attribute.rare = 'yes' ORDER BY updated_at_ms DESC LIMIT 2 CURSOR @c RETURN RECORDS (run_id)",
        &[(b"c".to_vec(), rcursor)],
    )?;
    let rw2 = shard.query(&q_rare2, &part, 50_000)?;
    assert_eq!(record_ids(&rw2), vec!["f-05", "f-00"]);

    // 5. Cold FLOW.STATS with attribute filter (batch cold scan_attributes).
    let mut filters = BTreeMap::new();
    filters.insert("tier".to_owned(), Term::text("gold"));
    let read = Read {
        flow_type: b"orders".to_vec(),
        scope: Scope::Partition(part.clone()),
        kind: Kind::Stats {
            state: StateFilter::Only(b"completed".to_vec()),
            filters,
        },
    };
    let tally = shard.tally(&read, 50_000);
    let stats_reply = info::reply(&read, tally);
    assert_eq!(stats_reply.get(b"count"), Some(&Term::Int(9)));

    // 6. Cold FLOW.VALUE.MGET batch across multiple cold Flows + duplicate refs to same Flow.
    let ref_pay_0 = keys::value_ref(&part, 'p', b"f-00", 1);
    let ref_res_0 = keys::value_ref(&part, 'r', b"f-00", 1);
    let ref_v1_0 = keys::named_value_ref(&part, b"f-00", b"doc", 1);
    let ref_v2_5 = keys::named_value_ref(&part, b"f-05", b"doc", 2);
    let replies = shard.read_values(
        50_000,
        vec![(0, ref_pay_0), (1, ref_res_0), (2, ref_v1_0), (3, ref_v2_5)],
        64 * 1024,
    );
    assert_eq!(replies.len(), 4);
    assert_eq!(
        replies.first().map(|(_, t)| t),
        Some(&Term::text("pay-f-00"))
    );
    assert_eq!(
        replies.get(1).map(|(_, t)| t),
        Some(&Term::text("res-f-00"))
    );
    assert_eq!(replies.get(2).map(|(_, t)| t), Some(&Term::text("v1-f-00")));
    assert_eq!(replies.get(3).map(|(_, t)| t), Some(&Term::text("v2-f-05")));
    Ok(())
}

#[test]
fn cold_cache_serves_get_history_paginates_events_and_propagates_unavailable() -> TestResult {
    let mut shard = shard()?;
    let part = Partition::parse(b"p0");
    create_rich_flow(&mut shard, &part, ("c-1", 0, 1_000), &[], Some(1_010))?;
    create_rich_flow(&mut shard, &part, ("c-2", 0, 2_000), &[], Some(2_010))?;
    shard.cool();
    shard.settle_cold(SETTLE);

    let get_c1 = get::parse(&map(vec![
        ("id", Term::text("c-1")),
        ("partition_key", Term::text("p0")),
    ]))
    .map_err(|err| format!("{err:?}"))?;
    let g1 = run_exec(&mut shard, 3_000, FlowCommand::Get(get_c1.clone()), &part)?;
    let g2 = run_exec(&mut shard, 3_001, FlowCommand::Get(get_c1), &part)?;
    assert_eq!(g1, g2);
    assert!(matches!(
        shard.records.get(&flow_key(part.clone(), b"c-1".to_vec())),
        Some(Placed::Cold(_))
    ));

    // FROM events pagination ASC over c-1's 4 history events.
    let eq1 = parse_query(
        "FROM events WHERE partition_key = 'p0' AND run_id = 'c-1' ORDER BY event_id ASC LIMIT 2 RETURN RECORDS (event_id)",
        &[],
    )?;
    let ep1 = shard.query(&eq1, &part, 3_002)?;
    let ecursor = ep1
        .get(b"page")
        .and_then(|p| p.get(b"cursor"))
        .cloned()
        .ok_or("expected event cursor")?;
    let eq2 = parse_query(
        "FROM events WHERE partition_key = 'p0' AND run_id = 'c-1' ORDER BY event_id ASC LIMIT 2 CURSOR @c RETURN RECORDS (event_id)",
        &[(b"c".to_vec(), ecursor)],
    )?;
    let ep2 = shard.query(&eq2, &part, 3_003)?;
    let count_records = |term: &Term| match term.get(b"records") {
        Some(Term::List(items)) => items.len(),
        _ => 0,
    };
    assert_eq!(count_records(&ep1), 2);
    assert_eq!(count_records(&ep2), 2);

    // Point the reader at an empty ColdStore so uncached c-2 cannot be read.
    let missing_store = open_cold_store("wf-query-wave2-missing")?;
    shard.cold.reader = RefCell::new(missing_store.reader_handle());

    let get_c2 = get::parse(&map(vec![
        ("id", Term::text("c-2")),
        ("partition_key", Term::text("p0")),
    ]))
    .map_err(|err| format!("{err:?}"))?;
    let (get_err, _) = shard.execute(3_010, FlowCommand::Get(get_c2), part.clone());
    assert!(matches!(get_err, Err(ServiceError::Unavailable)));

    let hist_c2 = history::parse(&map(vec![
        ("id", Term::text("c-2")),
        ("partition_key", Term::text("p0")),
    ]))
    .map_err(|err| format!("{err:?}"))?;
    let (hist_err, _) = shard.execute(3_011, FlowCommand::History(hist_c2), part.clone());
    assert!(matches!(hist_err, Err(ServiceError::Unavailable)));

    let q_point = parse_query(
        "FROM runs WHERE partition_key = 'p0' AND run_id = 'c-2' RETURN RECORD",
        &[],
    )?;
    assert!(matches!(
        shard.query(&q_point, &part, 3_012),
        Err(ServiceError::Unavailable)
    ));
    Ok(())
}

#[test]
fn ranked_topk_prunes_cold_reads_and_keeps_older_high_priority_cold_flows() -> TestResult {
    let mut shard = shard()?;
    let part = Partition::parse(b"p0");
    // Earliest Flow is cold with max priority 2; newer cold Flows have priority 0..1.
    create_rich_flow(
        &mut shard,
        &part,
        ("old-vip", 2, 1_000),
        &[("tier", Term::text("gold"))],
        Some(1_010),
    )?;
    for idx in 0_u64..12 {
        let id = format!("cold-{idx:02}");
        let prio = u8::try_from(idx % 2).unwrap_or(0);
        let tier = if idx % 2 == 0 { "gold" } else { "silver" };
        create_rich_flow(
            &mut shard,
            &part,
            (&id, prio, 2_000 + idx * 10),
            &[("tier", Term::text(tier))],
            Some(2_005 + idx * 10),
        )?;
    }
    shard.cool();
    shard.settle_cold(SETTLE);
    // Five newer hot Flows with priority 2 and tier = gold.
    for idx in 0_u64..5 {
        let id = format!("hot-{idx:02}");
        create_rich_flow(
            &mut shard,
            &part,
            (&id, 2, 5_000 + idx * 10),
            &[("tier", Term::text("gold"))],
            None,
        )?;
    }

    // With LIMIT 3, the 5 hot priority=2 gold Flows fill top-k (wanted=4) in
    // RAM; even pointing cold.reader at an empty ColdStore succeeds because
    // zero cold disk reads are issued.
    let real_reader = shard
        .cold
        .reader
        .replace(open_cold_store("wf-query-wave6-empty-topk")?.reader_handle());
    let q_top3 = parse_query(
        "FROM runs WHERE partition_key = 'p0' AND attribute.tier = 'gold' ORDER BY priority DESC, updated_at_ms DESC LIMIT 3 RETURN RECORDS (run_id, priority)",
        &[],
    )?;
    let top3 = shard.query(&q_top3, &part, 50_000)?;
    assert_eq!(record_ids(&top3), vec!["hot-04", "hot-03", "hot-02"]);
    assert_eq!(
        top3.get(b"page").and_then(|p| p.get(b"has_more")),
        Some(&Term::Bool(true))
    );

    // Restore the real cold reader and page through every matching Flow:
    // `old-vip` (priority=2, oldest timestamp) must rank immediately after all
    // five hot priority=2 Flows, ahead of newer priority=1 cold Flows.
    let _ = shard.cold.reader.replace(real_reader);
    let mut collected = Vec::new();
    let mut cursor: Option<Term> = None;
    for _ in 0..8 {
        let q = match cursor.take() {
            Some(token) => parse_query(
                "FROM runs WHERE partition_key = 'p0' AND attribute.tier = 'gold' ORDER BY priority DESC, updated_at_ms DESC LIMIT 3 CURSOR @c RETURN RECORDS (run_id, priority)",
                &[(b"c".to_vec(), token)],
            )?,
            None => q_top3.clone(),
        };
        let page = shard.query(&q, &part, 50_000)?;
        collected.extend(record_ids(&page));
        cursor = page
            .get(b"page")
            .and_then(|p| p.get(b"cursor"))
            .filter(|t| matches!(t, Term::Bin(_)))
            .cloned();
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(
        collected.get(..6),
        Some(
            &[
                "hot-04".to_owned(),
                "hot-03".to_owned(),
                "hot-02".to_owned(),
                "hot-01".to_owned(),
                "hot-00".to_owned(),
                "old-vip".to_owned(),
            ][..]
        )
    );
    assert_eq!(collected.len(), 12);
    Ok(())
}
