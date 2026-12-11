//! Zero-cold-read pre-filtering for multi-attribute `AND` and deduplication
//! for multi-value `IN (...)` over list-valued Flows in [`super::super::QueryPlan`].

use wf_application::commands::flow::term::Term;
use wf_application::commands::queue::Partition;

use super::differential::{RETENTION_MS, cold_flows};
use super::{
    SETTLE, TestResult, claim_and_complete, create_flow, live_shard, open_cold_store, parse_query,
    set_indexed_policy,
};

#[test]
fn multi_attr_and_prefilter_skips_cold_reads_and_in_dedups_list_flows() -> TestResult {
    let mut shard = live_shard(RETENTION_MS)?;
    let part = Partition::parse(b"p0");
    set_indexed_policy(&mut shard, "orders", &["region", "tier"])?;
    for n in 0_u64..10 {
        let id = format!("cold-bronze-{n:02}");
        create_flow(
            &mut shard,
            &part,
            (&id, "orders", 1_000 + n * 10),
            &[
                (
                    "region",
                    Term::List(vec![Term::text("eu"), Term::text("us")]),
                ),
                ("tier", Term::text("bronze")),
                ("note", Term::text("unindexed")),
            ],
        )?;
        claim_and_complete(&mut shard, &part, &id, 1_002 + n * 10, Some(1_005 + n * 10))?;
    }
    shard.cool();
    shard.settle_cold(SETTLE);
    assert_eq!(cold_flows(&shard), 10);
    for n in 0_u64..2 {
        let id = format!("hot-gold-{n:02}");
        create_flow(
            &mut shard,
            &part,
            (&id, "orders", 2_000 + n * 10),
            &[
                (
                    "region",
                    Term::List(vec![Term::text("eu"), Term::text("us")]),
                ),
                ("tier", Term::text("gold")),
                ("note", Term::text("unindexed")),
            ],
        )?;
    }

    // Point cold.reader at an empty ColdStore: every cold bronze Flow MUST be
    // rejected in RAM via `extra_filters` before any cold disk read occurs.
    let real_reader = shard
        .cold
        .reader
        .replace(open_cold_store("wf-attr-plan-empty")?.reader_handle());
    for fql in [
        "FROM runs WHERE partition_key = 'p0' AND attribute.region = 'eu' AND attribute.tier = 'gold' ORDER BY updated_at_ms DESC LIMIT 10 RETURN RECORDS (run_id)",
        "FROM runs WHERE partition_key = 'p0' AND attribute.region IN ('eu', 'us') AND attribute.tier = 'gold' ORDER BY updated_at_ms DESC LIMIT 10 RETURN RECORDS (run_id)",
        "FROM runs WHERE partition_key = 'p0' AND attribute.region IN ('eu', 'us') AND attribute.tier = 'gold' ORDER BY priority DESC, updated_at_ms DESC LIMIT 10 RETURN RECORDS (run_id)",
    ] {
        let query = parse_query(fql, &[])?;
        let reply = shard
            .query(&query, &part, 2_500)
            .map_err(|err| format!("{fql}: {err:?}"))?;
        let Term::List(records) = reply.get(b"records").ok_or("missing records")? else {
            return Err("expected record list".into());
        };
        assert_eq!(records.len(), 2, "{fql}: {records:?}");
    }
    let mixed_q = parse_query(
        "FROM runs WHERE partition_key = 'p0' AND attribute.region = 'eu' AND attribute.tier = 'gold' AND attribute.note = 'unindexed' RETURN COUNT",
        &[],
    )?;
    let mixed_count = shard
        .query(&mixed_q, &part, 2_500)
        .map_err(|err| format!("{err:?}"))?;
    assert_eq!(
        mixed_count.get(b"result").and_then(|r| r.get(b"value")),
        Some(&Term::Int(2))
    );

    // Restore cold reader and verify multi-value IN over list-valued cold Flows
    // returns every matching Flow exactly once (zero duplicates).
    let _ = shard.cold.reader.replace(real_reader);
    let dedup_q = parse_query(
        "FROM runs WHERE partition_key = 'p0' AND attribute.region IN ('eu', 'us') ORDER BY updated_at_ms DESC LIMIT 20 RETURN RECORDS (run_id)",
        &[],
    )?;
    let dedup = shard
        .query(&dedup_q, &part, 2_500)
        .map_err(|err| format!("{err:?}"))?;
    let Term::List(rows) = dedup.get(b"records").ok_or("missing dedup records")? else {
        return Err("expected list".into());
    };
    assert_eq!(rows.len(), 12);
    Ok(())
}
