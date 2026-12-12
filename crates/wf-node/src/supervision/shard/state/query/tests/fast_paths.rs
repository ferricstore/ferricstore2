//! Wave 10F fast-path tests: unified `AttrIndex + Stub` zero-disk `COUNT` and
//! top-k, `ColdCache` reuse on stub top-k winners, reverse `.rev()` `DESC`
//! scans, and cardinality-ordered `Eq + IN` `COUNT` driver selection.

use wf_application::commands::flow::term::{Term, map};
use wf_application::commands::flow::{FlowCommand, get, policy};
use wf_application::commands::queue::Partition;

use super::super::super::policy::PolicyCommand;
use super::{SETTLE, TestResult, create_rich_flow, parse_query, shard};

const NOW: u64 = 50_000;

fn scanned_entries(reply: &Term) -> TestResult<i64> {
    let usage = reply.get(b"usage").ok_or("missing usage map")?;
    match usage.get(b"scanned_entries") {
        Some(Term::Int(n)) => Ok(*n),
        other => Err(format!("unexpected scanned_entries: {other:?}").into()),
    }
}

fn seed_indexed_orders() -> TestResult<(super::super::super::ShardState, Partition)> {
    let mut s = shard()?;
    s.go_live();
    let p0 = Partition::parse(b"p0");
    let pol = policy::parse_set(&map(vec![
        ("type", Term::text("orders")),
        (
            "indexed_attributes",
            Term::List(vec![Term::text("tier"), Term::text("region")]),
        ),
    ]))
    .map_err(|e| format!("{e:?}"))?;
    let (res, _) = s.policy_command(PolicyCommand::Set(Box::new(pol)));
    let _ = res.map_err(|e| format!("{e:?}"))?;

    for n in 0..100_u64 {
        let id = format!("idx{n:03}");
        let at = 10_000_u64.saturating_add(n.saturating_mul(10));
        let prio = if n % 2 == 0 { 2 } else { 1 };
        let region = match n {
            10 => "us",
            20 => "eu",
            _ => "apac",
        };
        create_rich_flow(
            &mut s,
            &p0,
            (&id, prio, at),
            &[("tier", Term::text("gold")), ("region", Term::text(region))],
            Some(at.saturating_add(5)),
        )?;
    }
    s.cool();
    s.settle_cold(SETTLE);
    Ok((s, p0))
}

#[test]
fn stub_plus_indexed_attr_avoids_disk_reads_and_count_picks_smaller_in_driver() -> TestResult {
    let (mut s, p0) = seed_indexed_orders()?;

    // 1. Stub (priority=2) + indexed attr (tier='gold') COUNT must do 0 disk reads.
    s.cold.disk_reads.set(0);
    let q_count = parse_query(
        "FROM runs WHERE partition_key = 'p0' AND type = 'orders' AND state = 'completed' \
         AND priority = 2 AND attribute.tier = 'gold' RETURN COUNT",
        &[],
    )?;
    let r_count = s.query(&q_count, &p0, NOW).map_err(|e| format!("{e:?}"))?;
    assert_eq!(
        r_count.get(b"result").and_then(|r| r.get(b"value")),
        Some(&Term::Int(50))
    );
    assert_eq!(
        s.cold.disk_reads.get(),
        0,
        "stub + indexed-attr COUNT must do 0 cold disk reads, did {}",
        s.cold.disk_reads.get()
    );

    // 2. Stub (priority=2) + indexed attr (tier='gold') top-k LIMIT 5 must read
    // at most limit+1 (6) cold winners, and 0 once those 6 are cached.
    s.cold.disk_reads.set(0);
    let q_topk = parse_query(
        "FROM runs WHERE partition_key = 'p0' AND type = 'orders' AND state = 'completed' \
         AND priority = 2 AND attribute.tier = 'gold' \
         ORDER BY priority DESC, updated_at_ms DESC LIMIT 5 RETURN RECORDS",
        &[],
    )?;
    let r_topk = s.query(&q_topk, &p0, NOW).map_err(|e| format!("{e:?}"))?;
    assert_eq!(
        r_topk
            .get(b"records")
            .and_then(|t| if let Term::List(v) = t {
                Some(v.len())
            } else {
                None
            }),
        Some(5)
    );
    assert!(
        s.cold.disk_reads.get() <= 6,
        "stub + indexed-attr top-k LIMIT 5 should read <= 6 cold Flows, read {}",
        s.cold.disk_reads.get()
    );

    // Warm the top 6 winning flows (`idx098`..`idx088`) and confirm ColdCache hits.
    for n in [98_u64, 96, 94, 92, 90, 88] {
        let id = format!("idx{n:03}");
        let cmd = get::parse(&map(vec![
            ("id", Term::text(&id)),
            ("partition_key", Term::text("p0")),
        ]))
        .map_err(|error| format!("{error:?}"))?;
        let (ans, _) = s.execute(NOW, FlowCommand::Get(cmd), p0.clone());
        let _ = ans.map_err(|e| format!("{e:?}"))?;
    }
    s.cold.disk_reads.set(0);
    let r_topk_cached = s.query(&q_topk, &p0, NOW).map_err(|e| format!("{e:?}"))?;
    assert_eq!(r_topk_cached, r_topk);
    assert_eq!(
        s.cold.disk_reads.get(),
        0,
        "cached stub + indexed-attr top-k must do 0 disk reads, did {}",
        s.cold.disk_reads.get()
    );

    // 3. Skewed Eq (100 rows) + IN (2 rows) COUNT must pick the 2-row IN driver.
    let q_skew = parse_query(
        "FROM runs WHERE partition_key = 'p0' AND type = 'orders' \
         AND attribute.tier = 'gold' AND attribute.region IN ('us', 'eu') RETURN COUNT",
        &[],
    )?;
    let r_skew = s.query(&q_skew, &p0, NOW).map_err(|e| format!("{e:?}"))?;
    assert_eq!(
        r_skew.get(b"result").and_then(|r| r.get(b"value")),
        Some(&Term::Int(2))
    );
    let scanned_skew = scanned_entries(&r_skew)?;
    assert!(
        scanned_skew <= 4,
        "skewed Eq+IN COUNT picked wrong driver and scanned {scanned_skew} entries instead of <= 4"
    );
    Ok(())
}

#[test]
fn scan_stub_topk_with_indexed_attr_reads_only_uncached_winners() -> TestResult {
    let (mut s, p0) = seed_indexed_orders()?;
    // Non-native order (`priority` not fixed by equality) takes `scan_stub_topk`
    // via `plan.all_predicates_in_ram` + `is_stub_only_order`.
    s.cold.disk_reads.set(0);
    let q_stub_topk = parse_query(
        "FROM runs WHERE partition_key = 'p0' AND type = 'orders' AND state = 'completed' \
         AND attribute.tier = 'gold' \
         ORDER BY priority DESC, updated_at_ms DESC LIMIT 5 RETURN RECORDS",
        &[],
    )?;
    let first = s
        .query(&q_stub_topk, &p0, NOW)
        .map_err(|e| format!("{e:?}"))?;
    assert!(
        s.cold.disk_reads.get() <= 6,
        "scan_stub_topk LIMIT 5 should read <= 6 cold winners, read {}",
        s.cold.disk_reads.get()
    );
    // Warm top 6 winners (`idx098`..`idx088`) and verify ColdCache serves all 6.
    for n in [98_u64, 96, 94, 92, 90, 88] {
        let id = format!("idx{n:03}");
        let cmd = get::parse(&map(vec![
            ("id", Term::text(&id)),
            ("partition_key", Term::text("p0")),
        ]))
        .map_err(|error| format!("{error:?}"))?;
        let (ans, _) = s.execute(NOW, FlowCommand::Get(cmd), p0.clone());
        let _ = ans.map_err(|e| format!("{e:?}"))?;
    }
    s.cold.disk_reads.set(0);
    let cached = s
        .query(&q_stub_topk, &p0, NOW)
        .map_err(|e| format!("{e:?}"))?;
    assert_eq!(cached, first);
    assert_eq!(s.cold.disk_reads.get(), 0);
    Ok(())
}
