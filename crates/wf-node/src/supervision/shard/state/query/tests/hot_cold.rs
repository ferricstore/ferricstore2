//! The Wave 2 cold paths (batched attribute scans, `ColdCache`, coalesced
//! value extraction) must answer exactly as the same Flows kept in memory:
//! `FLOW.STATS` / `FLOW.ATTRIBUTES` / `FLOW.ATTRIBUTE_VALUES` / `FLOW.INFO`,
//! `FLOW.VALUE.MGET`, `FLOW.GET` and `FLOW.HISTORY` over two shards seeded
//! alike, one with its finished Flows moved to disk.

use std::collections::BTreeMap;

use wf_application::commands::flow::info::{self, Kind, Read, Scope, StateFilter};
use wf_application::commands::flow::term::{Term, map};
use wf_application::commands::flow::{FlowCommand, get, history, keys};
use wf_application::commands::queue::Partition;

use super::super::super::ShardState;
use super::super::super::records::Placed;
use super::differential::seed;
use super::{SETTLE, TestResult, create_rich_flow, parse_query, shard};

/// Before and long after every retention ends.
const TIMES: [u64; 2] = [50_000, 9_000_000_000];

fn reads() -> Vec<Read> {
    let filters = |pairs: &[(&str, Term)]| -> BTreeMap<String, Term> {
        pairs
            .iter()
            .map(|(name, value)| ((*name).to_owned(), value.clone()))
            .collect()
    };
    let completed = || StateFilter::Only(b"completed".to_vec());
    let kinds = vec![
        Kind::Info,
        Kind::Stats {
            state: completed(),
            filters: BTreeMap::new(),
        },
        Kind::Stats {
            state: completed(),
            filters: filters(&[("tier", Term::text("gold"))]),
        },
        Kind::Stats {
            state: completed(),
            filters: filters(&[("tags", Term::text("vip")), ("score", Term::Int(30))]),
        },
        Kind::Stats {
            state: StateFilter::Any,
            filters: filters(&[("tier", Term::text("silver"))]),
        },
        Kind::Names {
            state: completed(),
            count: 10,
        },
        Kind::Names {
            state: StateFilter::Any,
            count: 10,
        },
        Kind::Values {
            state: completed(),
            attribute: "tags".to_owned(),
            count: 10,
        },
        Kind::Values {
            state: completed(),
            attribute: "score".to_owned(),
            count: 3,
        },
        Kind::Values {
            state: StateFilter::Any,
            attribute: "tier".to_owned(),
            count: 10,
        },
    ];
    let mut reads = Vec::new();
    for kind in kinds {
        for flow_type in [b"orders".as_slice(), b"jobs"] {
            for scope in [Scope::Partition(Partition::parse(b"p0")), Scope::Auto] {
                reads.push(Read {
                    flow_type: flow_type.to_vec(),
                    scope,
                    kind: kind.clone(),
                });
            }
        }
    }
    reads
}

/// Value references of every finished Flow, plus one that names nothing.
fn references() -> Vec<(usize, Vec<u8>)> {
    let p0 = Partition::parse(b"p0");
    let mut refs = Vec::new();
    for n in (0..60_u64).step_by(3) {
        let id = format!("r{n:03}");
        refs.push(keys::value_ref(&p0, 'p', id.as_bytes(), 1));
        refs.push(keys::value_ref(&p0, 'r', id.as_bytes(), 1));
        refs.push(keys::named_value_ref(&p0, id.as_bytes(), b"doc", 1));
        refs.push(keys::named_value_ref(&p0, id.as_bytes(), b"doc", 2));
    }
    for n in 0..20_u64 {
        let id = format!("f{n:03}");
        refs.push(keys::value_ref(&p0, 'p', id.as_bytes(), 1));
        refs.push(keys::value_ref(&p0, 'r', id.as_bytes(), 1));
    }
    refs.push(keys::named_value_ref(&p0, b"r000", b"doc", 9));
    refs.into_iter().enumerate().collect()
}

fn ran(shard: &mut ShardState, command: FlowCommand) -> TestResult<Term> {
    let (answer, _) = shard.execute(TIMES[0], command, Partition::parse(b"p0"));
    answer.map_err(|error| format!("{error:?}").into())
}

fn point_reads(shard: &mut ShardState) -> TestResult<Vec<Term>> {
    let mut answers = Vec::new();
    for id in ["r000", "r003", "r057", "f000", "f019", "r001"] {
        let base = || vec![("id", Term::text(id)), ("partition_key", Term::text("p0"))];
        for extra in [
            Vec::new(),
            vec![("payload", Term::Bool(true))],
            vec![("full", Term::Bool(true)), ("values", Term::Bool(true))],
            vec![
                ("values", Term::text("doc")),
                ("payload_max_bytes", Term::Int(3)),
            ],
        ] {
            let mut fields = base();
            fields.extend(extra);
            let command = get::parse(&map(fields)).map_err(|error| format!("{error:?}"))?;
            answers.push(ran(shard, FlowCommand::Get(command))?);
        }
        for extra in [
            Vec::new(),
            vec![("values", Term::Bool(true))],
            vec![
                ("values", Term::Bool(true)),
                ("payload_max_bytes", Term::Int(4)),
            ],
            vec![("rev", Term::Bool(true)), ("limit", Term::Int(2))],
        ] {
            let mut fields = base();
            fields.extend(extra);
            let command = history::parse(&map(fields)).map_err(|error| format!("{error:?}"))?;
            answers.push(ran(shard, FlowCommand::History(command))?);
        }
    }
    Ok(answers)
}

#[test]
fn cold_flows_answer_as_the_same_flows_in_memory() -> TestResult {
    let mut hot = shard()?;
    seed(&mut hot, false)?;
    let mut cold = shard()?;
    seed(&mut cold, true)?;
    let on_disk = cold
        .records
        .keys()
        .filter(|key| matches!(cold.records.get(*key), Some(Placed::Cold(_))))
        .count();
    assert_eq!(on_disk, 40, "the finished Flows of p0 go to disk");
    assert!(
        hot.records
            .keys()
            .all(|key| !matches!(hot.records.get(key), Some(Placed::Cold(_))))
    );

    for read in reads() {
        for now in TIMES {
            let expected = info::reply(&read, hot.tally(&read, now));
            assert_eq!(
                info::reply(&read, cold.tally(&read, now)),
                expected,
                "{read:?}"
            );
        }
    }

    let refs = references();
    for max_bytes in [3, 1 << 20] {
        assert_eq!(
            cold.read_values(TIMES[0], refs.clone(), max_bytes),
            hot.read_values(TIMES[0], refs.clone(), max_bytes),
            "MGET max_bytes {max_bytes}"
        );
        for single in &refs {
            assert_eq!(
                cold.read_values(TIMES[0], vec![single.clone()], max_bytes),
                hot.read_values(TIMES[0], vec![single.clone()], max_bytes),
                "MGET {single:?}"
            );
        }
    }

    let expected = point_reads(&mut hot)?;
    // Twice: the second pass answers from the ColdCache.
    for _ in 0..2 {
        assert_eq!(point_reads(&mut cold)?, expected);
    }
    Ok(())
}

fn scanned_entries(reply: &Term) -> TestResult<i64> {
    let usage = reply.get(b"usage").ok_or("missing usage map")?;
    match usage.get(b"scanned_entries") {
        Some(Term::Int(n)) => Ok(*n),
        other => Err(format!("unexpected scanned_entries: {other:?}").into()),
    }
}

#[test]
fn walk_native_stops_at_limit_on_warm_cold_cache_and_rejected_stubs() -> TestResult {
    let mut s = shard()?;
    let p0 = Partition::parse(b"p0");
    // 120 finished Flows moved to disk with distinct update times.
    for n in 0..120_u64 {
        let id = format!("wc{n:03}");
        let at = 1_000_u64.saturating_add(n.saturating_mul(10));
        create_rich_flow(
            &mut s,
            &p0,
            (&id, 1, at),
            &[("tier", Term::text("gold"))],
            Some(at.saturating_add(5)),
        )?;
    }
    s.cool();
    s.settle_cold(SETTLE);
    assert_eq!(
        s.records
            .keys()
            .filter(|key| matches!(s.records.get(*key), Some(Placed::Cold(_))))
            .count(),
        120
    );

    // Warm ColdCache for the first 15 Flows via FLOW.GET.
    for n in 0..15_u64 {
        let id = format!("wc{n:03}");
        let cmd = get::parse(&map(vec![
            ("id", Term::text(&id)),
            ("partition_key", Term::text("p0")),
        ]))
        .map_err(|error| format!("{error:?}"))?;
        let _ = ran(&mut s, FlowCommand::Get(cmd))?;
    }

    // 1. Warm ColdCache LIMIT 10 walk must stop at limit + 1 (11) with ZERO
    // cold disk reads, instead of spilling into uncached rows 15..119.
    s.cold.disk_reads.set(0);
    let q_warm = parse_query(
        "FROM runs WHERE partition_key = 'p0' AND type = 'orders' AND state = 'completed' \
         ORDER BY updated_at_ms ASC LIMIT 10 RETURN RECORDS",
        &[],
    )?;
    let reply_warm = s
        .query(&q_warm, &p0, TIMES[0])
        .map_err(|e| format!("{e:?}"))?;
    let scanned_warm = scanned_entries(&reply_warm)?;
    assert_eq!(
        scanned_warm, 11,
        "warm ColdCache walk scanned {scanned_warm} entries instead of stopping at limit+1"
    );
    assert_eq!(
        s.cold.disk_reads.get(),
        0,
        "warm ColdCache LIMIT 10 walk should perform 0 disk reads, did {}",
        s.cold.disk_reads.get()
    );

    // 2. Rejected cold stub at t0, followed by 30 hot matching rows, followed by
    // 50 cold matching rows: must stop at 1 + 11 = 12 with ZERO disk reads!
    let mut s2 = shard()?;
    create_rich_flow(&mut s2, &p0, ("c0", 0, 1_000), &[], Some(1_005))?;
    for n in 0..50_u64 {
        let id = format!("tail{n:03}");
        let at = 5_000_u64.saturating_add(n.saturating_mul(10));
        create_rich_flow(&mut s2, &p0, (&id, 2, at), &[], Some(at.saturating_add(5)))?;
    }
    s2.cool();
    s2.settle_cold(SETTLE);
    for n in 0..30_u64 {
        let id = format!("h{n:03}");
        let at = 2_000_u64.saturating_add(n.saturating_mul(10));
        create_rich_flow(&mut s2, &p0, (&id, 2, at), &[], None)?;
    }
    s2.cold.disk_reads.set(0);
    let q_mixed = parse_query(
        "FROM runs WHERE partition_key = 'p0' AND type = 'orders' AND priority = 2 \
         ORDER BY updated_at_ms ASC LIMIT 10 RETURN RECORDS",
        &[],
    )?;
    let reply_mixed = s2
        .query(&q_mixed, &p0, TIMES[0])
        .map_err(|e| format!("{e:?}"))?;
    let scanned_mixed = scanned_entries(&reply_mixed)?;
    assert_eq!(
        scanned_mixed, 12,
        "1 rejected cold stub + 30 hot rows scanned {scanned_mixed} instead of 12"
    );
    assert_eq!(
        s2.cold.disk_reads.get(),
        0,
        "rejected stub + hot rows should perform 0 disk reads, did {}",
        s2.cold.disk_reads.get()
    );
    Ok(())
}
