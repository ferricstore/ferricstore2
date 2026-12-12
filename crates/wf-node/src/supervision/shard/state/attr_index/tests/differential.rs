//! The `AttrIndex` fast paths answer every `FLOW.STATS` and `FLOW.QUERY`
//! exactly as the catalog walk they skip: two shards take the same writes,
//! claims, cooling and expiry, and the reference one has the index's fast
//! paths turned off (`mark_restored_cold`).

use std::collections::BTreeMap;

use wf_application::commands::flow::info::{self, Kind, Read, Scope, StateFilter};
use wf_application::commands::flow::term::Term;
use wf_application::commands::queue::Partition;

use super::super::super::ShardState;
use super::super::super::records::Placed;
use super::{
    SETTLE, TestResult, claim_and_complete, create_flow, live_shard, parse_query,
    set_indexed_policy,
};

pub(super) const RETENTION_MS: u64 = 2_000;
const TYPES: [&str; 2] = ["orders", "jobs"];
const PARTS: [&str; 2] = ["p0", "p1"];
const PAGES: usize = 12;

fn attributes(n: u64) -> Vec<(&'static str, Term)> {
    let mut attrs = Vec::new();
    if n % 5 != 4 {
        let tier = ["gold", "silver", "bronze"][usize::try_from(n % 3).unwrap_or(0)];
        attrs.push(("tier", Term::text(tier)));
    }
    match n % 4 {
        0 => attrs.push((
            "region",
            Term::List(vec![Term::text("eu"), Term::text("us"), Term::text("eu")]),
        )),
        1 => attrs.push(("region", Term::text("eu"))),
        2 => attrs.push(("region", Term::text("us"))),
        _ => {}
    }
    let score = match n % 7 {
        0 => Term::Float(0.0),
        1 => Term::Float(-0.0),
        2 => Term::Int(0),
        _ => Term::Int(i64::try_from(n % 4 * 10).unwrap_or(0)),
    };
    attrs.push(("score", score));
    if n.is_multiple_of(3) {
        attrs.push(("flag", Term::Bool(n.is_multiple_of(2))));
    }
    if n % 6 == 5 {
        attrs.push(("note", Term::text("unindexed")));
    }
    attrs
}

/// Flows `from..to`: types and partitions alternate; a third finish, a
/// third stay claimed and the rest stay queued.
pub(super) fn write_flows(shard: &mut ShardState, (from, to): (u64, u64)) -> TestResult {
    for n in from..to {
        let flow_type = TYPES[usize::try_from(n % 2).unwrap_or(0)];
        let part = Partition::parse(PARTS[usize::try_from(n / 2 % 2).unwrap_or(0)].as_bytes());
        let id = format!("x{n:03}");
        let at = 1_000 + n * 10;
        create_flow(shard, &part, (&id, flow_type, at), &attributes(n))?;
        match n % 3 {
            0 => claim_and_complete(shard, &part, &id, at + 3, Some(at + 5))?,
            1 => claim_and_complete(shard, &part, &id, at + 4, None)?,
            _ => {}
        }
    }
    Ok(())
}

/// The first stage: `orders` writes `tier` before its policy indexes it.
pub(super) fn start(reference: bool) -> TestResult<ShardState> {
    let mut shard = live_shard(RETENTION_MS)?;
    if reference {
        shard.attr_index.mark_restored_cold();
    }
    let p0 = Partition::parse(b"p0");
    for n in 0..3_u64 {
        let id = format!("pre{n}");
        let tier = Term::text(["gold", "silver", "bronze"][usize::try_from(n).unwrap_or(0)]);
        create_flow(&mut shard, &p0, (&id, "orders", 900 + n), &[("tier", tier)])?;
    }
    set_indexed_policy(&mut shard, "orders", &["tier", "region", "score"])?;
    set_indexed_policy(&mut shard, "jobs", &["region", "score", "flag"])?;
    write_flows(&mut shard, (0, 36))?;
    Ok(shard)
}

fn filters() -> Vec<(&'static str, Term)> {
    vec![
        ("tier", Term::text("gold")),
        ("tier", Term::text("bronze")),
        ("region", Term::text("eu")),
        ("region", Term::text("us")),
        ("score", Term::Int(0)),
        ("score", Term::Float(0.0)),
        ("score", Term::Float(-0.0)),
        ("score", Term::Int(30)),
        ("flag", Term::Bool(true)),
        ("flag", Term::Bool(false)),
        ("note", Term::text("unindexed")),
        ("missing", Term::text("x")),
        ("region", Term::List(vec![Term::text("eu")])),
        ("tier", Term::Nil),
    ]
}

fn multi_filters() -> Vec<Vec<(&'static str, Term)>> {
    vec![
        vec![("region", Term::text("eu")), ("score", Term::Int(0))],
        vec![("region", Term::text("eu")), ("flag", Term::Bool(true))],
        vec![("region", Term::text("eu")), ("tier", Term::text("gold"))],
        vec![(
            "region",
            Term::List(vec![Term::text("eu"), Term::text("us")]),
        )],
        vec![
            (
                "region",
                Term::List(vec![Term::text("eu"), Term::text("us")]),
            ),
            ("flag", Term::Bool(true)),
        ],
        vec![
            ("region", Term::text("eu")),
            ("note", Term::text("unindexed")),
        ],
    ]
}

fn reads() -> Vec<Read> {
    let scopes = [
        Scope::Partition(Partition::parse(b"p0")),
        Scope::Partition(Partition::parse(b"p1")),
        Scope::Auto,
    ];
    let states = [
        StateFilter::Any,
        StateFilter::Only(b"queued".to_vec()),
        StateFilter::Only(b"running".to_vec()),
        StateFilter::Only(b"completed".to_vec()),
        StateFilter::Only(b"nowhere".to_vec()),
    ];
    let mut combos = Vec::new();
    for flow_type in TYPES {
        for scope in &scopes {
            combos.extend(states.iter().map(|state| (flow_type, scope, state)));
        }
    }
    let mut reads = Vec::new();
    for (flow_type, scope, state) in combos {
        reads.extend(filters().into_iter().map(|(name, value)| Read {
            flow_type: flow_type.as_bytes().to_vec(),
            scope: scope.clone(),
            kind: Kind::Stats {
                state: state.clone(),
                filters: BTreeMap::from([(name.to_owned(), value)]),
            },
        }));
        reads.extend(multi_filters().into_iter().map(|pairs| Read {
            flow_type: flow_type.as_bytes().to_vec(),
            scope: scope.clone(),
            kind: Kind::Stats {
                state: state.clone(),
                filters: pairs.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(),
            },
        }));
        reads.push(Read {
            flow_type: flow_type.as_bytes().to_vec(),
            scope: scope.clone(),
            kind: Kind::Names {
                state: state.clone(),
                count: 50,
            },
        });
        for attr in ["region", "tier", "score", "flag", "note", "missing"] {
            reads.push(Read {
                flow_type: flow_type.as_bytes().to_vec(),
                scope: scope.clone(),
                kind: Kind::Values {
                    state: state.clone(),
                    attribute: attr.to_owned(),
                    count: 50,
                },
            });
        }
    }
    reads
}

fn wheres() -> Vec<&'static str> {
    vec![
        " AND attribute.region = 'eu'",
        " AND attribute.region = 'us' AND type = 'jobs'",
        " AND attribute.region = 'eu' AND state = 'running'",
        " AND attribute.region = 'us' AND state IN ('queued', 'completed')",
        " AND attribute.region = 'eu' AND updated_at_ms BETWEEN 1100 AND 1300",
        " AND attribute.tier = 'gold'",
        " AND attribute.tier = 'gold' AND type = 'jobs'",
        " AND attribute.score = 0",
        " AND attribute.score = 20",
        " AND attribute.score = 30 AND type = 'orders'",
        " AND attribute.score = 10 AND attribute.region = 'us'",
        " AND attribute.region = 'eu' AND attribute.tier = 'silver'",
        " AND attribute.region = 'eu' AND attribute.region = 'us'",
        " AND attribute.region IN ('eu')",
        " AND attribute.region IN ('eu', 'us')",
        " AND attribute.region IN ('eu', 'us') AND attribute.score = 0",
        " AND attribute.region = 'eu' AND attribute.note = 'unindexed'",
        " AND attribute.region IN ('eu', 'us') AND attribute.note = 'unindexed'",
        " AND attribute.region IN ('nowhere', 'missing')",
        " AND attribute.missing = 'x'",
        " AND attribute.region = 'eu' AND type IN ('jobs', 'orders', 'other')",
    ]
}

/// The answer without its `usage` (scan counts differ by design) and
/// without the cursor bytes (each shard signs its own).
fn comparable(term: &Term) -> Term {
    let Term::Map(entries) = term else {
        return term.clone();
    };
    let kept = entries
        .iter()
        .filter(|(key, _)| key.as_slice() != b"usage")
        .map(|(key, value)| match (key.as_slice(), value) {
            (b"page", Term::Map(page)) => (
                key.clone(),
                Term::Map(
                    page.iter()
                        .filter(|(name, _)| name.as_slice() != b"cursor")
                        .cloned()
                        .collect(),
                ),
            ),
            _ => (key.clone(), value.clone()),
        })
        .collect();
    Term::Map(kept)
}

fn cursor_of(term: &Term) -> Option<Term> {
    term.get(b"page")?
        .get(b"cursor")
        .filter(|cursor| matches!(cursor, Term::Bin(_)))
        .cloned()
}

fn run(shard: &ShardState, fql: &str, cursor: Option<&Term>, now: u64) -> TestResult<Term> {
    let (text, params) = match cursor {
        Some(token) => (
            fql.replacen(" RETURN ", " CURSOR @c RETURN ", 1),
            vec![(b"c".to_vec(), token.clone())],
        ),
        None => (fql.to_owned(), Vec::new()),
    };
    let query = parse_query(&text, &params)?;
    let partition = Partition::parse(if fql.contains("'p1'") { b"p1" } else { b"p0" });
    shard
        .query(&query, &partition, now)
        .map_err(|error| format!("{text}: {error:?}").into())
}

/// Pages both shards through `fql`, each following its own cursor.
fn compare_pages(indexed: &ShardState, reference: &ShardState, fql: &str, now: u64) -> TestResult {
    let (mut mine, mut theirs) = (None, None);
    for _ in 0..PAGES {
        let got = run(indexed, fql, mine.as_ref(), now)?;
        let want = run(reference, fql, theirs.as_ref(), now)?;
        if comparable(&got) != comparable(&want) {
            return Err(format!("{fql} at {now}: index {got:?} != reference {want:?}").into());
        }
        (mine, theirs) = (cursor_of(&got), cursor_of(&want));
        if mine.is_none() || theirs.is_none() {
            return if mine.is_none() && theirs.is_none() {
                Ok(())
            } else {
                Err(format!("{fql} at {now}: only one side has a next page").into())
            };
        }
    }
    Ok(())
}

/// Counts of reads the index answered itself: (STATS, COUNT).
fn compare(indexed: &ShardState, reference: &ShardState, now: u64) -> TestResult<(usize, usize)> {
    let mut served = (0_usize, 0_usize);
    for read in reads() {
        let got = info::reply(&read, indexed.tally(&read, now));
        let want = info::reply(&read, reference.tally(&read, now));
        if got != want {
            return Err(format!("{read:?} at {now}: index {got:?} != reference {want:?}").into());
        }
        let type_id = indexed.names.lookup(&read.flow_type);
        let policy_names = indexed
            .policy(&read.flow_type)
            .and_then(|p| p.policy.indexed_attributes.as_deref())
            .unwrap_or_default();
        served.0 += usize::from(type_id.is_some_and(|id| {
            indexed
                .tally_indexed(&read, id, policy_names, now)
                .is_some()
        }));
    }
    for part in PARTS {
        for filter in wheres() {
            let head = format!("FROM runs WHERE partition_key = '{part}'{filter}");
            let count = format!("{head} RETURN COUNT");
            compare_pages(indexed, reference, &count, now)?;
            let query = parse_query(&count, &[])?;
            served.1 += usize::from(
                indexed
                    .fast_count_indexed(&query, &Partition::parse(part.as_bytes()))
                    .is_some(),
            );
            for (order, tail) in [
                (" ORDER BY updated_at_ms DESC LIMIT 4", "RECORDS"),
                (
                    " ORDER BY priority DESC LIMIT 3",
                    "RECORDS (run_id, state, attributes)",
                ),
                (
                    " ORDER BY priority DESC, updated_at_ms DESC LIMIT 3",
                    "RECORDS (run_id, priority)",
                ),
                (" ORDER BY updated_at_ms ASC LIMIT 5", "RECORDS (run_id)"),
            ] {
                compare_pages(
                    indexed,
                    reference,
                    &format!("{head}{order} RETURN {tail}"),
                    now,
                )?;
            }
        }
    }
    Ok(served)
}

pub(super) fn compare_at(
    indexed: &ShardState,
    reference: &ShardState,
    times: &[u64],
) -> TestResult<(usize, usize)> {
    let mut served = (0, 0);
    for &now in times {
        let (stats, counts) = compare(indexed, reference, now)?;
        served = (served.0 + stats, served.1 + counts);
    }
    Ok(served)
}

pub(super) fn cold_flows(shard: &ShardState) -> usize {
    shard
        .records
        .keys()
        .filter(|key| matches!(shard.records.get(*key), Some(Placed::Cold(_))))
        .count()
}

#[test]
fn indexed_stats_and_queries_answer_as_the_catalog_walk() -> TestResult {
    let (mut indexed, mut reference) = (start(false)?, start(true)?);
    let mut served = compare_at(&indexed, &reference, &[2_000, 3_200])?;
    for shard in [&mut indexed, &mut reference] {
        shard.cool();
        shard.settle_cold(SETTLE);
    }
    assert!(
        cold_flows(&indexed) >= 10,
        "only {} cold",
        cold_flows(&indexed)
    );
    let cooled = compare_at(&indexed, &reference, &[2_000, 3_200, 9_000])?;
    for shard in [&mut indexed, &mut reference] {
        write_flows(shard, (36, 48))?;
    }
    let later = compare_at(&indexed, &reference, &[2_000, 3_200])?;
    for shard in [&mut indexed, &mut reference] {
        while shard.sweep(9_000, 1_000).is_some() {}
        shard.prune_empty_indexes();
        shard.pack_indexes();
    }
    let swept = compare_at(&indexed, &reference, &[9_000])?;
    for part in [cooled, later, swept] {
        served = (served.0 + part.0, served.1 + part.1);
    }
    assert!(served.0 > 700, "the index answered only {} reads", served.0);
    assert!(served.1 > 20, "the index answered only {} COUNTs", served.1);
    Ok(())
}
