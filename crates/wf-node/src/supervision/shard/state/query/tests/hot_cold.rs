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
use super::{TestResult, shard};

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
