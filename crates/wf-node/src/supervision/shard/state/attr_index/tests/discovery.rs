//! Zero-disk tests for `AttrIndex`-backed `FLOW.ATTRIBUTES`,
//! `FLOW.ATTRIBUTE_VALUES`, and multi-filter / multi-element list `FLOW.STATS`,
//! plus immediate empty-bucket pruning on removal.

use std::collections::BTreeMap;

use wf_application::commands::flow::info::{self, Kind, Read, Scope, StateFilter};
use wf_application::commands::flow::term::Term;
use wf_application::commands::queue::Partition;

use super::differential::{RETENTION_MS, cold_flows};
use super::{SETTLE, TestResult, claim_and_complete, create_flow, live_shard, set_indexed_policy};

#[test]
fn indexed_discovery_and_multi_filter_stats_avoid_cold_disk_reads() -> TestResult {
    let mut shard = live_shard(RETENTION_MS)?;
    set_indexed_policy(&mut shard, "jobs", &["region", "flag"])?;
    let p0 = Partition::parse(b"p0");
    for n in 0..30_u64 {
        let id = format!("c{n:03}");
        let at = 1_000 + n * 10;
        let region = if n.is_multiple_of(2) {
            Term::List(vec![Term::text("eu"), Term::text("us")])
        } else {
            Term::text("eu")
        };
        create_flow(
            &mut shard,
            &p0,
            (&id, "jobs", at),
            &[("region", region), ("flag", Term::Bool(n % 3 == 0))],
        )?;
        claim_and_complete(&mut shard, &p0, &id, at + 2, Some(at + 4))?;
    }
    shard.cool();
    shard.settle_cold(SETTLE);
    assert!(cold_flows(&shard) >= 25, "expected cooled flows");

    let before = shard.cold.disk_reads.get();
    for read in [
        Read {
            flow_type: b"jobs".to_vec(),
            scope: Scope::Partition(p0.clone()),
            kind: Kind::Names {
                state: StateFilter::Only(b"completed".to_vec()),
                count: 50,
            },
        },
        Read {
            flow_type: b"jobs".to_vec(),
            scope: Scope::Partition(p0.clone()),
            kind: Kind::Values {
                state: StateFilter::Only(b"completed".to_vec()),
                attribute: "region".to_owned(),
                count: 50,
            },
        },
        Read {
            flow_type: b"jobs".to_vec(),
            scope: Scope::Partition(p0),
            kind: Kind::Stats {
                state: StateFilter::Only(b"completed".to_vec()),
                filters: BTreeMap::from([
                    (
                        "region".to_owned(),
                        Term::List(vec![Term::text("eu"), Term::text("us")]),
                    ),
                    ("flag".to_owned(), Term::Bool(true)),
                ]),
            },
        },
    ] {
        let reply = info::reply(&read, shard.tally(&read, 2_000));
        assert_ne!(reply, Term::Nil);
    }
    assert_eq!(
        shard.cold.disk_reads.get().saturating_sub(before),
        0,
        "indexed ATTRIBUTES/ATTRIBUTE_VALUES/multi-filter STATS must read 0 cold files"
    );
    Ok(())
}
