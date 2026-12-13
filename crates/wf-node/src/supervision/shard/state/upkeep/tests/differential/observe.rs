//! What the differential compares: every Flow as a sorted row, and the
//! catalog reads.

use std::collections::BTreeMap;

use wf_application::commands::flow::info::{Kind, Read, Scope, StateFilter};
use wf_application::commands::queue::Partition;

use super::super::super::super::records::Placed;
use super::super::super::super::{Key, ShardState};
use super::TYPES;

/// Every Flow of a shard as a sorted row, whatever its slab slot or the
/// order of its maps.
pub(super) fn observe(shard: &ShardState) -> Vec<String> {
    let mut rows: Vec<String> = shard
        .records
        .keys()
        .map(|key: &Key| match shard.records.get_key(key) {
            Some(Placed::Hot(entry) | Placed::Warm(entry)) => format!(
                "{:?}/{:?} p{} s{} {:?}",
                key.0, key.1, entry.priority, entry.sequence, entry.record
            ),
            Some(Placed::Cold(_)) => format!("{:?}/{:?} cold", key.0, key.1),
            None => format!("{:?}/{:?} missing", key.0, key.1),
        })
        .collect();
    rows.sort();
    rows
}

pub(super) fn reads() -> Vec<Read> {
    let scopes = [
        Scope::Auto,
        Scope::Partition(Partition::parse(b"p1")),
        Scope::Partition(Partition::parse(b"p2")),
        Scope::Partition(Partition::parse(b"p3")),
    ];
    let mut reads = Vec::new();
    for flow_type in TYPES {
        for scope in &scopes {
            let stats = Kind::Stats {
                state: StateFilter::Any,
                filters: BTreeMap::new(),
            };
            for kind in [Kind::Info, stats] {
                reads.push(Read {
                    flow_type: flow_type.into(),
                    scope: scope.clone(),
                    kind,
                });
            }
        }
    }
    reads
}
