//! Coalescing of shard-emitted [`Arrival`]s by `(flow_type, state, priority,
//! partition, lost)`, switching from linear scan to a foldhash map above
//! [`COALESCE_HASH_THRESHOLD`] distinct keys.

use std::collections::HashMap;

use super::model::{Arrival, ArrivalPartition};

/// Distinct-key threshold above which [`ArrivalCoalescer`] switches from
/// linear scan to a foldhash map so rounds with many distinct named partitions
/// stay O(n) instead of O(n²).
const COALESCE_HASH_THRESHOLD: usize = 8;

#[derive(Hash, PartialEq, Eq)]
struct ArrivalKey {
    flow_type: Vec<u8>,
    state: Vec<u8>,
    priority: u8,
    partition: ArrivalPartition,
    lost: bool,
}

/// Coalesces [`Arrival`]s by `(flow_type, state, priority, partition, lost)`: uses a
/// linear scan for small rounds (`<= 8` keys) and promotes without cloning to
/// an O(1) hash map for wide rounds.
pub(crate) struct ArrivalCoalescer(CoalescerInner);

enum CoalescerInner {
    Small(Vec<Arrival>),
    Indexed(HashMap<ArrivalKey, usize, foldhash::fast::RandomState>),
}

impl Default for ArrivalCoalescer {
    fn default() -> Self {
        Self(CoalescerInner::Small(Vec::new()))
    }
}

impl ArrivalCoalescer {
    /// Adds one arrival, summing `count` onto an existing matching key.
    pub(crate) fn push(&mut self, arrival: Arrival) {
        let add = arrival.count.max(1);
        match &mut self.0 {
            CoalescerInner::Small(items) => {
                if let Some(existing) = items.iter_mut().find(|item| {
                    item.flow_type == arrival.flow_type
                        && item.state == arrival.state
                        && item.priority == arrival.priority
                        && item.partition == arrival.partition
                        && item.lost == arrival.lost
                }) {
                    existing.count = existing.count.saturating_add(add);
                    return;
                }
                if items.len() < COALESCE_HASH_THRESHOLD {
                    items.push(Arrival {
                        count: add,
                        ..arrival
                    });
                    return;
                }
                let mut map: HashMap<ArrivalKey, usize, foldhash::fast::RandomState> =
                    HashMap::with_capacity_and_hasher(
                        items.len().saturating_mul(2),
                        foldhash::fast::RandomState::default(),
                    );
                for item in items.drain(..) {
                    let count = item.count;
                    insert_key(&mut map, item, count);
                }
                insert_key(&mut map, arrival, add);
                self.0 = CoalescerInner::Indexed(map);
            }
            CoalescerInner::Indexed(map) => insert_key(map, arrival, add),
        }
    }

    /// Appends every item from `arrivals` into this coalescer.
    pub(super) fn extend_vec(&mut self, arrivals: Vec<Arrival>) {
        for arrival in arrivals {
            self.push(arrival);
        }
    }

    /// Moves every coalesced arrival out without cloning.
    pub(crate) fn into_vec(self) -> Vec<Arrival> {
        match self.0 {
            CoalescerInner::Small(items) => items,
            CoalescerInner::Indexed(map) => map
                .into_iter()
                .map(|(key, count)| Arrival {
                    flow_type: key.flow_type,
                    state: key.state,
                    priority: key.priority,
                    partition: key.partition,
                    count,
                    lost: key.lost,
                })
                .collect(),
        }
    }
}

fn insert_key(
    map: &mut HashMap<ArrivalKey, usize, foldhash::fast::RandomState>,
    arrival: Arrival,
    add: usize,
) {
    let key = ArrivalKey {
        flow_type: arrival.flow_type,
        state: arrival.state,
        priority: arrival.priority,
        partition: arrival.partition,
        lost: arrival.lost,
    };
    let entry = map.entry(key).or_insert(0);
    *entry = entry.saturating_add(add);
}
