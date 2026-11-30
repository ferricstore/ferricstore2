use wf_application::commands::queue::Partition;

use super::{Found, Records};
use crate::supervision::shard::state::{Key, flow_key};

fn key(number: u32) -> Key {
    flow_key(Partition::Auto(0), number.to_be_bytes().to_vec())
}

/// Slots in memory hold a number, slots with a stub a word.
type Test = Records<u32, &'static str>;

/// A snapshot walks the Flows only in memory (ADR-025): the map it walks
/// does not grow with the Flows on disk.
#[test]
fn a_walk_of_the_flows_in_memory_does_not_grow_with_those_on_disk() {
    let mut records = Test::default();
    for number in 0..100_000 {
        records.put_stubbed(key(number), "cold");
    }
    for number in 100_000..100_010 {
        records.put_hot(key(number), number);
    }
    let mut hot: Vec<u32> = records.hot().map(|(_, number)| *number).collect();
    hot.sort_unstable();
    assert_eq!(hot, (100_000..100_010).collect::<Vec<_>>());
    assert!(records.hot_capacity() < 64, "{}", records.hot_capacity());
    assert_eq!(records.len(), 100_010);
    assert_eq!(records.stubbed().count(), 100_000);
}

#[test]
fn a_flow_moves_between_the_maps_as_it_goes_cold_and_back() {
    let mut records = Test::default();
    let flow = key(1);
    records.put_hot(flow.clone(), 1);
    assert_eq!(records.find(&*flow), Some(Found::Hot(&1)));
    // Its image is durable: it becomes a stub.
    records.put_stubbed(flow.clone(), "cold");
    assert_eq!(records.find(&*flow), Some(Found::Stubbed(&"cold")));
    assert_eq!(records.hot().count(), 0);
    // Loaded for a round.
    records.put_stubbed(flow.clone(), "warm");
    assert_eq!(records.hot().count(), 0);
    assert_eq!(records.len(), 1);
    // Changed: taken out, then stored in memory again.
    assert_eq!(
        records.take(&*flow),
        Some((flow.clone(), Found::Stubbed("warm")))
    );
    assert!(!records.contains_key(&*flow));
    assert_eq!(records.find(&*flow), None);
    records.put_hot(flow.clone(), 4);
    if let Some(Found::Hot(number)) = records.find_mut(&*flow) {
        *number = 5;
    }
    assert_eq!(
        records.find_key_value(&*flow),
        Some((&flow, Found::Hot(&5)))
    );
    assert!(records.contains_key(&*flow));
    assert_eq!(records.stubbed().count(), 0);
    assert_eq!(records.len(), 1);
    assert_eq!(records.keys().count(), 1);
    assert_eq!(records.take(&*flow), Some((flow, Found::Hot(5))));
}

/// Many Flows in memory at once that then finish leave the map of those
/// in memory small again once it is shrunk, as each snapshot does.
#[test]
fn the_map_of_flows_in_memory_shrinks_after_a_burst() {
    let mut records = Test::default();
    for number in 0..10_000 {
        records.put_hot(key(number), number);
    }
    for number in 0..9_990 {
        records.put_stubbed(key(number), "cold");
    }
    records.shrink();
    assert!(records.hot_capacity() < 64, "{}", records.hot_capacity());
    assert_eq!(records.hot().count(), 10);
    // A map about as full as it needs is left alone.
    let capacity = records.hot_capacity();
    records.shrink();
    assert_eq!(records.hot_capacity(), capacity);
}
