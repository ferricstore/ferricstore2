use wf_application::commands::queue::Partition;

use super::super::Entry;
use super::super::cold::Stub;
use super::{Found, Records, Table};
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
    assert_eq!(records.stubs().count(), 100_000);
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
    assert_eq!(records.stubs().count(), 0);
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

/// A Flow on disk loaded for a round keeps its stub among the stubs and
/// its record in a map of its own (ADR-026), which the round's end empties.
#[test]
fn a_flow_loaded_for_a_round_sits_beside_its_stub() {
    let mut records = Test::default();
    let flow = key(1);
    records.put_stubbed(flow.clone(), "cold");
    records.put_warm(flow.clone(), 7);
    assert_eq!(records.find(&*flow), Some(Found::Warm(&7, &"cold")));
    assert_eq!(records.len(), 1);
    assert_eq!(records.stubs().count(), 1);
    assert_eq!(records.hot().count(), 0);
    records.unwarm();
    assert_eq!(records.find(&*flow), Some(Found::Stubbed(&"cold")));
    // Changed in the round: taken out with its record.
    records.put_warm(flow.clone(), 8);
    if let Some(Found::Warm(number, _)) = records.find_mut(&*flow) {
        *number = 9;
    }
    assert_eq!(
        records.take(&*flow),
        Some((flow.clone(), Found::Warm(9, "cold")))
    );
    assert_eq!(records.find(&*flow), None);
    // A new stub while loaded leaves the record behind.
    records.put_stubbed(flow.clone(), "cold");
    records.put_warm(flow.clone(), 10);
    records.put_stubbed(flow.clone(), "colder");
    assert_eq!(
        records.find_key_value(&*flow),
        Some((&flow, Found::Stubbed(&"colder")))
    );
}

/// A Flow on disk costs one bucket of the map of stubs, its key and its
/// stub: 72 bytes (ADR-026).
#[test]
fn a_flow_on_disk_takes_a_bucket_of_72_bytes() {
    let table: Table = Records::<Entry, Stub>::default();
    assert_eq!(table.len(), 0);
    assert!(
        size_of::<(Key, Stub)>() <= 72,
        "{}",
        size_of::<(Key, Stub)>()
    );
}

#[test]
fn a_slab_reuses_freed_slots_and_compacts_after_a_burst() {
    let mut records = Test::default();
    let first_slot = records.put_hot(key(0), 0);
    records.put_stubbed(key(0), "cold");
    // LIFO reuse gives the freed slot back immediately.
    let reused_slot = records.put_hot(key(1), 1);
    assert_eq!(reused_slot, first_slot);
    assert_eq!(records.slab_free_len(), 0);
    // Burst of 1,000 hot entries where the first 990 demote, leaving 10 live
    // entries at high slot indices near the tail.
    for number in 2..1_000 {
        let _ = records.put_hot(key(number), number);
    }
    for number in 1..990 {
        records.put_stubbed(key(number), "cold");
    }
    assert!(records.slab_free_len() >= 980);
    let mut moved = Vec::new();
    records.compact(|old, new, &val| moved.push((old, new, val)));
    assert_ne!(moved.len(), 0);
    assert_eq!(records.slab_free_len(), 0);
    assert!(records.slab_capacity() < 64, "{}", records.slab_capacity());
    assert!(records.hot_capacity() < 64, "{}", records.hot_capacity());
    for number in 990..1_000 {
        let flow = key(number);
        assert_eq!(records.find(&*flow), Some(Found::Hot(&number)));
        let slot = records.hot_slot_key(&flow);
        assert_eq!(slot.and_then(|id| records.slot(id)), Some(&number));
    }
}
