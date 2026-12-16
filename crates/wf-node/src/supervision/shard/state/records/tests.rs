use std::collections::HashMap;

use wf_application::commands::queue::Partition;

use super::super::Entry;
use super::super::cold::Stub;
use super::{Found, Records, SlotId, Table};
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
/// stub: 64 bytes (ADR-026).
#[test]
fn a_flow_on_disk_takes_a_bucket_of_64_bytes() {
    let table: Table = Records::<Entry, Stub>::default();
    assert_eq!(table.len(), 0);
    assert!(size_of::<Stub>() <= 56, "{}", size_of::<Stub>());
    assert!(
        size_of::<(Key, Stub)>() <= 64,
        "{}",
        size_of::<(Key, Stub)>()
    );
}

/// A Flow in memory costs a slot of the slab, its key and its entry; the
/// entry shrinks with the record it holds (ADR-025).
#[test]
fn an_entry_and_its_slab_slot_shrink_with_the_record() {
    assert!(size_of::<Entry>() <= 352, "{}", size_of::<Entry>());
    assert!(
        size_of::<Option<(Key, Entry)>>() <= 360,
        "{}",
        size_of::<Option<(Key, Entry)>>()
    );
}

/// A Flow's key is the one allocation the records table and every index of
/// the Flow share, so its size is paid once per Flow, hot or on disk. The
/// allocator rounds a block of more than 64 bytes up to its 80-byte class, so
/// the key stays in 64 (ADR-026).
#[test]
fn a_flow_key_block_stays_in_the_64_byte_class() {
    assert!(Key::block_bytes() <= 64, "{}", Key::block_bytes());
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

/// Floor above which a slab can be sparse (the shard's own is 4,096).
const FLOOR: usize = 4_096;

/// `SplitMix64`, so churn tests replay from a seed without a dependency.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        mixed ^ (mixed >> 31)
    }

    fn below(&mut self, bound: u32) -> u32 {
        u32::try_from(self.next() % u64::from(bound.max(1))).unwrap_or(0)
    }
}

/// Whether a slab is sparse by its capacity: past a floor and with more than
/// four slots reserved per live entry, since `compact` shrinks it to two.
#[test]
fn a_slab_is_sparse_by_capacity_past_the_floor_and_four_to_one() {
    let mut records = Test::default();
    for number in 0..8_192 {
        let _ = records.put_hot(key(number), number);
    }
    let capacity = records.slab_capacity();
    assert!(capacity >= 8_192, "{capacity}");
    assert!(!records.slab_sparse(FLOOR), "a full slab is not sparse");
    // Down to exactly four slots of capacity per live entry: not sparse.
    let four_to_one = u32::try_from(capacity / 4).unwrap_or(0);
    for number in (four_to_one..8_192).rev() {
        records.put_stubbed(key(number), "cold");
    }
    assert!(!records.slab_sparse(FLOOR), "4:1 is not past 4:1");
    // One entry fewer is past it, but only above the floor.
    records.put_stubbed(key(four_to_one - 1), "cold");
    assert!(records.slab_sparse(FLOOR), "just past 4:1 is sparse");
    assert!(
        records.slab_sparse(capacity),
        "capacity at the floor counts"
    );
    assert!(!records.slab_sparse(capacity + 1), "below the floor is not");
    // Compacting leaves two slots per live entry: not sparse again.
    records.compact(|_, _, _| {});
    assert!(
        !records.slab_sparse(0),
        "compaction left {}",
        records.slab_capacity()
    );
}

/// `trim_trailing` pops only vacant tail slots, so a slab can hold 8x its
/// live entries with `slots.len()` under 4x of them; the capacity is what
/// stays resident, and what the predicate reads.
#[test]
fn a_slab_with_a_trimmed_tail_and_a_big_capacity_is_still_sparse() {
    let mut records = Test::default();
    for number in 0..8_192 {
        let _ = records.put_hot(key(number), number);
    }
    // Every third Flow below 3,072 stays; the rest and the whole tail go.
    for number in 0..8_192 {
        if number >= 3_072 || number % 3 != 0 {
            records.put_stubbed(key(number), "cold");
        }
    }
    records.shrink();
    assert_eq!(records.hot().count(), 1_024);
    assert!(
        records.slab_capacity() >= 8_192,
        "{}",
        records.slab_capacity()
    );
    assert!(
        records.slab_free_len() > 1_900,
        "{}",
        records.slab_free_len()
    );
    assert!(records.slab_sparse(FLOOR));
}

/// Checks every hot slot against `held`, the ids an index outside the table
/// keeps: the slot a held id names holds its own key and number.
fn check_held(records: &Test, held: &HashMap<u32, SlotId>) -> Result<(), String> {
    for (&number, &id) in held {
        let flow = key(number);
        if records.hot_slot_key(&flow) != Some(id) {
            return Err(format!(
                "flow {number}: table says {:?}, held {id:?}",
                records.hot_slot_key(&flow)
            ));
        }
        match records.slot_kv(id) {
            Some((stored, &value)) if *stored == flow && value == number => {}
            other => return Err(format!("flow {number}: slot {id:?} holds {other:?}")),
        }
    }
    if records.slab.len() != held.len() || records.hot.len() != held.len() {
        return Err(format!(
            "{} held, {} in the slab, {} in the map",
            held.len(),
            records.slab.len(),
            records.hot.len()
        ));
    }
    Ok(())
}

/// Random bursts of puts and demotions with compaction in between: an index
/// that follows every relocation always finds its own entry (review rule 4).
#[test]
fn compaction_keeps_held_slot_ids_on_their_own_entries_under_random_churn() -> Result<(), String> {
    let mut rng = Rng(0x5EED_0001);
    let mut records = Test::default();
    let mut held: HashMap<u32, SlotId> = HashMap::new();
    let mut compactions = 0_u32;
    for step in 0..60_000_u32 {
        let number = rng.below(3_000);
        // Phases of growth, then of mass demotion, so slabs turn sparse.
        let growing = (step / 6_000) % 2 == 0;
        let demote_odds = if growing { 1 } else { 9 };
        if rng.below(10) < demote_odds {
            records.put_stubbed(key(number), "cold");
            held.remove(&number);
        } else {
            let id = records.put_hot(key(number), number);
            held.insert(number, id);
        }
        if rng.below(400) == 0 {
            let mut moved = 0_u32;
            records.compact(|old, new, &value| {
                moved += 1;
                assert_eq!(
                    held.get(&value),
                    Some(&old),
                    "flow {value} was not at {old:?}"
                );
                held.insert(value, new);
            });
            compactions += u32::from(moved > 0);
            check_held(&records, &held)?;
        }
        if rng.below(500) == 0 {
            records.shrink();
            check_held(&records, &held)?;
        }
    }
    check_held(&records, &held)?;
    assert!(
        compactions >= 5,
        "only {compactions} compactions moved entries"
    );
    Ok(())
}

#[test]
fn slab_is_sparse_agrees_with_compact_at_floor_64() {
    let mut records = Test::default();
    for number in 0..64 {
        let _ = records.put_hot(key(number), number);
    }
    assert_eq!(records.slab_capacity(), 64);
    for number in 0..64 {
        let _ = records.take(&key(number));
    }
    assert!(
        !records.slab_sparse(64),
        "capacity 64 cannot compact because compact_with requires capacity / 4 > 16"
    );
}

#[test]
fn hot_map_with_tombstones_still_shrinks() {
    let mut records = Test::default();
    for number in 0..4_000 {
        let _ = records.put_hot(key(number), number);
    }
    assert!(records.hot_capacity() >= 4_000);
    for number in 0..4_000 {
        let _ = records.take(&key(number));
    }
    records.shrink_hot();
    assert!(
        records.hot_capacity() <= 64,
        "hot capacity {} stayed oversized",
        records.hot_capacity()
    );
}
