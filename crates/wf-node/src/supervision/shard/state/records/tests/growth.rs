//! What the tables of a shard take as they grow (ADR-054).

use super::{Test, key};

/// The map of the Flows on disk grows a little at a time: one that doubles
/// at once took 100 bytes a Flow more within a tenth of a second, on every
/// shard at about the same count, and a node just under its memory limit was
/// killed.
#[test]
fn the_map_of_flows_on_disk_grows_a_little_at_a_time() {
    let mut records = Test::default();
    let (mut before, mut steps) = (0, 0);
    for number in 0..300_000_u32 {
        records.put_stubbed(key(number), "cold");
        let capacity = records.stub_capacity();
        let step = capacity.saturating_sub(before);
        let held = records.len();
        assert!(
            step <= (held / 5).max(128),
            "{step} slots more at {held} Flows"
        );
        assert!(
            capacity <= held.saturating_mul(2).max(128),
            "{capacity} slots for {held} Flows"
        );
        steps += usize::from(step > 0);
        before = capacity;
    }
    assert!(steps > 100, "{steps} steps");
}
