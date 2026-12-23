//! The index of preferred partitions holds what the queues hold.

use std::collections::BTreeSet;

use super::super::{QueueKey, ShardState};
use super::KEPT_MS;

type Slots = BTreeSet<(u32, u32, u32, u8, (u64, u64))>;

impl ShardState {
    /// Every pair the index has, compared with a walk of the queues.
    pub(in super::super) fn check_preferred_index(&self) -> Result<(), String> {
        let mut held = Slots::new();
        for (&(type_id, part_id), tracked) in &self.preferred.pairs {
            for (&(state_id, priority), times) in &tracked.queues {
                let slots = times.iter().map(|(slot, ())| *slot);
                held.extend(slots.map(|slot| (type_id, part_id, state_id, priority, slot)));
            }
        }
        let mut owed = Slots::new();
        for (queue, due) in &self.queues {
            let QueueKey {
                type_id,
                state_id,
                priority,
            } = *queue;
            for (&slot, &slot_id) in due.iter() {
                let entry = self.records.slot(slot_id).ok_or("a queued slot is empty")?;
                let tracked = self.preferred.tracks(type_id, entry.part_id);
                owed.extend(tracked.then_some((type_id, entry.part_id, state_id, priority, slot)));
            }
        }
        if held == owed {
            Ok(())
        } else {
            Err(format!(
                "missing {:?}, left over {:?}",
                owed.difference(&held).collect::<Vec<_>>(),
                held.difference(&owed).collect::<Vec<_>>()
            ))
        }
    }

    /// How many pairs the index has.
    pub(in super::super) fn preferred_pairs(&self) -> usize {
        self.preferred.pairs.len()
    }
}

/// Keeps [`KEPT_MS`] in step with the ADR.
#[test]
fn a_pair_is_kept_for_ten_minutes() {
    assert_eq!(KEPT_MS, 10 * 60 * 1_000);
}
