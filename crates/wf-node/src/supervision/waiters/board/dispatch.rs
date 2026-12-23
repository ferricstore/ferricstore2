//! Arrival matching, timer firing, and cancellation sweeps on [`Board`].

use std::sync::Arc;
use std::time::Instant;

use wf_application::commands::queue::Cancellation;

use super::super::model::WaiterAction;
use super::super::{Arrival, Wake};
use super::{Board, PendingWake};

impl Board {
    #[cfg(test)]
    pub(in super::super) fn park(&mut self, parked: super::super::Parked, now: Instant) {
        let mut wakes = Vec::new();
        self.park_into(parked, now, &mut wakes);
        for (resume, wake) in wakes {
            resume(wake);
        }
    }

    #[cfg(test)]
    pub(in super::super) fn arrived(&mut self, arrivals: &[Arrival], now: Instant) {
        let mut wakes = Vec::new();
        self.arrived_into(arrivals.to_vec(), now, &mut wakes);
        for (resume, wake) in wakes {
            resume(wake);
        }
    }

    pub(in super::super) fn arrived_into(
        &mut self,
        arrivals: Vec<Arrival>,
        now: Instant,
        wakes: &mut Vec<PendingWake>,
    ) {
        for arrival in arrivals {
            self.arrived_one(&Arc::new(arrival), now, wakes);
        }
    }

    fn arrived_one(&mut self, arrival: &Arc<Arrival>, now: Instant, wakes: &mut Vec<PendingWake>) {
        let mut remaining = arrival.count.max(1);
        let Some((mut broad, mut specific)) = self
            .by_type
            .get(&arrival.flow_type)
            .map(|queues| queues.heads_for(&arrival.partition))
        else {
            return;
        };
        while let Some((from_broad, id)) = self.slab.pick_next_head(broad, specific) {
            if remaining == 0 && self.custom_clock == 0 {
                break;
            }
            let Some(entry) = self.slab.get(id) else {
                break;
            };
            let next = entry.next;
            let action = entry.parked.classify(arrival, now, remaining);
            if from_broad {
                broad = next;
            } else {
                specific = next;
            }
            self.apply_arrival_action((id, action, arrival), now, &mut remaining, wakes);
        }
    }

    fn apply_arrival_action(
        &mut self,
        (id, action, arrival): (usize, WaiterAction, &Arc<Arrival>),
        now: Instant,
        remaining: &mut usize,
        wakes: &mut Vec<PendingWake>,
    ) {
        let wake = match action {
            WaiterAction::Skip => return,
            WaiterAction::Cancel => Wake::Cancelled,
            WaiterAction::Expire => Wake::Expired,
            WaiterAction::WakeGuaranteed | WaiterAction::WakeConservative => {
                Wake::Arrived(Arc::clone(arrival))
            }
        };
        let Some(removed) = self.unlink(id) else {
            return;
        };
        self.propagate_due_from(&removed.parked, now);
        if action == WaiterAction::WakeGuaranteed {
            *remaining = remaining.saturating_sub(1);
        }
        wakes.push((removed.parked.resume, wake));
    }

    #[cfg(test)]
    pub(in super::super) fn fire(&mut self, now: Instant) {
        let mut wakes = Vec::new();
        self.fire_into(now, &mut wakes);
        for (resume, wake) in wakes {
            resume(wake);
        }
    }

    pub(in super::super) fn fire_into(&mut self, now: Instant, wakes: &mut Vec<PendingWake>) {
        while let Some(&(at, id)) = self.timers.first() {
            if at > now {
                break;
            }
            self.timers.remove(&(at, id));
            let Some(entry) = self.unlink(id) else {
                continue;
            };
            let expired = entry
                .parked
                .deadline
                .is_some_and(|deadline| deadline <= now);
            self.propagate_due_from(&entry.parked, now);
            let wake = if expired { Wake::Expired } else { Wake::Retry };
            wakes.push((entry.parked.resume, wake));
        }
    }

    #[cfg(test)]
    pub(in super::super) fn cancelled(&mut self, now: Instant) {
        let mut wakes = Vec::new();
        self.cancelled_into(now, &mut wakes);
        for (resume, wake) in wakes {
            resume(wake);
        }
    }

    pub(in super::super) fn cancelled_into(&mut self, now: Instant, wakes: &mut Vec<PendingWake>) {
        if self.cancellable == 0 {
            self.last_cancel_epoch = Cancellation::global_epoch();
            return;
        }
        let current = Cancellation::global_epoch();
        if current == self.last_cancel_epoch {
            return;
        }
        // Record before scanning so any concurrent `cancel()` after we inspect
        // a slot leaves `global_epoch() > last_cancel_epoch` for the next tick.
        self.last_cancel_epoch = current;
        let gone: Vec<usize> = self
            .slab
            .slots
            .iter()
            .enumerate()
            .filter_map(|(id, slot)| {
                let entry = slot.as_ref()?;
                entry.parked.is_cancelled().then_some(id)
            })
            .collect();
        for id in gone {
            self.resume_into(id, Wake::Cancelled, now, wakes);
        }
    }
}
