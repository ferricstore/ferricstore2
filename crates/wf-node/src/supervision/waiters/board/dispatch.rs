//! Arrival matching, timer firing, and cancellation sweeps on [`Board`].

use std::sync::Arc;
use std::time::Instant;

use wf_application::commands::queue::Cancellation;

use super::super::model::{ArrivalPartition, WaiterAction};
use super::super::preferring::rank;
use super::super::{Arrival, Parked, Wake, Woken};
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

    /// Whether no waiter is kept by what it prefers.
    #[cfg(test)]
    pub(in super::super) fn none_prefers(&self) -> bool {
        let mut types = self.by_type.values();
        types.all(|queues| queues.preferring.is_empty())
    }

    /// The waiters an arrival looks at because of what they prefer.
    #[cfg(test)]
    pub(in super::super) fn preferring(
        &self,
        flow_type: &[u8],
        name: Option<&[u8]>,
        state: &[u8],
    ) -> Vec<usize> {
        let queues = self.by_type.get(flow_type).into_iter();
        let each = queues.flat_map(|queues| queues.preferring.iter(name, state));
        each.map(|(_, id)| id).collect()
    }

    /// Wakes the waiters that prefer the partition or the state of `arrival`: the
    /// best rank first, then the longest parked (ADR-050, ADR-066).
    fn wake_preferring(
        &mut self,
        arrival: &Arc<Arrival>,
        now: Instant,
        remaining: &mut usize,
        wakes: &mut Vec<PendingWake>,
    ) {
        if *remaining == 0 {
            return;
        }
        let name = match &arrival.partition {
            ArrivalPartition::Named(name) => Some(name.as_slice()),
            ArrivalPartition::Auto => None,
        };
        let Some(queues) = self.by_type.get(&arrival.flow_type) else {
            return;
        };
        let mut budget = *remaining;
        let mut actions: Vec<(usize, WaiterAction)> = Vec::new();
        for (at, id) in queues.preferring.iter(name, &arrival.state) {
            if budget == 0 {
                break;
            }
            let Some(entry) = self.slab.get(id) else {
                continue;
            };
            let prefer = entry.parked.prefer.as_deref();
            // One that prefers both was looked at by its better rank.
            if prefer.is_none_or(|prefer| rank(prefer, name, &arrival.state) != at) {
                continue;
            }
            let action = entry.parked.classify(arrival, now, budget);
            if action == WaiterAction::Skip {
                continue;
            }
            if action == WaiterAction::WakeGuaranteed {
                budget = budget.saturating_sub(1);
            }
            actions.push((id, action));
        }
        for (id, action) in actions {
            self.apply_arrival_action((id, action, arrival), now, remaining, wakes);
        }
    }

    fn arrived_one(&mut self, arrival: &Arc<Arrival>, now: Instant, wakes: &mut Vec<PendingWake>) {
        let mut remaining = arrival.count.max(1);
        self.wake_preferring(arrival, now, &mut remaining, wakes);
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
            WaiterAction::WakeGuaranteed => Wake::Arrived(Woken {
                arrival: Arc::clone(arrival),
                before: self.slab.next_seq(),
            }),
            // Woken beside the waiter whose Flow it is, not in its place.
            WaiterAction::WakeConservative => Wake::Retry,
        };
        let Some(mut removed) = self.unlink(id, now) else {
            return;
        };
        self.hand_on(&mut removed.parked);
        if action == WaiterAction::WakeGuaranteed {
            *remaining = remaining.saturating_sub(1);
        }
        wakes.push((removed.parked.resume, wake));
    }

    /// Ends a claim that parks when its client is gone. Flows that came since it
    /// looked are seen by nobody then, if those woken for them took what this one
    /// was woken for: the next waiter looks in its place. And one learns when the
    /// Flow falls due that this one waited for.
    pub(super) fn end_unseen(
        &mut self,
        leaving: &mut Parked,
        now: Instant,
        wakes: &mut Vec<PendingWake>,
    ) {
        let missed = self.epochs.epoch_for(&leaving.flow_type) != leaving.epoch;
        if let Some(woken) = leaving.woken.take_if(|_| missed) {
            self.arrived_one(&Arc::new(woken.arrival.one()), now, wakes);
        }
        self.hand_on(leaving);
    }

    #[cfg(test)]
    pub(in super::super) fn fire(&mut self, now: Instant) {
        let mut wakes = Vec::new();
        self.fire_into(now, &mut wakes);
        for (resume, wake) in wakes {
            resume(wake);
        }
    }

    /// Wakes the waiters whose time came by `now`, also those who are told only
    /// now of a Flow that fell due.
    pub(in super::super) fn fire_into(&mut self, now: Instant, wakes: &mut Vec<PendingWake>) {
        let mut visits = Self::visits();
        self.fire_timers(now, wakes);
        while visits > 0 && self.has_untold() {
            self.tell_untold(&mut visits);
            self.fire_timers(now, wakes);
        }
        self.look_if_many_untold(now, wakes);
    }

    fn fire_timers(&mut self, now: Instant, wakes: &mut Vec<PendingWake>) {
        while let Some(&(at, id)) = self.timers.first() {
            if at > now {
                break;
            }
            self.timers.remove(&(at, id));
            let Some(mut entry) = self.unlink(id, now) else {
                continue;
            };
            let expired = entry
                .parked
                .deadline
                .is_some_and(|deadline| deadline <= now);
            // The boards look for cancelled claims every so often only.
            let wake = if entry.parked.is_cancelled() {
                self.hand_on(&mut entry.parked);
                Wake::Cancelled
            } else if expired {
                self.hand_on(&mut entry.parked);
                Wake::Expired
            } else {
                entry.parked.look_again()
            };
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
