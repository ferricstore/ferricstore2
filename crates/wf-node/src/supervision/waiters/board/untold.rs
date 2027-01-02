//! Handing on when Flows fall due, from the waiters that leave to those that
//! stay, so that scheduled Flows and expiring leases never lose wakeups
//! (ADR-013).

use std::time::Instant;

use foldhash::HashSet;

use super::super::model::{PartitionMatch, PartitionScope, Wake};
use super::super::{Parked, Woken};
use super::{Board, PendingWake, retime};

/// Max waiters inspected while propagating a departing waiter's `due` timer
/// that no arrival told of: whoever could take that Flow saw it too.
const DUE_PROPAGATE_SCAN: usize = 64;
/// About how many waiters are looked at in one go to tell one of each Flow. The
/// other Flows are told of in the next, once the thread did its other work.
const MAX_VISITS: usize = 16_384;
/// The most Flows left for the next go. To find who can take each of more would
/// take longer than to have all the waiters for their types look again.
const MAX_LEFT_UNTOLD: usize = 1_024;
/// Shrink `untold` past this capacity once all is told.
const MAX_IDLE_UNTOLD: usize = 4_096;

impl Board {
    /// Hands on when the Flow that a waiter which leaves knows of falls due:
    /// for [`Self::tell_untold`] if an arrival told of it.
    pub(super) fn hand_on(&mut self, leaving: &mut Parked) {
        let Some(at) = leaving.due else {
            return;
        };
        if matches!(leaving.scope, PartitionScope::TimerOnly) {
            return;
        }
        if let Some(woken) = leaving.woken.take() {
            self.untold.push_back((at, woken));
        } else if let Some(id) = self.find_due_target(leaving, at)
            && let Some(entry) = self.slab.get_mut(id)
            && !entry.parked.looks_by(at)
        {
            retime(&mut self.timers, (entry, id), at);
        }
    }

    /// Whether others are still to be told of a Flow.
    pub(in super::super) fn has_untold(&self) -> bool {
        !self.untold.is_empty()
    }

    #[cfg(test)]
    pub(in super::super) fn untold(&self) -> usize {
        self.untold.len()
    }

    /// Tells others of the Flows that waiters which left knew of, until it
    /// looked at about `visits` of them.
    pub(super) fn tell_untold(&mut self, visits: &mut usize) {
        while *visits > 0
            && let Some((at, woken)) = self.untold.pop_front()
        {
            *visits = visits.saturating_sub(self.tell(at, woken));
        }
        if self.untold.is_empty() && self.untold.capacity() > MAX_IDLE_UNTOLD {
            self.untold.shrink_to(0);
        }
    }

    /// Has all that wait for the types of the untold Flows look for themselves, in
    /// the order they parked in, when more are left than can be told of soon.
    pub(super) fn look_if_many_untold(&mut self, now: Instant, wakes: &mut Vec<PendingWake>) {
        if self.untold.len() <= MAX_LEFT_UNTOLD {
            return;
        }
        let untold = std::mem::take(&mut self.untold);
        let types = untold.iter().map(|(_, woken)| &woken.arrival.flow_type);
        let types: HashSet<&Vec<u8>> = types.collect();
        let waiting = self.slab.slots.iter().enumerate();
        let mut waiting: Vec<(u64, usize)> = waiting
            .filter_map(|(id, slot)| {
                let entry = slot.as_ref().filter(|entry| entry.bucket.is_some())?;
                types
                    .contains(&entry.parked.flow_type)
                    .then_some((entry.seq, id))
            })
            .collect();
        waiting.sort_unstable();
        for (_, id) in waiting {
            let Some(mut entry) = self.unlink(id, now) else {
                continue;
            };
            // What one whose client is gone knew of, the others look for.
            let wake = if entry.parked.is_cancelled() {
                Wake::Cancelled
            } else {
                entry.parked.look_again()
            };
            wakes.push((entry.parked.resume, wake));
        }
    }

    /// How many waiters [`Self::tell_untold`] may look at in one go.
    pub(super) const fn visits() -> usize {
        MAX_VISITS
    }

    /// Gives the arrival `woken`, whose Flow falls due at `at`, to the longest
    /// parked waiter that can take the Flow, does not know of it and would not
    /// look by then: those that would may each take another and leave. It keeps
    /// the soonest it is told; the one that this displaces goes to the next. A
    /// waiter before it that only might take the Flow looks at `at` too, beside
    /// it and not in its place. Returns how many it looked at.
    ///
    /// It looks at all it has to. Were it to stop sooner, the Flow could wait
    /// beside a claim that can take it.
    fn tell(&mut self, at: Instant, woken: Woken) -> usize {
        let mut visits = 1_usize;
        if self.all_look_by(at) {
            return visits;
        }
        let Some(queues) = self.by_type.get(&woken.arrival.flow_type) else {
            return visits;
        };
        let (mut broad, mut specific) = queues.heads_for(&woken.arrival.partition);
        while let Some((from_broad, id)) = self.slab.pick_next_head(broad, specific) {
            visits = visits.saturating_add(1);
            let Some(entry) = self.slab.get_mut(id) else {
                break;
            };
            if entry.seq >= woken.before {
                break;
            }
            if from_broad {
                broad = entry.next;
            } else {
                specific = entry.next;
            }
            if entry.parked.looks_by(at) {
                continue;
            }
            match entry.parked.may_take(&woken.arrival) {
                PartitionMatch::None => {}
                PartitionMatch::Conservative => {
                    retime(&mut self.timers, (entry, id), at);
                }
                PartitionMatch::Guaranteed => {
                    let displaced = entry.parked.woken.replace(woken);
                    let later = retime(&mut self.timers, (entry, id), at);
                    self.untold.extend(later.zip(displaced));
                    break;
                }
            }
        }
        visits
    }

    /// Whether every waiter looks again or is gone by `at`.
    fn all_look_by(&self, at: Instant) -> bool {
        self.timers.len() >= self.live && self.timers.last().is_none_or(|&(last, _)| last <= at)
    }

    fn find_due_target(&self, departing: &Parked, at: Instant) -> Option<usize> {
        let queues = self.by_type.get(&departing.flow_type)?;
        let mut budget = DUE_PROPAGATE_SCAN;
        let mut fallback = None;
        queues.visit_due_heads(&departing.scope, |head| {
            self.slab
                .scan_due_chain(Some(head), departing, at, &mut budget, &mut fallback)
        })
    }
}
