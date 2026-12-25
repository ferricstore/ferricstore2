//! The places in limits that this shard gave back while the Flows that had them
//! may still run (ADR-014 step 15d): each Flow keeps its credit's name. Which
//! release was the last tells an extension that comes late whether the place it
//! took again is still its own.

use std::collections::HashMap;

use wf_application::commands::flow::FlowCommand;
use wf_application::commands::flow::effect::Credit;
use wf_application::commands::flow::mutate::Change;
use wf_application::commands::queue::Partition;

use super::credit::credit_of;
use super::{Parts, ShardState};

#[derive(Default)]
pub(super) struct Places {
    /// Each credit given back that a Flow here still names, with which release
    /// that was.
    given_back: HashMap<Vec<u8>, u64>,
    /// Releases so far.
    count: u64,
    /// Those of this round.
    queued: Vec<Credit>,
}

impl Places {
    /// Which release of the credit `id` was the last, 0 if its place is not
    /// given back.
    pub(super) fn last_release(&self, id: &[u8]) -> u64 {
        self.given_back.get(id).copied().unwrap_or(0)
    }

    /// Gives the place of `credit` back unless it is. Returns whether it did.
    pub(super) fn give_back(&mut self, credit: &Credit) -> bool {
        let given_back = self.given_back.contains_key(&credit.reservation_id);
        if !given_back {
            self.release(credit.clone());
        }
        !given_back
    }

    fn release(&mut self, credit: Credit) {
        self.count = self.count.saturating_add(1);
        self.given_back
            .insert(credit.reservation_id.clone(), self.count);
        self.queued.push(credit);
    }

    pub(super) fn has_releases(&self) -> bool {
        !self.queued.is_empty()
    }

    /// Adds this round's releases to those of the Flows that left `running`, or
    /// that were taken back, whose names no Flow has any more.
    pub(super) fn add_to(&mut self, left: &mut Vec<Credit>) {
        if !self.given_back.is_empty() {
            for credit in left.iter() {
                self.given_back.remove(&credit.reservation_id);
            }
        }
        left.append(&mut self.queued);
    }
}

impl ShardState {
    /// The credit of the Flow `command` extends, when its place was given back
    /// and taken again for this.
    pub(crate) fn on_place_taken_again(
        &self,
        command: &FlowCommand,
        partition: &Partition,
    ) -> Option<Vec<u8>> {
        if self.places.given_back.is_empty() {
            return None;
        }
        let FlowCommand::Mutate(mutation) = command else {
            return None;
        };
        let (Change::ExtendLease { renewed, .. } | Change::StepContinue { renewed, .. }) =
            mutation.change
        else {
            return None;
        };
        let _renewed = renewed?;
        let entry = self.hot(&(partition.clone(), mutation.id.clone()))?;
        let credit = credit_of(entry.meta.as_deref())?;
        Some(credit.reservation_id.clone())
    }

    /// The Flow that has the credit `id` runs on, on a place taken again.
    pub(crate) fn place_taken_again(&mut self, id: &[u8]) {
        self.places.given_back.remove(id);
    }

    /// The extension of the Flow `key`, whose place `credit` names, was refused
    /// after that place may have been taken again for it. Gives the place back,
    /// unless the Flow has it: another extension may have got through, and a
    /// place that was never given back is its Flow's as before.
    pub(crate) fn not_extended(&mut self, key: &Parts, credit: Credit) {
        let has_it = self
            .hot(key)
            .is_some_and(|entry| credit_of(entry.meta.as_deref()) == Some(&credit));
        if !has_it {
            self.credit_releases.push(credit);
        } else if self.places.last_release(&credit.reservation_id) != 0 {
            self.places.release(credit);
        }
    }
}
