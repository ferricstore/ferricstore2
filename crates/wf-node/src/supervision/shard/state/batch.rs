//! Batches on one shard (audit gaps G26-G28). A batch is decided in units:
//! each item alone, the items of one partition together, or every item
//! together. A unit with a failing item changes nothing: its Flows are put
//! back, the child events and credit releases it queued for the round are
//! dropped, and each of its items answers the failure. (Closing parents and
//! freed lanes it queued stay: both are checked again when acted on, and
//! find the Flows as they were.)

use wf_application::commands::flow::Term;
use wf_application::commands::flow::mutate::Mutation;
use wf_application::commands::flow::record::FlowMeta;
use wf_application::commands::queue::{Partition, ServiceError};
use wf_domain::workflow::WorkflowRecord;

use super::super::command::RoundLog;
use super::store::DirectAttempt;
use super::{Key, Logged, Map, ShardState, flow_key};

/// A batch's items on this shard: request position, mutation, partition.
pub(crate) type BatchItems = Vec<(usize, Mutation, Partition)>;
/// Per-item replies by request position.
pub(crate) type BatchReplies = Vec<(usize, Result<Term, ServiceError>)>;

/// The all-or-none unit of a batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Unit {
    /// Each item alone: an independent batch.
    Item,
    /// The items of one partition together: a batch whose items name
    /// their own partitions.
    Partition,
    /// Every item together: a batch in one named partition.
    Batch,
}

impl Unit {
    /// The unit of a batch: each item when `independent`, every item when
    /// it names one partition (`whole`), else each partition.
    pub(crate) const fn of(independent: bool, whole: bool) -> Self {
        match (independent, whole) {
            (true, _) => Self::Item,
            (false, true) => Self::Batch,
            (false, false) => Self::Partition,
        }
    }
}

/// `items` grouped to be decided: one group per partition for
/// `Unit::Partition`, keeping request order within each and the groups in
/// the order of their first item; else one group. `item` reads an item's
/// partition.
pub(super) fn units<T>(items: Vec<T>, unit: Unit, item: fn(&T) -> &Partition) -> Vec<Vec<T>> {
    match unit {
        Unit::Item | Unit::Batch => vec![items],
        Unit::Partition => {
            let mut index: Map<Partition, usize> = Map::default();
            let mut units: Vec<Vec<T>> = Vec::new();
            for one in items {
                let at = *index
                    .entry(item(&one).clone())
                    .or_insert_with(|| units.len());
                match units.get_mut(at) {
                    Some(unit) => unit.push(one),
                    None => units.push(vec![one]),
                }
            }
            units
        }
    }
}

/// How many child events and credit releases the round held when a unit
/// began.
#[derive(Clone, Copy)]
struct Marks(usize, usize);

impl ShardState {
    fn marks(&self) -> Marks {
        Marks(self.child_events.len(), self.credit_releases.len())
    }

    /// Drops the child events and credit releases queued since `marks`.
    fn drop_since(&mut self, Marks(events, credits): Marks) {
        self.child_events.truncate(events);
        self.credit_releases.truncate(credits);
    }

    /// Decides a batch's items on this shard directly into `log` in its units.
    pub(crate) fn mutate_batch_into(
        &mut self,
        wall: u64,
        items: BatchItems,
        unit: Unit,
        log: &mut RoundLog,
    ) -> BatchReplies {
        if unit == Unit::Item {
            let mut replies = Vec::with_capacity(items.len());
            for (position, mutation, partition) in items {
                let reply = self.mutate_into(wall, &mutation, partition, log);
                replies.push((position, reply));
            }
            return replies;
        }
        let mut replies = Vec::with_capacity(items.len());
        for group in units(items, unit, |(_, _, partition)| partition) {
            let mut unit_log = RoundLog::default();
            let decided = self.mutate_unit_into(wall, group, &mut unit_log);
            for raw in unit_log.raw_slices() {
                log.push(Logged::Raw(raw.to_vec()));
            }
            log.extend(unit_log.other);
            replies.extend(decided);
        }
        replies
    }

    fn apply_unit_item(
        &mut self,
        wall: u64,
        mutation: &Mutation,
        partition: Partition,
        unit_log: &mut RoundLog,
    ) -> Result<Term, ServiceError> {
        if let DirectAttempt::Applied(reply) =
            self.try_mutate_direct(wall, mutation, &partition, unit_log)?
        {
            return Ok(reply);
        }
        let (reply, change) = self.try_mutate(wall, mutation, partition)?;
        unit_log.extend(change);
        Ok(reply)
    }

    /// Decides one atomic unit into `unit_log`; rolls back every change and
    /// clears `unit_log` if any item fails.
    fn mutate_unit_into(
        &mut self,
        wall: u64,
        items: BatchItems,
        unit_log: &mut RoundLog,
    ) -> BatchReplies {
        let positions: Vec<usize> = items.iter().map(|(position, _, _)| *position).collect();
        let marks = self.marks();
        let mut replies = Vec::with_capacity(items.len());
        let mut saved: Vec<(Key, Option<Saved>)> = Vec::new();
        for (position, mutation, partition) in items {
            let key: Key = flow_key(partition.clone(), mutation.id.clone());
            let loaded = self.warm(&key);
            if loaded.is_ok() {
                saved.push((key.clone(), self.save(&key)));
            }
            let outcome =
                loaded.and_then(|()| self.apply_unit_item(wall, &mutation, partition, unit_log));
            match outcome {
                Ok(reply) => replies.push((position, Ok(reply))),
                Err(error) => {
                    self.drop_since(marks);
                    self.roll_back(saved);
                    unit_log.reset();
                    return positions
                        .into_iter()
                        .map(|position| (position, Err(error.clone())))
                        .collect();
                }
            }
        }
        replies
    }

    /// Puts back the Flows an atomic unit changed, latest first.
    fn roll_back(&mut self, saved: Vec<(Key, Option<Saved>)>) {
        for (key, entry) in saved.into_iter().rev() {
            self.restore_saved(key, entry);
        }
    }

    fn save(&self, key: &Key) -> Option<Saved> {
        self.hot(key).map(|entry| Saved {
            record: entry.record.clone(),
            priority: entry.priority,
            meta: entry.meta.clone(),
            history: entry.history.clone(),
        })
    }

    fn restore_saved(&mut self, key: Key, saved: Option<Saved>) {
        match saved {
            Some(saved) => {
                self.reinstate(
                    key,
                    (saved.record, saved.priority, saved.meta, saved.history),
                );
            }
            None => {
                self.take_entry(&key);
            }
        }
    }
}

/// A Flow as it was before an atomic unit touched it.
struct Saved {
    record: WorkflowRecord,
    priority: u8,
    meta: Option<Box<FlowMeta>>,
    history: super::events::History,
}
