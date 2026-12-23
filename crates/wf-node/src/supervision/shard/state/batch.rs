//! Batches on one shard (audit gaps G26-G28). A batch is decided in units:
//! each item alone, the items of one partition together, or every item
//! together. A unit with a failing item changes nothing: its Flows are put
//! back, the child events and credit releases it queued for the round are
//! dropped, and each of its items answers the failure. (Closing parents and
//! freed lanes it queued stay: both are checked again when acted on, and
//! find the Flows as they were.)

use wf_application::commands::flow::Term;
use wf_application::commands::flow::mutate::{Change, Mutation};
use wf_application::commands::flow::record::FlowMeta;
use wf_application::commands::queue::{Partition, ServiceError};
use wf_consensus::group::RELEASES;
use wf_domain::workflow::WorkflowRecord;

use super::super::command::RoundLog;
use super::store::DirectAttempt;
use super::tally::Tally;
use super::{Key, Map, ShardState, flow_key};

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

/// How many child events and credit releases the round held, the stored
/// format level and what was counted, when a unit began.
#[derive(Clone, Copy)]
struct Marks(usize, usize, u16, Tally);

impl ShardState {
    fn marks(&self) -> Marks {
        Marks(
            self.child_events.len(),
            self.credit_releases.len(),
            self.level.stored,
            self.tally,
        )
    }

    /// Takes back what was queued, counted and raised since `marks`.
    fn drop_since(&mut self, Marks(events, credits, stored, tally): Marks) {
        self.child_events.truncate(events);
        self.credit_releases.truncate(credits);
        self.level.stored = stored;
        self.tally = tally;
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
        let mut unit_log = RoundLog::default();
        for group in units(items, unit, |(_, _, partition)| partition) {
            let decided = self.mutate_unit_into(wall, group, &mut unit_log);
            log.append_from(&mut unit_log);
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
            let gate = if matches!(mutation.change, Change::Release { .. }) {
                self.require_level(RELEASES, "FLOW.RELEASE")
            } else {
                Ok(())
            };
            let loaded = gate.and_then(|()| self.warm(&key));
            if loaded.is_ok() {
                let preserve_payload = mutation_preserves_payload(&mutation);
                saved.push((key.clone(), self.save(&key, preserve_payload)));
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

    fn save(&self, key: &Key, preserve_payload: bool) -> Option<Saved> {
        self.hot(key).map(|entry| Saved {
            record: if preserve_payload {
                entry.record.clone_without_payload()
            } else {
                entry.record.clone()
            },
            payload_preserved: preserve_payload,
            priority: entry.priority,
            meta: entry.meta.clone(),
            history: entry.history.clone(),
        })
    }

    fn restore_saved(&mut self, key: Key, saved: Option<Saved>) {
        match saved {
            Some(mut saved) => {
                if saved.payload_preserved {
                    let payload = self
                        .hot_mut(&key)
                        .and_then(|entry| entry.record.take_payload());
                    saved.record.set_payload(payload);
                }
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

fn mutation_preserves_payload(mutation: &Mutation) -> bool {
    if mutation.payload_ref.is_some() {
        return false;
    }
    match &mutation.change {
        Change::Transition { payload, .. }
        | Change::StepContinue { payload, .. }
        | Change::Retry { payload, .. }
        | Change::Complete { payload, .. }
        | Change::Fail { payload, .. } => payload.is_none(),
        Change::Release { .. } | Change::Cancel { .. } | Change::ExtendLease { .. } => true,
    }
}

/// A Flow as it was before an atomic unit touched it.
struct Saved {
    record: WorkflowRecord,
    payload_preserved: bool,
    priority: u8,
    meta: Option<Box<FlowMeta>>,
    history: super::events::History,
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use wf_application::commands::flow::create::CreateFlow;
    use wf_application::commands::flow::meta::Attributes;
    use wf_application::commands::flow::mutate::{Change, Mutation};
    use wf_application::commands::queue::Partition;
    use wf_domain::workflow::FlowValue;
    use wf_storage::cold::{ColdQueue, ColdStore};

    use super::super::super::command::RoundLog;
    use super::super::{ShardState, flow_key};
    use super::Unit;

    static NEXT: AtomicU64 = AtomicU64::new(0);

    fn fresh_shard() -> Result<ShardState, String> {
        let dir = std::env::temp_dir().join(format!(
            "wf-batch-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        let store = ColdStore::open(&dir).map_err(|e| format!("{e:?}"))?;
        let queue = Arc::new(ColdQueue::spawn(&store).map_err(|e| format!("{e:?}"))?);
        Ok(ShardState::new(
            60_000,
            (store, queue, (16 * 1024, Duration::ZERO)),
        ))
    }

    fn plain_create(id: &[u8], payload: Vec<u8>) -> CreateFlow {
        CreateFlow {
            id: id.to_vec(),
            flow_type: b"jobs".to_vec(),
            state: b"queued".to_vec(),
            partition_key: Some(b"p1".to_vec()),
            payload: Some(payload),
            parent_flow_id: None,
            root_flow_id: None,
            correlation_id: None,
            idempotent: false,
            now_ms: None,
            run_at_ms: None,
            priority: 0,
            retention_ttl_ms: None,
            max_active_ms: None,
            history_hot_max_events: None,
            history_max_events: None,
            attributes: Attributes::new(),
            state_meta: BTreeMap::new(),
            values: BTreeMap::new(),
            value_refs: BTreeMap::new(),
            payload_ref: None,
        }
    }

    fn transition_mutation(id: &[u8], from: &[u8], to: &[u8]) -> Mutation {
        Mutation {
            id: id.to_vec(),
            partition_key: Some(b"p1".to_vec()),
            now_ms: None,
            fence: 0,
            lease_token: None,
            attributes_merge: Attributes::new(),
            attributes_delete: Vec::new(),
            state_meta: BTreeMap::new(),
            values: BTreeMap::new(),
            value_refs: BTreeMap::new(),
            drop_values: Vec::new(),
            override_values: Vec::new(),
            payload_ref: None,
            change: Change::Transition {
                from: from.to_vec(),
                to: to.to_vec(),
                run_at_ms: None,
                priority: None,
                payload: None,
            },
        }
    }

    #[test]
    fn atomic_create_and_mutate_keep_round_log_pure_raw_and_preserve_payload_on_rollback()
    -> Result<(), String> {
        let mut state = fresh_shard()?;
        let part = Partition::Named(b"p1".to_vec());
        let payload = vec![b'P'; 4_096];
        let payload2 = vec![b'Q'; 4_096];

        let mut create_log = RoundLog::default();
        let created = state.create_batch_into(
            1_000,
            vec![
                (0, plain_create(b"f1", payload.clone()), part.clone()),
                (1, plain_create(b"f2", payload2), part.clone()),
            ],
            Unit::Batch,
            &mut create_log,
        );
        assert!(created.iter().all(|(_, outcome)| outcome.is_ok()));
        assert_eq!(create_log.other.len(), 0);
        assert_eq!(create_log.raw_count, 2);

        // Atomic transition succeeds and stays pure-raw.
        let mut mut_log = RoundLog::default();
        let ok_replies = state.mutate_batch_into(
            1_100,
            vec![
                (
                    0,
                    transition_mutation(b"f1", b"queued", b"s2"),
                    part.clone(),
                ),
                (
                    1,
                    transition_mutation(b"f2", b"queued", b"s2"),
                    part.clone(),
                ),
            ],
            Unit::Batch,
            &mut mut_log,
        );
        assert!(ok_replies.iter().all(|(_, outcome)| outcome.is_ok()));
        assert_eq!(mut_log.other.len(), 0);
        assert_eq!(mut_log.raw_count, 2);

        // Atomic transition where item 2 fails rolls back item 1 AND preserves its 4KB payload.
        let mut fail_log = RoundLog::default();
        let err_replies = state.mutate_batch_into(
            1_200,
            vec![
                (0, transition_mutation(b"f1", b"s2", b"s3"), part.clone()),
                (1, transition_mutation(b"f2", b"wrong", b"s3"), part.clone()),
            ],
            Unit::Batch,
            &mut fail_log,
        );
        assert!(err_replies.iter().all(|(_, outcome)| outcome.is_err()));
        assert!(fail_log.is_empty());
        let entry = state
            .hot(&flow_key(part, b"f1".to_vec()))
            .ok_or("f1 missing after rollback")?;
        assert_eq!(entry.record.state(), b"s2");
        assert_eq!(
            entry.record.payload().and_then(FlowValue::bytes),
            Some(payload.as_slice())
        );
        Ok(())
    }
}
