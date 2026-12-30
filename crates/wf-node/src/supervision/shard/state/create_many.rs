//! `FLOW.CREATE_MANY` beyond the queue fast path on one shard (audit gap
//! G2): plain items use `apply_create_direct` (compact raw `CREATE` WAL) and
//! rich/policy/idempotent items use `create_flow`; in an all-or-nothing unit
//! (G27), a failing item takes back every Flow the unit created and fails
//! every item of the unit with its error.

use wf_application::commands::flow::Term;
use wf_application::commands::flow::create::CreateFlow;
use wf_application::commands::queue::{Partition, ServiceError};

use super::super::command::{Logged, RoundLog};
use super::batch::{Unit, units};
use super::flow::is_plain_create;
use super::store::CreateArgs;
use super::{BatchReplies, Key, ShardState, flow_key};

/// One shard's items of a batch, with their request positions.
pub(crate) type CreateItems = Vec<(usize, CreateFlow, Partition)>;

/// Minimum payload size at which consecutive identical payloads benefit from
/// `shared::RUN` deduplication (`Logged::Put`, perf note P1) over per-item
/// raw `CREATE` records.
const SHARED_PAYLOAD_DEDUP_MIN_BYTES: usize = 256;

fn has_shared_large_payload(items: &CreateItems) -> bool {
    items.windows(2).any(|pair| {
        matches!(
            pair,
            [(_, a, _), (_, b, _)]
                if a.payload
                    .as_deref()
                    .zip(b.payload.as_deref())
                    .is_some_and(|(pa, pb)| pa.len() >= SHARED_PAYLOAD_DEDUP_MIN_BYTES && pa == pb)
        )
    })
}

impl ShardState {
    /// Creates one shard's items directly into `log`, decided in `unit`s.
    pub(crate) fn create_batch_into(
        &mut self,
        wall: u64,
        items: CreateItems,
        unit: Unit,
        log: &mut RoundLog,
    ) -> BatchReplies {
        if unit == Unit::Item {
            let allow_direct = !has_shared_large_payload(&items);
            let mut replies = Vec::with_capacity(items.len());
            for (position, create, partition) in items {
                let (outcome, _) =
                    self.create_item_into(wall, create, partition, allow_direct, log);
                replies.push((position, outcome));
            }
            return replies;
        }
        let mut replies = Vec::with_capacity(items.len());
        let mut unit_log = RoundLog::default();
        for group in units(items, unit, |(_, _, partition)| partition) {
            let decided = self.create_unit_into(wall, group, (true, false), &mut unit_log);
            log.append_from(&mut unit_log);
            replies.extend(decided);
        }
        replies
    }

    /// Creates one unit returning `Vec<Logged>`, to log as one change (used by
    /// `FLOW.FORK`): all of it, or none when an item fails or they are too
    /// large together (ADR-055).
    pub(super) fn create_unit(
        &mut self,
        wall: u64,
        items: CreateItems,
    ) -> (BatchReplies, Vec<Logged>) {
        let mut unit_log = RoundLog::default();
        let replies = self.create_unit_into(wall, items, (true, true), &mut unit_log);
        let mut logged =
            Vec::with_capacity(unit_log.raw_count.saturating_add(unit_log.other.len()));
        for raw in unit_log.raw_slices() {
            logged.push(Logged::Raw(raw.to_vec()));
        }
        logged.extend(unit_log.other);
        (replies, logged)
    }

    /// Creates one unit directly into `unit_log`; `atomic` takes back every
    /// created Flow and clears `unit_log` when an item fails, or when the
    /// Flows go `together` in one change that is too large.
    fn create_unit_into(
        &mut self,
        wall: u64,
        items: CreateItems,
        (atomic, together): (bool, bool),
        unit_log: &mut RoundLog,
    ) -> BatchReplies {
        let allow_direct = !has_shared_large_payload(&items);
        let positions: Vec<usize> = items.iter().map(|(position, _, _)| *position).collect();
        let mut replies = Vec::with_capacity(items.len());
        let mut created: Vec<Key> = Vec::new();
        for (position, create, partition) in items {
            let (mut outcome, inserted) =
                self.create_item_into(wall, create, partition, allow_direct, unit_log);
            if atomic && let Some(key) = inserted {
                created.push(key);
            }
            if together && outcome.is_ok() {
                outcome = self.fit_together(unit_log.bytes()).and(outcome);
            }
            let Err(error) = outcome else {
                replies.push((position, outcome));
                continue;
            };
            if !atomic {
                replies.push((position, Err(error)));
                continue;
            }
            for key in created.iter().rev() {
                drop(self.take_entry(key));
            }
            unit_log.reset();
            return positions
                .into_iter()
                .map(|position| (position, Err(error.clone())))
                .collect();
        }
        replies
    }

    fn create_item_into(
        &mut self,
        wall: u64,
        create: CreateFlow,
        partition: Partition,
        allow_direct: bool,
        log: &mut RoundLog,
    ) -> (Result<Term, ServiceError>, Option<Key>) {
        if allow_direct
            && is_plain_create(&create)
            && !self.policies.contains_key(&create.flow_type)
            && let Some(hash) = self.absent_key_hash(&partition, &create.id)
        {
            let now = create.now_ms.unwrap_or(wall);
            let args = CreateArgs {
                now,
                partition,
                id: create.id,
                flow_type: &create.flow_type,
                state: &create.state,
                run_at: create.run_at_ms,
                payload: create.payload,
                priority: create.priority,
            };
            return match self.create_direct_hashed(args, hash, Some(log)) {
                Ok(key) => (Ok(Term::text("OK")), Some(key)),
                Err(error) => (Err(error), None),
            };
        }
        let key = flow_key(partition.clone(), create.id.clone());
        // An existing finished Flow is read to compare (ADR-016).
        if let Err(error) = self.warm(&key) {
            return (Err(error), None);
        }
        let (outcome, change) = self.create_flow(wall, create, partition);
        let inserted = change.map(|logged| {
            log.push(logged);
            key
        });
        (outcome, inserted)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use wf_application::commands::flow::create::CreateFlow;
    use wf_application::commands::flow::meta::Attributes;
    use wf_application::commands::queue::Partition;
    use wf_storage::cold::{ColdQueue, ColdStore};

    use super::super::super::command::{Logged, RoundLog};
    use super::super::ShardState;
    use super::super::batch::Unit;

    static NEXT: AtomicU64 = AtomicU64::new(0);

    fn fresh_shard() -> Result<ShardState, String> {
        let dir = std::env::temp_dir().join(format!(
            "wf-create-many-dedup-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        let store = ColdStore::open(&dir).map_err(|e| format!("{e:?}"))?;
        let queue = Arc::new(ColdQueue::spawn(&store).map_err(|e| format!("{e:?}"))?);
        let mut state = ShardState::new(60_000, (store, queue, (16 * 1024, Duration::ZERO)));
        state.go_live();
        Ok(state)
    }

    fn item(id: &[u8], payload: Vec<u8>) -> CreateFlow {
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
            reader: None,
        }
    }

    /// The Key a plain item returns is the one the records table holds: the
    /// item builds it once (an Arc, an id copy and, for a named partition, a
    /// partition copy).
    #[test]
    fn create_many_item_stores_the_key_it_returns() -> Result<(), String> {
        let mut state = fresh_shard()?;
        for (index, partition) in [Partition::Auto(7), Partition::Named(b"p1".to_vec())]
            .into_iter()
            .enumerate()
        {
            let mut log = RoundLog::default();
            let id = format!("key-{index}");
            let create = item(id.as_bytes(), vec![b'x'; 8]);
            let (outcome, key) = state.create_item_into(1_000, create, partition, true, &mut log);
            assert!(outcome.is_ok(), "{outcome:?}");
            let key = key.ok_or("a created item returns its key")?;
            assert_eq!(log.raw_count, 1);
            let (stored, _) = state.records.find_key_value(&key).ok_or("stored")?;
            assert!(key.shares(stored), "a second Key was built");
        }
        Ok(())
    }

    #[test]
    fn shared_large_payload_keeps_put_for_run_dedup_while_unique_uses_direct_raw()
    -> Result<(), String> {
        let mut state = fresh_shard()?;
        let part = Partition::Named(b"p1".to_vec());
        let shared = vec![b'S'; 4_096];

        let mut shared_log = RoundLog::default();
        let res = state.create_batch_into(
            1_000,
            vec![
                (0, item(b"s1", shared.clone()), part.clone()),
                (1, item(b"s2", shared), part.clone()),
            ],
            Unit::Batch,
            &mut shared_log,
        );
        assert!(res.iter().all(|(_, r)| r.is_ok()));
        assert_eq!(shared_log.raw_count, 0);
        assert_eq!(shared_log.other.len(), 2);
        assert!(
            shared_log
                .other
                .iter()
                .all(|l| matches!(l, Logged::Put { .. }))
        );

        let mut unique_log = RoundLog::default();
        let res2 = state.create_batch_into(
            1_100,
            vec![
                (0, item(b"u1", vec![b'A'; 4_096]), part.clone()),
                (1, item(b"u2", vec![b'B'; 4_096]), part),
            ],
            Unit::Batch,
            &mut unique_log,
        );
        assert!(res2.iter().all(|(_, r)| r.is_ok()));
        assert_eq!(unique_log.other.len(), 0);
        assert_eq!(unique_log.raw_count, 2);
        Ok(())
    }
}
