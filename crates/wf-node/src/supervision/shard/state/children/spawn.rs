//! `FLOW.SPAWN_CHILDREN` execution on the parent's shard (Wave 10B):
//! creates children via `workflow::create_direct`, mutates the parent in place
//! via `workflow::parent_spawn_in_place`, and inserts plain non-terminal
//! children straight into the slab without `self.put` lookup/remove churn.

use wf_application::commands::flow::children::{ChildGroup, SpawnChildren};
use wf_application::commands::flow::create::CreateFlow;
use wf_application::commands::flow::history::{HistoryEvent, HistoryKind};
use wf_application::commands::flow::record::FlowMeta;
use wf_application::commands::flow::term::Term;
use wf_application::commands::queue::{Partition, ServiceError};
use wf_domain::history::EventKind;
use wf_domain::workflow::{self, DirectCreate, WorkflowRecord};
use wf_types::identity::RecordId;
use wf_types::version::TimestampMillis;

use super::super::super::command::Logged;
use super::super::catalog::catalog_insert_in;
use super::super::changed::Was;
use super::super::events::History;
use super::super::fifo;
use super::super::flow::Executed;
use super::super::index::{QueueCounters, queue_insert_in};
use super::super::store::NonTerminalMove;
use super::super::{Entry, Key, ShardState, flow_key, size};
use super::{parent_next, rejected, terminal};

impl ShardState {
    /// `FLOW.SPAWN_CHILDREN` for a parent whose children live on this shard.
    pub(crate) fn spawn_children(
        &mut self,
        wall: u64,
        spawn: SpawnChildren,
        partition: Partition,
    ) -> Executed {
        match self.try_spawn(wall, spawn, partition) {
            Ok(logged) => (Ok(Term::text("OK")), logged),
            Err(error) => (Err(error), None),
        }
    }

    fn check_parent(&self, spawn: &SpawnChildren, key: &Key) -> Result<Option<()>, ServiceError> {
        let entry = self
            .hot(key)
            .ok_or_else(|| rejected("ERR flow not found"))?;
        let record = &entry.record;
        if let Some(group) = entry
            .meta
            .as_deref()
            .and_then(|meta| meta.child_groups.get(&spawn.group_id))
        {
            return if group.request_hash == spawn.group.request_hash {
                Ok(None)
            } else {
                Err(rejected("ERR flow child group idempotency conflict"))
            };
        }
        if spawn
            .from_state
            .as_deref()
            .is_some_and(|from| from != record.state())
        {
            return Err(rejected("ERR flow wrong state"));
        }
        let token = record.lease().map(|lease| lease.token.as_bytes());
        if record.fence().get() != spawn.fence || token != spawn.lease_token.as_deref() {
            return Err(rejected("ERR stale flow lease"));
        }
        if terminal(record.state()) {
            return Err(rejected("ERR flow parent is terminal"));
        }
        if spawn.group.wait != wf_application::commands::flow::children::Wait::None
            && spawn.wait_state.is_none()
        {
            return Err(rejected(
                "ERR flow wait_state is required when waiting for children",
            ));
        }
        Ok(Some(()))
    }

    fn try_spawn(
        &mut self,
        wall: u64,
        mut spawn: SpawnChildren,
        partition: Partition,
    ) -> Result<Option<Logged>, ServiceError> {
        let now = spawn.now_ms.unwrap_or(wall);
        let key: Key = flow_key(partition, spawn.parent_id.clone());
        if self.check_parent(&spawn, &key)?.is_none() {
            return Ok(None);
        }
        for child in &spawn.children {
            let within = Partition::for_new_flow(&child.id, child.partition_key.as_deref());
            let at = (&within, Some(&key));
            self.check_attached(spawn.reader.as_ref(), at, child.attached())?;
        }
        let children = self.prepare_children(std::mem::take(&mut spawn.children), &key, now)?;
        let parent_state = match (&spawn.group.resolved, &spawn.wait_state) {
            (Some(_), _) => spawn.group.success.clone(),
            (None, Some(wait_state)) => wait_state.clone(),
            (None, None) => self
                .hot(&key)
                .ok_or(ServiceError::Unavailable)?
                .record
                .state()
                .to_vec(),
        };
        let flows = children.iter().map(|(key, record, priority, meta)| {
            let flow: size::Stored<'_> = (record, *priority, Some(meta));
            (key, flow)
        });
        self.fits_spawn(&key, (&spawn.group_id, &spawn.group), flows)?;
        // A parent that waits for nobody goes on at once, so it is due.
        let due = (spawn.group.resolved.is_some() && !terminal(&parent_state)).then_some(now);
        let group_id = spawn.group_id.clone();
        let was = self.apply_spawn_parent(
            &key,
            (&parent_state, due),
            (wall, now),
            (spawn.group_id, spawn.group),
        )?;
        let mut group = Vec::with_capacity(children.len().saturating_add(1));
        group.push(self.after_image(&key, was)?);
        for (child_key, record, priority, meta) in children {
            let direct_child = !terminal(record.state())
                && !self.policies.contains_key(record.workflow_type())
                && record.payload().is_none_or(|p| p.len() <= 64 * 1024)
                && meta.max_active_ms.is_none()
                && meta.attributes.is_empty()
                && meta.indexed_attributes.is_empty()
                && meta.value_refs.is_empty()
                && meta.payload_ref.is_none();
            if direct_child {
                self.insert_direct_child(&child_key, record, priority, meta)?;
            } else {
                let _new = self.put(
                    child_key.clone(),
                    (record, priority, Some(Box::new(meta))),
                    None,
                );
            }
            group.push(self.after_image(&child_key, None)?);
        }
        if terminal(&parent_state) {
            // The children this spawn made run on; cancelling them at once
            // would make the spawn do nothing. Earlier groups close.
            self.closing.retain(|closing| *closing != key);
            let earlier = |id: &[u8], _: &ChildGroup| id != group_id;
            group.extend(self.cancel_groups(wall, &key, earlier).unwrap_or_default());
        }
        Ok(Some(Logged::Group(group)))
    }

    fn apply_spawn_parent(
        &mut self,
        key: &Key,
        (state, due): (&[u8], Option<u64>),
        (wall, now): (u64, u64),
        (group_id, group): (Vec<u8>, ChildGroup),
    ) -> Result<Option<Was>, ServiceError> {
        let can_in_place = !terminal(state)
            && self.hot(key).is_some_and(|entry| {
                !self
                    .policies
                    .get(entry.record.workflow_type())
                    .is_some_and(|installed| installed.flags.blocks_direct_transition())
                    && entry.record.payload().is_none_or(|p| p.len() <= 64 * 1024)
                    && entry.meta.as_deref().is_none_or(|meta| {
                        meta.governance.is_none()
                            && meta.max_active_ms.is_none()
                            && meta.attributes.is_empty()
                            && meta.indexed_attributes.is_empty()
                    })
            });
        if !can_in_place {
            let entry = self.hot(key).ok_or(ServiceError::Unavailable)?;
            let mut meta = entry
                .meta
                .as_deref()
                .cloned()
                .unwrap_or_else(|| self.defaults());
            meta.child_groups.insert(group_id, group);
            meta.releases = 0;
            if terminal(state) {
                meta.terminal_until = Some(now.max(wall).saturating_add(meta.retention_ttl_ms));
            }
            let priority = entry.priority;
            let record = parent_next(&entry.record, state, now, due, EventKind::ChildrenSpawned)
                .ok_or(ServiceError::Unavailable)?;
            let mut event = HistoryEvent::of(&record, priority, &meta, (&key.0, &self.lists));
            event.kind = HistoryKind::Event(EventKind::ChildrenSpawned);
            return Ok(self.put(
                key.clone(),
                (record, priority, Some(Box::new(meta))),
                Some(&event),
            ));
        }
        let defaults = self.defaults();
        let was = self.hot(key).map(|entry| self.before(entry));
        let Some((slot_id, _, entry)) = self.records.hot_slot_kv_mut_ref(&key.0, &key.1) else {
            return Err(ServiceError::Unavailable);
        };
        let old_state_id = entry.state_id;
        let old_due = Self::queue_due(entry);
        let old_updated = entry.record.updated_at().get();
        let old_sequence = entry.sequence;
        let entered = fifo::logical_state(&entry.record) != state;
        let (type_id, part_id, priority) = (entry.type_id, entry.part_id, entry.priority);
        workflow::parent_spawn_in_place(
            &mut entry.record,
            state,
            TimestampMillis::new(now),
            due.map(TimestampMillis::new),
            EventKind::ChildrenSpawned,
        )
        .map_err(|_| ServiceError::Unavailable)?;
        let meta = entry.meta.get_or_insert_with(|| Box::new(defaults));
        meta.child_groups.insert(group_id, group);
        meta.releases = 0;
        let cap = meta.history_max_events;
        let mut event = HistoryEvent::of(&entry.record, priority, meta, (&key.0, &self.lists));
        event.kind = HistoryKind::Event(EventKind::ChildrenSpawned);
        entry.history.push(&event, self.tally.recording(cap));
        self.old.note(key, entry);
        let new_updated = entry.record.updated_at().get();
        let new_state_id = self.names.id(state).unwrap_or(u32::MAX);
        let new_sequence = if entered {
            self.sequence()
        } else {
            old_sequence
        };
        if let Some(entry) = self.records.slot_mut(slot_id) {
            entry.state_id = new_state_id;
            entry.sequence = new_sequence;
        }
        self.move_nonterminal_indexes(
            key,
            NonTerminalMove {
                slot_id,
                type_id,
                part_id,
                priority,
                old_state_id,
                new_state_id,
                old_due,
                new_due: due,
                old_updated,
                new_updated,
                old_sequence,
                new_sequence,
            },
        );
        Ok(was)
    }

    fn insert_direct_child(
        &mut self,
        key: &Key,
        record: WorkflowRecord,
        priority: u8,
        meta: FlowMeta,
    ) -> Result<(), ServiceError> {
        let type_id = self.names.id(record.workflow_type()).unwrap_or(u32::MAX);
        let state_id = self.names.id(record.state()).unwrap_or(u32::MAX);
        let part_id = self.partitions.id(&key.0);
        let sequence = self.sequence();
        let updated = record.updated_at().get();
        let cap = meta.history_max_events;
        let Some(slot_id) = self.records.try_insert_hot_with(key.clone(), || Entry {
            record,
            priority,
            type_id,
            state_id,
            part_id,
            sequence,
            meta: Some(Box::new(meta)),
            history: History::default(),
        }) else {
            return Err(rejected("ERR flow already exists"));
        };
        let queue_slot = self.records.slot_mut(slot_id).and_then(|stored| {
            stored.history.push_record(
                &stored.record,
                stored.priority,
                stored.meta.as_deref(),
                (&key.0, &self.lists),
                self.tally.recording(cap),
            );
            Self::queue_slot(stored)
        });
        catalog_insert_in(
            &mut self.catalog,
            (type_id, state_id, part_id),
            key,
            (updated, sequence),
        );
        if let Some((queue, slot)) = queue_slot {
            queue_insert_in(
                &mut self.queues,
                &mut QueueCounters {
                    ready: &mut self.ready,
                    ready_by_priority: &mut self.ready_by_priority,
                    leased: &mut self.leased,
                    leased_by_bucket: &mut self.leased_by_bucket,
                    type_buckets: &mut self.type_buckets,
                    preferred: &mut self.preferred,
                    names: &self.names,
                },
                queue,
                part_id,
                slot,
                slot_id,
            );
        }
        Ok(())
    }

    fn prepare_children(
        &self,
        children: Vec<CreateFlow>,
        parent: &Key,
        now: u64,
    ) -> Result<Vec<(Key, WorkflowRecord, u8, FlowMeta)>, ServiceError> {
        let entry = self.hot(parent).ok_or(ServiceError::Unavailable)?;
        let root = entry
            .meta
            .as_deref()
            .and_then(|meta| meta.root_flow_id.clone())
            .unwrap_or_else(|| parent.1.to_vec());
        let mut prepared = Vec::with_capacity(children.len());
        for child in children {
            let partition = Partition::for_new_flow(&child.id, child.partition_key.as_deref());
            let key: Key = flow_key(partition, child.id.clone());
            if self.records.contains_key(&key) {
                return Err(rejected("ERR flow already exists"));
            }
            self.fifo_guard(
                (child.flow_type.as_slice(), child.state.as_slice()),
                false,
                child.priority,
                Some(child.partition_key.is_some()),
            )?;
            let mut meta = self.new_meta(&child)?;
            meta.parent_flow_id = Some(parent.1.to_vec());
            meta.parent_partition_key = Some(parent.0.name().to_vec());
            meta.root_flow_id = Some(root.clone()).filter(|root| *root != child.id);
            let record_id = RecordId::new(child.id).map_err(|_| ServiceError::InvalidId)?;
            let record = workflow::create_direct(
                None,
                DirectCreate {
                    id: record_id,
                    now: TimestampMillis::new(child.now_ms.unwrap_or(now)),
                    workflow_type: &child.flow_type,
                    state: &child.state,
                    run_at: child.run_at_ms.map(TimestampMillis::new),
                    payload: child.payload,
                },
            )
            .map_err(ServiceError::Domain)?;
            prepared.push((key, record, child.priority, meta));
        }
        Ok(prepared)
    }
}
