//! `FLOW.CREATE` execution on the owning shard: plain default non-terminal
//! creates take the direct slab path with compact raw `CREATE` WAL records
//! (Wave 10B), while metadata, policies, terminal creates, and idempotent
//! collisions fall back to the full after-image path.

use wf_application::commands::flow::Term;
use wf_application::commands::flow::create::{CreateFlow, MaxActive};
use wf_application::commands::flow::meta::{self, StateMeta};
use wf_application::commands::flow::pages::Pages;
use wf_application::commands::flow::policy;
use wf_application::commands::flow::record::{FlowMeta, NamedValue};
use wf_application::commands::queue::{Partition, ServiceError};
use wf_domain::workflow::{self, CommittedCommand, Create, FlowValue, Operation};
use wf_types::identity::RecordId;
use wf_types::version::TimestampMillis;

use super::super::super::command::RoundLog;
use super::super::super::image;
use super::super::key::KeyRef;
use super::super::store::CreateArgs;
use super::super::{Entry, Key, KeyHash, ShardState, flow_key};
use super::{Executed, ok};

pub(in super::super) fn is_plain_create(create: &CreateFlow) -> bool {
    !super::super::children::terminal(&create.state)
        && create.parent_flow_id.is_none()
        && create.root_flow_id.is_none()
        && create.correlation_id.is_none()
        && create.retention_ttl_ms.is_none()
        && create.max_active_ms.is_none()
        && create.history_hot_max_events.is_none()
        && create.history_max_events.is_none()
        && create.attributes.is_empty()
        && create.state_meta.is_empty()
        && create.values.is_empty()
        && create.value_refs.is_empty()
        && create.payload_ref.is_none()
}

impl ShardState {
    /// The hash of `(partition, id)` when no Flow of that key is stored: what
    /// a create that takes a direct path carries from this check to the key
    /// it stores, so the key's bytes are hashed once.
    pub(in super::super) fn absent_key_hash(
        &self,
        partition: &Partition,
        id: &[u8],
    ) -> Option<KeyHash> {
        let lookup = KeyRef::new(partition, id);
        (!self.records.contains_key(&lookup)).then(|| lookup.hash())
    }

    /// Plain default `FLOW.CREATE` takes the single-lookup in-place create path
    /// and logs a compact raw `CREATE` WAL record instead of boxing `FlowMeta`
    /// and encoding a full `Logged::Put` after-image.
    pub(super) fn create_flow_into(
        &mut self,
        wall: u64,
        create: CreateFlow,
        partition: Partition,
        log: &mut RoundLog,
    ) -> Result<Term, ServiceError> {
        if is_plain_create(&create)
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
            self.create_direct_hashed(args, hash, Some(log))?;
            return Ok(ok());
        }
        let (result, change) = self.execute(
            wall,
            wf_application::commands::flow::FlowCommand::Create(Box::new(create)),
            partition,
        );
        log.extend(change);
        result
    }

    /// `FLOW.CREATE` beyond the queue fast path (with metadata, policies,
    /// terminal initial state, or idempotent duplicate checking).
    pub(in super::super) fn create_flow(
        &mut self,
        wall: u64,
        create: CreateFlow,
        partition: Partition,
    ) -> Executed {
        let now = create.now_ms.unwrap_or(wall);
        let key = flow_key(partition, create.id.clone());
        if let Some(existing) = self.hot(&key) {
            return (self.duplicate(&key, existing, &create), None);
        }
        let explicit = Some(create.partition_key.is_some());
        let entry = (create.flow_type.as_slice(), create.state.as_slice());
        let mut meta = match self
            .fifo_guard(entry, false, create.priority, explicit)
            .and_then(|()| self.new_meta(&create))
        {
            Ok(meta) => meta,
            Err(error) => return (Err(error), None),
        };
        // A Flow created finished keeps its retention from the command's
        // time, never before the shard's clock, as one that finishes later
        // does (audit gaps G13, G40).
        if super::super::children::terminal(&create.state) {
            let start = now.max(wall);
            meta.terminal_until = Some(start.saturating_add(meta.retention_ttl_ms));
        }
        let command = CommittedCommand {
            id: match RecordId::new(create.id.clone()) {
                Ok(id) => id,
                Err(_) => return (Err(ServiceError::InvalidId), None),
            },
            now: TimestampMillis::new(now),
            operation: Operation::Create(Create {
                workflow_type: create.flow_type,
                state: create.state,
                run_at: create.run_at_ms.map(TimestampMillis::new),
                payload: create.payload,
            }),
        };
        let write = match workflow::reduce(None, &command) {
            Ok(decision) => decision.into_parts().1,
            Err(error) => return (Err(ServiceError::Domain(error)), None),
        };
        let Some(write) = write else {
            return (Err(ServiceError::Unavailable), None);
        };
        let stored = (&write.record, create.priority, Some(&meta));
        if let Err(error) = self.fits(&key, stored, &[]) {
            return (Err(error), None);
        }
        let _new = self.put(
            key.clone(),
            (write.record, create.priority, Some(Box::new(meta))),
            None,
        );
        match self.after_image(&key, None) {
            Ok(logged) => (Ok(ok()), Some(logged)),
            Err(error) => (Err(error), None),
        }
    }

    pub(in super::super) fn new_meta(&self, create: &CreateFlow) -> Result<FlowMeta, ServiceError> {
        let state_meta =
            meta::merge_state_meta(&StateMeta::new(), &create.state, &create.state_meta)?;
        let values: Pages<Vec<u8>, NamedValue> = create
            .values
            .iter()
            .map(|(name, bytes)| (name.clone(), NamedValue::new(1, bytes.clone())))
            .collect();
        let defaults = self.defaults();
        // Elixir's `flow_lifecycle_for_create/2`: the type's policy for the
        // create state, under the create's own options.
        let policy = self
            .policy(&create.flow_type)
            .map(|installed| &installed.policy);
        let limits = policy::lifecycle(
            policy,
            Some(&create.state),
            self.lifecycle_defaults(),
            [
                create.retention_ttl_ms,
                create.history_hot_max_events,
                create.history_max_events,
            ],
        );
        // `resolve_max_active_ms/2`: `infinity` opts out of any limit.
        let max_active_ms = match create.max_active_ms {
            Some(MaxActive::Infinity) => None,
            Some(limit) => Some(limit),
            None => policy
                .and_then(|policy| policy.max_active_ms)
                .map(MaxActive::Ms),
        };
        Ok(FlowMeta {
            parent_flow_id: create.parent_flow_id.clone(),
            root_flow_id: create
                .root_flow_id
                .clone()
                .filter(|root| *root != create.id),
            correlation_id: create.correlation_id.clone(),
            retention_ttl_ms: limits.ttl_ms,
            max_active_ms,
            history_hot_max_events: limits.history_hot_max_events,
            history_max_events: limits.history_max_events,
            attributes: create.attributes.clone(),
            state_meta,
            values,
            ..defaults
        })
        .and_then(|mut meta| {
            let partition = Partition::for_new_flow(&create.id, create.partition_key.as_deref());
            self.check_attached(
                create.reader.as_ref(),
                (&partition, None),
                create.attached(),
            )?;
            super::super::value::attach(&mut meta, &create.value_refs, &partition)?;
            if let Some(reference) = &create.payload_ref {
                super::super::value::check_slot(&partition, reference)?;
                meta.payload_ref = Some(reference.clone());
            }
            Ok(meta)
        })
    }

    /// Elixir's answer to a create of an existing Flow: `OK` for an
    /// idempotent retry that matches it, otherwise a conflict.
    fn duplicate(
        &self,
        key: &Key,
        existing: &Entry,
        create: &CreateFlow,
    ) -> Result<Term, ServiceError> {
        if !create.idempotent {
            return Err(ServiceError::rejected("ERR flow already exists".to_owned()));
        }
        let defaults = self.defaults();
        let meta = existing.meta.as_deref().unwrap_or(&defaults);
        let record = &existing.record;
        let root = create
            .root_flow_id
            .clone()
            .unwrap_or_else(|| create.id.clone());
        let identity = record.workflow_type() == create.flow_type.as_slice()
            && meta.parent_flow_id == create.parent_flow_id
            && meta.root_flow_id.clone().unwrap_or_else(|| key.1.to_vec()) == root
            && meta.correlation_id == create.correlation_id;
        let payload = self.same_value(record.payload(), create.payload.as_deref());
        let matches = if record.version() > 1 {
            // Changed since: compare only what no later command changes, and
            // the payload while the created one is still in place.
            identity && (meta.payload_version != 1 || payload)
        } else {
            let fresh = self.new_meta(create)?;
            identity
                && payload
                && record.state() == create.state.as_slice()
                && existing.priority == create.priority
                && meta.retention_ttl_ms == fresh.retention_ttl_ms
                && meta.max_active_ms == fresh.max_active_ms
                && meta.history_hot_max_events == fresh.history_hot_max_events
                && meta.history_max_events == fresh.history_max_events
        };
        if matches {
            Ok(ok())
        } else {
            Err(ServiceError::rejected(
                "ERR flow idempotency conflict".to_owned(),
            ))
        }
    }

    /// Whether a Flow's value holds `bytes`, reading it back when on disk
    /// (ADR-029); one that cannot be read does not match.
    fn same_value(&self, value: Option<&FlowValue>, bytes: Option<&[u8]>) -> bool {
        match (value, bytes) {
            (None, None) => true,
            (Some(value), Some(bytes)) => {
                value.len() == bytes.len()
                    && image::value_bytes(self.cold_store(), value)
                        .is_some_and(|stored| *stored == *bytes)
            }
            _ => false,
        }
    }
}
