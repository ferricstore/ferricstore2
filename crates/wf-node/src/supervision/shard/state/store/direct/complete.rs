//! Single-lookup in-place completion on [`ShardState`] (ADR-015).

use wf_application::commands::flow::history;
use wf_application::commands::flow::record::FlowMeta;
use wf_application::commands::queue::{Partition, ServiceError};
use wf_domain::value::{DomainError, InputField};
use wf_domain::workflow::{self, DirectComplete, FlowValue, Outcome};
use wf_types::identity::RecordId;
use wf_types::version::{Fence, TimestampMillis};

use super::super::super::super::command::{self, Logged};

use super::super::super::catalog::{catalog_insert_in, catalog_remove_in};
use super::super::super::cold::names::STATE_COMPLETED;
use super::super::super::index::queue_remove_in;
use super::super::super::retention::removal_slot_of;
use super::super::super::{Key, ShardState, flow_key, valid_id};
use super::{capture_old, missing_error};

/// Inputs for [`ShardState::apply_complete_direct`].
pub(in super::super::super) struct CompleteArgs<'a> {
    pub(in super::super::super) now: u64,
    pub(in super::super::super) partition: &'a Partition,
    pub(in super::super::super) id: &'a [u8],
    pub(in super::super::super) token: &'a [u8],
    pub(in super::super::super) fence: u64,
    pub(in super::super::super) result: Option<Vec<u8>>,
}

/// Whether `meta` has side-effect hooks that require the full `store_box` path
/// when a Flow turns terminal.
fn has_terminal_hooks(meta: &FlowMeta) -> bool {
    meta.governance.is_some()
        || meta.parent_flow_id.is_some()
        || !meta.child_groups.is_empty()
        || !meta.attributes.is_empty()
        || !meta.placed.is_empty()
        || !meta.value_refs.is_empty()
        || meta.payload_ref.is_some()
}

impl ShardState {
    /// Completes one Flow directly in place inside `records.hot` with a
    /// single hash lookup and zero `take_entry` / `insert` churn. When
    /// `encode_raw` is set, encodes the WAL record directly from the stored
    /// entry with zero result/field clones.
    pub(in super::super::super) fn apply_complete_direct(
        &mut self,
        args: CompleteArgs<'_>,
        encode_raw: bool,
    ) -> Result<(Outcome, Option<Logged>), ServiceError> {
        if args.token.is_empty() {
            return Err(ServiceError::Domain(DomainError::EmptyValue(
                InputField::LeaseToken,
            )));
        }
        valid_id(args.id)?;
        if !self.lanes.is_empty() {
            return self.apply_complete_via_decide(args, encode_raw);
        }
        let Some(entry) = self.records.hot_mut_ref(args.partition, args.id) else {
            return self.complete_cold_or_missing(args, encode_raw);
        };
        if entry.meta.as_deref().is_some_and(has_terminal_hooks) {
            return self.apply_complete_via_decide(args, encode_raw);
        }
        let old = capture_old(entry, self.retention_ms);
        let outcome = workflow::complete_in_place(
            &mut entry.record,
            DirectComplete {
                id: args.id,
                now: TimestampMillis::new(args.now),
                token: args.token,
                fence: Fence::new(args.fence),
                result: args.result,
            },
        )
        .map_err(ServiceError::Domain)?;
        if outcome != Outcome::Changed {
            return Ok((outcome, None));
        }
        let key: Key = entry.key.clone();
        let raw = encode_raw
            .then(|| {
                command::encode_complete_raw(
                    args.now,
                    &key.0,
                    &key.1,
                    args.token,
                    args.fence,
                    entry.record.result().and_then(FlowValue::bytes),
                )
                .map(Logged::Raw)
            })
            .flatten();
        if let Some((queue, slot)) = old.queue {
            queue_remove_in(
                &mut self.queues,
                &mut (
                    &mut self.ready,
                    &mut self.ready_by_priority,
                    &mut self.leased,
                ),
                queue,
                slot,
                &key,
            );
        }
        catalog_remove_in(
            &mut self.catalog,
            (old.type_id, old.state_id, old.part_id),
            (old.updated, old.sequence),
        );
        if let Some(slot) = old.removal {
            self.expiries.remove(&slot);
        }
        if let Some(slot) = old.deadline {
            self.deadlines.remove(&slot);
        }
        entry.state_id = STATE_COMPLETED;
        let cap = entry
            .meta
            .as_deref()
            .map_or_else(history::default_cap, |meta| meta.history_max_events);
        entry.history.push_record(
            &entry.record,
            entry.priority,
            entry.meta.as_deref(),
            &key.0,
            cap,
        );
        catalog_insert_in(
            &mut self.catalog,
            (entry.type_id, STATE_COMPLETED, entry.part_id),
            &key,
            (args.now, entry.sequence),
        );
        if let Some(slot) = removal_slot_of(self.retention_ms, entry) {
            self.expiries.insert(slot, key.clone());
        }
        self.cold.demote.push(key);
        Ok((Outcome::Changed, raw))
    }

    fn complete_cold_or_missing(
        &mut self,
        args: CompleteArgs<'_>,
        encode_raw: bool,
    ) -> Result<(Outcome, Option<Logged>), ServiceError> {
        if self.records.has_stub_ref(args.partition, args.id) {
            return self.apply_complete_via_decide(args, encode_raw);
        }
        Err(missing_error(args.id, args.now, Some(args.fence)))
    }

    fn apply_complete_via_decide(
        &mut self,
        args: CompleteArgs<'_>,
        encode_raw: bool,
    ) -> Result<(Outcome, Option<Logged>), ServiceError> {
        let terminal = wf_domain::workflow::Terminal {
            guard: wf_domain::lease::LeaseGuard {
                token: wf_domain::lease::LeaseToken::from_slice(args.token)
                    .map_err(ServiceError::Domain)?,
                fence: Fence::new(args.fence),
            },
            payload: None,
            value: args.result,
        };
        let command = wf_domain::workflow::CommittedCommand {
            id: RecordId::new(args.id.to_vec()).map_err(|_| ServiceError::InvalidId)?,
            now: TimestampMillis::new(args.now),
            operation: wf_domain::workflow::Operation::Complete(terminal),
        };
        let key = flow_key(args.partition.clone(), args.id.to_vec());
        let outcome = self.decide(key.clone(), &command, None)?;
        let raw = if encode_raw && outcome == Outcome::Changed {
            let result = self
                .hot(&key)
                .and_then(|entry| entry.record.result())
                .and_then(FlowValue::bytes);
            command::encode_complete_raw(args.now, &key.0, &key.1, args.token, args.fence, result)
                .map(Logged::Raw)
        } else {
            None
        };
        Ok((outcome, raw))
    }
}
