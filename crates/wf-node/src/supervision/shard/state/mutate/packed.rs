//! Zero-allocation shard execution for independent packed compact mutation
//! batches (`TRANSITION_MANY`, `RETRY_MANY`, `FAIL_MANY`, `CANCEL_MANY`).

use std::collections::BTreeMap;

use wf_application::commands::flow::meta::Attributes;
use wf_application::commands::flow::mutate::{Change, Mutation};
use wf_application::commands::queue::{
    ByteSpan, PackedMutationItem, PackedMutationKind, Partition, ServiceError,
};
use wf_domain::policy::RetryOverride;
use wf_domain::value::DomainError;

use super::super::super::command::RoundLog;
use super::super::ShardState;
use super::super::store::{CancelArgs, DirectAttempt, FailArgs, RetryArgs, TransitionArgs};

/// Batch-level shared metadata for [`ShardState::mutate_packed_into`].
#[derive(Clone, Copy)]
pub(crate) struct PackedMutationSpec {
    pub(crate) kind: PackedMutationKind,
    pub(crate) from_state: Option<ByteSpan>,
    pub(crate) to_state: Option<ByteSpan>,
    pub(crate) run_at_ms: Option<u64>,
    pub(crate) now_ms: Option<u64>,
}

fn materialize_fallback(
    spec: PackedMutationSpec,
    data: &[u8],
    item: &PackedMutationItem,
    partition: &Partition,
) -> Mutation {
    let partition_key = match partition {
        Partition::Named(name) => Some(name.clone()),
        Partition::Auto(_) => None,
    };
    let lease_token = item.lease_token.map(|span| span.slice(data).to_vec());
    let change = match spec.kind {
        PackedMutationKind::Transition => Change::Transition {
            from: spec
                .from_state
                .map_or_else(Vec::new, |s| s.slice(data).to_vec()),
            to: spec
                .to_state
                .map_or_else(Vec::new, |s| s.slice(data).to_vec()),
            run_at_ms: spec.run_at_ms,
            priority: None,
            payload: None,
        },
        PackedMutationKind::Retry => Change::Retry {
            run_at_ms: spec.run_at_ms,
            payload: None,
            error: None,
            policy: RetryOverride::default(),
        },
        PackedMutationKind::Fail => Change::Fail {
            payload: None,
            error: None,
            ttl_ms: None,
        },
        PackedMutationKind::Cancel => Change::Cancel {
            expected_version: None,
            expect_state: None,
            reason: None,
            ttl_ms: None,
        },
    };
    Mutation {
        id: item.id.slice(data).to_vec(),
        partition_key,
        now_ms: spec.now_ms,
        fence: item.fence,
        lease_token,
        attributes_merge: Attributes::new(),
        attributes_delete: Vec::new(),
        state_meta: BTreeMap::new(),
        values: BTreeMap::new(),
        value_refs: BTreeMap::new(),
        drop_values: Vec::new(),
        override_values: Vec::new(),
        payload_ref: None,
        change,
        reader: None,
    }
}

impl ShardState {
    /// Applies one item from a packed independent mutation batch directly in
    /// place into `log`, falling back to [`Self::mutate`] only for items that
    /// hit complex metadata, policies, cold stubs, or retry exhaustion.
    pub(crate) fn mutate_packed_into(
        &mut self,
        wall: u64,
        spec: PackedMutationSpec,
        data: &[u8],
        item: &PackedMutationItem,
        partition: &Partition,
        log: &mut RoundLog,
    ) -> Result<(), ServiceError> {
        let now = spec.now_ms.unwrap_or(wall);
        let id = item.id.slice(data);
        let token = item.lease_token.map(|span| span.slice(data));
        let attempt = match spec.kind {
            PackedMutationKind::Transition => {
                let from = spec.from_state.map_or(&[][..], |s| s.slice(data));
                let to = spec.to_state.map_or(&[][..], |s| s.slice(data));
                self.apply_transition_direct(
                    TransitionArgs {
                        now,
                        partition,
                        id,
                        from,
                        to,
                        fence: item.fence,
                        token,
                        run_at: spec.run_at_ms,
                        replay: false,
                    },
                    Some(log),
                )
            }
            PackedMutationKind::Retry => match token {
                Some(tok) if !tok.is_empty() => self.apply_retry_direct(
                    RetryArgs {
                        now,
                        partition,
                        id,
                        token: tok,
                        fence: item.fence,
                        explicit_run_at: spec.run_at_ms,
                        committed_run_at: None,
                        error: None,
                        replay: false,
                    },
                    Some(log),
                ),
                _ => Ok(DirectAttempt::Fallback),
            },
            PackedMutationKind::Fail if spec.now_ms.is_none() => match token {
                Some(tok) if !tok.is_empty() => self.apply_fail_direct(
                    FailArgs {
                        now,
                        partition,
                        id,
                        token: tok,
                        fence: item.fence,
                        error: None,
                        replay: false,
                    },
                    Some(log),
                ),
                _ => Ok(DirectAttempt::Fallback),
            },
            PackedMutationKind::Cancel if spec.now_ms.is_none() => self.apply_cancel_direct(
                CancelArgs {
                    now,
                    partition,
                    id,
                    fence: item.fence,
                    token,
                    expected_state: None,
                    expected_version: None,
                    reason: None,
                    replay: false,
                },
                Some(log),
            ),
            PackedMutationKind::Fail | PackedMutationKind::Cancel => Ok(DirectAttempt::Fallback),
        };
        match attempt {
            Ok(DirectAttempt::Applied(_)) => Ok(()),
            Ok(DirectAttempt::Fallback) => {
                let mutation = materialize_fallback(spec, data, item, partition);
                let (reply, logged) = self.mutate(wall, &mutation, partition.clone());
                log.extend(logged);
                reply.map(|_| ())
            }
            Err(ServiceError::Domain(DomainError::NotFound)) => {
                Err(ServiceError::rejected("ERR flow not found".to_owned()))
            }
            Err(err) => Err(err),
        }
    }
}
