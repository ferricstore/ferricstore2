//! Replicated group shard requests (ADR-018): follower replay, leadership
//! promotion/demotion, policy queries, and snapshot export/install. The node's
//! own look at how long Flows wait (ADR-051) is here, too: any member answers.

use std::sync::Arc;

use wf_application::commands::queue::ServiceError;
use wf_domain::workflow::Outcome;

use super::super::sink;
use super::super::state::ShardState;
use super::super::{ReplayItem, Request};

fn apply_replay_item(
    state: &mut ShardState,
    item: &ReplayItem,
    worker_cache: &mut Option<Arc<[u8]>>,
) -> bool {
    match item {
        ReplayItem::WholeProposal(proposal) => {
            sink::for_each_record(proposal.as_slice(), |record| {
                state.apply_raw_record_cached(record, worker_cache) == Ok(Outcome::Changed)
            })
        }
        ReplayItem::RawSlice(record) => {
            state.apply_raw_record_cached(record.as_slice(), worker_cache) == Ok(Outcome::Changed)
        }
        ReplayItem::Decoded(change) => state.apply(change) == Ok(Outcome::Changed),
    }
}

/// Handles a replicated group's requests, answered at once without logging.
pub(super) fn role_change(state: &mut ShardState, now: u64, request: Request) {
    match request {
        Request::Replay { items, done } => {
            let mut worker_cache = None;
            let applied = items
                .iter()
                .all(|item| apply_replay_item(state, item, &mut worker_cache));
            done(if applied {
                Ok(())
            } else {
                Err(ServiceError::Unavailable)
            });
        }
        Request::Live { policies, done } => {
            for installed in policies {
                state.install_policy(installed);
            }
            state.go_live();
            state.lead();
            done(Ok(()));
        }
        Request::Quiet { done } => {
            state.go_quiet();
            done(Ok(()));
        }
        Request::Hold { policies } => {
            for installed in policies {
                state.install_policy(installed);
            }
        }
        Request::Policies { done } => done(Ok(state.policies().cloned().collect())),
        Request::OldestDue { done } => done(state.oldest_due(now)),
        Request::Export {
            blocks,
            gate,
            level,
            done,
        } => {
            // The snapshot writer may have stopped waiting.
            let _told = level.send(state.level());
            let sent = if gate.recv().is_ok() {
                state.export_to(now, &mut |item| blocks.send(item).is_ok())
            } else {
                None
            };
            // Dropped first: the writer stops reading on it before the answer.
            drop(blocks);
            done(sent.ok_or(ServiceError::Unavailable));
        }
        Request::Install {
            blocks,
            level,
            done,
        } => {
            let installed = state
                .install_from(&mut || blocks.recv().ok())
                .and_then(|()| state.take_level(level).ok());
            // What a node that leaves its group writes from it (ADR-052).
            state.stored_at(level);
            done(installed.map(drop).ok_or(ServiceError::Unavailable));
        }
        Request::ForgetParts => state.forget_parts(),
        other => other.fail(ServiceError::Unavailable),
    }
}
