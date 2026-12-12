//! Replicated group shard requests (ADR-018): follower replay, leadership
//! promotion/demotion, policy queries, and snapshot export/install.

use wf_application::commands::queue::ServiceError;
use wf_domain::workflow::Outcome;

use super::super::sink;
use super::super::state::ShardState;
use super::super::{ReplayItem, Request};

fn apply_replay_item(state: &mut ShardState, item: &ReplayItem) -> bool {
    match item {
        ReplayItem::WholeProposal(proposal) => {
            sink::for_each_record(proposal.as_slice(), |record| {
                state.apply_raw_record(record) == Ok(Outcome::Changed)
            })
        }
        ReplayItem::RawSlice(proposal, start, end) => proposal
            .get(*start..*end)
            .is_some_and(|record| state.apply_raw_record(record) == Ok(Outcome::Changed)),
        ReplayItem::Decoded(change) => state.apply(change) == Ok(Outcome::Changed),
    }
}

/// Handles a replicated group's requests, answered at once without logging.
pub(super) fn role_change(state: &mut ShardState, now: u64, request: Request) {
    match request {
        Request::Replay { items, done } => {
            let applied = items.iter().all(|item| apply_replay_item(state, item));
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
        Request::Policies { done } => done(Ok(state.policies().cloned().collect())),
        Request::Export { blocks, done } => {
            let sent = state.export_to(now, &mut |item| blocks.send(item).is_ok());
            // Dropped first: the writer stops reading on it before the answer.
            drop(blocks);
            done(sent.ok_or(ServiceError::Unavailable));
        }
        Request::Install { blocks, done } => {
            let installed = state.install_from(&mut || blocks.recv().ok());
            done(installed.ok_or(ServiceError::Unavailable));
        }
        other => other.fail(ServiceError::Unavailable),
    }
}
