//! What a mutation does to a Flow's record: the domain's decision, and
//! `FLOW.RELEASE` (ADR-048), which is a retry once the Flow was released as
//! often as its type allows.

use wf_application::commands::flow::history::{HistoryEvent, HistoryKind, Text};
use wf_application::commands::flow::mutate::{Change, Mutation};
use wf_application::commands::flow::policy::DEFAULT_MAX_RELEASES;
use wf_application::commands::flow::term::{self, Term};
use wf_application::commands::flow::value_codec;
use wf_application::commands::queue::ServiceError;
use wf_domain::history::RetryHistory;
use wf_domain::value::DomainError;
use wf_domain::workflow::{self, CommittedCommand, Release, WorkflowRecord};
use wf_types::identity::RecordId;
use wf_types::version::TimestampMillis;

use super::super::{Entry, ShardState};
use super::{at, guard, operation};

/// The reason a retry gives when a release was past the limit.
const PAST_LIMIT: &[u8] = b"max_releases";

/// What a mutation makes of a Flow.
pub(super) struct Decided {
    pub(super) record: WorkflowRecord,
    /// The audit of a retry.
    pub(super) retry: Option<RetryHistory>,
    /// It hands the Flow back without an attempt.
    pub(super) released: bool,
}

impl Decided {
    /// Says in `event` what only the command knows; the record.
    pub(super) fn describe(self, mutation: &Mutation, event: &mut HistoryEvent) -> WorkflowRecord {
        if let Change::Release { reason, .. } = &mutation.change {
            if self.released {
                event.kind = HistoryKind::Released;
                event.extras[4] = reason.clone().map(Text::from);
            } else {
                event.extras[4] = Some(PAST_LIMIT.to_vec().into());
            }
        }
        event.retry = self.retry;
        self.record
    }
}

/// The error of a release past `limit`, a term in the value codec's stored
/// form, as an active-time timeout's is.
pub(super) fn past_limit(limit: u64) -> Result<Vec<u8>, ServiceError> {
    value_codec::store(&term::map(vec![
        ("max_releases", Term::int(limit)),
        ("reason", Term::Bin(PAST_LIMIT.to_vec())),
    ]))
    .ok_or(ServiceError::Unavailable)
}

/// Whether `mutation` is the release that left `entry` as it is, sent again:
/// one that gave the Flow back, or one past the limit that was a retry.
fn repeated(entry: &Entry, mutation: &Mutation) -> bool {
    let record = &entry.record;
    record.lease().is_none()
        && mutation.fence.checked_add(1) == Some(record.fence().get())
        && entry.history.last().is_some_and(|event| {
            event.version == record.version()
                && (event.kind == HistoryKind::Released
                    || event.extras[4].as_deref() == Some(PAST_LIMIT))
        })
}

impl ShardState {
    /// Decides `mutation` of `entry`'s Flow at `now`; `None` when it changes
    /// nothing.
    pub(super) fn decide_mutation(
        &self,
        entry: &Entry,
        mutation: &Mutation,
        now: u64,
    ) -> Result<Option<Decided>, ServiceError> {
        let policy = self.policy(entry.record.workflow_type());
        let limit = policy
            .and_then(|installed| installed.policy.max_releases)
            .unwrap_or(DEFAULT_MAX_RELEASES);
        if let Change::Release { run_at_ms, .. } = &mutation.change {
            if repeated(entry, mutation) {
                return Ok(None);
            }
            if entry.meta.as_deref().map_or(0, |meta| meta.releases) < limit {
                let release = Release {
                    guard: guard(mutation)?,
                    now: TimestampMillis::new(now),
                    run_at: at(*run_at_ms),
                };
                let record =
                    workflow::release(&entry.record, &release).map_err(ServiceError::Domain)?;
                return Ok(Some(Decided {
                    record,
                    retry: None,
                    released: true,
                }));
            }
        }
        let command = CommittedCommand {
            id: RecordId::new(mutation.id.clone()).map_err(|_| ServiceError::InvalidId)?,
            now: TimestampMillis::new(now),
            operation: operation(mutation, limit)?,
        };
        let (_, write, history) = workflow::reduce_public(
            Some(&entry.record),
            &command,
            policy.map(|installed| &installed.retry),
        )
        .map_err(ServiceError::Domain)?
        .into_parts();
        let Some(write) = write else {
            return if matches!(mutation.change, Change::Release { .. }) {
                Err(ServiceError::Domain(DomainError::StaleLease))
            } else {
                Ok(None)
            };
        };
        // Past the limit it is a retry, and still a release: its Flow waits
        // or ends at a fence the old holder does not have.
        let record = match &mutation.change {
            Change::Release { .. } => {
                workflow::fenced_off(write.record).map_err(ServiceError::Domain)?
            }
            _ => write.record,
        };
        Ok(Some(Decided {
            record,
            retry: history.and_then(|entry| entry.retry),
            released: false,
        }))
    }
}
