//! The group's format level (ADR-047): what every member reads, and its raise
//! to the newest level they all read, decided on shard 0. The node writes at
//! the new level once the record that raises it is durable.

use std::sync::{Arc, Weak};
use std::time::Duration;

use wf_application::commands::queue::{FormatLevels, HeldBack, Reply, ServiceError};
use wf_consensus::group::Reads;

use crate::supervision::shard::Request;

use super::QueueNode;
use super::router::Router;

/// Shard 0, where the level is decided.
const OWNER: usize = 0;

/// How long the member that formed a group waits before it tries again to
/// raise the group's level, and how long it keeps trying.
const NEW_GROUP_PAUSE: Duration = Duration::from_millis(200);
const NEW_GROUP_WAIT: Duration = Duration::from_secs(60);

/// Outcome passed to a `FINALIZE` reply callback.
type RaiseOutcome = Result<Result<u16, HeldBack>, ServiceError>;

/// Refusal when `router` does not currently serve client writes, sampling
/// `other_leader` lazily on reroute so a stepped-down leader never points back
/// to itself.
fn check_serving(router: &Router, other_leader: &impl Fn() -> Option<u64>) -> Option<RaiseOutcome> {
    match router.serving() {
        Ok(()) => None,
        Err(ServiceError::Reroute) => Some(Ok(Err(HeldBack::NotLeader(other_leader())))),
        Err(error) => Some(Err(error)),
    }
}

/// Raises the level to `level` on shard 0; `reply` once it is active here.
fn raise(
    router: &Arc<Router>,
    level: u16,
    other_leader: impl FnOnce() -> Option<u64> + Send + 'static,
    reply: Reply<Result<u16, HeldBack>>,
) {
    let active = router.level.clone();
    let done = Box::new(move |outcome: Result<(), ServiceError>| match outcome {
        Ok(()) => {
            active.raise(level);
            reply(Ok(Ok(level)));
        }
        Err(ServiceError::Reroute) => reply(Ok(Err(HeldBack::NotLeader(other_leader())))),
        Err(error) => reply(Err(error)),
    });
    router.send(OWNER, Request::Raise { level, done });
}

/// Completes [`QueueNode::raise_to_target`] once peer format levels return.
fn raise_after_levels(
    router: &Weak<Router>,
    levels: Result<FormatLevels, ServiceError>,
    other_leader: impl Fn() -> Option<u64> + Send + 'static,
    reply: Reply<Result<u16, HeldBack>>,
) {
    let Some(router) = router.upgrade() else {
        return reply(Err(ServiceError::Unavailable));
    };
    if let Some(refused) = check_serving(&router, &other_leader) {
        return reply(refused);
    }
    match levels.map(|levels| levels.target()) {
        Ok(Ok(level)) => raise(&router, level, other_leader, reply),
        Ok(Err(held_back)) => reply(Ok(Err(held_back))),
        Err(error) => reply(Err(error)),
    }
}

impl QueueNode {
    /// The group's format level and the newest one each member reads, asked
    /// of every member now. A node without a group refuses.
    pub(super) fn group_levels(&self, reply: Reply<FormatLevels>) {
        let member = self.group.as_ref().and_then(|group| group.member.as_ref());
        let (Some(member), Some(router)) = (member, self.router.as_ref()) else {
            return reply(Err(ServiceError::rejected(
                "ERR this node is not in a group".to_owned(),
            )));
        };
        let active = router.level.clone();
        member.levels(Box::new(move |read| {
            let newest = read
                .into_iter()
                .map(|(member, reads)| match reads {
                    Reads::Upto(level) => (member, Some(level)),
                    Reads::Unknown => (member, None),
                })
                .collect();
            reply(Ok(FormatLevels {
                active: active.get(),
                newest,
            }));
        }));
    }

    /// Raises the group's format level to the newest one its members read and
    /// answers the level then active, or the members that hold it back.
    /// Refused on a member that does not lead, and without a group.
    pub(super) fn raise_to_target(&self, reply: Reply<Result<u16, HeldBack>>) {
        let member = self.group.as_ref().and_then(|group| group.member.as_ref());
        let (Some(member), Some(router)) = (member, self.router.as_ref()) else {
            return reply(Err(ServiceError::rejected(
                "ERR this node is not in a group".to_owned(),
            )));
        };
        let other_leader = member.other_leader();
        if let Some(refused) = check_serving(router, &other_leader) {
            return reply(refused);
        }
        let router = Arc::downgrade(router);
        self.group_levels(Box::new(move |levels| {
            raise_after_levels(&router, levels, other_leader, reply);
        }));
    }

    /// [`QueueNode::raise_to_target`] once: the level then active, or
    /// `None` when it is refused or held back.
    async fn raised(&self) -> Option<u16> {
        let (answer, raised) = tokio::sync::oneshot::channel();
        self.raise_to_target(Box::new(move |outcome| {
            let _waiting = answer.send(outcome);
        }));
        raised.await.ok()?.ok()?.ok()
    }

    /// Raises the format level of a new group to the newest one every
    /// member reads, once this member formed it and leads it: a new group
    /// has no older release to go back to. Returns at once on a node
    /// without a group, and once it knows that it did not form its group;
    /// gives up a minute after it did, and the group then keeps the oldest
    /// level until `CLUSTER.UPGRADE FINALIZE`.
    pub async fn raise_new_group(&self) {
        let Some(member) = self.group.as_ref().and_then(|group| group.member.as_ref()) else {
            return;
        };
        while member.formed().is_none() {
            if member.failed().is_some() || self.poisoned() {
                return;
            }
            tokio::time::sleep(NEW_GROUP_PAUSE).await;
        }
        if member.formed() != Some(true) {
            return;
        }
        let Some(deadline) = tokio::time::Instant::now().checked_add(NEW_GROUP_WAIT) else {
            return;
        };
        while tokio::time::Instant::now() < deadline {
            if member.failed().is_some() || self.poisoned() {
                return;
            }
            let raised = if member.leads() {
                tokio::time::timeout_at(deadline, self.raised())
                    .await
                    .ok()
                    .flatten()
            } else {
                None
            };
            if let Some(level) = raised {
                tracing::info!("the new group writes format level {level}");
                return;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            tokio::time::sleep(NEW_GROUP_PAUSE.min(remaining)).await;
        }
        tracing::warn!(
            "the new group still writes the oldest format level; \
             send CLUSTER.UPGRADE FINALIZE to its leader"
        );
    }
}
