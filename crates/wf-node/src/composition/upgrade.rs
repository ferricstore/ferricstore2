//! The group's format level (ADR-047): what every member reads, and its raise
//! to the newest level they all read, decided on shard 0. The node writes at
//! the new level once the record that raises it is durable.

use std::sync::Arc;
use std::time::Duration;

use wf_application::commands::queue::{FormatLevels, Reply, ServiceError};
use wf_consensus::group::Reads;

use crate::supervision::shard::Request;

use super::QueueNode;
use super::router::Router;

/// Shard 0, where the level is decided.
const OWNER: usize = 0;

/// How long the member that formed a group waits before it tries again to
/// raise the group's level, and how often it tries.
const NEW_GROUP_PAUSE: Duration = Duration::from_millis(200);
const NEW_GROUP_TRIES: u32 = 300;

/// The refusal while the members `silent` do not answer.
fn unanswered(silent: &[u64]) -> ServiceError {
    let silent: Vec<String> = silent.iter().map(u64::to_string).collect();
    ServiceError::rejected(format!(
        "ERR no answer from member {}; every member must run to raise the format level",
        silent.join(", ")
    ))
}

/// Raises the level to `level` on shard 0; `reply` once it is active here.
fn raise(router: &Arc<Router>, level: u16, reply: Reply<u16>) {
    let active = router.level.clone();
    let done = Box::new(move |outcome: Result<(), ServiceError>| {
        reply(outcome.map(|()| {
            active.raise(level);
            level
        }));
    });
    router.send(OWNER, Request::Raise { level, done });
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

    /// Raises the group's format level to the newest one every member reads
    /// and answers the level then active. Refused while a member does not
    /// answer, on a member that does not lead, and without a group.
    pub(super) fn raise_to_common(&self, reply: Reply<u16>) {
        let router = self.router.clone();
        self.group_levels(Box::new(move |levels| {
            let raised =
                levels.and_then(|levels| levels.common().map_err(|silent| unanswered(&silent)));
            match (raised, router) {
                (Ok(level), Some(router)) => raise(&router, level, reply),
                (Ok(_), None) => reply(Err(ServiceError::Unavailable)),
                (Err(error), _) => reply(Err(error)),
            }
        }));
    }

    /// [`QueueNode::raise_to_common`] once: the level then active, or
    /// `None` when it is refused.
    async fn raised(&self) -> Option<u16> {
        let (answer, raised) = tokio::sync::oneshot::channel();
        self.raise_to_common(Box::new(move |outcome| {
            let _waiting = answer.send(outcome);
        }));
        raised.await.ok()?.ok()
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
            tokio::time::sleep(NEW_GROUP_PAUSE).await;
        }
        if member.formed() == Some(false) {
            return;
        }
        for _ in 0..NEW_GROUP_TRIES {
            let raised = if member.leads() {
                self.raised().await
            } else {
                None
            };
            if let Some(level) = raised {
                tracing::info!("the new group writes format level {level}");
                return;
            }
            tokio::time::sleep(NEW_GROUP_PAUSE).await;
        }
        tracing::warn!(
            "the new group still writes the oldest format level; \
             send CLUSTER.UPGRADE FINALIZE to its leader"
        );
    }
}
