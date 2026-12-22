//! The group's format level (ADR-047): what every member reads, and its raise
//! to the newest level they all read, decided on shard 0. The node writes at
//! the new level once the record that raises it is durable.

use std::collections::BTreeMap;
use std::sync::Arc;

use wf_application::commands::queue::{Reply, ServiceError};
use wf_consensus::group::Reads;

use crate::supervision::shard::Request;

use super::QueueNode;
use super::router::Router;

/// Shard 0, where the level is decided.
const OWNER: usize = 0;

/// A group's active format level, and the newest level each member reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Levels {
    /// The level the group writes.
    pub active: u16,
    /// The newest level each member reads, by member; `None` for one that
    /// did not answer.
    pub newest: BTreeMap<u64, Option<u16>>,
}

impl Levels {
    /// The newest level every member reads.
    ///
    /// # Errors
    /// The refusal's reply text, naming the members that did not answer.
    fn common(&self) -> Result<u16, String> {
        let silent: Vec<String> = self
            .newest
            .iter()
            .filter(|(_, newest)| newest.is_none())
            .map(|(member, _)| member.to_string())
            .collect();
        if !silent.is_empty() {
            return Err(format!(
                "ERR no answer from member {}; every member must run to raise the format level",
                silent.join(", ")
            ));
        }
        Ok(self
            .newest
            .values()
            .flatten()
            .min()
            .map_or(self.active, |common| self.active.max(*common)))
    }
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
    pub fn format_levels(&self, reply: Reply<Levels>) {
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
            reply(Ok(Levels {
                active: active.get(),
                newest,
            }));
        }));
    }

    /// Raises the group's format level to the newest one every member reads
    /// and answers the level then active. Refused while a member does not
    /// answer, on a member that does not lead, and without a group.
    pub fn finalize_upgrade(&self, reply: Reply<u16>) {
        let router = self.router.clone();
        self.format_levels(Box::new(move |levels| {
            let raised = levels.and_then(|levels| levels.common().map_err(ServiceError::rejected));
            match (raised, router) {
                (Ok(level), Some(router)) => raise(&router, level, reply),
                (Ok(_), None) => reply(Err(ServiceError::Unavailable)),
                (Err(error), _) => reply(Err(error)),
            }
        }));
    }
}
