//! The format level on the shard (ADR-047): shard 0 decides a raise, logged
//! as one `Level` record, and replay and snapshots restore it.

use wf_application::commands::flow::record::FlowMeta;
use wf_application::commands::queue::ServiceError;
use wf_consensus::group::{NEWEST, RELEASES};
use wf_domain::workflow::Outcome;

use super::super::command::Logged;
use super::super::level::{Active, Level};
use super::ShardState;

impl ShardState {
    /// The node's shards write at the level `active` shares.
    pub(crate) fn share_level(&mut self, active: Active) {
        let stored = self.level.stored;
        self.level = Level::of(active);
        self.level.stored = stored;
    }

    /// The newest level whose forms the shard stored.
    pub(crate) const fn stored_level(&self) -> u16 {
        self.level.stored
    }

    /// The shard stored a form of `level`, or loaded a snapshot of a node
    /// that did.
    pub(crate) fn stored_at(&mut self, level: u16) {
        self.level.stored = self.level.stored.max(level);
    }

    /// Notes the level of a whole Flow's form before it is stored: one that
    /// counts releases has the later one (ADR-048).
    pub(super) fn stores(&mut self, meta: Option<&FlowMeta>) {
        if meta.is_some_and(|meta| meta.releases > 0) {
            self.stored_at(RELEASES);
        }
    }

    /// The level this shard holds; shard 0's is the group's, as of the
    /// changes it applied.
    pub(crate) const fn level(&self) -> u16 {
        self.level.held
    }

    /// Decides a raise to `level`, on shard 0; the record that makes it, or
    /// none when the level is held already.
    pub(crate) fn raise_level(&mut self, level: u16) -> Option<Logged> {
        if level <= self.level.held {
            return None;
        }
        self.level.held = level;
        Some(Logged::Level(level))
    }

    /// Refuses `what`, whose record an older member could not read, while the
    /// group writes a level below `level`.
    pub(super) fn require_level(&self, level: u16, what: &str) -> Result<(), ServiceError> {
        let active = self.level.active.get();
        if active >= level {
            return Ok(());
        }
        Err(ServiceError::rejected(format!(
            "ERR {what} needs format level {level} and this group writes level {active}; once \
             every member runs this release, send CLUSTER.UPGRADE FINALIZE"
        )))
    }

    /// Takes a level a committed record or an installed snapshot carries; one
    /// this release does not read stops the node.
    pub(crate) fn take_level(&mut self, level: u16) -> Result<Outcome, ServiceError> {
        if level > NEWEST {
            tracing::error!(
                "the group writes format level {level} and this release reads up to {NEWEST}: \
                 run a newer release"
            );
            return Err(ServiceError::Unavailable);
        }
        self.level.held = self.level.held.max(level);
        self.level.active.raise(level);
        Ok(Outcome::Changed)
    }
}
