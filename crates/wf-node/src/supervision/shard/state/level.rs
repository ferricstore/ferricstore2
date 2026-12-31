//! The format level on the shard (ADR-047): shard 0 decides a raise, logged
//! as one `Level` record, and replay and snapshots restore it.

use wf_application::commands::flow::record::FlowMeta;
use wf_application::commands::queue::ServiceError;
use wf_consensus::group::{ARCHIVE, LISTS, NEWEST, OLDEST, RELEASES};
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

    /// Whether everything this node wrote so far is of a form that releases
    /// before level [`LISTS`] read, and no group decided to leave them behind.
    pub(super) const fn keeps_older_form(&self) -> bool {
        self.level.active.is_alone() && self.level.stored < LISTS
    }

    /// The shard is about to log a form of `level`. The first time on a node
    /// of its own its log is to say the level before it, so that a release
    /// that does not read it says so and stops there.
    pub(super) fn writes_at(&mut self, level: u16) {
        if self.level.active.is_alone() {
            if self.level.noted < level {
                self.level.note = self.level.note.max(level);
            }
            self.stored_at(level);
        }
    }

    /// The record that says the level, when this round's log is to begin with
    /// it.
    pub(crate) fn take_level_note(&mut self) -> Option<Logged> {
        let note = std::mem::take(&mut self.level.note);
        self.level.noted = self.level.noted.max(note);
        (note > 0).then_some(Logged::Level(note))
    }

    /// Notes the level of a whole Flow's form before it is stored: one that
    /// counts releases has a later one (ADR-048), and so has one that remembers
    /// its pack (ADR-068).
    pub(super) fn stores(&mut self, meta: Option<&FlowMeta>) {
        let Some(meta) = meta else {
            return;
        };
        if meta.from_pack.is_some() {
            self.stored_at(ARCHIVE);
        } else if meta.releases > 0 {
            self.stored_at(RELEASES);
        }
    }

    /// The level this shard holds; shard 0's is the group's, as of the
    /// changes it applied.
    pub(crate) const fn level(&self) -> u16 {
        self.level.held
    }

    /// The newest level whose forms this node may write now.
    pub(super) fn active_level(&self) -> u16 {
        self.level.active.get()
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
        let active = self.active_level();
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
        if level < OLDEST {
            tracing::error!("the group carries invalid format level {level} (oldest is {OLDEST})");
            return Err(ServiceError::Unavailable);
        }
        self.level.held = self.level.held.max(level);
        self.level.active.raise(level);
        Ok(Outcome::Changed)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use wf_application::commands::queue::ServiceError;
    use wf_consensus::group::{NEWEST, OLDEST};
    use wf_domain::workflow::Outcome;
    use wf_storage::cold::{ColdQueue, ColdStore};

    use super::{Active, ShardState};

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    static NEXT: AtomicU64 = AtomicU64::new(0);

    fn shard() -> TestResult<(std::path::PathBuf, ShardState)> {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| since.as_nanos());
        let directory = std::env::temp_dir().join(format!(
            "wf-shard-level-{}-{nanos}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        let store = ColdStore::open(&directory).map_err(|error| format!("{error:?}"))?;
        let queue = Arc::new(ColdQueue::spawn(&store).map_err(|error| format!("{error:?}"))?);
        let mut state = ShardState::new(60_000, (store, queue, (16 * 1024, Duration::ZERO)));
        state.share_level(Active::grouped());
        Ok((directory, state))
    }

    #[test]
    fn take_level_rejects_below_oldest_and_above_newest() -> TestResult {
        let (directory, mut state) = shard()?;
        assert_eq!(state.take_level(0), Err(ServiceError::Unavailable));
        assert_eq!(state.level(), OLDEST);
        assert_eq!(state.take_level(OLDEST), Ok(Outcome::Changed));
        assert_eq!(state.level(), OLDEST);
        assert_eq!(state.take_level(NEWEST), Ok(Outcome::Changed));
        assert_eq!(state.level(), NEWEST);
        assert_eq!(
            state.take_level(NEWEST.saturating_add(1)),
            Err(ServiceError::Unavailable)
        );
        assert_eq!(state.level(), NEWEST);
        drop(state);
        let _removed = std::fs::remove_dir_all(directory);
        Ok(())
    }
}
