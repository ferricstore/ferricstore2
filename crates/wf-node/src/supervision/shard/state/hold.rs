//! A shard on hold (ADR-049): what it holds stays as it is until a client
//! changes it. The node's setting, not a change: nothing is logged.

use wf_application::commands::queue::ServiceError;

use super::ShardState;

impl ShardState {
    /// Puts the shard on hold for as long as the node runs.
    pub(crate) const fn put_on_hold(&mut self) {
        self.on_hold = true;
    }

    /// Whether the shard hands out no work and removes nothing by itself.
    pub(crate) const fn on_hold(&self) -> bool {
        self.on_hold
    }

    /// Refuses what would lease a Flow to its caller.
    pub(super) fn may_lease(&self) -> Result<(), ServiceError> {
        if self.on_hold {
            return Err(ServiceError::rejected(
                "ERR the node is on hold (--hold)".to_owned(),
            ));
        }
        Ok(())
    }
}
