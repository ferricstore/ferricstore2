//! A member's view of its group's membership and roles (ADR-020), and
//! whether it formed that group (ADR-047).

use std::collections::BTreeSet;

use openraft::type_config::async_runtime::watch::WatchReceiver;

use super::super::roles::{self, Role};
use super::super::transport::Transport;
use super::{Changed, Member};

impl<T: Transport> Member<T> {
    /// This member's role in its group's membership as it knows it, or the
    /// role it joins with before it is in it (ADR-020).
    #[must_use]
    pub fn role(&self) -> Role {
        let joins = if self.group.2 {
            Role::Voter
        } else {
            Role::Replica
        };
        roles::held(&self.raft.metrics().borrow_watched(), self.id).unwrap_or(joins)
    }

    /// The voter sets of its group's membership as this member knows it:
    /// one, or two in a joint configuration.
    #[must_use]
    pub fn voters(&self) -> Vec<BTreeSet<u64>> {
        let metrics = self.raft.metrics();
        let seen = metrics.borrow_watched();
        seen.membership_config
            .membership()
            .get_joint_config()
            .clone()
    }

    /// Gives member `member` `role`, asking the leader when this member
    /// does not lead; `done` once the change is committed, or with the
    /// refusal's reply text.
    pub fn change(&self, (member, role): (u64, Role), done: Changed) {
        let (peers, limit, _) = &self.group;
        if !peers.contains_key(&member) {
            return done(Err(format!("ERR member {member} is not in this group")));
        }
        let raft = self.raft.clone();
        let (own, peers, limit) = (self.id, peers.clone(), *limit);
        let transport = self.transport.clone();
        self.runtime.spawn(async move {
            let asker = (own, &peers, limit, &transport);
            done(roles::asked(&raft, asker, (member, role)).await);
        });
    }

    /// Whether this member formed its group since it started, once it
    /// knows; `false` for one whose group was there, or that another
    /// member forms.
    #[must_use]
    pub fn formed(&self) -> Option<bool> {
        self.formed.get().copied()
    }
}
