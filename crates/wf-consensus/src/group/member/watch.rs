//! A member's watcher (ADR-018): it demotes the machine once the member
//! stops leading, and logs each leader and term the member learns of
//! (ADR-031).

use std::sync::Arc;

use openraft::RaftMetrics;
use openraft::type_config::alias::WatchReceiverOf;
use openraft::type_config::async_runtime::watch::WatchReceiver;
use wf_ports::consensus::log::ReplicatedMachine;

use super::super::Config;
use super::super::roles::{self, Role};

/// Demotes the machine on every change of what this member knows while it
/// does not lead, or leads without voting (the machine's demote does
/// nothing while it follows). A leader demoted to a replica stops taking
/// writes at once but leads on until what it proposed is committed, then
/// hands leadership on (`roles::keep`), so none of its rounds is lost.
/// Each change of leader or term is logged (ADR-031).
pub(super) async fn watch(
    mut metrics: WatchReceiverOf<Config, RaftMetrics<Config>>,
    id: u64,
    machine: Arc<dyn ReplicatedMachine>,
) {
    let mut logged = None;
    loop {
        // Whatever was seen before: a leadership too brief for this task to
        // see may still have promoted the machine.
        let serves = {
            let seen = metrics.borrow_watched();
            let leadership = (seen.current_leader, seen.current_term);
            if logged != Some(leadership) {
                logged = Some(leadership);
                log_leadership(id, leadership);
            }
            seen.current_leader == Some(id) && roles::held(&seen, id) == Some(Role::Voter)
        };
        if !serves {
            machine.demote();
        }
        if metrics.changed().await.is_err() {
            return;
        }
    }
}

/// Logs the leader member `id` knows of in a term (ADR-031).
fn log_leadership(id: u64, (leader, term): (Option<u64>, u64)) {
    if let Some(leader) = leader {
        tracing::info!("member {id}: member {leader} leads in term {term}");
    } else {
        tracing::info!("member {id}: no leader in term {term}");
    }
}
