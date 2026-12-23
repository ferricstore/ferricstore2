//! Whether the voters a role change leaves can carry the group (ADR-053).
//!
//! A change takes effect where it is appended: from then on a majority of
//! the voters it leaves commits every entry, the change itself first, and
//! elects every leader. A voter that is down, or that lost its data and is
//! still catching up (`Ballot`), does neither. So before the leader appends
//! a change it asks each of those voters whether it may vote now, by the
//! pre-vote probe, which changes nothing where it arrives and which a member
//! that may not vote refuses.

use std::collections::{BTreeMap, BTreeSet};

use futures_util::future::join_all;
use openraft::Raft;
use openraft::raft::VoteRequest;
use openraft::storage::RaftStateMachine;
use openraft::type_config::async_runtime::watch::WatchReceiver;

use super::super::Config;
use super::super::peer;
use super::super::transport::Transport;
use super::super::wire::Recipient;
use super::LEADER_CHANGED;

/// How a member reaches the others of its group: itself, every member's
/// Raft address, and its transport.
pub(in super::super) struct Reach<'a, T> {
    pub(in super::super) own: Recipient,
    pub(in super::super) peers: &'a BTreeMap<u64, String>,
    pub(in super::super) transport: &'a T,
}

/// Refuses for now a change on `raft` that leaves the voters `left`, unless
/// a majority of them says it may vote; this member, which must lead, voted
/// for itself.
///
/// # Errors
/// The refusal's reply text: [`LEADER_CHANGED`], or the voters that did not
/// say that they may.
pub(super) async fn carried<T: Transport, SM>(
    raft: &Raft<Config, SM>,
    reach: &Reach<'_, T>,
    left: &BTreeSet<u64>,
) -> Result<(), String>
where
    SM: RaftStateMachine<Config>,
{
    let probe = {
        let metrics = raft.metrics();
        let metrics = metrics.borrow_watched();
        if metrics.current_leader != Some(reach.own.member) {
            return Err(LEADER_CHANGED.to_owned());
        }
        VoteRequest::new(metrics.vote, metrics.last_applied)
    };
    let probe = &probe;
    let asked = left.iter().map(|voter| async move {
        let may = *voter == reach.own.member || says(reach, *voter, probe).await;
        (!may).then_some(*voter)
    });
    let silent: Vec<u64> = join_all(asked).await.into_iter().flatten().collect();
    if silent.len().saturating_mul(2) < left.len() {
        return Ok(());
    }
    let named: Vec<String> = silent.iter().map(u64::to_string).collect();
    Err(format!(
        "ERR too few of the voters this leaves may vote now; down or catching up: {}; try again \
         once they are back",
        named.join(", ")
    ))
}

/// Whether `voter` answers `probe` as a member that may vote.
async fn says<T: Transport>(reach: &Reach<'_, T>, voter: u64, probe: &VoteRequest<Config>) -> bool {
    let recipient = Recipient {
        member: voter,
        ..reach.own
    };
    match reach.peers.get(&voter) {
        Some(address) => peer::votes(reach.transport, address, recipient, probe).await,
        None => false,
    }
}
