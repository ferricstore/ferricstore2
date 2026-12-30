//! How a member that starts without the mark that it votes joins its group
//! (ADR-019): it asks every other member what it holds before it votes
//! (`Ballot`), and the lowest voter of a new group forms it with the voters
//! alone (ADR-020). The mark is
//! saved once it may vote: a member stopped before its first entry votes
//! when it starts again, and one whose storage was lost, or that stopped
//! while catching up, asks again.

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use openraft::Raft;
use openraft::storage::RaftStateMachine;
use openraft::type_config::async_runtime::watch::WatchReceiver;
use tokio::net::TcpListener;
use wf_ports::consensus::log::{ConsensusLog, ReplicatedMachine, SnapshotStore};

use super::Config;
use super::ballot::Ballot;
use super::peer::{self, Answering};
use super::reads::ReadIndexCoalescer;
use super::snapshot::aside;
use super::supplies::Supplies;
use super::transport::{Tcp, Transport};
use super::wire::{self, Held, Leader, Recipient};

/// What a member that started without a log makes of what the others hold.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Settled {
    /// The group is new; `forms` names its voters when this member is the
    /// lowest of them and no other member holds any log.
    New { forms: Option<BTreeSet<u64>> },
    /// Another member holds a log past a forming group's first entry, so
    /// this member lost its own; `newest` is the newest vote the others
    /// hold (ADR-042).
    Lost { newest: Leader },
}

/// Settles member `id` of `peers`, which has no log and joins as a voter
/// when `voter`, from what every other member holds (`held`, by member).
pub(super) fn settle(
    held: &BTreeMap<u64, Held>,
    (id, voter): (u64, bool),
    peers: &BTreeMap<u64, String>,
) -> Settled {
    if held
        .values()
        .any(|held| held.last_log.is_some_and(|index| index > 0))
    {
        return Settled::Lost {
            newest: held
                .values()
                .map(|held| held.vote)
                .max()
                .unwrap_or_default(),
        };
    }
    let voters: BTreeSet<u64> = peers
        .keys()
        .copied()
        .filter(|member| {
            if *member == id {
                voter
            } else {
                held.get(member).is_some_and(|held| held.voter)
            }
        })
        .collect();
    let forms = voters.first() == Some(&id) && held.values().all(|held| held.last_log.is_none());
    Settled::New {
        forms: forms.then_some(voters),
    }
}

/// Serves Raft requests to `raft`, member `id` of `peers` that joins as a
/// voter when `voter`, keeping `log`
/// and its snapshots in `store`, in frames of at most `limit` bytes, until
/// the listener fails. A member
/// whose log lacks the mark that it votes first settles whether it may
/// vote, then saves the mark.
pub async fn serve_member<SM>(
    listener: TcpListener,
    raft: Raft<Config, SM>,
    (peers, id, voter): (BTreeMap<u64, String>, u64, bool),
    (log, store, limit): (Arc<dyn ConsensusLog>, Arc<dyn SnapshotStore>, u32),
) where
    SM: RaftStateMachine<Config, SnapshotData = super::Stored>,
{
    let read_index = ReadIndexCoalescer::for_raft(raft.clone());
    let ballot = Arc::new(Ballot::new(!log.voter()));
    raft.runtime_config().elect(log.voter());
    serve_member_with(
        (Tcp, listener),
        raft,
        (peers, id, voter),
        (log, store, limit),
        (read_index, Arc::default(), ballot),
        (Arc::default(), None),
    )
    .await;
}

/// [`serve_member`] over `transport` with its `ballot`, taking entries and
/// snapshots as far as its `supplies` go, `machine` answering the commands
/// that others pass on; `formed` is set once this member knows whether it
/// formed the group.
pub(super) async fn serve_member_with<T: Transport, SM>(
    (transport, listener): (T, T::Listener),
    raft: Raft<Config, SM>,
    (peers, id, voter): (BTreeMap<u64, String>, u64, bool),
    (log, store, limit): (Arc<dyn ConsensusLog>, Arc<dyn SnapshotStore>, u32),
    (read_index, formed, ballot): (ReadIndexCoalescer, Arc<OnceLock<bool>>, Arc<Ballot>),
    (supplies, machine): (Arc<Supplies>, Option<Arc<dyn ReplicatedMachine>>),
) where
    SM: RaftStateMachine<Config, SnapshotData = super::Stored>,
{
    let fresh = !ballot.votes();
    let own = Recipient {
        group: wire::group_id(&peers),
        member: id,
    };
    let blocks = store.blocks();
    let settling = async {
        let forms = fresh && join(&raft, &transport, &peers, (own, voter), &ballot).await;
        let _set = formed.set(forms);
        if fresh && ballot.votes() {
            // Its own vote elects it as another's would, so it stands for
            // election no sooner than it votes (ADR-061).
            raft.runtime_config().elect(true);
            // `join` also returns when the member stops. A mark that is not
            // saved only makes the next start ask again.
            let saving = Arc::clone(&log);
            let _saved = aside(blocks, move || {
                saving.save_voter().map_err(std::io::Error::other)
            })
            .await;
        }
    };
    futures_util::future::join(
        peer::serving::<T, SM>(
            listener,
            raft.clone(),
            Answering {
                ballot: Arc::clone(&ballot),
                own,
                voter,
                read_index,
                peers: Arc::new(peers.clone()),
                transport: transport.clone(),
                supplies,
                machine,
            },
            (limit, store),
        ),
        settling,
    )
    .await;
}

/// Asks each of `peers` but this member and those `held` answers for what it
/// holds; whether every other member's answer is there then.
async fn ask_others<T: Transport>(
    transport: &T,
    peers: &BTreeMap<u64, String>,
    own: Recipient,
    held: &mut BTreeMap<u64, Held>,
) -> bool {
    for (member, address) in peers {
        let recipient = Recipient {
            member: *member,
            ..own
        };
        if *member != own.member
            && !held.contains_key(member)
            && let Ok(answer) = peer::status(transport, address, recipient).await
        {
            held.insert(*member, answer);
        }
    }
    peers
        .keys()
        .all(|member| *member == own.member || held.contains_key(member))
}

/// Asks every other member what it holds, again every half second until
/// each has answered once, then settles this member: one that lost its log
/// takes entries from leaders as new as every vote and votes once it caught
/// up; in a new group it votes, and the lowest voter forms it with the
/// voters. The answers need not come together: a member's vote only grows,
/// so an earlier answer still bounds the vote it held when this member lost
/// its log, and so the vote this member lost, which went to a member that
/// then held it too (ADR-042). But a member forms a group only on answers that
/// came together: an earlier one may be from before the other was given data
/// to found the group with (ADR-052). Whether this member formed the group.
async fn join<T: Transport, SM>(
    raft: &Raft<Config, SM>,
    transport: &T,
    peers: &BTreeMap<u64, String>,
    (own, voter): (Recipient, bool),
    ballot: &Ballot,
) -> bool
where
    SM: RaftStateMachine<Config, SnapshotData = super::Stored>,
{
    let id = own.member;
    let mut held = BTreeMap::new();
    let settled = loop {
        let together = held.is_empty();
        if ask_others(transport, peers, own, &mut held).await {
            let settled = settle(&held, (id, voter), peers);
            if together || !matches!(settled, Settled::New { forms: Some(_) }) {
                break settled;
            }
            held.clear();
        } else {
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    };
    match settled {
        Settled::Lost { newest } => {
            ballot.catch_up(newest);
            caught_up(raft, ballot).await;
            false
        }
        Settled::New { forms } => {
            ballot.open();
            match forms {
                // Another start of the same member may have formed it.
                Some(voters) => raft.initialize(voters).await.is_ok(),
                None => false,
            }
        }
    }
}

/// Waits until `ballot` lets this member vote. The commit point it waits
/// for arrives with an append, which need not change this member's
/// metrics, so it also looks again every tenth of a second.
async fn caught_up<SM>(raft: &Raft<Config, SM>, ballot: &Ballot)
where
    SM: RaftStateMachine<Config, SnapshotData = super::Stored>,
{
    let mut metrics = raft.metrics();
    loop {
        let applied = metrics
            .borrow_watched()
            .last_applied
            .map(|log_id| log_id.index);
        if ballot.applied(applied) {
            return;
        }
        if let Ok(Err(_closed)) =
            tokio::time::timeout(Duration::from_millis(100), metrics.changed()).await
        {
            return;
        }
    }
}
