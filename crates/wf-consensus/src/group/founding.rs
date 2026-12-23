//! A group founded with what a lone node holds (ADR-052).
//!
//! A new group forms with an entry at index 0, which names its voters. A
//! founded one starts with a snapshot in that entry's place: the data, the
//! voters, and an id no member that forms a group gives its entry. The other
//! members see a group being formed, as ever, and get the snapshot as a
//! member the leader's log does not reach.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::Arc;

use openraft::{Membership, SnapshotMeta, StoredMembership};
use tokio::runtime::Handle;
use wf_ports::consensus::log::{Capture, EntryId, SnapshotStore};

use super::level::{NEWEST, Reads};
use super::transport::Tcp;
use super::wire::{self, Held, Recipient};
use super::{codec, peer, snapshot};

/// The entry a founded group's data stands for. Its node is no member's: of
/// two first entries this one is the newer, so whoever holds the data votes
/// for no member that formed a group without it.
const FIRST: EntryId = EntryId {
    term: 0,
    node: u64::MAX,
    index: 0,
};

/// Writes `data` into `store` as the snapshot a new group of `voters` starts
/// with, durable when it returns. Dropped before, it changes nothing.
///
/// # Errors
/// The storage's failures, those of `data`, and no voter.
pub fn found(
    store: &Arc<dyn SnapshotStore>,
    voters: &BTreeSet<u64>,
    mut data: Box<dyn Capture>,
) -> io::Result<()> {
    let first = Some(codec::log_id(FIRST));
    let membership =
        Membership::new(vec![voters.clone()], voters.clone()).map_err(io::Error::other)?;
    let meta = SnapshotMeta {
        last_log_id: first,
        last_membership: StoredMembership::new(first, membership),
    };
    let mut sink = store.create(FIRST.index).map_err(io::Error::other)?;
    snapshot::write_head(&mut sink, &meta)?;
    data.write_to(&mut *sink).map_err(io::Error::other)?;
    sink.finish().map_err(io::Error::other)?;
    data.committed();
    store.adopt(FIRST.index).map_err(io::Error::other)
}

/// What the other members of a group are, to one that would found it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Others {
    /// All answered at once and none holds anything: the new group's voters,
    /// the asking member among them.
    Empty(BTreeSet<u64>),
    /// These did not answer.
    Silent(BTreeSet<u64>),
    /// This one holds entries of a group.
    Holding(u64),
    /// This one reads older formats only than this release's.
    Older(u64),
}

/// Asks every member of `peers` but `own`, all at once, what it holds and
/// reads.
///
/// # Panics
/// As `runtime.block_on` does, on a thread of a runtime.
#[must_use]
pub fn others(runtime: &Handle, peers: &BTreeMap<u64, String>, own: u64) -> Others {
    let group = wire::group_id(peers);
    let asked = peers.iter().filter(|(member, _)| **member != own);
    let asked = asked.map(async |(&member, address)| {
        let recipient = Recipient { group, member };
        let held = peer::status(&Tcp, address, recipient).await.ok();
        (member, held, peer::level(&Tcp, address, recipient).await)
    });
    let answers = runtime.block_on(futures_util::future::join_all(asked));
    weigh(own, &answers)
}

/// What `answers`, each a member with what it holds and what it reads, say.
fn weigh(own: u64, answers: &[(u64, Option<Held>, Reads)]) -> Others {
    let mut voters = BTreeSet::from([own]);
    let mut silent = BTreeSet::new();
    for (member, held, reads) in answers {
        match (held, reads) {
            (Some(held), _) if held.last_log.is_some() => return Others::Holding(*member),
            (Some(_), Reads::Upto(level)) if *level < NEWEST => return Others::Older(*member),
            (Some(held), Reads::Upto(_)) => {
                if held.voter {
                    voters.insert(*member);
                }
            }
            _ => {
                silent.insert(*member);
            }
        }
    }
    if silent.is_empty() {
        Others::Empty(voters)
    } else {
        Others::Silent(silent)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::super::level::{NEWEST, OLDEST, Reads};
    use super::super::wire::{Held, Leader};
    use super::{Others, weigh};

    fn held(last_log: Option<u64>, voter: bool) -> Held {
        Held {
            last_log,
            vote: Leader::default(),
            voter,
        }
    }

    #[test]
    fn a_group_is_founded_only_among_members_that_hold_nothing_and_read_the_data() {
        let reads = Reads::Upto(NEWEST);
        let empty = Some(held(None, true));
        assert_eq!(weigh(7, &[]), Others::Empty(BTreeSet::from([7])));
        assert_eq!(
            weigh(2, &[(1, empty, reads), (3, Some(held(None, false)), reads)]),
            Others::Empty(BTreeSet::from([1, 2])),
            "a replica does not vote"
        );
        assert_eq!(
            weigh(1, &[(2, None, Reads::Unknown), (3, empty, Reads::Unknown)]),
            Others::Silent(BTreeSet::from([2, 3]))
        );
        // Whatever the others say, and a group being formed is one.
        for last in [0, 9] {
            assert_eq!(
                weigh(
                    1,
                    &[(2, None, reads), (3, Some(held(Some(last), true)), reads)]
                ),
                Others::Holding(3)
            );
        }
        assert_eq!(
            weigh(1, &[(2, empty, reads), (3, empty, Reads::Upto(OLDEST))]),
            Others::Older(3)
        );
    }
}
