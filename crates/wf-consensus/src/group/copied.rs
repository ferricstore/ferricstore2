//! A member's snapshots and entries read without its group, as a restore of
//! its backup reads them (ADR-052).

use std::io;

use openraft::EntryPayload;
use wf_ports::consensus::log::{CommittedProposal, EntryBytes, EntryId, SnapshotSource};

use super::machine::round;
use super::{codec, snapshot};

/// Reads `snapshot` past its position in the log and its members, up to what
/// the machine wrote.
///
/// # Errors
/// The storage's failure, and bytes no member wrote.
pub fn skip_head(snapshot: &mut Box<dyn SnapshotSource>) -> io::Result<()> {
    snapshot::read_head(snapshot).map(drop)
}

/// What a machine applies of the committed entry whose bytes in the log are
/// `entry`; `None` when it is the group's own.
///
/// # Errors
/// Bytes no member wrote.
pub fn committed(entry: &[u8]) -> io::Result<Option<CommittedProposal>> {
    // The bytes do not depend on the entry's place.
    let id = EntryId {
        term: 0,
        node: 0,
        index: 0,
    };
    match codec::decode(id, EntryBytes::from_slice(entry))?.payload {
        EntryPayload::Normal(proposal) => round(proposal).map(|(_, round)| Some(round)),
        EntryPayload::Blank | EntryPayload::Membership(_) => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use openraft::{EntryPayload, Membership};

    use super::super::machine::wrap;
    use super::super::{Config, codec};
    use super::committed;

    fn bytes(
        payload: EntryPayload<
            super::super::Proposal,
            openraft::type_config::alias::MembershipOf<Config>,
        >,
    ) -> Result<Vec<u8>, Box<dyn Error>> {
        let entry = openraft::Entry {
            log_id: codec::log_id(super::EntryId {
                term: 3,
                node: 1,
                index: 9,
            }),
            payload,
        };
        Ok(codec::encode(&entry)?.as_slice().to_vec())
    }

    #[test]
    fn a_committed_entry_gives_the_round_a_machine_applies() -> Result<(), Box<dyn Error>> {
        let round = committed(&bytes(EntryPayload::Normal(wrap(77, b"round")))?)?;
        assert_eq!(round.ok_or("no round")?.as_slice(), b"round");
        let voters = [1, 2].into();
        let membership = Membership::new(
            vec![voters],
            [1, 2, 3]
                .into_iter()
                .collect::<std::collections::BTreeSet<u64>>(),
        )?;
        assert!(committed(&bytes(EntryPayload::Membership(membership))?)?.is_none());
        assert!(committed(&bytes(EntryPayload::Blank)?)?.is_none());
        for malformed in [&b""[..], &[9, 1], &[1, 0, 0]] {
            assert!(committed(malformed).is_err(), "{malformed:?}");
        }
        Ok(())
    }
}
