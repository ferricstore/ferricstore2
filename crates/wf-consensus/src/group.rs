//! Replicated groups (ADR-018): `OpenRaft`'s type configuration for a group,
//! with the consensus log port (`wf_ports::consensus::log`) as its log
//! store.
//! `OpenRaft`'s types stay inside this crate.

mod ballot;
mod codec;
mod copied;
mod founding;
mod join;
mod level;
mod log_store;
mod machine;
mod member;
mod passing;
mod peer;
mod proposal;
mod proposer;
mod reads;
mod roles;
mod snapshot;
mod supplies;
#[cfg(test)]
mod testing;
mod transport;
mod wire;

use openraft::vote::RaftLeaderId;
use openraft::{OptionalSend, impls};

pub use copied::{committed, skip_head};
pub use founding::{Others, found, others};
pub use join::serve_member;
pub use level::{ARCHIVE, LISTS, LOGINS, NEWEST, OLD_VALUES, OLDEST, RELEASES, Reads};
pub use log_store::LogStore;
pub use member::{
    Changed, ELECTION_TIMEOUT, Levels, Member, MemberConfig, MemberError, Other, Status,
};
pub use passing::{Passed, Passing, Unanswered};
pub use peer::{Link, MAX_FRAME_BYTES, Peers, serve};
pub use proposal::Proposal;
pub use proposer::{Committed, Proposer};
pub use reads::{Current, Reader};
pub use roles::Role;
pub use snapshot::Stored;
pub use transport::{Listening, Tcp, Transport};

/// A replicated group's `OpenRaft` types, written out as
/// `openraft::declare_raft_types!` would with these choices: node ids are
/// `u64`, a member carries no address (the node's configuration holds
/// those), and an entry is a [`Proposal`] applied without a reply value.
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, Ord, PartialOrd)]
pub struct Config;

impl openraft::RaftTypeConfig for Config {
    type D = Proposal;
    type R = ();
    type NodeId = u64;
    type Node = ();
    type Term = u64;
    type LeaderId = impls::leader_id_adv::LeaderId<Self::Term, Self::NodeId>;
    type Vote = impls::Vote<Self::LeaderId>;
    type Membership = impls::Membership<Self::NodeId, Self::Node>;
    type MembershipEdit = impls::ChangeMembers<Self::NodeId, Self::Node>;
    type Payload = impls::EntryPayload<Self::D, Self::Membership>;
    type Entry = impls::Entry<<Self::LeaderId as RaftLeaderId>::Committed, Self::Payload>;
    type Responder<T>
        = proposer::GroupResponder<T>
    where
        T: OptionalSend + 'static;
    type Batch<T>
        = impls::InlineBatch<T>
    where
        T: OptionalSend + 'static;
    type AsyncRuntime = impls::TokioRuntime;
    type ErrorSource = impls::BoxedErrorSource;
}
