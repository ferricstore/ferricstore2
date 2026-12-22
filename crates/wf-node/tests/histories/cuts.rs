//! Partial cuts, when members run in containers (ADR-045, step 9): traffic
//! dropped between two members while the third reaches both, or one way
//! only, between one member and both others. One member drops it all: what
//! some peers send it, as it comes in, and what it sends some, as it goes
//! out. It is dropped without a word, as a network loses packets, so
//! connections hang instead of being refused, and clients, who reach a
//! member through another address, still do.
//!
//! The rules are a table of their own in the packet filter of the member's
//! container (`nft`), so they come, all at once, and go with one command
//! each; a container that stops loses them with its network.

use std::fmt::Write as _;

use crate::faults::Fault;
use crate::group::MEMBERS;

/// What a partial cut drops.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Dropped {
    /// The member that drops it, by index.
    pub(crate) at: usize,
    /// The peers whose traffic to it is dropped.
    pub(crate) from: Vec<usize>,
    /// The peers its own traffic does not reach.
    pub(crate) to: Vec<usize>,
}

/// What `fault`, when it is a partial cut, drops as it strikes `members`.
/// Two parted members drop each other's traffic, both ways at the first.
pub(crate) fn dropped(fault: Fault, members: &[usize]) -> Option<Dropped> {
    let (&at, others) = members.split_first()?;
    let peers = || (0..MEMBERS).filter(|&peer| peer != at).collect();
    let (from, to) = match (fault, others) {
        (Fault::Part, &[other]) => (vec![other], vec![other]),
        (Fault::Deafen, []) => (peers(), Vec::new()),
        (Fault::Mute, []) => (Vec::new(), peers()),
        _ => return None,
    };
    Some(Dropped { at, from, to })
}

/// The packet filter's command that drops nothing again.
pub(crate) const NONE: &str = "delete table ip wfh";

/// The packet filter's rules that drop what the addresses `from` send and
/// what is sent to the addresses `to`.
pub(crate) fn rules(from: &[&str], to: &[&str]) -> String {
    let mut table = "table ip wfh {\n".to_owned();
    for (chain, hook, side, peers) in [
        ("hears", "input", "saddr", from),
        ("says", "output", "daddr", to),
    ] {
        // The filter takes no empty set.
        if !peers.is_empty() {
            let _written = write!(
                table,
                "chain {chain} {{\ntype filter hook {hook} priority 0; policy accept;\n\
                 ip {side} {{ {} }} drop\n}}\n",
                peers.join(", ")
            );
        }
    }
    table.push('}');
    table
}
