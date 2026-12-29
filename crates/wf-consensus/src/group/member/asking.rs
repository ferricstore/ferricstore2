//! The member that leads asks the others what they have left of their memory
//! and disks (ADR-060), a few times a second and often while any is short,
//! each on its own, so that one that does not answer holds up no other.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use futures_util::future::join_all;
use openraft::Raft;
use openraft::type_config::async_runtime::watch::WatchReceiver;

use super::super::machine::Bridge;
use super::super::roles::holds_all;
use super::super::supplies::{Led, Supplies};
use super::super::transport::Transport;
use super::super::wire::Recipient;
use super::super::{Config, Link, peer};

/// How often a member is asked.
const EVERY: Duration = Duration::from_millis(200);
/// How often while one is short: as often as its node looks.
const SHORT: Duration = Duration::from_millis(20);
/// How long an answer may take.
const WAIT: Duration = Duration::from_secs(1);

/// The links of member `own` to each of the other `peers`, in frames of at
/// most `limit` bytes.
pub(super) fn links<T: Transport>(
    (peers, own, limit): (BTreeMap<u64, String>, Recipient, u32),
    transport: &T,
) -> Vec<Link<T>> {
    let others = peers
        .into_iter()
        .filter(|(member, _)| *member != own.member);
    let link = |(member, address)| {
        let recipient = Recipient { member, ..own };
        Link::to(transport.clone(), address, recipient, limit)
    };
    others.map(link).collect()
}

/// How a member stands in its group.
enum Standing {
    /// Its Raft stopped.
    Over,
    Follows,
    Leads(Led),
}

fn standing(raft: &Raft<Config, Bridge>, own: u64) -> Standing {
    let metrics = raft.metrics();
    let metrics = metrics.borrow_watched();
    if metrics.running_state.is_err() {
        Standing::Over
    } else if metrics.current_leader == Some(own) {
        let voters = metrics.membership_config.membership().voter_ids();
        Standing::Leads(Led {
            own,
            term: metrics.current_term,
            voters: voters
                .map(|voter| (voter, holds_all(&metrics, voter)))
                .collect(),
        })
    } else {
        Standing::Follows
    }
}

/// Asks the member `link` reaches while member `own` leads, and tells
/// `supplies`; returns once its Raft stops.
async fn ask_one<T: Transport>(
    raft: &Raft<Config, Bridge>,
    own: u64,
    mut link: Link<T>,
    supplies: &Supplies,
) {
    let mut pause = EVERY;
    loop {
        tokio::time::sleep(pause).await;
        pause = EVERY;
        if matches!(standing(raft, own), Standing::Leads(_)) {
            let given = supplies.given();
            let left = peer::left(&mut link, supplies.needs(), WAIT).await;
            if let Ok(left) = left {
                supplies.heard(link.member(), left, given);
            }
        }
        // It may have stopped leading while it waited.
        match standing(raft, own) {
            Standing::Leads(led) => {
                if supplies.leads(&led) {
                    pause = SHORT;
                }
            }
            Standing::Follows => supplies.follows(),
            Standing::Over => return supplies.follows(),
        }
    }
}

/// Asks every other member while `own` leads, until its Raft stops.
pub(super) async fn ask<T: Transport>(
    (raft, supplies): (Raft<Config, Bridge>, Arc<Supplies>),
    (peers, own, limit): (BTreeMap<u64, String>, Recipient, u32),
    transport: T,
) {
    let links = links((peers, own, limit), &transport);
    let asked = links
        .into_iter()
        .map(|link| ask_one(&raft, own.member, link, &supplies));
    join_all(asked).await;
}
