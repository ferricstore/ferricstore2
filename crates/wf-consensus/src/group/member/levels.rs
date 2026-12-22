//! Asking every member of the group for the newest format level it reads
//! (ADR-047).

use std::collections::BTreeMap;

use super::super::level::{NEWEST, Reads};
use super::super::peer;
use super::super::transport::Transport;
use super::super::wire::{self, Recipient};
use super::Member;

/// Called once with what each member of the group reads, by member.
pub type Levels = Box<dyn FnOnce(BTreeMap<u64, Reads>) + Send>;

/// What the member `recipient` names, at `address`, reads, and its id;
/// member `own` is this one, which needs no asking.
async fn reads<T: Transport>(
    transport: &T,
    own: u64,
    (address, recipient): (&str, Recipient),
) -> (u64, Reads) {
    let reads = if recipient.member == own {
        Reads::Upto(NEWEST)
    } else {
        peer::level(transport, address, recipient).await
    };
    (recipient.member, reads)
}

impl<T: Transport> Member<T> {
    /// Asks every other member of the group, all at once, for the newest
    /// format level it reads; `done` with this member's and theirs once each
    /// answered or did not in time.
    pub fn levels(&self, done: Levels) {
        let (own, transport) = (self.id, self.transport.clone());
        let (peers, _, _) = &self.group;
        let peers = peers.clone();
        self.runtime.spawn(async move {
            let group = wire::group_id(&peers);
            let asked = peers.iter().map(|(member, address)| {
                let recipient = Recipient {
                    group,
                    member: *member,
                };
                reads(&transport, own, (address, recipient))
            });
            let answers = futures_util::future::join_all(asked).await;
            done(answers.into_iter().collect());
        });
    }
}
