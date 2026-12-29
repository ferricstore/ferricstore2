//! A leader's fetch of a follower's newest snapshot (ADR-018 phase 3,
//! ADR-023): it holds copies of the parts of the follower it fetched from
//! last, so it asks that one, and waits for it a while when it has nothing
//! newer before it asks another, which costs a whole fetch.

use std::sync::Arc;

use wf_ports::consensus::log::SnapshotStore;

use super::super::machine::Taken;
use super::super::supplies::Supplies;
use super::super::transport::Transport;
use super::super::{Link, peer};

/// How many times the member fetched from last may answer that it has
/// nothing newer (every 200 ms) before another is asked: about five
/// seconds.
const PATIENCE: u32 = 25;

/// The member fetched from last, the copies of its parts held, and how many
/// times in a row it had nothing newer.
#[derive(Default)]
pub(super) struct Fetching {
    from: Option<u64>,
    held: peer::Mirror,
    declined: u32,
}

impl Fetching {
    /// The first newer snapshot a member `links` reaches holds (its last
    /// index past `after` and at most `upto`), received into the store `into`
    /// names if its supplies have room.
    pub(super) async fn fetch<T: Transport>(
        &mut self,
        links: &mut [Link<T>],
        (after, upto): (u64, u64),
        into: (&Arc<dyn SnapshotStore>, &Supplies),
    ) -> Option<Taken> {
        links.sort_by_key(|link| Some(link.member()) != self.from);
        for link in links {
            let member = link.member();
            let last = Some(member) == self.from;
            if !last && self.from.is_some() && self.declined < PATIENCE {
                return None;
            }
            let mut held = if last {
                std::mem::take(&mut self.held)
            } else {
                peer::Mirror::new()
            };
            match peer::newest(link, (after, upto), into, &mut held).await {
                Ok(Some(snapshot)) => {
                    *self = Self {
                        from: Some(member),
                        held,
                        declined: 0,
                    };
                    return Some(snapshot);
                }
                Ok(None) if last => {
                    self.held = held;
                    self.declined = self.declined.saturating_add(1);
                }
                // Unreachable: another is asked at once.
                Err(_) if last => self.declined = PATIENCE,
                _ => {}
            }
        }
        None
    }
}
