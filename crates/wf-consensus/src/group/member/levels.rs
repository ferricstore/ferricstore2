//! Asking every member of the group for the newest format level it reads
//! (ADR-047).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use super::super::level::{NEWEST, Reads};
use super::super::peer;
use super::super::transport::Transport;
use super::super::wire::{self, Recipient};
use super::Member;

/// Called once with what each member of the group reads, by member.
pub type Levels = Box<dyn FnOnce(BTreeMap<u64, Reads>) + Send>;

/// Coalesces concurrent [`Member::levels`] probes into a single in-flight
/// broadcast so a burst of `CLUSTER.UPGRADE` requests dials each peer once.
pub(super) type Flight = Arc<Mutex<Option<Vec<Levels>>>>;

/// Clears the in-flight slot if the probe task exits early before finishing,
/// delivering [`Reads::Unknown`] for every group member so coalesced callers
/// never hang on shutdown or panic.
struct FlightGuard {
    flight: Flight,
    peers: Vec<u64>,
    delivered: bool,
}

impl FlightGuard {
    const fn new(flight: Flight, peers: Vec<u64>) -> Self {
        Self {
            flight,
            peers,
            delivered: false,
        }
    }

    fn finish(mut self, answers: BTreeMap<u64, Reads>) {
        let waiters = {
            let mut slot = self.flight.lock().unwrap_or_else(PoisonError::into_inner);
            slot.take().unwrap_or_default()
        };
        self.delivered = true;
        deliver(waiters, answers);
    }
}

fn deliver(mut waiters: Vec<Levels>, answers: BTreeMap<u64, Reads>) {
    let last = waiters.pop();
    for done in waiters {
        done(answers.clone());
    }
    if let Some(done) = last {
        done(answers);
    }
}

impl Drop for FlightGuard {
    fn drop(&mut self) {
        if self.delivered {
            return;
        }
        let waiters = {
            let mut slot = self.flight.lock().unwrap_or_else(PoisonError::into_inner);
            slot.take().unwrap_or_default()
        };
        if waiters.is_empty() {
            return;
        }
        let fallback: BTreeMap<u64, Reads> =
            self.peers.iter().map(|&id| (id, Reads::Unknown)).collect();
        deliver(waiters, fallback);
    }
}

/// Joins an in-flight probe if one is running, returning `false`; otherwise
/// starts a new flight with `done` as its first waiter and returns `true`.
fn try_start(flight: &Flight, done: Levels) -> bool {
    let mut slot = flight.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(waiters) = slot.as_mut() {
        waiters.push(done);
        return false;
    }
    *slot = Some(vec![done]);
    true
}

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
    /// answered or did not in time. Concurrent callers share one in-flight
    /// probe.
    pub fn levels(&self, done: Levels) {
        if !try_start(&self.levels_flight, done) {
            return;
        }
        let (own, transport) = (self.id, self.transport.clone());
        let (peers, _, _) = &self.group;
        let peers = peers.clone();
        let peer_ids: Vec<u64> = peers.keys().copied().collect();
        let guard = FlightGuard::new(Arc::clone(&self.levels_flight), peer_ids);
        self.runtime.spawn(async move {
            let group = wire::group_id(&peers);
            let asked = peers.iter().map(|(member, address)| {
                let recipient = Recipient {
                    group,
                    member: *member,
                };
                reads(&transport, own, (address, recipient))
            });
            let answers: BTreeMap<u64, Reads> = futures_util::future::join_all(asked)
                .await
                .into_iter()
                .collect();
            guard.finish(answers);
        });
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::{Arc, mpsc};

    use super::{Flight, FlightGuard, Reads, try_start};

    #[test]
    fn dropping_unfinished_flight_delivers_unknown_for_all_peers()
    -> Result<(), Box<dyn std::error::Error>> {
        let flight: Flight = Arc::default();
        let (tx1, rx1) = mpsc::channel();
        let (tx2, rx2) = mpsc::channel();
        assert!(try_start(
            &flight,
            Box::new(move |answers| {
                let _sent = tx1.send(answers);
            }),
        ));
        assert!(!try_start(
            &flight,
            Box::new(move |answers| {
                let _sent = tx2.send(answers);
            }),
        ));

        let guard = FlightGuard::new(Arc::clone(&flight), vec![1, 2, 3]);
        drop(guard);

        let expected = BTreeMap::from([
            (1, Reads::Unknown),
            (2, Reads::Unknown),
            (3, Reads::Unknown),
        ]);
        assert_eq!(rx1.try_recv()?, expected);
        assert_eq!(rx2.try_recv()?, expected);

        // The flight slot is cleared so a new probe can start.
        assert!(try_start(&flight, Box::new(drop)));
        Ok(())
    }
}
