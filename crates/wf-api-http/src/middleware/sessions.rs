//! Signed-in sessions kept between requests (ADR-038). A sign-in checks a
//! PBKDF2 hash (ADR-030), which a connection pays once and a request would
//! pay every time, so a session is kept by a tag of its credentials: their
//! HMAC-SHA256 under a key made at start, never the credentials. It is
//! given for a fixed time from its sign-in, and at most a fixed count are
//! kept; past it the one closest to its end goes.
//!
//! Requests that arrive together with the same credentials share one
//! sign-in: the first leads it and the rest wait for its outcome, so a
//! burst costs one hash and counts as one attempt. A client address has
//! only so many sign-ins under way: a check outlasts a client that hangs
//! up, so without that one client could queue any number of them.

#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use ring::hmac;
use tokio::sync::oneshot;
use wf_application::authorization::Session;

/// The name credentials are kept by.
pub(crate) type Tag = [u8; 32];

/// Why a sign-in gave no session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refused {
    /// No active user has that password.
    Unauthenticated,
    /// Too many attempts: the milliseconds to wait.
    RateLimited(u64),
    /// The node cannot check a password now.
    Unavailable,
}

/// A sign-in's outcome.
pub(crate) type Outcome = Result<Session, Refused>;

/// How long a session is kept, and how many are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Keep {
    /// The time from its sign-in.
    pub ttl: Duration,
    /// The count; past it the one closest to its end goes.
    pub max_entries: usize,
}

struct Kept {
    session: Session,
    until: Instant,
}

#[derive(Default)]
struct State {
    kept: HashMap<Tag, Kept>,
    /// The sign-ins under way, and who waits for each.
    flights: HashMap<Tag, Vec<oneshot::Sender<Outcome>>>,
    /// How many of them each client address led.
    under_way: HashMap<IpAddr, usize>,
}

impl State {
    /// Keeps `session` for `tag` from `now`. At the count, ended sessions
    /// go first, then the one closest to its end.
    fn keep(&mut self, tag: Tag, session: &Session, now: Instant, keep: Keep) {
        let Some(until) = now.checked_add(keep.ttl) else {
            return;
        };
        if !self.kept.contains_key(&tag) && self.kept.len() >= keep.max_entries {
            self.kept.retain(|_, kept| now < kept.until);
        }
        if !self.kept.contains_key(&tag) && self.kept.len() >= keep.max_entries {
            let soonest = self.kept.iter().min_by_key(|(_, kept)| kept.until);
            if let Some(tag) = soonest.map(|(tag, _)| *tag) {
                self.kept.remove(&tag);
            }
        }
        let session = session.clone();
        self.kept.insert(tag, Kept { session, until });
    }
}

/// The kept sessions and the sign-ins under way.
pub(crate) struct Sessions {
    key: hmac::Key,
    keep: Option<Keep>,
    state: Mutex<State>,
}

impl Sessions {
    /// Keeps sessions as `keep` says; none without it.
    ///
    /// # Errors
    /// The system gave no random key.
    pub(crate) fn new(keep: Option<Keep>) -> Result<Self, String> {
        let key = hmac::Key::generate(hmac::HMAC_SHA256, &ring::rand::SystemRandom::new())
            .map_err(|_| "the system gave no random key for the HTTP sessions".to_owned())?;
        Ok(Self {
            key,
            keep: keep.filter(|keep| keep.max_entries > 0 && !keep.ttl.is_zero()),
            state: Mutex::new(State::default()),
        })
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The tag of `user` and `password`; where one ends and the other
    /// starts is part of it.
    pub(crate) fn tag(&self, user: &[u8], password: &[u8]) -> Tag {
        let mut context = hmac::Context::with_key(&self.key);
        let length = u64::try_from(user.len()).unwrap_or(u64::MAX);
        context.update(&length.to_be_bytes());
        context.update(user);
        context.update(password);
        let mut tag = [0_u8; 32];
        // HMAC-SHA256 gives 32 bytes.
        for (byte, signed) in tag.iter_mut().zip(context.sign().as_ref()) {
            *byte = *signed;
        }
        tag
    }

    /// The session kept for `tag`, until its time ends and while `holds`
    /// says it still does; `holds` may bring it up to date in place. One
    /// that ended or no longer holds is dropped.
    pub(crate) fn kept(
        &self,
        tag: &Tag,
        now: Instant,
        holds: impl FnOnce(&mut Session) -> bool,
    ) -> Option<Session> {
        let mut state = self.state();
        let kept = state.kept.get_mut(tag)?;
        if now < kept.until && holds(&mut kept.session) {
            return Some(kept.session.clone());
        }
        state.kept.remove(tag);
        None
    }

    /// Joins the sign-in for `tag`: where its outcome comes, and whether
    /// the caller leads it and must [`Self::land`] it.
    pub(crate) fn join(&self, tag: Tag) -> (oneshot::Receiver<Outcome>, bool) {
        let (sender, receiver) = oneshot::channel();
        let mut state = self.state();
        let waiting = state.flights.entry(tag).or_default();
        let leads = waiting.is_empty();
        waiting.push(sender);
        (receiver, leads)
    }

    /// Takes a place for one more sign-in led from `peer`; `false` when
    /// it has `most` under way. A place taken is given back with
    /// [`Self::end`].
    pub(crate) fn begin(&self, peer: IpAddr, most: usize) -> bool {
        let mut state = self.state();
        let under_way = state.under_way.get(&peer).copied().unwrap_or(0);
        if under_way >= most {
            return false;
        }
        state.under_way.insert(peer, under_way.saturating_add(1));
        true
    }

    /// Gives back a place [`Self::begin`] took for `peer`.
    pub(crate) fn end(&self, peer: IpAddr) {
        let mut state = self.state();
        match state.under_way.get(&peer).copied() {
            Some(under_way) if under_way > 1 => {
                state.under_way.insert(peer, under_way.saturating_sub(1));
            }
            _ => {
                state.under_way.remove(&peer);
            }
        }
    }

    /// Ends the sign-in for `tag` with `outcome`, kept from `now` when it
    /// is a session, and tells everyone who joined it.
    pub(crate) fn land(&self, tag: &Tag, outcome: &Outcome, now: Instant) {
        let waiting = {
            let mut state = self.state();
            if let (Ok(session), Some(keep)) = (outcome, self.keep) {
                state.keep(*tag, session, now, keep);
            }
            state.flights.remove(tag).unwrap_or_default()
        };
        for waiter in waiting {
            // A request that went away waits no more.
            let _sent = waiter.send(outcome.clone());
        }
    }

    /// How many sessions are kept.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.state().kept.len()
    }
}
