//! Signed-in sessions kept between requests (ADR-038). A sign-in checks a
//! PBKDF2 hash (ADR-030), which a connection pays once and a request would
//! pay every time, so a session is kept by a tag of its credentials: their
//! HMAC-SHA256 under a key made at start, never the credentials. It is
//! given for a fixed time from its sign-in, and at most a fixed count are
//! kept; past it the one closest to its end goes.
//!
//! Kept sessions are sharded across [`SHARDS`] read-write locks so cache hits
//! with an unchanged user catalog generation take only a shared read lock.
//! Requests that arrive together from the same client address with the same
//! credentials share one sign-in: the first leads it and the rest wait for
//! its outcome, so a burst costs one hash and counts as one attempt without
//! letting one address poison another's flight. A client address has only so
//! many sign-ins under way: a check outlasts a client that hangs up, so
//! without that one client could queue any number of them.

#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::{Duration, Instant};

use ring::hmac;
use tokio::sync::oneshot;
use wf_application::authorization::Session;

/// Number of cache shards for kept sessions.
const SHARDS: usize = 16;

/// The name credentials are kept by.
pub(crate) type Tag = [u8; 32];

/// In-flight sign-in deduplication key: scoped per client address so a
/// locked-out or saturated address never poisons another address's sign-in.
type FlightKey = (IpAddr, Tag);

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
    /// User catalog generation at which this non-expiring session was last
    /// verified current, or `None` when every hit must re-check `holds`.
    auth_gen: Option<u64>,
}

type Shard = RwLock<HashMap<Tag, Kept>>;

#[derive(Default)]
struct InFlight {
    /// The sign-ins under way, and who waits for each.
    flights: HashMap<FlightKey, Vec<oneshot::Sender<Outcome>>>,
    /// How many of them each client address led.
    under_way: HashMap<IpAddr, usize>,
}

fn shard_index(tag: &Tag) -> usize {
    let [first, ..] = *tag;
    usize::from(first & 0x0f)
}

fn read_shard(shard: &Shard) -> RwLockReadGuard<'_, HashMap<Tag, Kept>> {
    shard.read().unwrap_or_else(PoisonError::into_inner)
}

fn write_shard(shard: &Shard) -> RwLockWriteGuard<'_, HashMap<Tag, Kept>> {
    shard.write().unwrap_or_else(PoisonError::into_inner)
}

fn cacheable_gen(before: Option<u64>, after: Option<u64>, session: &Session) -> Option<u64> {
    match (before, after) {
        (Some(a), Some(b)) if a == b && session.expires_at_ms().is_none() => Some(a),
        _ => None,
    }
}

/// The kept sessions and the sign-ins under way.
pub(crate) struct Sessions {
    key: hmac::Key,
    keep: Option<Keep>,
    shards: [Shard; SHARDS],
    count: AtomicUsize,
    /// Serializes cache-miss insertions and evictions without blocking readers.
    insert_lock: Mutex<()>,
    in_flight: Mutex<InFlight>,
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
            shards: std::array::from_fn(|_| RwLock::new(HashMap::new())),
            count: AtomicUsize::new(0),
            insert_lock: Mutex::new(()),
            in_flight: Mutex::new(InFlight::default()),
        })
    }

    fn in_flight(&self) -> MutexGuard<'_, InFlight> {
        self.in_flight
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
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
    /// says it still does; `holds` may bring it up to date in place.
    ///
    /// When `auth_gen()` returns an unchanged generation for a non-expiring
    /// session, the lookup takes only a shared read lock on the entry's shard
    /// and skips calling `holds`.
    pub(crate) fn kept_checked(
        &self,
        tag: &Tag,
        now: Instant,
        auth_gen: impl Fn() -> Option<u64>,
        holds: impl FnOnce(&mut Session) -> bool,
    ) -> Option<Session> {
        let gen_before = auth_gen();
        let shard = self.shards.get(shard_index(tag))?;
        {
            let map = read_shard(shard);
            let kept = map.get(tag)?;
            if now < kept.until
                && kept.session.expires_at_ms().is_none()
                && gen_before.is_some()
                && kept.auth_gen == gen_before
            {
                return Some(kept.session.clone());
            }
        }
        let mut map = write_shard(shard);
        let kept = map.get_mut(tag)?;
        if now < kept.until && holds(&mut kept.session) {
            kept.auth_gen = cacheable_gen(gen_before, auth_gen(), &kept.session);
            return Some(kept.session.clone());
        }
        if map.remove(tag).is_some() {
            self.count.fetch_sub(1, Ordering::AcqRel);
        }
        None
    }

    /// Test helper: looks up `tag` without generation caching.
    #[cfg(test)]
    pub(crate) fn kept(
        &self,
        tag: &Tag,
        now: Instant,
        holds: impl FnOnce(&mut Session) -> bool,
    ) -> Option<Session> {
        self.kept_checked(tag, now, || None, holds)
    }

    /// Joins the sign-in for `(peer, tag)`: where its outcome comes, and
    /// whether the caller leads it and must [`Self::land`] it.
    pub(crate) fn join(&self, peer: IpAddr, tag: Tag) -> (oneshot::Receiver<Outcome>, bool) {
        let (sender, receiver) = oneshot::channel();
        let mut state = self.in_flight();
        let waiting = state.flights.entry((peer, tag)).or_default();
        let leads = waiting.is_empty();
        waiting.push(sender);
        (receiver, leads)
    }

    /// Takes a place for one more sign-in led from `peer`; `false` when
    /// it has `most` under way. A place taken is given back with
    /// [`Self::end`].
    pub(crate) fn begin(&self, peer: IpAddr, most: usize) -> bool {
        let mut state = self.in_flight();
        let under_way = state.under_way.get(&peer).copied().unwrap_or(0);
        if under_way >= most {
            return false;
        }
        state.under_way.insert(peer, under_way.saturating_add(1));
        true
    }

    /// Gives back a place [`Self::begin`] took for `peer`.
    pub(crate) fn end(&self, peer: IpAddr) {
        let mut state = self.in_flight();
        match state.under_way.get(&peer).copied() {
            Some(under_way) if under_way > 1 => {
                state.under_way.insert(peer, under_way.saturating_sub(1));
            }
            _ => {
                state.under_way.remove(&peer);
            }
        }
    }

    fn prune_expired(&self, now: Instant) {
        for shard in &self.shards {
            let mut map = write_shard(shard);
            let before = map.len();
            map.retain(|_, kept| now < kept.until);
            let removed = before.saturating_sub(map.len());
            if removed > 0 {
                self.count.fetch_sub(removed, Ordering::AcqRel);
            }
        }
    }

    fn evict_soonest(&self) {
        let mut soonest: Option<(usize, Tag, Instant)> = None;
        for (idx, shard) in self.shards.iter().enumerate() {
            let map = read_shard(shard);
            if let Some((&tag, kept)) = map.iter().min_by_key(|(_, kept)| kept.until)
                && soonest.is_none_or(|(_, _, best)| kept.until < best)
            {
                soonest = Some((idx, tag, kept.until));
            }
        }
        if let Some((idx, tag, _)) = soonest
            && let Some(shard) = self.shards.get(idx)
            && write_shard(shard).remove(&tag).is_some()
        {
            self.count.fetch_sub(1, Ordering::AcqRel);
        }
    }

    /// Keeps `session` for `tag` from `now`. At the count, ended sessions
    /// go first, then the one closest to its end.
    fn keep(&self, tag: Tag, session: &Session, auth_gen: Option<u64>, now: Instant, keep: Keep) {
        let Some(until) = now.checked_add(keep.ttl) else {
            return;
        };
        let _guard = self
            .insert_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let Some(shard) = self.shards.get(shard_index(&tag)) else {
            return;
        };
        let entry = Kept {
            session: session.clone(),
            until,
            auth_gen,
        };
        {
            let mut map = write_shard(shard);
            if let Some(existing) = map.get_mut(&tag) {
                *existing = entry;
                return;
            }
            if self.count.load(Ordering::Acquire) < keep.max_entries {
                map.insert(tag, entry);
                self.count.fetch_add(1, Ordering::AcqRel);
                return;
            }
        }
        self.prune_expired(now);
        if self.count.load(Ordering::Acquire) >= keep.max_entries {
            self.evict_soonest();
        }
        let mut map = write_shard(shard);
        if map.insert(tag, entry).is_none() {
            self.count.fetch_add(1, Ordering::AcqRel);
        }
    }

    /// Ends the sign-in for `(peer, tag)` with `outcome`, kept from `now`
    /// when it is a session, and tells everyone who joined it.
    pub(crate) fn land(
        &self,
        peer: IpAddr,
        tag: &Tag,
        outcome: &Outcome,
        auth_gen: Option<u64>,
        now: Instant,
    ) {
        if let (Ok(session), Some(keep)) = (outcome, self.keep) {
            self.keep(*tag, session, auth_gen, now, keep);
        }
        let waiting = self
            .in_flight()
            .flights
            .remove(&(peer, *tag))
            .unwrap_or_default();
        for waiter in waiting {
            // A request that went away waits no more.
            let _sent = waiter.send(outcome.clone());
        }
    }

    /// How many sessions are kept.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.count.load(Ordering::Acquire)
    }
}
