//! Who may try to sign in (ADR-030), for every transport: sign-in attempts
//! by client address and user, as Elixir's `AuthRateLimiter` counts them
//! (ten a minute, a success clearing them; the caller gives the time), and
//! protected mode.

use std::collections::HashMap;
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::net::IpAddr;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

#[cfg(test)]
mod tests;

/// Attempts a client address may make for one user in a window.
pub const MAX_ATTEMPTS: u32 = 10;
/// The window attempts count in.
pub const WINDOW: Duration = Duration::from_secs(60);
/// Addresses and users kept. At it, ended windows are forgotten, and then
/// the older half of the ones still running.
const MAX_ENTRIES: usize = 10_000;

/// What protected mode tells a client it turns away, in Elixir's words.
pub const PROTECTED: &str = "DENIED FerricStore is running in protected mode because \
     protected mode is enabled and no password is configured for the default user. Connections \
     are only accepted from localhost.";

/// Whether protected mode turns `peer` away: it is on, the client is on
/// another host, and no enabled user has a password (`auth_required` as
/// the connection opened; Elixir's `check_protected_mode`).
#[must_use]
pub fn protected_refuses(protected: bool, peer: IpAddr, auth_required: bool) -> bool {
    protected && !peer.to_canonical().is_loopback() && !auth_required
}

/// One counted attempt: the client address, and its user as the limiter
/// keeps it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Attempt {
    peer: IpAddr,
    user: u64,
}

/// The attempts' windows by client address and user: each a count and
/// when it began.
#[derive(Debug, Default)]
struct Attempts {
    by_peer: HashMap<IpAddr, HashMap<u64, (u32, Instant)>>,
    entries: usize,
}

impl Attempts {
    fn count(&mut self) {
        self.entries = self.by_peer.values().map(HashMap::len).sum();
    }

    fn prune(&mut self, now: Instant) {
        self.by_peer.retain(|_, by_user| {
            by_user.retain(|_, (_, since)| now.saturating_duration_since(*since) < WINDOW);
            !by_user.is_empty()
        });
        self.count();
    }

    /// Forgets the older half of the windows. More began within one
    /// window than are kept, so the oldest make room: what is kept stays
    /// bounded whatever is sent.
    fn forget_oldest(&mut self) {
        let mut began: Vec<(Instant, IpAddr, u64)> = self
            .by_peer
            .iter()
            .flat_map(|(peer, by_user)| {
                by_user
                    .iter()
                    .map(|(user, (_, since))| (*since, *peer, *user))
            })
            .collect();
        let half = began.len() / 2;
        if half == 0 {
            return;
        }
        began.select_nth_unstable_by_key(half, |(since, _, _)| *since);
        for (_, peer, user) in began.iter().take(half) {
            self.forget(*peer, *user);
        }
        self.count();
    }

    /// Forgets the window of `peer` and `user`; whether there was one.
    fn forget(&mut self, peer: IpAddr, user: u64) -> bool {
        let Some(by_user) = self.by_peer.get_mut(&peer) else {
            return false;
        };
        let forgot = by_user.remove(&user).is_some();
        if by_user.is_empty() {
            self.by_peer.remove(&peer);
        }
        forgot
    }
}

/// Authentication attempts by client address and user. A user is kept by
/// a digest of its name under a key made with the limiter, never the
/// name: what a client makes the limiter hold does not grow with what it
/// sends, and at most 10,000 windows are kept.
#[derive(Debug, Default)]
pub struct Limiter {
    keyed: RandomState,
    attempts: Mutex<Attempts>,
}

impl Limiter {
    fn attempts(&self) -> MutexGuard<'_, Attempts> {
        self.attempts.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Milliseconds `peer` must wait before trying `user` again at `now`, or
    /// `None` when it is not currently locked out. Does not count an attempt.
    #[must_use]
    pub fn blocked_ms(&self, peer: IpAddr, user: &[u8], now: Instant) -> Option<u64> {
        let key = self.keyed.hash_one(user);
        let attempts = self.attempts();
        let (count, since) = attempts
            .by_peer
            .get(&peer)
            .and_then(|by_user| by_user.get(&key))?;
        if *count < MAX_ATTEMPTS {
            return None;
        }
        let elapsed = now.saturating_duration_since(*since);
        if elapsed >= WINDOW {
            return None;
        }
        let left = WINDOW.saturating_sub(elapsed);
        Some(u64::try_from(left.as_millis()).unwrap_or(u64::MAX))
    }

    /// Counts an attempt made at `now`.
    ///
    /// # Errors
    /// The milliseconds to wait when there were too many.
    pub fn permit(&self, peer: IpAddr, user: &[u8], now: Instant) -> Result<Attempt, u64> {
        let attempt = Attempt {
            peer,
            user: self.keyed.hash_one(user),
        };
        let mut attempts = self.attempts();
        if attempts.entries >= MAX_ENTRIES {
            attempts.prune(now);
        }
        let window = attempts
            .by_peer
            .get_mut(&peer)
            .and_then(|by_user| by_user.get_mut(&attempt.user));
        if let Some((count, since)) = window {
            if now.saturating_duration_since(*since) >= WINDOW {
                (*count, *since) = (0, now);
            }
            if *count >= MAX_ATTEMPTS {
                let left = WINDOW.saturating_sub(now.saturating_duration_since(*since));
                return Err(u64::try_from(left.as_millis()).unwrap_or(u64::MAX));
            }
            *count = count.saturating_add(1);
            return Ok(attempt);
        }
        if attempts.entries >= MAX_ENTRIES {
            attempts.forget_oldest();
        }
        let by_user = attempts.by_peer.entry(peer).or_default();
        by_user.insert(attempt.user, (1, now));
        attempts.entries = attempts.entries.saturating_add(1);
        Ok(attempt)
    }

    /// The bytes of what users sent that the limiter holds.
    #[cfg(test)]
    fn held_bytes(&self) -> usize {
        self.attempts()
            .entries
            .saturating_mul(std::mem::size_of::<u64>())
    }

    /// Takes `attempt` back: the node could not check it, so it told its
    /// client nothing and is not counted.
    pub fn undo(&self, attempt: Attempt) {
        let mut attempts = self.attempts();
        let window = attempts
            .by_peer
            .get_mut(&attempt.peer)
            .and_then(|by_user| by_user.get_mut(&attempt.user));
        let Some((count, _)) = window else {
            return;
        };
        *count = count.saturating_sub(1);
        if *count == 0 && attempts.forget(attempt.peer, attempt.user) {
            attempts.entries = attempts.entries.saturating_sub(1);
        }
    }

    /// Clears the attempts of the client address and user of `attempt`,
    /// which succeeded.
    pub fn success(&self, attempt: Attempt) {
        let mut attempts = self.attempts();
        if attempts.forget(attempt.peer, attempt.user) {
            attempts.entries = attempts.entries.saturating_sub(1);
        }
    }
}

#[cfg(test)]
mod blocked_tests {
    use std::net::IpAddr;
    use std::time::{Duration, Instant};

    use super::{Limiter, MAX_ATTEMPTS, WINDOW};

    #[test]
    fn blocked_ms_reports_lockout_without_counting_attempts()
    -> Result<(), Box<dyn std::error::Error>> {
        let limiter = Limiter::default();
        let start = Instant::now();
        let peer_a: IpAddr = "10.0.0.1".parse()?;
        let peer_b: IpAddr = "10.0.0.2".parse()?;

        assert_eq!(limiter.blocked_ms(peer_a, b"alice", start), None);
        for _ in 0..MAX_ATTEMPTS.saturating_sub(1) {
            assert!(limiter.permit(peer_a, b"alice", start).is_ok());
            assert_eq!(limiter.blocked_ms(peer_a, b"alice", start), None);
        }
        // Calling blocked_ms repeatedly must not consume the last remaining attempt.
        for _ in 0..5 {
            assert_eq!(limiter.blocked_ms(peer_a, b"alice", start), None);
        }
        assert!(limiter.permit(peer_a, b"alice", start).is_ok());

        // Now locked out for (peer_a, alice) only.
        assert_eq!(
            limiter.blocked_ms(peer_a, b"alice", start + Duration::from_secs(15)),
            Some(45_000)
        );
        assert_eq!(limiter.blocked_ms(peer_b, b"alice", start), None);
        assert_eq!(limiter.blocked_ms(peer_a, b"bob", start), None);
        assert_eq!(limiter.blocked_ms(peer_a, b"alice", start + WINDOW), None);
        Ok(())
    }
}
