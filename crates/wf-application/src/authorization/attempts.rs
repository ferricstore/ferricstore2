//! Who may try to sign in (ADR-030), for every transport: sign-in attempts
//! by client address and user, as Elixir's `AuthRateLimiter` counts them
//! (ten a minute, a success clearing them; the caller gives the time), and
//! protected mode.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

#[cfg(test)]
mod tests;

/// Attempts a client address may make for one user in a window.
pub const MAX_ATTEMPTS: u32 = 10;
/// The window attempts count in.
pub const WINDOW: Duration = Duration::from_secs(60);
/// Addresses and users kept; past it, ended windows are forgotten.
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

/// Attempts grouped by client address and username so lookups and clears
/// borrow `&[u8]` without allocating `Vec<u8>`.
#[derive(Debug, Default)]
struct Attempts {
    by_peer: HashMap<IpAddr, HashMap<Vec<u8>, (u32, Instant)>>,
    entries: usize,
}

impl Attempts {
    fn prune(&mut self, now: Instant) {
        self.by_peer.retain(|_, by_user| {
            by_user.retain(|_, (_, since)| now.saturating_duration_since(*since) < WINDOW);
            !by_user.is_empty()
        });
        self.entries = self.by_peer.values().map(HashMap::len).sum();
    }
}

/// Authentication attempts by client address and user.
#[derive(Debug, Default)]
pub struct Limiter {
    attempts: Mutex<Attempts>,
}

impl Limiter {
    /// Counts an attempt made at `now`.
    ///
    /// # Errors
    /// The milliseconds to wait when there were too many.
    pub fn permit(&self, peer: IpAddr, user: &[u8], now: Instant) -> Result<(), u64> {
        let mut attempts = self.attempts.lock().unwrap_or_else(PoisonError::into_inner);
        if attempts.entries >= MAX_ENTRIES {
            attempts.prune(now);
        }
        let by_user = attempts.by_peer.entry(peer).or_default();
        if let Some((count, since)) = by_user.get_mut(user) {
            if now.saturating_duration_since(*since) >= WINDOW {
                (*count, *since) = (0, now);
            }
            if *count >= MAX_ATTEMPTS {
                let left = WINDOW.saturating_sub(now.saturating_duration_since(*since));
                return Err(u64::try_from(left.as_millis()).unwrap_or(u64::MAX));
            }
            *count = count.saturating_add(1);
            return Ok(());
        }
        by_user.insert(user.to_vec(), (1, now));
        attempts.entries = attempts.entries.saturating_add(1);
        Ok(())
    }

    /// Clears the attempts of a client address and user that succeeded.
    pub fn success(&self, peer: IpAddr, user: &[u8]) {
        let mut guard = self.attempts.lock().unwrap_or_else(PoisonError::into_inner);
        let attempts = &mut *guard;
        let empty = if let Some(by_user) = attempts.by_peer.get_mut(&peer) {
            if by_user.remove(user).is_some() {
                attempts.entries = attempts.entries.saturating_sub(1);
            }
            by_user.is_empty()
        } else {
            false
        };
        if empty {
            attempts.by_peer.remove(&peer);
        }
    }
}
