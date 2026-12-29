//! What brings a Flow something near the end goes ahead one at a time
//! (ADR-057): one for each look while there is some room, and at the very
//! end only while nothing grows. A node whose Flows all wait for a signal
//! gives nothing back until one is taken, so none for good is no way out;
//! one that takes more than it gives back stops the next.

use std::sync::atomic::{AtomicU8, Ordering};
use std::time::{Duration, Instant};

use super::{Level, Resource};

/// How long until more than was noted is noted anew.
const AGAIN: Duration = Duration::from_secs(10);

/// Those that may go ahead now: one for each resource that is short and each
/// size, and a request needs one of every resource that asks it to wait.
#[derive(Default)]
pub(super) struct Ones(AtomicU8);

const fn bit(resource: Resource, large: bool) -> u8 {
    match (resource, large) {
        (Resource::Memory, false) => 0b0001,
        (Resource::Memory, true) => 0b0010,
        (Resource::Disk, false) => 0b0100,
        (Resource::Disk, true) => 0b1000,
        (Resource::Group, false) => 0b01_0000,
        (Resource::Group, true) => 0b10_0000,
    }
}

impl Ones {
    /// Lets one more go ahead as far as `resource` goes, or, unless it
    /// `lets`, none from now on.
    pub(super) fn give(&self, resource: Resource, large: bool, lets: bool) {
        let bit = bit(resource, large);
        if lets {
            self.0.fetch_or(bit, Ordering::Relaxed);
        } else {
            self.0.fetch_and(!bit, Ordering::Relaxed);
        }
    }

    /// Whether one may; it still may after.
    pub(super) fn waits(&self, resource: Resource, large: bool) -> bool {
        self.0.load(Ordering::Relaxed) & bit(resource, large) != 0
    }

    /// Whether one may; the next one may not.
    pub(super) fn take(&self, resource: Resource, large: bool) -> bool {
        let bit = bit(resource, large);
        self.0.fetch_and(!bit, Ordering::Relaxed) & bit != 0
    }
}

/// How much of a thing was used when it came near its end, and when that was
/// noted.
#[derive(Debug, Default)]
pub(super) struct Still(Option<(u64, Instant)>);

impl Still {
    /// Whether it is near its end and no more is `used` `now` than was noted.
    /// More is noted anew once a while, unless it is past `last`.
    fn at(&mut self, used: u64, last: u64, now: Instant) -> bool {
        let (noted, since) = *self.0.get_or_insert((used, now));
        if used <= noted {
            return used < last;
        }
        let again = used < last && now.saturating_duration_since(since) >= AGAIN;
        if again {
            self.0 = Some((used, now));
        }
        again
    }

    /// Which may go ahead at `level` with `used` bytes used, those not
    /// `large` and those that are.
    pub(super) fn lets(
        &mut self,
        level: Option<Level>,
        (used, last): (u64, u64),
        now: Instant,
    ) -> [bool; 2] {
        match level {
            Some(Level::Spent) => [true, self.at(used, last, now)],
            Some(Level::End) => [self.at(used, last, now); 2],
            other => {
                self.0 = None;
                [false, other == Some(Level::Slow)]
            }
        }
    }
}
