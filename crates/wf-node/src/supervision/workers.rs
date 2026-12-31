//! The workers that live, by pool, in the memory of the node that leads
//! (ADR-067). Nothing of it is logged: a node that starts to lead has heard of
//! nobody, and says so until every worker of before had time to come back.
//!
//! A heartbeat takes this one lock, on the thread that read the request, and
//! no shard. What it does under it is bounded by the partitions it names.

mod listed;
mod pool;

use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use wf_application::commands::flow::Term;
use wf_application::commands::flow::workers::{Command, assigned, listed as answer};
use wf_application::commands::queue::ServiceError;

use listed::Listed;

/// When something happens: by a clock that does not jump, for how long workers
/// live, and by the wall's, for numbers that grow over members (`epoch`).
#[derive(Clone, Copy, Debug, Default)]
struct Moment {
    steady_ms: u64,
    wall_ms: u64,
}

/// Who lives in each pool of a node.
pub(crate) struct Workers {
    listed: Mutex<Listed>,
    opened: Instant,
}

fn ms(length: std::time::Duration) -> u64 {
    u64::try_from(length.as_millis()).unwrap_or(u64::MAX)
}

impl Workers {
    /// Nobody, for a node that opens now.
    pub(crate) fn new() -> Self {
        Self {
            listed: Mutex::new(Listed::since(0)),
            opened: Instant::now(),
        }
    }

    fn now(&self) -> Moment {
        let wall = SystemTime::now().duration_since(UNIX_EPOCH);
        Moment {
            steady_ms: ms(self.opened.elapsed()),
            wall_ms: wall.map_or(0, ms),
        }
    }

    fn listed(&self) -> MutexGuard<'_, Listed> {
        self.listed.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Lets the node begin to lead by `begin`, which says whether it does. It
    /// has heard of nobody then: a heartbeat is let through once it leads, and
    /// waits here until the list is empty.
    pub(crate) fn lead(&self, begin: impl FnOnce() -> bool) -> bool {
        let mut listed = self.listed();
        let leads = begin();
        if leads {
            *listed = Listed::since(self.now().steady_ms);
        }
        leads
    }

    /// Lets the node stop to lead by `end`, which says whether it led. It keeps
    /// none of those it heard of then, and is done before it can lead again.
    pub(crate) fn follow(&self, end: impl FnOnce() -> bool) -> bool {
        let mut listed = self.listed();
        let led = end();
        if led {
            *listed = Listed::since(self.now().steady_ms);
        }
        led
    }

    /// Answers one command.
    ///
    /// # Errors
    /// A worker more than the node keeps.
    pub(crate) fn run(&self, command: &Command) -> Result<Term, ServiceError> {
        // Read under the lock, so that time does not go back between two.
        let mut listed = self.listed();
        let at = self.now();
        match command {
            Command::Heartbeat(beat) => listed
                .beat(beat, at)
                .map(|(told, partitions)| assigned(told, partitions)),
            Command::Leave(leave) => {
                listed.leave(leave, at);
                Ok(Term::text("OK"))
            }
            Command::List(list) => {
                let (told, workers) = listed.list(list, at);
                Ok(answer(told, workers))
            }
        }
    }
}
