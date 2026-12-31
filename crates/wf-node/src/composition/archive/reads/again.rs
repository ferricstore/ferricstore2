//! A look into the packs there are, once more when one of them was written again
//! or given up meanwhile (ADR-068, decision 16): what is not in the store then is
//! no pack that was deleted there.

use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::{Duration, Instant};

use wf_application::commands::queue::ServiceError;

use super::{LONGEST, Named, Search};

/// How soon the node's stop ends a wait.
const LOOK: Duration = Duration::from_millis(50);

impl Search<'_> {
    /// What `look` finds in `packs`, all of which were stored when it was done or
    /// had what was missed.
    pub(super) fn current<T>(
        &self,
        packs: impl Fn() -> Vec<Named>,
        look: impl Fn(&[Named]) -> Result<T, ServiceError>,
    ) -> Result<T, ServiceError> {
        loop {
            let packs = packs();
            self.missed.set(false);
            let found = look(&packs)?;
            if !self.missed.get() || !self.changed(&packs)? {
                return Ok(found);
            }
            if self.began.elapsed() >= LONGEST {
                return Err(ServiceError::Busy);
            }
        }
    }

    /// Waits until every pack that the group stored before now is shown.
    ///
    /// # Errors
    /// This member cannot know that: it is cut off from the others.
    pub(super) fn settle(&self) -> Result<(), ServiceError> {
        let (sender, answers) = mpsc::channel();
        let done = Box::new(move |ready| {
            // Nobody waits any more when the node stops.
            let _told = sender.send(ready);
        });
        (self.shown)(done);
        let (asked, most) = (Instant::now(), self.patience());
        loop {
            match answers.recv_timeout(LOOK) {
                Ok(ready) => return ready.map(|_retention| ()),
                Err(RecvTimeoutError::Timeout)
                    if asked.elapsed() < most && !self.archive.readers.stops() => {}
                Err(_) => return Err(ServiceError::Unavailable),
            }
        }
    }

    /// Whether one of `packs` is not stored under this name any more, by all that
    /// was committed until now.
    fn changed(&self, packs: &[Named]) -> Result<bool, ServiceError> {
        self.settle()?;
        let stored = |(name, _): &Named| self.packs.is_stored(name);
        Ok(!packs.iter().all(stored))
    }
}
