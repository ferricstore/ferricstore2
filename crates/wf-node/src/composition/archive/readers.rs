//! The threads that read the archive for clients (ADR-068, decision 18). The
//! store may take seconds, so no thread that serves anything else waits for it.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use wf_application::commands::queue::ServiceError;

use crate::supervision;

/// How many read at a time.
const THREADS: usize = 4;
/// How many wait for one of them; the next is told to come back.
const WAITING: usize = 64;

/// How long one waits. Whoever asked gave up by then, or soon will.
const LONGEST: Duration = Duration::from_secs(10);

#[cfg(test)]
mod tests;

/// One question; it is told when it may not be asked.
pub(super) type Question = Box<dyn FnOnce(Result<(), ServiceError>) + Send>;

/// A question and when it came.
type Waiting = (Instant, Question);

/// The way to the threads.
pub(super) struct Readers {
    questions: Mutex<Option<SyncSender<Waiting>>>,
    /// Whether the node stops.
    stopping: Arc<AtomicBool>,
}

/// Asks one question after the other until there will be no more. Those that
/// wait when the node stops are told so.
fn run(questions: &Mutex<Receiver<Waiting>>, stopping: &AtomicBool) {
    loop {
        let next = questions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .recv();
        let Ok((came, question)) = next else {
            return;
        };
        question(if stopping.load(Ordering::Acquire) {
            Err(ServiceError::Unavailable)
        } else if came.elapsed() >= LONGEST {
            Err(ServiceError::Busy)
        } else {
            Ok(())
        });
    }
}

impl Readers {
    /// Starts the threads; `None` when one does not start.
    pub(super) fn start() -> Option<(Self, Vec<JoinHandle<()>>)> {
        let (sender, questions) = mpsc::sync_channel(WAITING);
        let questions = Arc::new(Mutex::new(questions));
        let stopping = Arc::new(AtomicBool::new(false));
        let threads = (0..THREADS).map(|number| {
            let (questions, stopping) = (Arc::clone(&questions), Arc::clone(&stopping));
            supervision::spawn(format!("wf-archive-read-{number}"), move || {
                run(&questions, &stopping);
            })
        });
        let threads = threads.collect::<Option<_>>()?;
        let readers = Self {
            questions: Mutex::new(Some(sender)),
            stopping,
        };
        Some((readers, threads))
    }

    fn questions(&self) -> MutexGuard<'_, Option<SyncSender<Waiting>>> {
        self.questions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether the node stops, for whoever works for the archive.
    pub(super) const fn stopping(&self) -> &Arc<AtomicBool> {
        &self.stopping
    }

    pub(super) fn stops(&self) -> bool {
        self.stopping.load(Ordering::Acquire)
    }

    /// Has a thread ask `question` once one is free.
    pub(super) fn hand(&self, question: Question) {
        let waiting = (Instant::now(), question);
        let sent = match &*self.questions() {
            Some(questions) => questions.try_send(waiting),
            None => Err(TrySendError::Disconnected(waiting)),
        };
        match sent {
            Ok(()) => {}
            Err(TrySendError::Full((_, question))) => question(Err(ServiceError::Busy)),
            Err(TrySendError::Disconnected((_, question))) => {
                question(Err(ServiceError::Unavailable));
            }
        }
    }

    /// Takes no more questions, and lets the threads end once those that wait
    /// were told.
    pub(super) fn close(&self) {
        self.stopping.store(true, Ordering::Release);
        *self.questions() = None;
    }
}
