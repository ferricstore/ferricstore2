//! What stops the node. A node started as a child process stops when its
//! standard input closes (`--stop-with-stdin`): the process that started it
//! holds the other end, and the operating system closes it however that
//! process ends, a crash and `kill -9` included, so an embedded node never
//! outlives its application and holds its data directory. Off by default: a
//! node a service manager starts often has no standard input at all. A
//! service manager stops the node with `SIGTERM`, a terminal with `SIGINT`:
//! the node then tells its clients to go before it stops (ADR-033).

use std::io::{ErrorKind, Read};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use tokio::signal::unix::{Signal, SignalKind, signal};
use tokio::sync::Notify;

/// Why the node stops.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Stop {
    /// A lost round stopped it (fail-stop, ADR-018), for this reason.
    Lost(String),
    /// Its group's Raft core stopped by itself, for this reason (ADR-046):
    /// it takes no more part in its group.
    Failed(String),
    /// Its standard input closed, as it was told to stop then.
    InputClosed,
    /// It was sent this signal: `SIGTERM` or `SIGINT`.
    Signaled(&'static str),
}

/// What asked the node to stop: a stop signal, its standard input closing;
/// each request wakes the wait for one (`stopped`) at once.
#[derive(Debug, Default)]
pub struct Requests {
    signal: OnceLock<&'static str>,
    input_closed: AtomicBool,
    /// Holds one wake-up while no one waits, so none is missed.
    wake: Notify,
}

impl Requests {
    /// Keeps `name` when it is the first stop signal sent.
    pub fn signaled(&self, name: &'static str) {
        if self.signal.set(name).is_ok() {
            tracing::info!("{name}: the node stops");
            self.wake.notify_one();
        }
    }

    /// Standard input closed.
    pub fn input_closed(&self) {
        tracing::info!("standard input closed: the node stops");
        self.input_closed.store(true, Ordering::Release);
        self.wake.notify_one();
    }
}

/// Reads standard input to its end on a thread of its own, then tells
/// `requests` it closed; never does when that thread cannot start. The
/// thread is not joined: the process ends with it waiting.
pub fn watch_stdin(requests: &Arc<Requests>) {
    let requests = Arc::clone(requests);
    // A node that cannot watch keeps running, as one not told to.
    let _watching = std::thread::Builder::new()
        .name("wf-stdin".into())
        .spawn(move || {
            let mut stdin = std::io::stdin().lock();
            let mut buffer = [0_u8; 256];
            loop {
                match stdin.read(&mut buffer) {
                    Ok(0) => break,
                    Err(error) if error.kind() != ErrorKind::Interrupted => break,
                    Ok(_) | Err(_) => {}
                }
            }
            requests.input_closed();
        });
}

/// Tells `requests` the first stop signal the node is sent, `SIGTERM` or
/// `SIGINT`: from here on neither ends the process, which stops as it is
/// told. Called within a Tokio runtime with I/O on.
///
/// # Errors
/// The operating system refused a signal's handler.
pub fn watch_signals(requests: &Arc<Requests>) -> Result<(), String> {
    for (kind, name) in [
        (SignalKind::terminate(), "SIGTERM"),
        (SignalKind::interrupt(), "SIGINT"),
    ] {
        let signals = signal(kind).map_err(|error| format!("{name}: {error}"))?;
        tokio::spawn(keep(signals, name, Arc::clone(requests)));
    }
    Ok(())
}

/// Tells `requests` each `name` signal sent.
async fn keep(mut signals: Signal, name: &'static str, requests: Arc<Requests>) {
    while signals.recv().await.is_some() {
        requests.signaled(name);
    }
}

/// Waits for the node to stop: `itself` says why once it stopped by itself
/// (a lost round, a Raft core that stopped), checked every 200 ms as nothing
/// wakes the wait for it; `requests` once a signal came or standard input
/// closed, which ends the wait at once.
pub async fn stopped(itself: impl Fn() -> Option<Stop>, requests: Arc<Requests>) -> Stop {
    loop {
        if let Some(stop) = itself() {
            return stop;
        }
        if requests.input_closed.load(Ordering::Acquire) {
            return Stop::InputClosed;
        }
        if let Some(name) = requests.signal.get() {
            return Stop::Signaled(name);
        }
        let _woken = tokio::time::timeout(ITSELF_CHECK, requests.wake.notified()).await;
    }
}

/// How often the wait for a stop checks whether the node stopped by itself.
const ITSELF_CHECK: Duration = Duration::from_millis(200);

#[cfg(test)]
mod tests;
