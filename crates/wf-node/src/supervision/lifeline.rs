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

/// Why the node stops.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Stop {
    /// A lost round stopped it (fail-stop, ADR-018), for this reason.
    Lost(String),
    /// Its standard input closed, as it was told to stop then.
    InputClosed,
    /// It was sent this signal: `SIGTERM` or `SIGINT`.
    Signaled(&'static str),
}

/// Whether standard input has closed, set by a thread reading it to its
/// end; never set when that thread cannot start. The thread is not joined:
/// the process ends with it waiting.
#[must_use]
pub fn watch_stdin() -> Arc<AtomicBool> {
    let closed = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&closed);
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
            tracing::info!("standard input closed: the node stops");
            flag.store(true, Ordering::Release);
        });
    closed
}

/// The first stop signal the node is sent, `SIGTERM` or `SIGINT`, once it
/// is: from here on neither ends the process, which stops as it is told.
/// Called within a Tokio runtime with I/O on.
///
/// # Errors
/// The operating system refused a signal's handler.
pub fn watch_signals() -> Result<Arc<OnceLock<&'static str>>, String> {
    let sent = Arc::new(OnceLock::new());
    for (kind, name) in [
        (SignalKind::terminate(), "SIGTERM"),
        (SignalKind::interrupt(), "SIGINT"),
    ] {
        let signals = signal(kind).map_err(|error| format!("{name}: {error}"))?;
        tokio::spawn(keep_first(signals, name, Arc::clone(&sent)));
    }
    Ok(sent)
}

/// Keeps `name` in `first` when it is the first stop signal sent.
async fn keep_first(mut signals: Signal, name: &'static str, first: Arc<OnceLock<&'static str>>) {
    while signals.recv().await.is_some() {
        if first.set(name).is_ok() {
            tracing::info!("{name}: the node stops");
        }
    }
}

/// Waits for the node to stop: `lost` says why once a lost round stopped
/// it; `stdin`, when given, once standard input closed; `signals` once a
/// signal came.
pub async fn stopped(
    lost: impl Fn() -> Option<String>,
    stdin: Option<Arc<AtomicBool>>,
    signals: Arc<OnceLock<&'static str>>,
) -> Stop {
    loop {
        if let Some(reason) = lost() {
            return Stop::Lost(reason);
        }
        if stdin
            .as_ref()
            .is_some_and(|closed| closed.load(Ordering::Acquire))
        {
            return Stop::InputClosed;
        }
        if let Some(name) = signals.get() {
            return Stop::Signaled(name);
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}
