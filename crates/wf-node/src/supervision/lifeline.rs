//! A node started as a child process stops when its standard input closes
//! (`--stop-with-stdin`): the process that started it holds the other end,
//! and the operating system closes it however that process ends, a crash
//! and `kill -9` included, so an embedded node never outlives its
//! application and holds its data directory. Off by default: a node a
//! service manager starts often has no standard input at all.

use std::io::{ErrorKind, Read};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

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
