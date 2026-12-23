//! Loopback ports for members a test stops and starts again.
//!
//! A port picked by binding port 0 and closing the listener stays free only
//! until the next socket asks for one: another test's port-0 bind, or any
//! outgoing connection, may take it before the member binds it again, and
//! the member fails with `AddrInUse`. These ports lie below the ranges
//! Linux (from 32768) and macOS (from 49152) hand out by default, so
//! neither takes them, and a lock file per port keeps two tests, in one
//! process or in several, from holding the same one.
//!
//! Whether another program listens on a port is asked by connecting to it,
//! never by listening on it for a moment: macOS makes a socket close-on-exec
//! only in a second call after opening it, so a child another test starts in
//! between inherits the listener and keeps the port as long as it lives.

use std::fs::{File, OpenOptions, TryLockError};
use std::io;
use std::net::{Ipv4Addr, SocketAddr, TcpStream};
use std::path::Path;
use std::sync::{Mutex, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

/// The first port handed out.
const FIRST: u16 = 20_000;

/// How many ports are handed out, all below 32768.
const COUNT: u16 = 12_000;

/// The locks of the ports this process holds, kept until it exits: a test
/// may stop a member and start it again on its port at any time.
static HELD: Mutex<Vec<File>> = Mutex::new(Vec::new());

/// A loopback address no other test holds while this process runs.
///
/// # Errors
/// Returns an error when the lock directory is unavailable, or when every
/// port in the range is held or something else listens on it.
pub fn loopback() -> io::Result<SocketAddr> {
    let directory = std::env::temp_dir().join("wf-test-ports");
    std::fs::create_dir_all(&directory)?;
    let start = start();
    for step in 0..COUNT {
        let offset = start.wrapping_add(step).checked_rem(COUNT).unwrap_or(0);
        let port = FIRST.saturating_add(offset);
        if let Some(lock) = hold(&directory, port)? {
            HELD.lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(lock);
            return Ok(SocketAddr::from((Ipv4Addr::LOCALHOST, port)));
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AddrInUse,
        "every test port is held",
    ))
}

/// Where this process starts looking, so processes started together
/// spread over the range instead of contending for its first ports.
fn start() -> u16 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.subsec_nanos());
    let mixed = std::process::id().wrapping_mul(2_654_435_761) ^ nanos;
    let offset = mixed.checked_rem(u32::from(COUNT)).unwrap_or(0);
    u16::try_from(offset).unwrap_or(0)
}

/// `port`'s lock, when no other test holds it and nothing listens on it.
fn hold(directory: &Path, port: u16) -> io::Result<Option<File>> {
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(directory.join(port.to_string()))?;
    match lock.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => return Ok(None),
        Err(TryLockError::Error(error)) => return Err(error),
    }
    // No other test holds it; another program may still listen there.
    let answer = TcpStream::connect((Ipv4Addr::LOCALHOST, port));
    let free = answer.is_err_and(|error| error.kind() == io::ErrorKind::ConnectionRefused);
    Ok(free.then_some(lock))
}
