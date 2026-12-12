//! Test-only failures injected into one store's next cold write or sync.

use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

/// One injected failure.
#[derive(Clone, Copy, Debug)]
pub(in crate::cold) enum Fault {
    /// The next write stores only this many bytes, then fails.
    Write(usize),
    /// The next `sync_data` fails.
    Sync,
}

/// Armed failures, by store directory, so tests running at once do not
/// trip each other.
static ARMED: Mutex<Vec<(PathBuf, Fault)>> = Mutex::new(Vec::new());

/// Arms `fault` for the next write or sync of the store at `directory`.
pub(in crate::cold) fn arm(directory: &Path, fault: Fault) {
    ARMED
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push((directory.to_path_buf(), fault));
}

fn take(directory: &Path, wanted: impl Fn(Fault) -> bool) -> Option<Fault> {
    let mut armed = ARMED.lock().unwrap_or_else(PoisonError::into_inner);
    let index = armed
        .iter()
        .position(|(path, fault)| path == directory && wanted(*fault))?;
    Some(armed.swap_remove(index).1)
}

/// The bytes the next write keeps before failing, when one is armed.
pub(super) fn take_write(directory: &Path) -> Option<usize> {
    match take(directory, |fault| matches!(fault, Fault::Write(_)))? {
        Fault::Write(kept) => Some(kept),
        Fault::Sync => None,
    }
}

/// Whether the next sync fails.
pub(super) fn take_sync(directory: &Path) -> bool {
    take(directory, |fault| matches!(fault, Fault::Sync)).is_some()
}
