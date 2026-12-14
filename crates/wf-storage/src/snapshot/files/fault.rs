//! Test-only failure of the next sync of one snapshot directory.

use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

/// Directories whose next sync fails, so tests running at once do not trip
/// each other.
static ARMED: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// Arms a failure of the next sync of `directory`.
pub(super) fn arm(directory: &Path) {
    ARMED
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push(directory.to_path_buf());
}

/// Whether the sync of `directory` that is about to run fails.
pub(super) fn take(directory: &Path) -> bool {
    let mut armed = ARMED.lock().unwrap_or_else(PoisonError::into_inner);
    let Some(index) = armed.iter().position(|path| path == directory) else {
        return false;
    };
    armed.swap_remove(index);
    true
}
