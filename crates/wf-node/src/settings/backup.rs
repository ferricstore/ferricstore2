//! What a node backs itself up to, and whether it is on hold (ADR-049).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use super::{positive, switch};
use crate::composition::BackupConfig;

const DIRECTORY: &str = "FERRICSTORE_BACKUP_DIR";
const SYNC: &str = "FERRICSTORE_BACKUP_SYNC_MS";
const BASE: &str = "FERRICSTORE_BACKUP_BASE_HOURS";
const KEEP: &str = "FERRICSTORE_BACKUP_KEEP_DAYS";
const HOLD: &str = "FERRICSTORE_HOLD";

const HOUR: u64 = 60 * 60;
const DAY: u64 = 24 * HOUR;

/// The setting `name` of `unit` seconds each, or `default` of them.
fn span(
    settings: &BTreeMap<String, String>,
    name: &str,
    (default, unit): (u64, u64),
) -> Result<Duration, String> {
    let count = positive(settings, name)?.unwrap_or(default);
    let seconds = count.checked_mul(unit);
    // In milliseconds too, as the times are that a backup is read by.
    let seconds = seconds.filter(|seconds| seconds.checked_mul(1_000).is_some());
    seconds
        .map(Duration::from_secs)
        .ok_or_else(|| format!("{name} is too long: {count}"))
}

/// The backup the settings ask for; `None` for none. `member` says the node
/// is in a group.
///
/// # Errors
/// How to back up without where, a directory inside the data directory, a
/// group's member, or a malformed value.
pub fn backup(
    settings: &BTreeMap<String, String>,
    data_dir: &Path,
    member: bool,
) -> Result<Option<BackupConfig>, String> {
    let given = |name: &str| settings.get(name).filter(|value| !value.trim().is_empty());
    let Some(directory) = given(DIRECTORY).map(PathBuf::from) else {
        return match [SYNC, BASE, KEEP]
            .into_iter()
            .find(|name| given(name).is_some())
        {
            Some(name) => Err(format!("{name} needs {DIRECTORY}")),
            None => Ok(None),
        };
    };
    if member {
        return Err(format!(
            "{DIRECTORY} is for a node on its own: a group's member does not back itself up yet"
        ));
    }
    if wf_storage::backup::contains_path(data_dir, &directory) {
        return Err(format!(
            "{DIRECTORY} is inside the data directory it is to outlive"
        ));
    }
    Ok(Some(BackupConfig {
        directory,
        sync: positive(settings, SYNC)?.map_or(Duration::from_secs(5), Duration::from_millis),
        base_every: span(settings, BASE, (24, HOUR))?,
        keep: span(settings, KEEP, (7, DAY))?,
    }))
}

/// Whether the node is on hold, off unless given.
///
/// # Errors
/// A switch that is not one, or a group's member on hold.
pub fn hold(settings: &BTreeMap<String, String>, member: bool) -> Result<bool, String> {
    let held = switch(settings, HOLD, false)?;
    if held && member {
        return Err(format!(
            "{HOLD} is for a node on its own, not for a group's member"
        ));
    }
    Ok(held)
}
