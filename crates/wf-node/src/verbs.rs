//! What the binary does with a backup instead of running a node (ADR-049):
//! restores a data directory from it, says what it holds, and proves that it
//! can be restored.

use std::fmt::Write as _;
use std::path::Path;

use wf_storage::backup::{Backup, BackupError, Backups, Base, Moment, Restoring, clear, restoring};

use crate::composition::replica::restored::settle;
use crate::composition::snapshot::form::{PrefixCheck, check_file_prefix};
use crate::composition::{QueueNode, QueueNodeConfig};
use crate::settings::{At, Verb};

/// Does what `verb` asks; returns what to print.
///
/// # Errors
/// Why it could not be done, for the operator.
pub fn perform(verb: &Verb) -> Result<String, String> {
    match verb {
        Verb::Restore {
            from,
            data_dir,
            at,
            node,
        } => restore(from, data_dir, *at, node.as_deref()),
        Verb::List { from } => list(from),
        Verb::Verify {
            from,
            scratch,
            at,
            node,
        } => verify(from, scratch, *at, node.as_deref()),
    }
}

/// `error` for the operator, its time as they write them.
fn told(error: &BackupError) -> String {
    match error {
        BackupError::Before { first } => format!(
            "the backup holds no moment that early: the first is {}",
            At(*first)
        ),
        other => other.to_string(),
    }
}

/// `count` of a thing named `one`, or `many` of them.
fn counted(count: u64, one: &str, many: &str) -> String {
    format!("{count} {}", if count == 1 { one } else { many })
}

/// The backup meant and the moment of it asked for.
fn found(from: &Path, at: Option<At>, node: Option<&str>) -> Result<(Backup, Moment), BackupError> {
    let backup = Backups::open(from)?.only(node)?;
    let moment = backup.moment(at.map(|At(ms)| ms))?;
    Ok((backup, moment))
}

/// `moment` in words, and which node's.
fn named(moment: &Moment, at: Option<At>) -> String {
    let newest = if at.is_none() {
        ", its newest moment"
    } else {
        ""
    };
    format!(
        "data directory {} as it was at {}{newest} (written by ferricstore2 {})",
        moment.base.id,
        At(moment.time),
        moment.base.release
    )
}

fn check_snapshot_format(backup: &Backup, moment: &Moment, at: Option<At>) -> Result<(), String> {
    if let Some(prefix) = backup
        .snapshot_header(&moment.base)
        .map_err(|error| told(&error))?
        && check_file_prefix(&prefix) == PrefixCheck::NewerFormat
    {
        return Err(format!(
            "{} uses a newer format than this release reads; restore with ferricstore2 {} or newer",
            named(moment, at),
            moment.base.release
        ));
    }
    Ok(())
}

/// Makes what is `restored` of a member's backup a lone node's directory
/// (ADR-052); a lone node's backup restores to one.
fn settled(restored: Option<Restoring>, backup: &Backup, moment: &Moment) -> Result<(), String> {
    let Some(restored) = restored else {
        return Ok(());
    };
    settle(restored, (backup, moment)).map_err(|error| {
        format!(
            "{}; the backup was written by ferricstore2 {}",
            told(&error),
            moment.base.release
        )
    })
}

fn restore(
    from: &Path,
    data_dir: &Path,
    at: Option<At>,
    node: Option<&str>,
) -> Result<String, String> {
    let (backup, moment) = found(from, at, node).map_err(|error| told(&error))?;
    check_snapshot_format(&backup, &moment, at)?;
    let restored = backup
        .restore(&moment, data_dir, QueueNodeConfig::default().log)
        .map_err(|error| told(&error))?;
    settled(restored, &backup, &moment)?;
    let directory = data_dir.display();
    Ok(format!(
        "Restored {} into {directory}.\n\
         Work done after that moment is done again. To look before any is handed out, start\n\
         the node with --data-dir {directory} --hold true, then again without --hold.\n",
        named(&moment, at)
    ))
}

fn list(from: &Path) -> Result<String, String> {
    let backups = Backups::open(from).map_err(|error| told(&error))?;
    let ids = backups.ids();
    let mut said = String::new();
    let count = u64::try_from(ids.len()).unwrap_or(u64::MAX);
    let _written = write!(
        said,
        "{} backed up in {}",
        counted(count, "data directory", "data directories"),
        from.display()
    );
    said.push('\n');
    for id in ids {
        said.push('\n');
        said.push_str(id);
        said.push('\n');
        match backups.only(Some(id)) {
            Ok(backup) => bases(&backup, &mut said),
            Err(error) => {
                let _written = write!(said, "  {}", told(&error));
                said.push('\n');
            }
        }
    }
    Ok(said)
}

/// What `base` starts from.
fn start(base: &Base) -> String {
    match base.member {
        Some(member) => format!("member {} from entry {} on", member.id, member.entry),
        None => format!("snapshot {}", base.snapshot),
    }
}

/// A line for each base of `backup`.
fn bases(backup: &Backup, said: &mut String) {
    let mut any = false;
    for base in backup.bases() {
        let Some((first, last)) = backup.range(base) else {
            continue;
        };
        any = true;
        let bytes = base
            .files
            .iter()
            .fold(0_u64, |total, file| total.saturating_add(file.length));
        let files = u64::try_from(base.files.len()).unwrap_or(u64::MAX);
        let files = counted(files, "file", "files");
        let _written = write!(
            said,
            "  any moment from {} to {}: {}, {files}, {bytes} bytes, by ferricstore2 {}",
            At(first),
            At(last),
            start(base),
            base.release
        );
        said.push('\n');
    }
    if !any {
        said.push_str("  nothing to restore yet: its first base is not whole\n");
    }
}

fn verify(
    from: &Path,
    scratch: &Path,
    at: Option<At>,
    node: Option<&str>,
) -> Result<String, String> {
    let (backup, moment) = found(from, at, node).map_err(|error| told(&error))?;
    check_snapshot_format(&backup, &moment, at)?;
    let defaults = QueueNodeConfig::default();
    let restored = backup
        .restore_for_verify(&moment, scratch, defaults.log)
        .map_err(|error| {
            // Only what this restore began: not a directory it refused.
            if !matches!(error, BackupError::Refused(_)) && restoring(scratch) {
                let _cleared = clear(scratch);
            }
            told(&error)
        })?;
    if let Err(error) = settled(restored, &backup, &moment) {
        let _cleared = clear(scratch);
        return Err(error);
    }
    let config = QueueNodeConfig {
        shards: moment.base.shards,
        snapshot_segments: 0,
        schedule_poll: None,
        held: true,
        ..defaults
    };
    let opened = QueueNode::open(scratch, config).and_then(|node| {
        let (waiting, leased) = node.flows();
        let finished = node.verify_cold()?;
        Ok((waiting, leased, finished))
    });
    let cleared = clear(scratch).map_err(|error| told(&error));
    let (waiting, leased, finished) = opened.map_err(|error| {
        format!(
            "{} was restored but does not open: {error}",
            named(&moment, at)
        )
    })?;
    cleared?;
    let waiting = counted(waiting, "Flow", "Flows");
    Ok(format!(
        "The backup is good: {} opens, with {waiting} waiting, {leased} leased and {finished} finished.\n",
        named(&moment, at)
    ))
}
