//! What a node uses of its machine, for its metrics (ADR-051) and to stay
//! within it (ADR-054): the bytes of each of its stores' files, when its
//! newest snapshot was written, the memory its process holds and may hold,
//! and how full its disk is. A file that goes while it is looked at counts
//! nothing.

use std::fs::Metadata;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

mod memory;
mod space;

pub use memory::{Resident, memory_limit};
pub use space::Space;

/// The data directory's stores: a node on its own has the first four, a
/// group's member the last three.
const STORES: [&str; 6] = [
    "log",
    "snapshots",
    "stubs",
    "cold",
    "group",
    "group-snapshots",
];

/// What the snapshots a node starts from are named, in `snapshots` and in
/// `group-snapshots`.
const SNAPSHOTS: [&str; 2] = ["snapshot", "gsnap"];

/// What a node keeps on its disk.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Disk {
    /// Each store it has, with its files' bytes.
    pub stores: Vec<(&'static str, u64)>,
    /// When its newest snapshot was written.
    pub snapshot: Option<SystemTime>,
}

impl Disk {
    /// Looks at every file of the data directory `data`.
    #[must_use]
    pub fn of(data: &Path) -> Self {
        let mut disk = Self::default();
        for store in STORES {
            if let Some(bytes) = disk.store(data.join(store)) {
                disk.stores.push((store, bytes));
            }
        }
        disk
    }

    /// The bytes of the files under `root`; `None` when it is not there.
    fn store(&mut self, root: PathBuf) -> Option<u64> {
        if !root.is_dir() {
            return None;
        }
        let mut bytes = 0_u64;
        let mut directories = vec![root];
        while let Some(directory) = directories.pop() {
            let Ok(entries) = std::fs::read_dir(directory) else {
                continue;
            };
            let files = entries.flatten().filter_map(|entry| {
                let file = entry.metadata().ok()?;
                Some((entry.path(), file))
            });
            let (inner, files): (Vec<_>, Vec<_>) = files.partition(|(_, file)| file.is_dir());
            directories.extend(inner.into_iter().map(|(path, _)| path));
            for (path, file) in files {
                bytes = bytes.saturating_add(file.len());
                self.snapshot = self.snapshot.max(snapshot(&path, &file));
            }
        }
        Some(bytes)
    }
}

/// What the name of a snapshot ends with until it is whole.
const UNFINISHED: &str = "tmp";

/// Whether the file at `path` is a snapshot, whole.
fn is_snapshot(path: &Path) -> bool {
    path.extension()
        .and_then(|ending| ending.to_str())
        .is_some_and(|ending| SNAPSHOTS.contains(&ending))
}

/// Whether it is one that is not whole yet.
fn is_unfinished(path: &Path) -> bool {
    path.extension().is_some_and(|ending| ending == UNFINISHED)
        && path
            .file_stem()
            .is_some_and(|name| is_snapshot(Path::new(name)))
}

/// When `file`, at `path`, was written, if it is a snapshot.
fn snapshot(path: &Path, file: &Metadata) -> Option<SystemTime> {
    is_snapshot(path).then(|| file.modified().ok())?
}

/// The paths and bytes of the files right in `stores` of `data`.
fn files<'a>(data: &'a Path, stores: &'a [&str]) -> impl Iterator<Item = (PathBuf, u64)> + 'a {
    let entries = stores
        .iter()
        .filter_map(|store| std::fs::read_dir(data.join(store)).ok());
    entries.flatten().flatten().filter_map(|entry| {
        let file = entry.metadata().ok()?;
        file.is_file().then(|| (entry.path(), file.len()))
    })
}

/// The bytes of the largest snapshot the data directory `data` keeps.
#[must_use]
pub fn snapshot_bytes(data: &Path) -> u64 {
    files(data, &["snapshots", "group-snapshots"])
        .filter(|(path, _)| is_snapshot(path))
        .map(|(_, bytes)| bytes)
        .max()
        .unwrap_or(0)
}

/// The bytes the data directory `data` has of a snapshot that is not whole
/// yet: the disk has them no more, and the snapshot takes that much less.
#[must_use]
pub fn unfinished_bytes(data: &Path) -> u64 {
    files(data, &["snapshots", "group-snapshots"])
        .filter(|(path, _)| is_unfinished(path))
        .fold(0, |all, (_, bytes)| all.saturating_add(bytes))
}

/// The bytes of the log in the data directory `data`: the next snapshot
/// holds what they made of the last one.
#[must_use]
pub fn log_bytes(data: &Path) -> u64 {
    files(data, &["log", "group"]).fold(0, |all, (_, bytes)| all.saturating_add(bytes))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{Disk, log_bytes, snapshot_bytes, unfinished_bytes};

    #[test]
    fn a_store_s_files_are_counted_and_only_a_kept_snapshot_is_the_newest()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory =
            std::env::temp_dir().join(format!("wf-storage-usage-{}", std::process::id()));
        let data = directory.as_path();
        assert_eq!(Disk::of(data), Disk::default());
        std::fs::create_dir_all(data.join("group-snapshots/parts"))?;
        std::fs::create_dir(data.join("log"))?;
        std::fs::create_dir(data.join("other"))?;
        std::fs::write(data.join("other/file"), [0; 9])?;
        std::fs::write(data.join("group-snapshots/parts/a"), [0; 30])?;
        let kept = data.join("group-snapshots/1.gsnap");
        std::fs::write(&kept, [0; 5])?;
        let written = std::fs::metadata(&kept)?.modified()?;
        let later = written + Duration::from_secs(5);
        let unfinished = std::fs::File::create(data.join("group-snapshots/2.gsnap.tmp"))?;
        unfinished.set_modified(later)?;
        let disk = Disk::of(data);
        assert_eq!(disk.stores, [("log", 0), ("group-snapshots", 35)]);
        assert_eq!(disk.snapshot, Some(written));
        std::fs::File::create(data.join("group-snapshots/3.gsnap"))?.set_modified(later)?;
        assert_eq!(Disk::of(data).snapshot, Some(later));
        std::fs::remove_dir_all(data)?;
        Ok(())
    }

    #[test]
    fn the_largest_snapshot_kept_is_told_for_a_node_and_for_a_member()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory =
            std::env::temp_dir().join(format!("wf-storage-snapshots-{}", std::process::id()));
        let data = directory.as_path();
        assert_eq!(snapshot_bytes(data), 0);
        std::fs::create_dir_all(data.join("snapshots"))?;
        std::fs::write(data.join("snapshots/1.snapshot"), [0; 30])?;
        std::fs::write(data.join("snapshots/2.snapshot"), [0; 20])?;
        std::fs::write(data.join("snapshots/3.snapshot.tmp"), [0; 90])?;
        assert_eq!(snapshot_bytes(data), 30);
        assert_eq!(unfinished_bytes(data), 90);
        std::fs::create_dir_all(data.join("group-snapshots/parts"))?;
        std::fs::write(data.join("group-snapshots/7.gsnap"), [0; 40])?;
        assert_eq!(snapshot_bytes(data), 40);
        std::fs::remove_file(data.join("snapshots/3.snapshot.tmp"))?;
        assert_eq!(unfinished_bytes(data), 0);
        std::fs::write(data.join("group-snapshots/9.1.gsnap.tmp"), [0; 50])?;
        assert_eq!(unfinished_bytes(data), 50);
        std::fs::remove_dir_all(data)?;
        Ok(())
    }

    #[test]
    fn a_log_s_segments_are_counted_for_a_node_and_for_a_member()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory = std::env::temp_dir().join(format!("wf-storage-log-{}", std::process::id()));
        let data = directory.as_path();
        assert_eq!(log_bytes(data), 0);
        std::fs::create_dir_all(data.join("log"))?;
        std::fs::write(data.join("log/1.log"), [0; 30])?;
        std::fs::write(data.join("log/2.log"), [0; 20])?;
        assert_eq!(log_bytes(data), 50);
        std::fs::remove_dir_all(data.join("log"))?;
        std::fs::create_dir_all(data.join("group"))?;
        std::fs::write(data.join("group/1.log"), [0; 7])?;
        assert_eq!(log_bytes(data), 7);
        std::fs::remove_dir_all(data)?;
        Ok(())
    }
}
