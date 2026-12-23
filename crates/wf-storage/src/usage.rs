//! What a node uses of its machine, for its metrics (ADR-051): the bytes of
//! each of its stores' files, when its newest snapshot was written, and the
//! memory its process holds. A file that goes while it is looked at counts
//! nothing.

use std::fs::Metadata;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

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

/// When `file`, at `path`, was written, if it is a snapshot.
fn snapshot(path: &Path, file: &Metadata) -> Option<SystemTime> {
    let ending = path.extension()?.to_str()?;
    SNAPSHOTS.contains(&ending).then(|| file.modified().ok())?
}

/// The memory the process holds, in bytes, where the system tells it in a
/// file, as Linux does.
#[must_use]
pub fn resident_memory() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    resident_in(&status)
}

/// The resident memory a `/proc/self/status` tells, in bytes.
fn resident_in(status: &str) -> Option<u64> {
    let line = status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))?;
    let kib: u64 = line.trim().strip_suffix("kB")?.trim().parse().ok()?;
    kib.checked_mul(1_024)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{Disk, resident_in};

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
    fn the_resident_memory_is_read_in_bytes() {
        let status = "Name:\tferricstore2\nVmHWM:\t   9 kB\nVmRSS:\t   3 kB\n";
        assert_eq!(resident_in(status), Some(3_072));
        assert_eq!(resident_in("Name:\tferricstore2\n"), None);
    }
}
