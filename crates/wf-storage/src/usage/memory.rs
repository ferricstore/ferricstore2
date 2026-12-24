//! The memory the process holds and the most it may (ADR-054), where the
//! system tells them in files, as Linux does.

use std::fs::{File, read_to_string};
use std::os::unix::fs::FileExt;
use std::path::{Component, Path, PathBuf};

/// Reads how much memory the process holds, often: the file stays open.
pub struct Resident {
    statm: File,
    page: u64,
}

impl Resident {
    /// `None` where the system does not tell.
    #[must_use]
    pub fn open() -> Option<Self> {
        let statm = File::open("/proc/self/statm").ok()?;
        let page = u64::try_from(rustix::param::page_size()).ok()?;
        Some(Self { statm, page })
    }

    /// The bytes held now; `None` when it could not be read.
    #[must_use]
    pub fn read(&self) -> Option<u64> {
        // Seven numbers of at most 20 digits.
        let mut text = [0; 160];
        let length = self.statm.read_at(&mut text, 0).ok()?;
        resident_in(str::from_utf8(text.get(..length)?).ok()?, self.page)
    }
}

/// The resident bytes a `/proc/self/statm` tells, of pages of `page` bytes.
fn resident_in(statm: &str, page: u64) -> Option<u64> {
    let pages: u64 = statm.split_ascii_whitespace().nth(1)?.parse().ok()?;
    pages.checked_mul(page)
}

/// The most memory the process may hold: the least of the limits on its
/// control groups, whichever ends it first, and what the machine has.
/// `None` where the system does not tell.
#[must_use]
pub fn memory_limit() -> Option<u64> {
    limit_under(Path::new("/"))
}

/// [`memory_limit`] of a system whose files are under `root`.
fn limit_under(root: &Path) -> Option<u64> {
    let machine = read_to_string(root.join("proc/meminfo")).ok();
    let machine = machine.as_deref().and_then(total_in);
    let groups = read_to_string(root.join("proc/self/cgroup")).unwrap_or_default();
    let limits = groups.lines().flat_map(|line| limits_of(root, line));
    limits.chain(machine).min()
}

/// The memory a `/proc/meminfo` says the machine has, in bytes.
fn total_in(meminfo: &str) -> Option<u64> {
    let total = meminfo
        .lines()
        .find_map(|line| line.strip_prefix("MemTotal:"))?;
    let kib: u64 = total.trim().strip_suffix("kB")?.trim().parse().ok()?;
    kib.checked_mul(1_024)
}

/// The memory limits on the control group a line of `/proc/self/cgroup`
/// names (`<number>:<controllers>:<path>`; no controllers in the second
/// version of control groups) and on those it is in.
fn limits_of(root: &Path, line: &str) -> Vec<u64> {
    let mut parts = line.splitn(3, ':').skip(1);
    let (Some(controllers), Some(path)) = (parts.next(), parts.next()) else {
        return Vec::new();
    };
    let mount = root.join("sys/fs/cgroup");
    // The second version's `memory.high` slows the process down until it
    // gives memory back, which one that needs what it holds never does.
    let (mount, files): (PathBuf, &[&str]) = if controllers.is_empty() {
        (mount, &["memory.max", "memory.high"])
    } else if controllers.split(',').any(|name| name == "memory") {
        (mount.join("memory"), &["memory.limit_in_bytes"])
    } else {
        return Vec::new();
    };
    // A container may see its own group at the root and not under its path.
    let mut group = mount.clone();
    let mut groups = vec![mount];
    for part in Path::new(path).components() {
        if let Component::Normal(name) = part {
            group.push(name);
            groups.push(group.clone());
        }
    }
    let limits = groups.iter().flat_map(|group| {
        files.iter().filter_map(|file| {
            // "max" is no limit.
            let limit = read_to_string(group.join(file)).ok()?;
            limit.trim().parse().ok()
        })
    });
    limits.collect()
}

#[cfg(test)]
mod tests;
