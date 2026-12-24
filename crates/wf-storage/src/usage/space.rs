//! How full the disk of the data directory is (ADR-054).

use std::path::Path;

/// A disk's bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Space {
    /// Those the node may still write.
    pub free: u64,
    /// All it has.
    pub size: u64,
}

impl Space {
    /// The space of the disk `path` is on; `None` when it cannot be told.
    #[must_use]
    pub fn of(path: &Path) -> Option<Self> {
        let told = rustix::fs::statvfs(path).ok()?;
        Some(Self {
            free: told.f_bavail.checked_mul(told.f_frsize)?,
            size: told.f_blocks.checked_mul(told.f_frsize)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::Space;

    #[test]
    fn a_disk_tells_its_size_and_what_is_free() -> Result<(), Box<dyn std::error::Error>> {
        let directory = std::env::temp_dir();
        let space = Space::of(&directory).ok_or("no answer")?;
        assert!(space.size > 0);
        assert!(space.free <= space.size, "{space:?}");
        // As `df` tells it, within what other processes write meanwhile.
        let told = std::process::Command::new("df")
            .args(["-kP"])
            .arg(&directory)
            .output()?;
        let told = String::from_utf8(told.stdout)?;
        let mut columns = told.lines().last().ok_or("no line")?.split_whitespace();
        let size: u64 = columns.nth(1).ok_or("no size")?.parse()?;
        let free: u64 = columns.nth(1).ok_or("no free space")?.parse()?;
        assert_eq!(space.size, size * 1_024, "{told}");
        assert!(space.free.abs_diff(free * 1_024) < 1 << 30, "{told}");
        Ok(())
    }

    #[test]
    fn a_path_that_is_not_there_has_no_disk() {
        assert_eq!(Space::of(std::path::Path::new("/wf/not/there")), None);
    }
}
