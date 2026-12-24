use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use super::{Resident, limit_under, resident_in};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

static NEXT: AtomicU64 = AtomicU64::new(0);

/// A system's files in a directory of its own.
struct System(PathBuf);

impl System {
    /// A machine of 8,000 KiB, whose process is in the control groups `groups`
    /// names, as `/proc/self/cgroup` does.
    fn with(groups: &str, files: &[(&str, &str)]) -> TestResult<Self> {
        let root = std::env::temp_dir().join(format!(
            "wf-storage-memory-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        let system = Self(root);
        system.file("proc/meminfo", "MemTotal:        8000 kB\nMemFree: 9 kB\n")?;
        system.file("proc/self/cgroup", groups)?;
        for (path, text) in files {
            system.file(path, text)?;
        }
        Ok(system)
    }

    fn file(&self, path: &str, text: &str) -> TestResult {
        let path = self.0.join(path);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(path, text)?;
        Ok(())
    }

    fn limit(&self) -> Option<u64> {
        limit_under(&self.0)
    }
}

impl Drop for System {
    fn drop(&mut self) {
        drop(std::fs::remove_dir_all(&self.0));
    }
}

#[test]
fn a_machine_without_limits_gives_all_it_has() -> TestResult {
    let system = System::with(
        "0::/system.slice/ferricstore.service\n",
        &[(
            "sys/fs/cgroup/system.slice/ferricstore.service/memory.max",
            "max\n",
        )],
    )?;
    assert_eq!(system.limit(), Some(8_000 * 1_024));
    Ok(())
}

#[test]
fn the_least_limit_from_the_process_s_group_up_holds() -> TestResult {
    let group = "sys/fs/cgroup/pods/pod/node";
    for (own, high, parent, limit) in [
        ("5000\n", "max\n", "max\n", 5_000),
        ("5000\n", "4000\n", "max\n", 4_000),
        ("max\n", "max\n", "3000\n", 3_000),
        ("99999999999\n", "max\n", "max\n", 8_000 * 1_024),
    ] {
        let system = System::with(
            "0::/pods/pod/node\n",
            &[
                (&format!("{group}/memory.max"), own),
                (&format!("{group}/memory.high"), high),
                ("sys/fs/cgroup/pods/pod/memory.max", parent),
            ],
        )?;
        assert_eq!(system.limit(), Some(limit), "{own:?} {high:?} {parent:?}");
    }
    Ok(())
}

#[test]
fn a_container_that_does_not_see_its_group_s_path_reads_the_root() -> TestResult {
    for groups in ["0::/\n", "0::/docker/0123\n", "0::/../../0123\n"] {
        let system = System::with(groups, &[("sys/fs/cgroup/memory.max", "6000\n")])?;
        assert_eq!(system.limit(), Some(6_000), "{groups:?}");
    }
    Ok(())
}

#[test]
fn the_older_control_groups_are_read_too() -> TestResult {
    let groups = "11:cpu,cpuacct:/other\n9:memory:/docker/0123\n0::/docker/0123\n";
    let unlimited = "9223372036854771712\n";
    let file = "sys/fs/cgroup/memory/docker/0123/memory.limit_in_bytes";
    let root = "sys/fs/cgroup/memory/memory.limit_in_bytes";
    for (own, above, limit) in [
        ("7000\n", unlimited, 7_000),
        (unlimited, "2000\n", 2_000),
        (unlimited, unlimited, 8_000 * 1_024),
    ] {
        let system = System::with(groups, &[(file, own), (root, above)])?;
        assert_eq!(system.limit(), Some(limit), "{own:?} {above:?}");
    }
    Ok(())
}

#[test]
fn a_system_that_does_not_tell_has_no_limit() {
    assert_eq!(
        limit_under(&std::env::temp_dir().join("wf-storage-none")),
        None
    );
}

#[test]
fn the_resident_memory_is_read_in_bytes() {
    assert_eq!(resident_in("900 25 12 1 0 80 0\n", 4_096), Some(102_400));
    assert_eq!(resident_in("900\n", 4_096), None);
    assert_eq!(resident_in("", 4_096), None);
}

#[test]
fn the_process_holds_some_memory_where_the_system_tells() -> TestResult {
    let Some(resident) = Resident::open() else {
        // Linux tells.
        return if cfg!(target_os = "linux") {
            Err("no reading".into())
        } else {
            Ok(())
        };
    };
    let before = resident.read().ok_or("the first reading")?;
    let held = std::hint::black_box(vec![1_u8; 64 * 1024 * 1024]);
    let after = resident.read().ok_or("the second reading")?;
    assert!(after > before + 32 * 1024 * 1024, "{before}, then {after}");
    drop(held);
    Ok(())
}
