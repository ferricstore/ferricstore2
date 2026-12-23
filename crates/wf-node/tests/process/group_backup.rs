//! A group whose members all lost their disks comes back from the backup of
//! one of them (ADR-052), with the binary's own commands: verify, restore, a
//! look at it on hold, and a new group founded with it.

use std::path::Path;
use std::time::{Duration, Instant};

use super::backup::{claimed, create, done, listed, node};
use super::group::{Members, members};
use super::http::get;
use super::{TestResult, data_dir, stop};

/// The HTTP port of the member that leads, once one does.
fn leader(members: &Members) -> TestResult<u16> {
    let until = Instant::now() + Duration::from_secs(30);
    while Instant::now() < until {
        for port in members.http.values() {
            if get(*port, "/leader")?.0 == 200 {
                return Ok(*port);
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    Err("no member leads".into())
}

#[test]
fn a_lost_group_comes_back_from_the_backup_of_one_member() -> TestResult {
    let root = data_dir("group-backup")?;
    let path = |name: &str| root.join(name).to_string_lossy().into_owned();
    for id in 1..=3 {
        std::fs::create_dir_all(root.join(format!("backups/{id}")))?;
        std::fs::create_dir_all(root.join(format!("lost/{id}")))?;
        std::fs::create_dir_all(root.join(format!("new/{id}")))?;
    }
    let settings = |id: u8| {
        vec![
            ("FERRICSTORE_BACKUP_DIR", path(&format!("backups/{id}"))),
            ("FERRICSTORE_BACKUP_SYNC_MS", "20".to_owned()),
        ]
    };
    let backups = path("backups/2");
    let first = members(&root.join("lost"), [1, 2, 3], settings)?;
    let port = leader(&first)?;
    listed(&backups, "any moment from ")?;
    create(port, "kept")?;
    // Entries of the group's own reach the backup too: it holds the Flow
    // once a check finds it.
    let scratch = path("scratch");
    let verify = ["backup", "verify", "--from", &backups];
    let verify = [&verify[..], &["--scratch", &scratch]].concat();
    let until = Instant::now() + Duration::from_secs(20);
    while !done(&verify)?.contains("1 Flow waiting") {
        assert!(Instant::now() < until, "the Flow is not backed up");
    }
    // All of them killed at once, and their disks are gone.
    drop(first);
    std::fs::remove_dir_all(root.join("lost"))?;

    let moments = listed(&backups, "any moment from ")?;
    assert!(moments.contains("member 2 from entry "), "{moments}");
    let verified = done(&verify)?;
    assert!(verified.contains("1 Flow waiting"), "{verified}");
    let data = path("new/2");
    done(&["restore", "--from", &backups, "--data-dir", &data])?;

    let (held, port) = node(Path::new(&data), &[("FERRICSTORE_HOLD", "true")])?;
    assert_eq!(claimed(port)?, "[]");
    create(port, "added")?;
    stop(held)?;

    // Member 2 founds the group, wherever it was backed up from.
    let second = members(&root.join("new"), [1, 3, 2], settings)?;
    let jobs = claimed(leader(&second)?)?;
    assert!(jobs.contains("kept") && jobs.contains("added"), "{jobs}");
    drop(second);
    std::fs::remove_dir_all(root)?;
    Ok(())
}
