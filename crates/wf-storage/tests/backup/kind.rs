//! Whose a data directory is (ADR-052), and its change from a lone node's to a
//! group member's, whole after a stop at any step.

use std::path::Path;

use wf_storage::backup::{Founding, Kind, founding, kind};

use super::{TestResult, fresh};

fn file(data: &Path, path: &str) -> TestResult {
    let path = data.join(path);
    std::fs::create_dir_all(path.parent().ok_or("no parent")?)?;
    std::fs::write(path, b"bytes")?;
    Ok(())
}

#[test]
fn a_data_directory_is_a_lone_nodes_a_members_or_no_ones() -> TestResult {
    let data = fresh("kind")?;
    assert_eq!(kind(&data.join("not-there"))?, Kind::Empty);
    assert_eq!(kind(&data)?, Kind::Empty);
    for made in [
        "log",
        "snapshots",
        "stubs",
        "cold",
        "group",
        "group-snapshots/parts",
    ] {
        std::fs::create_dir_all(data.join(made))?;
    }
    file(&data, "identity")?;
    file(&data, "cold/1.cold")?;
    assert_eq!(kind(&data)?, Kind::Empty, "nothing a node starts from");
    file(&data, "group/0.wfgl")?;
    assert_eq!(kind(&data)?, Kind::Member);
    file(&data, "log/0.wfgl")?;
    assert_eq!(kind(&data)?, Kind::Both);
    std::fs::remove_file(data.join("group/0.wfgl"))?;
    assert_eq!(kind(&data)?, Kind::Alone);
    file(&data, "group-snapshots/0.gsnap")?;
    assert_eq!(kind(&data)?, Kind::Both);
    std::fs::remove_file(data.join("log/0.wfgl"))?;
    assert_eq!(kind(&data)?, Kind::Member);
    file(&data, "snapshots/1.snapshot")?;
    assert_eq!(kind(&data)?, Kind::Both);
    std::fs::remove_dir_all(data)?;
    Ok(())
}

#[test]
fn a_founded_directory_keeps_nothing_of_the_lone_node() -> TestResult {
    let data = fresh("founding")?;
    for path in [
        "log/0.wfgl",
        "snapshots/1.snapshot",
        "stubs/1.stubs",
        "cold/1.cold",
        "identity",
        "acl",
    ] {
        file(&data, path)?;
    }
    assert!(!founding(&data));
    let begun = Founding::begin(&data)?;
    assert!(founding(&data));
    file(&data, "group-snapshots/0.gsnap")?;
    drop(begun);
    // A member that stopped here goes on with it.
    assert!(founding(&data));
    Founding::begin(&data)?.finish()?;
    assert!(!founding(&data));
    assert_eq!(kind(&data)?, Kind::Member);
    for gone in ["log", "snapshots", "stubs", "identity"] {
        assert!(!data.join(gone).exists(), "{gone}");
    }
    assert!(data.join("acl").exists());
    std::fs::remove_dir_all(data)?;
    Ok(())
}
