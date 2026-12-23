//! Links hold a base's files while the node deletes them.

use wf_storage::backup::Links;

use super::{TestResult, fresh};

#[test]
fn a_linked_file_outlives_its_deletion_until_the_links_go() -> TestResult {
    let data = fresh("links")?;
    std::fs::create_dir(data.join("cold"))?;
    let source = data.join("cold/7.cold");
    std::fs::write(&source, b"twelve bytes")?;

    let mut links = Links::open(&data)?;
    links.hold(&source, Some(6))?;
    links.hold(&data.join("cold/7.cold"), None)?;
    std::fs::remove_file(&source)?;
    let held = links.files();
    let [first, second] = held else {
        return Err(format!("{} files held", held.len()).into());
    };
    assert_eq!(first.path, "cold/7.cold");
    assert_eq!((first.length, second.length), (6, 12));
    assert!(first.modified > 0);
    assert_eq!(std::fs::read(&first.held)?, b"twelve bytes");
    drop(links);
    assert!(!data.join("backup").exists());
    std::fs::remove_dir_all(data)?;
    Ok(())
}

#[test]
fn links_a_stopped_node_left_go_when_the_next_are_made() -> TestResult {
    let data = fresh("links-left")?;
    std::fs::create_dir(data.join("backup"))?;
    std::fs::write(data.join("backup/0"), b"left")?;
    let links = Links::open(&data)?;
    assert_eq!(links.files(), []);
    assert!(!data.join("backup/0").exists());
    drop(links);
    std::fs::remove_dir_all(data)?;
    Ok(())
}

#[test]
fn clear_removes_backup_links_directory_and_tolerates_missing() -> TestResult {
    let data = fresh("links-clear")?;
    std::fs::create_dir(data.join("backup"))?;
    std::fs::write(data.join("backup/0"), b"left")?;
    Links::clear(&data)?;
    assert!(!data.join("backup").exists());
    Links::clear(&data)?;
    std::fs::remove_dir_all(data)?;
    Ok(())
}
