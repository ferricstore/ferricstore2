//! Reading a backup whose node goes on writing and deleting.

use std::cell::Cell;
use std::error::Error;
use std::path::Path;

use super::super::{BackupError, Base, at};
use super::{BASE, BackupDirectory, held, numbered, read_log};

const ID: &str = "0193e1a0-0000-7000-8000-000000000001";

/// Base `number`, which starts from segment `number` of the log.
fn base(number: u64) -> Base {
    Base {
        id: ID.to_owned(),
        release: "0.0.0".to_owned(),
        member: None,
        taken: number,
        shards: 1,
        snapshot: number,
        segment: number,
        ready: (number, 3),
        files: Vec::new(),
    }
}

/// Backs up segment `number` and the base that starts from it.
fn add(backup: &BackupDirectory, number: u64) -> Result<(), Box<dyn Error>> {
    let mut log = backup.log();
    log.append(number, 0, b"log")?;
    log.synced(number, 3, number, false)?;
    log.synced(number, 3, number, true)?;
    backup.finish(&base(number))?;
    Ok(())
}

/// The bases a reader finds, those of them without a log, and how often it looked.
type Found = (Vec<u64>, Vec<u64>, u32);

/// What a reader makes of a backup of `bases` bases when its node adds one and
/// deletes what no moment from `from` on needs, while the reader goes from the
/// bases to the log.
fn read(root: &Path, bases: u64, from: u64) -> Result<Found, Box<dyn Error>> {
    let backup = BackupDirectory::open(root, ID)?;
    for number in 1..=bases {
        add(&backup, number)?;
    }
    let looks = Cell::new(0_u32);
    let (found, log) = held(&root.join(ID), |directory| {
        looks.set(looks.get().saturating_add(1));
        if looks.get() == 1 {
            add(&backup, bases.saturating_add(1))
                .map_err(|error| BackupError::Refused(error.to_string()))?;
            backup.prune(from)?;
        }
        read_log(directory)
    })?;
    let without = found.iter().filter(|base| !log.contains_key(&base.segment));
    Ok((
        found.iter().map(|base| base.snapshot).collect(),
        without.map(|base| base.snapshot).collect(),
        looks.get(),
    ))
}

#[test]
fn bases_deleted_since_they_were_listed_are_not_read() -> Result<(), Box<dyn Error>> {
    let root = std::env::temp_dir().join(format!("wf-backup-held-{}", std::process::id()));
    for (from, expected) in [(2, (vec![2, 3], vec![], 1)), (4, (vec![4], vec![], 2))] {
        let root = root.join(from.to_string());
        std::fs::create_dir_all(&root)?;
        assert_eq!(read(&root, 3, from)?, expected, "from {from}");
    }
    std::fs::remove_dir_all(root)?;
    Ok(())
}

/// The node may delete every base a reader listed before the reader opens the
/// first of them. It wrote a newer one by then.
#[test]
fn a_backup_whose_bases_are_deleted_before_they_are_read_still_has_one()
-> Result<(), Box<dyn Error>> {
    let root = std::env::temp_dir().join(format!("wf-backup-gone-{}", std::process::id()));
    std::fs::create_dir_all(&root)?;
    let backup = BackupDirectory::open(&root, ID)?;
    // Listed, and not there when it is read.
    let gone = numbered(&root.join(ID).join("bases"), 1, BASE);
    std::os::unix::fs::symlink("deleted", &gone)?;
    let looks = Cell::new(0_u32);
    let (found, _) = held(&root.join(ID), |directory| {
        looks.set(looks.get().saturating_add(1));
        if looks.get() == 1 {
            add(&backup, 2).map_err(|error| BackupError::Refused(error.to_string()))?;
            std::fs::remove_file(&gone).map_err(at(&gone))?;
        }
        read_log(directory)
    })?;
    let found: Vec<u64> = found.iter().map(|base| base.snapshot).collect();
    assert_eq!((found, looks.get()), (vec![2], 2));
    std::fs::remove_dir_all(root)?;
    Ok(())
}
