//! The id a data directory's backup is kept under.

use wf_storage::backup::{BackupError, RESTORING, identify, identity, restoring, same_disk};

use super::{ID, TestResult, fresh};

#[test]
fn a_data_directory_has_the_id_it_was_given_last() -> TestResult {
    let data = fresh("identity")?;
    assert_eq!(identity(&data)?, None);
    identify(&data, ID)?;
    assert_eq!(identity(&data)?.as_deref(), Some(ID));
    // Half of the next one, from a crash.
    std::fs::write(data.join("identity.tmp"), b"ferricstore2-id")?;
    assert_eq!(identity(&data)?.as_deref(), Some(ID));
    let next = "0193e1a0-0000-7000-8000-000000000002";
    identify(&data, next)?;
    assert_eq!(identity(&data)?.as_deref(), Some(next));
    std::fs::remove_dir_all(data)?;
    Ok(())
}

#[test]
fn an_id_no_node_wrote_is_damaged_and_never_a_path() -> TestResult {
    let data = fresh("identity-damaged")?;
    for bytes in [
        b"".as_slice(),
        b"0193e1a0",
        b"ferricstore2-identity 1 \n",
        b"ferricstore2-identity 1 0193e1a0",
        b"ferricstore2-identity 1 ../outside\n",
        b"ferricstore2-identity 2 0193e1a0\n",
        b"\xff\xfe",
    ] {
        std::fs::write(data.join("identity"), bytes)?;
        let read = identity(&data);
        assert!(matches!(read, Err(BackupError::Damaged(_))), "{read:?}");
    }
    std::fs::remove_dir_all(data)?;
    Ok(())
}

#[test]
fn what_a_backup_asks_of_a_directory_is_answered_without_it() -> TestResult {
    let data = fresh("identity-asked")?;
    assert!(!restoring(&data));
    std::fs::write(data.join(RESTORING), b"")?;
    assert!(restoring(&data));
    assert!(same_disk(&data, &std::env::temp_dir()));
    assert!(!same_disk(&data, &data.join("missing")));
    std::fs::remove_dir_all(data)?;
    Ok(())
}

#[test]
fn invalid_id_is_refused_by_identify() -> TestResult {
    let data = fresh("identity-invalid")?;
    for bad in [
        "",
        "../escape",
        "bad/id",
        "with space",
        "line\n",
        "not-hex-z",
    ] {
        let refused = identify(&data, bad);
        assert!(
            matches!(refused, Err(BackupError::Refused(_))),
            "{bad:?}: {refused:?}"
        );
    }
    assert_eq!(identity(&data)?, None);
    std::fs::remove_dir_all(data)?;
    Ok(())
}
