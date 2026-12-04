//! The users' file, `acl.conf` in the data directory (ADR-030), as Elixir
//! keeps it: written whole or not at all, readable by its owner only; read
//! up to 50 MB, never through a symbolic link.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use wf_storage::acl_file::{self, AclFileError};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

static NEXT: AtomicU64 = AtomicU64::new(0);

fn directory(tag: &str) -> TestResult<PathBuf> {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    let path = std::env::temp_dir().join(format!(
        "wf-acl-file-{}-{nanos}-{}-{tag}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    std::fs::create_dir(&path)?;
    Ok(path)
}

#[test]
fn a_saved_file_reads_back_and_replaces_the_last() -> TestResult {
    let path = directory("save")?;
    assert_eq!(acl_file::read(&path), Err(AclFileError::Missing));
    acl_file::save(&path, b"user default on nopass ~* &* +@all\n")?;
    acl_file::save(&path, b"user default off\n")?;
    assert_eq!(acl_file::read(&path)?, b"user default off\n".to_vec());
    let names: Vec<_> = std::fs::read_dir(&path)?
        .map(|entry| entry.map(|entry| entry.file_name()))
        .collect::<Result<_, _>>()?;
    assert_eq!(names, ["acl.conf"], "no temporary file is left");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(path.join("acl.conf"))?
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }
    Ok(())
}

#[cfg(unix)]
#[test]
fn a_symbolic_link_is_neither_read_nor_replaced() -> TestResult {
    let path = directory("link")?;
    std::fs::write(path.join("elsewhere"), b"user default off\n")?;
    std::os::unix::fs::symlink(path.join("elsewhere"), path.join("acl.conf"))?;
    assert_eq!(acl_file::read(&path), Err(AclFileError::Symlink));
    assert!(acl_file::save(&path, b"user default on\n").is_err());
    assert_eq!(
        std::fs::read(path.join("elsewhere"))?,
        b"user default off\n"
    );
    Ok(())
}

#[test]
fn a_file_over_50_mb_is_not_read() -> TestResult {
    let path = directory("large")?;
    let file = std::fs::File::create(path.join("acl.conf"))?;
    file.set_len(acl_file::MAX_BYTES + 1)?;
    assert_eq!(
        acl_file::read(&path),
        Err(AclFileError::TooLarge(acl_file::MAX_BYTES + 1))
    );
    assert_eq!(
        AclFileError::TooLarge(50_000_001).to_string(),
        "ERR ACL file too large (50000001 bytes, max 50000000)"
    );
    assert_eq!(
        AclFileError::Missing.to_string(),
        "ERR There is no ACL file to load"
    );
    Ok(())
}
