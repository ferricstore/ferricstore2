//! Snapshot files (ADR-013): written whole or not at all, read back only when
//! the checksum holds, and removed oldest first.

use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use wf_storage::snapshot::files::{SnapshotError, SnapshotFiles};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

static NEXT: AtomicU64 = AtomicU64::new(0);

fn directory(tag: &str) -> TestResult<PathBuf> {
    let path = std::env::temp_dir().join(format!(
        "wf-snapshot-files-{}-{}-{tag}",
        unique_process(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    std::fs::create_dir(&path)?;
    Ok(path)
}

/// The process id and the time: ids repeat, and nextest runs each test in a
/// process of its own, so a reused id met an earlier run's directory.
fn unique_process() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    format!("{}-{nanos}", std::process::id())
}

fn names(path: &Path) -> TestResult<Vec<String>> {
    let mut names: Vec<String> = std::fs::read_dir(path)?
        .map(|entry| Ok(entry?.file_name().to_string_lossy().into_owned()))
        .collect::<TestResult<_>>()?;
    names.sort();
    Ok(names)
}

/// Writes snapshot `id` from `parts`, in order, as one body.
fn write(files: &SnapshotFiles, id: u64, parts: &[&[u8]]) -> Result<(), SnapshotError> {
    let length: usize = parts.iter().map(|part| part.len()).sum();
    let length = u64::try_from(length).map_err(|_| SnapshotError::Unavailable)?;
    let mut writing = files.begin(id, length)?;
    for part in parts {
        writing.add(part)?;
    }
    writing.finish()
}

/// The newest snapshot's id and body, read to its end.
fn read_newest(files: &SnapshotFiles) -> Result<Option<(u64, Vec<u8>)>, SnapshotError> {
    let Some((id, mut body)) = files.newest()? else {
        return Ok(None);
    };
    let mut bytes = Vec::new();
    body.read_to_end(&mut bytes)
        .map_err(|_| SnapshotError::Unavailable)?;
    Ok(Some((id, bytes)))
}

#[test]
fn the_newest_snapshot_reads_back_whole() -> TestResult {
    let root = directory("newest")?;
    let path = root.join("snapshots");
    let files = SnapshotFiles::open(&path)?;
    assert_eq!(read_newest(&files)?, None);
    write(&files, 1, &[b"first"])?;
    write(&files, 2, &[b"sec", b"", b"ond"])?;
    assert_eq!(files.ids()?, vec![1, 2]);
    assert_eq!(read_newest(&files)?, Some((2, b"second".to_vec())));
    let reopened = SnapshotFiles::open(&path)?;
    assert_eq!(read_newest(&reopened)?, Some((2, b"second".to_vec())));
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn a_damaged_or_misnamed_newest_snapshot_is_refused() -> TestResult {
    let root = directory("damaged")?;
    let files = SnapshotFiles::open(&root)?;
    write(&files, 1, &[b"older"])?;
    write(&files, 2, &[b"newest body"])?;
    let newest = root.join(names(&root)?.last().ok_or("no file")?);
    let mut bytes = std::fs::read(&newest)?;
    let middle = bytes.len() / 2;
    if let Some(byte) = bytes.get_mut(middle) {
        *byte ^= 0x40;
    }
    std::fs::write(&newest, &bytes)?;
    assert_eq!(read_newest(&files), Err(SnapshotError::Corrupt { id: 2 }));
    bytes.truncate(10);
    std::fs::write(&newest, &bytes)?;
    assert_eq!(read_newest(&files), Err(SnapshotError::Corrupt { id: 2 }));
    std::fs::remove_file(&newest)?;
    let first = root.join(names(&root)?.first().ok_or("no file")?);
    std::fs::rename(
        &first,
        first.with_file_name(
            names(&root)?
                .first()
                .ok_or("no file")?
                .replacen('1', "7", 1),
        ),
    )?;
    assert_eq!(read_newest(&files), Err(SnapshotError::Corrupt { id: 7 }));
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn a_leftover_temp_file_is_ignored_and_removed() -> TestResult {
    let root = directory("temp")?;
    let files = SnapshotFiles::open(&root)?;
    write(&files, 3, &[b"kept"])?;
    let name = names(&root)?.pop().ok_or("no file")?;
    std::fs::write(root.join(format!("{name}.tmp")), b"half written")?;
    std::fs::write(root.join("unrelated.txt"), b"left alone")?;
    let reopened = SnapshotFiles::open(&root)?;
    assert_eq!(reopened.ids()?, vec![3]);
    assert_eq!(read_newest(&reopened)?, Some((3, b"kept".to_vec())));
    assert_eq!(names(&root)?, vec![name, "unrelated.txt".to_owned()]);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

/// Each attempt has an id of its own, so the temp file of a write that fails
/// after it was created would be one more full snapshot on disk, until the
/// next open removes it: a disk that fills or a sync that fails is tried
/// again and again.
#[test]
fn a_write_that_fails_leaves_no_temp_file() -> TestResult {
    let root = directory("failed-write")?;
    let files = SnapshotFiles::open(&root)?;
    write(&files, 1, &[b"kept"])?;
    // A directory where snapshot 2 belongs: the rename refuses it.
    let blocked = format!("{:020}.snapshot", 2);
    std::fs::create_dir(root.join(&blocked))?;
    assert_eq!(
        write(&files, 2, &[b"refused"]),
        Err(SnapshotError::Unavailable)
    );
    assert_eq!(names(&root)?, vec![format!("{:020}.snapshot", 1), blocked]);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn missing_parent_directories_are_created() -> TestResult {
    let root = directory("nested")?;
    let files = SnapshotFiles::open(&root.join("data").join("snapshots"))?;
    write(&files, 1, &[b"x"])?;
    assert_eq!(files.ids()?, vec![1]);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn removal_keeps_the_named_snapshot_and_newer() -> TestResult {
    let root = directory("remove")?;
    let files = SnapshotFiles::open(&root)?;
    for id in 1..=4 {
        write(&files, id, &[b"x"])?;
    }
    files.remove_before(3)?;
    assert_eq!(files.ids()?, vec![3, 4]);
    std::fs::remove_dir_all(root)?;
    Ok(())
}

/// A directory that can be written but not opened for its sync (no read
/// permission), as the permission bits of a disk that refuses the sync
/// stand for: the snapshot is renamed into place, then the sync fails.
#[cfg(unix)]
#[test]
fn a_snapshot_whose_directory_sync_failed_is_in_place_and_says_so() -> TestResult {
    use std::os::unix::fs::PermissionsExt;

    let root = directory("unsynced")?;
    let files = SnapshotFiles::open(&root)?;
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o300))?;
    let opened = std::fs::File::open(&root).is_ok();
    let written = write(&files, 1, &[b"body"]);
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700))?;
    if opened {
        // Permission bits do not bind this user (root): nothing to refuse.
        return Ok(());
    }
    assert_eq!(written, Err(SnapshotError::Unsynced));
    assert_eq!(
        read_newest(&files)?,
        Some((1, b"body".to_vec())),
        "in place"
    );
    Ok(())
}

/// A directory that cannot be written refuses the snapshot before it is in
/// place: it is not visible.
#[cfg(unix)]
#[test]
fn a_snapshot_that_could_not_be_written_is_not_in_place() -> TestResult {
    use std::os::unix::fs::PermissionsExt;

    let root = directory("refused")?;
    let files = SnapshotFiles::open(&root)?;
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o500))?;
    let written = write(&files, 1, &[b"body"]);
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700))?;
    if written.is_ok() {
        // Permission bits do not bind this user (root).
        return Ok(());
    }
    assert_eq!(written, Err(SnapshotError::Unavailable));
    assert_eq!(files.ids()?, Vec::<u64>::new());
    Ok(())
}

/// Streaming `newest()` handles empty bodies, large multi-part bodies,
/// trailing bytes, corrupt magic, and absurd declared body lengths
/// without allocating based on an unvalidated header.
#[test]
fn newest_streaming_read_handles_empty_large_and_corrupt_files() -> TestResult {
    let root = directory("streaming")?;
    let files = SnapshotFiles::open(&root)?;

    // Empty body round-trips cleanly.
    write(&files, 1, &[])?;
    assert_eq!(read_newest(&files)?, Some((1, Vec::new())));

    // Large multi-part body round-trips cleanly.
    let head = vec![0xAA_u8; 64 * 1024];
    let tail = vec![0xBB_u8; 32 * 1024];
    write(&files, 2, &[&head, &tail])?;
    let mut expected = head;
    expected.extend_from_slice(&tail);
    assert_eq!(read_newest(&files)?, Some((2, expected)));

    // Trailing garbage byte is rejected as corrupt.
    let path = files.file(2);
    let original = std::fs::read(&path)?;
    let mut trailing = original.clone();
    trailing.push(0xFF);
    std::fs::write(&path, &trailing)?;
    assert_eq!(read_newest(&files), Err(SnapshotError::Corrupt { id: 2 }));

    // Corrupt magic is rejected as corrupt.
    let mut bad_magic = original.clone();
    if let Some(first) = bad_magic.first_mut() {
        *first ^= 0xFF;
    }
    std::fs::write(&path, &bad_magic)?;
    assert_eq!(read_newest(&files), Err(SnapshotError::Corrupt { id: 2 }));

    // Inflated header length (u64::MAX) is rejected before allocation.
    let mut bad_len = original;
    if let Some(len_field) = bad_len.get_mut(16..24) {
        len_field.copy_from_slice(&u64::MAX.to_be_bytes());
    }
    std::fs::write(&path, &bad_len)?;
    assert_eq!(read_newest(&files), Err(SnapshotError::Corrupt { id: 2 }));

    std::fs::remove_dir_all(root)?;
    Ok(())
}

/// A body that is not of the length it was begun with is not a snapshot,
/// and one that is not finished leaves nothing.
#[test]
fn a_snapshot_not_written_whole_is_not_in_place() -> TestResult {
    let root = directory("not-whole")?;
    let files = SnapshotFiles::open(&root)?;
    let mut long = files.begin(1, 4)?;
    long.add(b"body")?;
    assert_eq!(long.add(b"!"), Err(SnapshotError::Unavailable));
    drop(long);
    let mut short = files.begin(2, 4)?;
    short.add(b"bod")?;
    assert_eq!(names(&root)?.len(), 1, "its temp file");
    assert_eq!(short.finish(), Err(SnapshotError::Unavailable));
    assert_eq!(names(&root)?, Vec::<String>::new());
    std::fs::remove_dir_all(root)?;
    Ok(())
}

/// Three images whose blocks come in turns, past the room in memory: each
/// reads back in its own order, and what did not fit was never seen in the
/// directory.
#[test]
fn images_past_the_room_in_memory_are_gathered_out_of_it() -> TestResult {
    const ROOM: usize = 10_000;
    let root = directory("gathered")?;
    let files = SnapshotFiles::open(&root)?;
    for room in [ROOM, 0, usize::MAX] {
        let mut gathered = files.gather(3, room);
        let mut expected = [Vec::new(), Vec::new(), Vec::new()];
        for turn in 0..60_usize {
            let image = turn % 3;
            let block = vec![u8::try_from(turn)?; 700 + turn];
            expected[image].extend_from_slice(&block);
            gathered.push(image, block)?;
            assert!(gathered.held() <= room, "{} are held", gathered.held());
        }
        assert_eq!(names(&root)?, Vec::<String>::new());
        assert_eq!(gathered.push(3, vec![1]), Err(SnapshotError::Unavailable));
        for (image, expected) in expected.iter().enumerate() {
            assert_eq!(gathered.length(image), u64::try_from(expected.len())?);
            let mut read = Vec::new();
            gathered.take(image, |block| {
                read.extend_from_slice(block);
                Ok::<(), SnapshotError>(())
            })?;
            assert!(read == *expected, "image {image} reads back changed");
        }
        assert_eq!(gathered.held(), 0);
    }
    std::fs::remove_dir_all(root)?;
    Ok(())
}
