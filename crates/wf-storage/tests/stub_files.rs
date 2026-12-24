//! Stub files (ADR-021): chunks appended by a snapshot read back once it is
//! written, an abandoned attempt's appends are dropped, opening keeps only
//! what the loaded snapshot names, and a damaged chunk is refused.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use wf_storage::snapshot::files::SnapshotError;
use wf_storage::snapshot::files::stubs::StubFiles;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

static NEXT: AtomicU64 = AtomicU64::new(0);

fn directory(tag: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    std::env::temp_dir().join(format!(
        "wf-stub-files-{}-{nanos}-{}-{tag}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ))
}

fn names(path: &Path) -> TestResult<Vec<String>> {
    let mut names: Vec<String> = std::fs::read_dir(path)?
        .map(|entry| Ok(entry?.file_name().to_string_lossy().into_owned()))
        .collect::<TestResult<_>>()?;
    names.sort();
    Ok(names)
}

/// The chunks of a stub file up to `length`, when they are all there.
fn read(files: &StubFiles, hour: u64, length: u64) -> Result<Option<Vec<Vec<u8>>>, SnapshotError> {
    let mut chunks = Vec::new();
    let whole = files.read(hour, length, |chunk| {
        chunks.push(chunk.to_vec());
        Ok::<_, SnapshotError>(())
    })?;
    Ok(whole.then_some(chunks))
}

fn named(files: &StubFiles) -> Vec<(u64, u64)> {
    files.lengths().into_iter().collect()
}

#[test]
fn written_chunks_read_back_and_abandoned_ones_are_dropped() -> TestResult {
    let path = directory("written");
    let mut files = StubFiles::open(&path)?;
    files.append(7, b"first")?;
    files.append(7, b"second")?;
    files.append(9, b"other hour")?;
    files.sync()?;
    let first = named(&files);
    files.written(&first)?;
    files.append(7, b"abandoned")?;
    files.sync()?;
    files.abandon();
    files.append(7, b"third")?;
    files.sync()?;
    let second = named(&files);
    files.written(&second)?;
    let seven = second.iter().find(|(hour, _)| *hour == 7).ok_or("hour 7")?;
    assert_eq!(
        read(&files, 7, seven.1)?,
        Some(vec![
            b"first".to_vec(),
            b"second".to_vec(),
            b"third".to_vec()
        ])
    );
    let nine = second.iter().find(|(hour, _)| *hour == 9).ok_or("hour 9")?;
    assert_eq!(read(&files, 9, nine.1)?, Some(vec![b"other hour".to_vec()]));
    Ok(())
}

#[test]
fn a_written_snapshot_deletes_the_files_it_no_longer_names() -> TestResult {
    let path = directory("unnamed");
    let mut files = StubFiles::open(&path)?;
    files.append(1, b"old hour")?;
    files.append(2, b"new hour")?;
    files.sync()?;
    let both = named(&files);
    files.written(&both)?;
    assert_eq!(names(&path)?.len(), 2);
    let kept: Vec<(u64, u64)> = both.into_iter().filter(|(hour, _)| *hour == 2).collect();
    files.written(&kept)?;
    assert_eq!(names(&path)?, vec![format!("{:020}.stubs", 2)]);
    Ok(())
}

#[test]
fn opening_keeps_only_what_the_loaded_snapshot_names() -> TestResult {
    let path = directory("adopt");
    let (kept, extra) = {
        let mut files = StubFiles::open(&path)?;
        files.append(4, b"named")?;
        files.append(5, b"never named")?;
        files.sync()?;
        let kept = named(&files)
            .into_iter()
            .filter(|(hour, _)| *hour == 4)
            .collect::<Vec<_>>();
        // A later attempt that crashed before its snapshot was written.
        files.append(4, b"after the snapshot")?;
        files.sync()?;
        (kept, named(&files))
    };
    let mut files = StubFiles::open(&path)?;
    files.adopt(&kept)?;
    assert_eq!(names(&path)?, vec![format!("{:020}.stubs", 4)]);
    let length = kept.first().ok_or("hour 4")?.1;
    assert_eq!(read(&files, 4, length)?, Some(vec![b"named".to_vec()]));
    let longer = extra.iter().find(|(hour, _)| *hour == 4).ok_or("hour 4")?.1;
    assert_eq!(
        read(&files, 4, longer)?,
        None,
        "cut back to its named length"
    );
    files.append(4, b"next")?;
    files.sync()?;
    let next = named(&files);
    assert_eq!(
        read(&files, 4, next.first().ok_or("hour 4")?.1)?,
        Some(vec![b"named".to_vec(), b"next".to_vec()])
    );
    Ok(())
}

#[test]
fn a_damaged_chunk_is_refused() -> TestResult {
    let path = directory("damaged");
    let mut files = StubFiles::open(&path)?;
    files.append(3, b"stub bytes")?;
    files.sync()?;
    let length = named(&files).first().ok_or("hour 3")?.1;
    let file = path.join(format!("{:020}.stubs", 3));
    let mut bytes = std::fs::read(&file)?;
    let last = bytes.last_mut().ok_or("empty file")?;
    *last ^= 0xff;
    std::fs::write(&file, bytes)?;
    assert_eq!(read(&files, 3, length)?, None);
    Ok(())
}

/// A snapshot in place whose directory could not be synced may be the newest
/// after a crash, or the one before: no file is deleted, none is cut below
/// what it names, and the next attempt appends after it.
#[test]
fn a_kept_snapshot_keeps_its_lengths_and_every_file() -> TestResult {
    let path = directory("kept");
    let mut files = StubFiles::open(&path)?;
    files.append(5, b"early")?;
    files.append(7, b"first")?;
    files.sync()?;
    let first = named(&files);
    files.written(&first)?;
    files.append(7, b"second")?;
    files.append(9, b"later hour")?;
    files.sync()?;
    let second = named(&files);
    // The snapshot that names hours 7 and 9 only: hour 5's file is still
    // named by the one before.
    files.keep();
    assert_eq!(named(&files), second, "what it names is named");
    assert!(
        names(&path)?.iter().any(|name| name.contains('5')),
        "no file deleted"
    );
    // The next attempt fails, and is dropped: back to the kept lengths.
    files.append(7, b"abandoned")?;
    files.sync()?;
    files.abandon();
    files.append(7, b"third")?;
    files.sync()?;
    let third = named(&files);
    files.written(&third)?;
    let seven = third.iter().find(|(hour, _)| *hour == 7).ok_or("hour 7")?;
    assert_eq!(
        read(&files, 7, seven.1)?,
        Some(vec![
            b"first".to_vec(),
            b"second".to_vec(),
            b"third".to_vec()
        ]),
        "the second chunk was not cut"
    );
    Ok(())
}

/// A file's directory entry is synced by the next sync when the sync that
/// tried first failed: a snapshot may name the file by then.
#[cfg(unix)]
#[test]
fn a_failed_directory_sync_is_tried_again_by_the_next() -> TestResult {
    use std::os::unix::fs::PermissionsExt;

    let path = directory("created");
    let mut files = StubFiles::open(&path)?;
    let mode = |mode| std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode));
    mode(0o300)?;
    if std::fs::File::open(&path).is_ok() {
        // Permission bits do not bind this user (root).
        return mode(0o700).map_err(Into::into);
    }
    files.append(7, b"first")?;
    let refused = files.sync();
    files.abandon();
    // The file exists now, and its directory entry is not known to be
    // durable: the next sync is the one that makes it so.
    files.append(7, b"again")?;
    let again = files.sync();
    mode(0o700)?;
    assert!(refused.is_err(), "the directory could not be synced");
    assert!(again.is_err(), "its sync is tried again");
    files.append(7, b"later")?;
    files.sync()?;
    Ok(())
}
