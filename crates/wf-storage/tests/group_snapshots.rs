//! A replicated group's snapshot files (ADR-018): written as a stream,
//! visible only once finished, the newest once adopted, and read back as a
//! stream whose end fails when the bytes changed.

use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use wf_ports::consensus::log::SnapshotStore;
use wf_storage::snapshot::files::group::GroupSnapshots;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

static NEXT: AtomicU64 = AtomicU64::new(0);

fn directory(tag: &str) -> TestResult<PathBuf> {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    let path = std::env::temp_dir().join(format!(
        "wf-group-snapshots-{}-{nanos}-{}-{tag}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    std::fs::create_dir(&path)?;
    Ok(path)
}

/// Writes snapshot `id` from `parts`, one write each, and finishes it.
fn write(store: &GroupSnapshots, id: u64, parts: &[&[u8]]) -> TestResult<u64> {
    let mut sink = store.create(id)?;
    for part in parts {
        sink.write_all(part)?;
    }
    Ok(sink.finish()?)
}

fn read(store: &GroupSnapshots, id: u64) -> TestResult<Vec<u8>> {
    let mut source = store.open(id)?;
    let mut bytes = Vec::new();
    source.read_to_end(&mut bytes)?;
    assert_eq!(source.length(), u64::try_from(bytes.len())?);
    Ok(bytes)
}

fn names(path: &Path) -> TestResult<Vec<String>> {
    let mut names = Vec::new();
    for entry in std::fs::read_dir(path)? {
        names.push(entry?.file_name().to_string_lossy().into_owned());
    }
    names.sort();
    Ok(names)
}

#[test]
fn a_snapshot_written_as_a_stream_reads_back_whole() -> TestResult {
    let path = directory("round-trip")?;
    let store = GroupSnapshots::open(&path)?;
    let big = vec![9; 3 * 1024 * 1024 + 17];
    assert_eq!(
        write(&store, 7, &[b"head", &big, b"tail"])?,
        3 * 1024 * 1024 + 25
    );
    let mut expected = b"head".to_vec();
    expected.extend_from_slice(&big);
    expected.extend_from_slice(b"tail");
    assert_eq!(read(&store, 7)?, expected);
    // Finished, not adopted: readable, not the newest.
    assert_eq!(store.newest()?, None);
    store.adopt(7)?;
    assert_eq!(store.newest()?, Some(7));
    assert_eq!(read(&GroupSnapshots::open(&path)?, 7)?, expected);
    Ok(())
}

#[test]
fn a_snapshot_not_finished_leaves_nothing() -> TestResult {
    let path = directory("unfinished")?;
    let store = GroupSnapshots::open(&path)?;
    {
        let mut sink = store.create(3)?;
        sink.write_all(b"half")?;
    }
    assert!(store.open(3).is_err());
    assert!(store.adopt(3).is_err());
    assert_eq!(names(&path)?, Vec::<String>::new());
    Ok(())
}

#[test]
fn adopting_keeps_one_and_any_finished_after_it() -> TestResult {
    let path = directory("adopt")?;
    let store = GroupSnapshots::open(&path)?;
    for id in [2, 3, 5, 9] {
        write(&store, id, &[format!("s{id}").as_bytes()])?;
    }
    store.adopt(2)?;
    store.adopt(5)?;
    // 2 was replaced and 3, finished before 5, is stale; 9, finished after
    // 5, is still to be installed.
    assert_eq!(store.newest()?, Some(5));
    assert!(store.open(2).is_err());
    assert!(store.open(3).is_err());
    assert_eq!(read(&store, 9)?, b"s9");
    // A restart forgets the finished one and keeps the adopted one.
    let reopened = GroupSnapshots::open(&path)?;
    assert!(reopened.open(9).is_err());
    assert_eq!(read(&reopened, 5)?, b"s5");
    assert_eq!(names(&path)?, vec!["00000000000000000005.gsnap".to_owned()]);
    Ok(())
}

#[test]
fn a_changed_byte_fails_the_read_that_reaches_the_end() -> TestResult {
    let path = directory("corrupt")?;
    let store = GroupSnapshots::open(&path)?;
    write(&store, 4, &[&vec![1; 64 * 1024]])?;
    store.adopt(4)?;
    let file = path.join("00000000000000000004.gsnap");
    let mut bytes = std::fs::read(&file)?;
    let middle = bytes.len() / 2;
    if let Some(byte) = bytes.get_mut(middle) {
        *byte ^= 0xff;
    }
    std::fs::write(&file, &bytes)?;
    let mut source = store.open(4)?;
    let mut read = Vec::new();
    let error = source.read_to_end(&mut read).err();
    assert_eq!(
        error.map(|error| error.kind()),
        Some(std::io::ErrorKind::InvalidData)
    );
    // A truncated file is refused when opened.
    std::fs::write(&file, bytes.get(..bytes.len() - 1).unwrap_or_default())?;
    assert!(store.open(4).is_err());
    Ok(())
}

#[test]
fn a_file_that_names_another_snapshot_or_format_is_refused() -> TestResult {
    let path = directory("header")?;
    let store = GroupSnapshots::open(&path)?;
    write(&store, 6, &[b"six"])?;
    store.adopt(6)?;
    // The same bytes under another id name the snapshot they were.
    std::fs::copy(
        path.join("00000000000000000006.gsnap"),
        path.join("00000000000000000008.gsnap"),
    )?;
    assert!(store.open(8).is_err());
    // Another format's magic bytes, at the same length.
    let file = path.join("00000000000000000006.gsnap");
    let mut bytes = std::fs::read(&file)?;
    if let Some(byte) = bytes.first_mut() {
        *byte ^= 0xff;
    }
    std::fs::write(&file, &bytes)?;
    assert!(store.open(6).is_err());
    Ok(())
}

/// A stopping member closes its store: its work still in flight (a
/// snapshot being written, one about to be adopted) and any that starts
/// later are refused and leave the directory as it was, so a member opened
/// on it next is not raced by the one that stopped.
#[test]
fn a_closed_store_leaves_its_directory_as_it_was() -> TestResult {
    let path = directory("closed")?;
    let store = GroupSnapshots::open(&path)?;
    write(&store, 3, &[b"adopted"])?;
    store.adopt(3)?;
    write(&store, 4, &[b"finished"])?;
    let mut sink = store.create(5)?;
    sink.write_all(b"in flight")?;
    let before = names(&path)?;
    store.close();
    assert!(sink.finish().is_err());
    assert!(store.adopt(4).is_err());
    assert!(store.create(6).is_err());
    assert_eq!(names(&path)?, before);
    assert_eq!(read(&store, 3)?, b"adopted");
    Ok(())
}

/// Two writes of the same snapshot at once, as a member's own build of
/// index N and its fetch of a follower's snapshot of index N meet once it
/// leads: each finishes whole, and the snapshot reads back as one of them.
/// They shared a temp file, so the second truncated the first's and the
/// later finish found the file renamed away (stress, 5 Dec: a leader
/// stopped on "snapshot 80: No such file or directory").
#[test]
fn two_writes_of_one_snapshot_at_once_each_finish_whole() -> TestResult {
    let path = directory("same-id")?;
    let store = GroupSnapshots::open(&path)?;
    for first_finishes_first in [true, false] {
        let id = if first_finishes_first { 80 } else { 81 };
        let mut first = store.create(id)?;
        first.write_all(b"built by this member")?;
        let mut second = store.create(id)?;
        second.write_all(b"fetched from a follower")?;
        first.write_all(b", whole")?;
        let (finished_first, finished_second) = if first_finishes_first {
            (first.finish(), second.finish())
        } else {
            let second = second.finish();
            (first.finish(), second)
        };
        assert!(finished_first.is_ok(), "{finished_first:?}");
        assert!(finished_second.is_ok(), "{finished_second:?}");
        let bytes = read(&store, id)?;
        assert!(
            bytes == b"built by this member, whole" || bytes == b"fetched from a follower",
            "{:?}",
            String::from_utf8_lossy(&bytes)
        );
    }
    assert!(
        names(&path)?
            .iter()
            .all(|name| !name.ends_with(".gsnap.tmp")),
        "no temp file left: {:?}",
        names(&path)?
    );
    // A write left by a store that closed goes when the store next opens;
    // the adopted snapshot stays.
    store.adopt(81)?;
    let mut left = store.create(82)?;
    left.write_all(b"cut short")?;
    store.close();
    drop(left);
    assert!(
        names(&path)?
            .iter()
            .any(|name| name.ends_with(".gsnap.tmp"))
    );
    let reopened = GroupSnapshots::open(&path)?;
    assert!(
        names(&path)?
            .iter()
            .all(|name| !name.ends_with(".gsnap.tmp")),
        "{:?}",
        names(&path)?
    );
    assert_eq!(reopened.newest()?, Some(81));
    assert!(
        read(&reopened, 81)?.starts_with(b"built") || read(&reopened, 81)?.starts_with(b"fetched")
    );
    std::fs::remove_dir_all(path)?;
    Ok(())
}

/// A finished snapshot an earlier write left (fetched from a follower and
/// never adopted, its part copies since collected) is replaced by a later
/// write of the same snapshot, whose bytes read back. Keeping the first
/// instead let a member adopt the stale file (CI, 5 Dec: a member that led
/// "took no snapshot after 45").
#[test]
fn a_later_write_replaces_a_finished_snapshot_left_behind() -> TestResult {
    let path = directory("left-finished")?;
    let store = GroupSnapshots::open(&path)?;
    write(&store, 70, &[b"fetched, never adopted"])?;
    write(&store, 70, &[b"built here"])?;
    assert_eq!(read(&store, 70)?, b"built here");
    store.adopt(70)?;
    assert_eq!(store.newest()?, Some(70));
    assert_eq!(read(&store, 70)?, b"built here");
    std::fs::remove_dir_all(path)?;
    Ok(())
}

fn verify_open_once(
    store: &GroupSnapshots,
    id: u64,
    expected: &[u8],
    parted: bool,
) -> Result<(), String> {
    let mut source = if parted {
        store
            .open_parted(id, &[])
            .map_err(|error| format!("open_parted {id}: {error}"))?
            .ok_or_else(|| format!("open_parted {id} returned None"))?
    } else {
        store
            .open(id)
            .map_err(|error| format!("open {id}: {error}"))?
    };
    let mut got = Vec::new();
    source
        .read_to_end(&mut got)
        .map_err(|error| format!("read {id}: {error}"))?;
    if !parted && got.as_slice() != expected {
        return Err(format!("snapshot {id} body mismatch"));
    }
    if u64::try_from(got.len()).ok() != Some(source.length()) {
        return Err(format!("snapshot {id} length mismatch"));
    }
    Ok(())
}

fn verify_open_loop(store: &GroupSnapshots, id: u64, expected: &[u8]) -> Result<(), String> {
    for iter in 0..32_u32 {
        verify_open_once(store, id, expected, iter % 2 == 1)?;
    }
    Ok(())
}

/// Opening a snapshot (`open` and `open_parted`) while another thread renames
/// it from `FINISHED` to `ADOPTED` must retry `ADOPTED` instead of failing
/// with a spurious `NotFound`.
#[test]
fn open_and_open_parted_survive_concurrent_finished_to_adopted_rename() -> TestResult {
    use std::sync::{Arc, Barrier};

    let path = directory("open-adopt-race")?;
    let store = Arc::new(GroupSnapshots::open(&path)?);

    for id in 1_u64..=24 {
        let payload = format!("snapshot-body-{id:04}").into_bytes();
        let part_bytes = vec![u8::try_from(id)?; 1024];
        let mut sink = store.create(id)?;
        sink.write_all(&payload)?;
        let _part_id = sink.part(&part_bytes)?;
        sink.finish()?;

        let mut expected = payload;
        expected.extend_from_slice(&part_bytes);

        let barrier = Arc::new(Barrier::new(2));
        let reader_store = Arc::clone(&store);
        let reader_barrier = Arc::clone(&barrier);
        let reader = std::thread::spawn(move || -> Result<(), String> {
            reader_barrier.wait();
            verify_open_loop(&reader_store, id, &expected)
        });

        barrier.wait();
        store.adopt(id)?;
        reader
            .join()
            .map_err(|_| "reader thread panicked")?
            .map_err(std::io::Error::other)?;
    }

    std::fs::remove_dir_all(path)?;
    Ok(())
}
