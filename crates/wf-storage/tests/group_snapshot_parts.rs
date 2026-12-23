//! A replicated group's snapshot parts (ADR-022): a snapshot names a part in
//! place of its bytes, a later one names it again without writing it, a
//! reader gets the bytes inlined, and a part goes once no kept snapshot
//! names it and no reader holds it; read parted (ADR-023), the parts the
//! reader holds are named only.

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
        "wf-group-parts-{}-{nanos}-{}-{tag}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    std::fs::create_dir(&path)?;
    Ok(path)
}

fn read(store: &GroupSnapshots, id: u64) -> TestResult<Vec<u8>> {
    let mut source = store.open(id)?;
    let mut bytes = Vec::new();
    source.read_to_end(&mut bytes)?;
    assert_eq!(source.length(), u64::try_from(bytes.len())?);
    Ok(bytes)
}

fn parts(path: &Path) -> TestResult<usize> {
    match std::fs::read_dir(path.join("parts")) {
        Ok(entries) => Ok(entries.count()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(0),
        Err(error) => Err(error.into()),
    }
}

fn stored(path: &Path, id: u64) -> TestResult<u64> {
    Ok(std::fs::metadata(path.join(format!("{id:020}.gsnap")))?.len())
}

#[test]
fn a_later_snapshot_names_a_part_again_without_writing_it() -> TestResult {
    let path = directory("reuse")?;
    let store = GroupSnapshots::open(&path)?;
    let big = vec![7; 2 * 1024 * 1024];
    let mut sink = store.create(1)?;
    sink.write_all(b"head")?;
    let part = sink.part(&big)?.ok_or("the store keeps parts")?;
    sink.write_all(b"tail")?;
    assert_eq!(sink.finish()?, 2 * 1024 * 1024 + 8);
    store.adopt(1)?;
    let mut sink = store.create(2)?;
    sink.write_all(b"again")?;
    assert!(sink.reuse(part)?, "the part an adopted snapshot names");
    sink.finish()?;
    store.adopt(2)?;
    let mut expected = b"again".to_vec();
    expected.extend_from_slice(&big);
    assert_eq!(read(&store, 2)?, expected);
    assert!(stored(&path, 2)? < 1024, "the part is named, not written");
    assert_eq!(parts(&path)?, 1);
    // Reopened, a new part gets a new id.
    let store = GroupSnapshots::open(&path)?;
    let mut sink = store.create(3)?;
    let next = sink.part(b"new")?.ok_or("the store keeps parts")?;
    assert!(next > part);
    Ok(())
}

#[test]
fn a_part_no_kept_snapshot_names_goes_and_cannot_be_named_again() -> TestResult {
    let path = directory("collect")?;
    let store = GroupSnapshots::open(&path)?;
    let mut sink = store.create(1)?;
    let part = sink
        .part(b"finished flows")?
        .ok_or("the store keeps parts")?;
    sink.finish()?;
    store.adopt(1)?;
    let mut sink = store.create(2)?;
    sink.write_all(b"without it")?;
    sink.finish()?;
    store.adopt(2)?;
    assert_eq!(parts(&path)?, 0, "no kept snapshot names it");
    let mut sink = store.create(3)?;
    assert!(!sink.reuse(part)?);
    Ok(())
}

#[test]
fn an_open_reader_keeps_its_parts() -> TestResult {
    let path = directory("reader")?;
    let store = GroupSnapshots::open(&path)?;
    let mut sink = store.create(1)?;
    sink.part(b"held while read")?;
    sink.finish()?;
    store.adopt(1)?;
    let mut reading = store.open(1)?;
    let mut sink = store.create(2)?;
    sink.write_all(b"newer")?;
    sink.finish()?;
    store.adopt(2)?;
    let mut bytes = Vec::new();
    reading.read_to_end(&mut bytes)?;
    assert_eq!(bytes, b"held while read");
    drop(reading);
    // The next adoption takes it.
    let mut sink = store.create(3)?;
    sink.write_all(b"newest")?;
    sink.finish()?;
    store.adopt(3)?;
    assert_eq!(parts(&path)?, 0);
    Ok(())
}

#[test]
fn a_damaged_part_fails_the_read_that_reaches_its_end() -> TestResult {
    let path = directory("damaged")?;
    let store = GroupSnapshots::open(&path)?;
    let mut sink = store.create(1)?;
    sink.part(&vec![3; 64 * 1024])?;
    sink.finish()?;
    store.adopt(1)?;
    let entry = std::fs::read_dir(path.join("parts"))?
        .next()
        .ok_or("no part")??;
    let mut bytes = std::fs::read(entry.path())?;
    let middle = bytes.len() / 2;
    if let Some(byte) = bytes.get_mut(middle) {
        *byte ^= 0xff;
    }
    std::fs::write(entry.path(), &bytes)?;
    let mut source = store.open(1)?;
    let mut read = Vec::new();
    let error = source.read_to_end(&mut read).err();
    assert_eq!(
        error.map(|error| error.kind()),
        Some(std::io::ErrorKind::InvalidData)
    );
    Ok(())
}

#[test]
fn a_read_after_the_end_reads_nothing() -> TestResult {
    let path = directory("after-end")?;
    let store = GroupSnapshots::open(&path)?;
    let mut sink = store.create(7)?;
    sink.write_all(&vec![1; 200 * 1024])?;
    sink.part(b"and a part")?;
    let length = sink.finish()?;
    let mut source = store.open(7)?;
    let mut bytes = Vec::new();
    source.read_to_end(&mut bytes)?;
    assert_eq!(u64::try_from(bytes.len())?, length);
    let mut more = [0; 16];
    assert_eq!(source.read(&mut more)?, 0, "the end, checked once");
    assert_eq!(source.read(&mut more)?, 0);
    Ok(())
}

#[test]
fn a_parted_read_names_the_parts_the_reader_holds_and_sends_the_rest() -> TestResult {
    let path = directory("parted")?;
    let store = GroupSnapshots::open(&path)?;
    let mut sink = store.create(1)?;
    sink.write_all(b"head")?;
    let part = sink.part(b"finished")?.ok_or("the store keeps parts")?;
    sink.write_all(b"tail")?;
    sink.finish()?;
    let read = |held: &[u64]| -> TestResult<Vec<u8>> {
        let mut source = store.open_parted(1, held)?.ok_or("the store keeps parts")?;
        let mut bytes = Vec::new();
        source.read_to_end(&mut bytes)?;
        assert_eq!(source.length(), u64::try_from(bytes.len())?);
        Ok(bytes)
    };
    let inline = |bytes: &[u8]| -> TestResult<Vec<u8>> {
        let mut item = vec![0];
        item.extend_from_slice(&u32::try_from(bytes.len())?.to_be_bytes());
        item.extend_from_slice(bytes);
        Ok(item)
    };
    let mut sent = inline(b"head")?;
    sent.push(2);
    sent.extend_from_slice(&part.to_be_bytes());
    sent.extend_from_slice(&8_u64.to_be_bytes());
    sent.extend_from_slice(b"finished");
    sent.extend(inline(b"tail")?);
    assert_eq!(read(&[])?, sent);
    let mut named = inline(b"head")?;
    named.push(1);
    named.extend_from_slice(&part.to_be_bytes());
    named.extend(inline(b"tail")?);
    assert_eq!(read(&[part])?, named);
    Ok(())
}

/// A stopping member's store may still rename a part it wrote as the store
/// opened next on its directory cleans up (ADR-018: a stop waits for its
/// snapshot work only so long): the temp file found may be gone by its
/// removal, and the id it had is not given out again, so the late rename
/// lands on no part the new store writes.
#[test]
fn an_id_a_stopped_store_left_writing_is_not_given_out_again() -> TestResult {
    let path = directory("left")?;
    let parts = path.join("parts");
    std::fs::create_dir_all(&parts)?;
    std::fs::write(parts.join(format!("{:020}.part", 0)), b"earlier")?;
    std::fs::write(parts.join(format!("{:020}.part.tmp", 1)), b"in flight")?;
    let store = GroupSnapshots::open(&path)?;
    let mut sink = store.create(1)?;
    let part = sink.part(&[3; 64])?.ok_or("the store keeps parts")?;
    assert!(part > 1, "part {part} reuses an id a stopped store had");
    Ok(())
}

/// Multiple parts written in one snapshot stage without syncing individually,
/// commit at `finish`, and an unfinished sink removes its staged `.part.tmp`
/// files on drop.
#[test]
fn multiple_staged_parts_commit_whole_and_aborted_sink_cleans_temps() -> TestResult {
    let path = directory("staged-multi")?;
    let store = GroupSnapshots::open(&path)?;
    let mut sink = store.create(1)?;
    let mut expected = Vec::new();
    let mut ids = Vec::new();
    for idx in 0_u8..12 {
        let body = vec![idx.wrapping_add(1); 16 * 1024];
        let id = sink.part(&body)?.ok_or("the store keeps parts")?;
        ids.push(id);
        expected.extend_from_slice(&body);
    }
    assert_eq!(sink.finish()?, u64::try_from(expected.len())?);
    store.adopt(1)?;
    assert_eq!(read(&store, 1)?, expected);
    assert_eq!(parts(&path)?, ids.len());

    // An aborted sink cleans up its staged `.part.tmp` files on drop.
    let mut aborted = store.create(2)?;
    aborted.part(b"uncommitted-1")?;
    aborted.part(b"uncommitted-2")?;
    drop(aborted);
    assert_eq!(
        parts(&path)?,
        ids.len(),
        "aborted sink must leave no staged temp parts behind"
    );
    Ok(())
}

fn staged(path: &Path) -> TestResult<usize> {
    let mut count = 0;
    for entry in std::fs::read_dir(path.join("parts"))? {
        if entry?.file_name().to_string_lossy().ends_with(".part.tmp") {
            count += 1;
        }
    }
    Ok(count)
}

/// A follower installing a big snapshot receives every part it names. Each
/// staged part keeps its file open until committed, so a snapshot of many
/// parts must commit them as it goes, or it runs out of file descriptors
/// (256 by default on macOS, 1024 on Linux) and never finishes.
#[test]
fn a_snapshot_of_many_parts_keeps_few_staged_at_once() -> TestResult {
    let path = directory("staged-bound")?;
    let store = GroupSnapshots::open(&path)?;
    let mut sink = store.create(1)?;
    let mut expected = Vec::new();
    for index in 0_u32..200 {
        let body = index.to_be_bytes().repeat(256);
        sink.part(&body)?.ok_or("the store keeps parts")?;
        expected.extend_from_slice(&body);
        let open = staged(&path)?;
        assert!(open <= 64, "{open} parts staged at once after part {index}");
    }
    assert_eq!(sink.finish()?, u64::try_from(expected.len())?);
    store.adopt(1)?;
    assert_eq!(read(&store, 1)?, expected);
    assert_eq!((parts(&path)?, staged(&path)?), (200, 0));
    Ok(())
}

/// A rename that fails while a snapshot commits its staged parts (a name
/// taken by a directory stands for a full disk or a lost directory) must
/// not leave the parts' temp files behind: they would sit on the disk,
/// exactly when it is full, until the next restart.
#[test]
fn a_failed_part_commit_leaves_no_temp_files() -> TestResult {
    let path = directory("commit-fails")?;
    let store = GroupSnapshots::open(&path)?;
    // Part 1's final name is taken by a directory that is not empty.
    let taken = path.join("parts").join(format!("{:020}.part", 1));
    std::fs::create_dir_all(&taken)?;
    std::fs::write(taken.join("in the way"), b"x")?;
    let mut sink = store.create(1)?;
    for index in 0_u8..3 {
        sink.part(&[index; 4096])?.ok_or("the store keeps parts")?;
    }
    assert_eq!(staged(&path)?, 3, "the parts wait for the commit");
    assert!(sink.finish().is_err(), "the rename onto a directory fails");
    assert_eq!(staged(&path)?, 0, "a failed commit leaves its temps behind");
    Ok(())
}

/// A closed store leaves its temp files to the store opened next, which
/// removes them (ADR-018: a stopping member's write may still rename one).
#[test]
fn a_closed_store_leaves_its_temp_files_to_the_store_opened_next() -> TestResult {
    let path = directory("commit-closed")?;
    let store = GroupSnapshots::open(&path)?;
    let mut sink = store.create(1)?;
    sink.part(&[1; 4096])?.ok_or("the store keeps parts")?;
    sink.part(&[2; 4096])?.ok_or("the store keeps parts")?;
    store.close();
    assert!(sink.finish().is_err(), "a closed store finishes nothing");
    assert_eq!(staged(&path)?, 2, "the closed store leaves its temps alone");
    drop(GroupSnapshots::open(&path)?);
    assert_eq!(staged(&path)?, 0, "the store opened next removes them");
    Ok(())
}

/// A snapshot that does not finish leaves none of the parts it wrote: they
/// are named by no snapshot, and nothing collects them until a later one is
/// adopted (never, while the disk stays full). A part it reused from a kept
/// snapshot stays.
#[test]
fn a_snapshot_that_fails_leaves_none_of_the_parts_it_wrote() -> TestResult {
    let path = directory("fails-parts")?;
    let store = GroupSnapshots::open(&path)?;
    let mut first = store.create(1)?;
    let kept = first.part(b"kept")?.ok_or("the store keeps parts")?;
    first.finish()?;
    store.adopt(1)?;
    // Snapshot 2 reuses `kept` and writes 70 parts: 1..=64 commit at the
    // first batch; part 67's name is taken by a directory so finish fails.
    let taken = path.join("parts").join(format!("{:020}.part", 67));
    std::fs::create_dir_all(&taken)?;
    std::fs::write(taken.join("in the way"), b"x")?;
    let mut sink = store.create(2)?;
    assert!(sink.reuse(kept)?, "the part snapshot 1 names");
    for index in 0_u8..70 {
        sink.part(&[index; 1024])?.ok_or("the store keeps parts")?;
    }
    assert!(sink.finish().is_err(), "the rename onto a directory fails");
    // The kept part and the directory in the way are all that is left.
    assert_eq!((parts(&path)?, staged(&path)?), (2, 0));
    assert_eq!(read(&store, 1)?, b"kept");
    Ok(())
}

/// A part a snapshot wrote can be named by another once it is committed
/// (its id reaches the caller as soon as it is written): the snapshot that
/// does not finish must not take it from the one that did.
#[test]
fn a_failed_snapshot_leaves_a_part_another_snapshot_reused() -> TestResult {
    let path = directory("fails-reused")?;
    let store = GroupSnapshots::open(&path)?;
    let mut failing = store.create(1)?;
    let mut first = None;
    for index in 0_u8..64 {
        let id = failing
            .part(&[index; 1024])?
            .ok_or("the store keeps parts")?;
        first = first.or(Some(id));
    }
    assert_eq!((parts(&path)?, staged(&path)?), (64, 0));
    let first = first.ok_or("a part was written")?;
    let mut other = store.create(2)?;
    assert!(other.reuse(first)?, "a part in place, though not yet named");
    drop(failing);
    other.finish()?;
    store.adopt(2)?;
    assert_eq!(parts(&path)?, 1, "only the part the other names is left");
    assert_eq!(read(&store, 2)?, vec![0; 1024]);
    Ok(())
}

/// A closed store leaves the parts of an unfinished snapshot, the ones in
/// place too, to the store opened next: a stopping member's write may still
/// rename one (ADR-018), and nothing here may delete under it.
#[test]
fn a_closed_store_leaves_the_parts_of_an_unfinished_snapshot_to_the_next() -> TestResult {
    let path = directory("fails-closed")?;
    let store = GroupSnapshots::open(&path)?;
    let mut sink = store.create(1)?;
    for index in 0_u8..66 {
        sink.part(&[index; 1024])?.ok_or("the store keeps parts")?;
    }
    assert_eq!((parts(&path)?, staged(&path)?), (66, 2));
    store.close();
    drop(sink);
    assert_eq!((parts(&path)?, staged(&path)?), (66, 2), "left alone");
    drop(GroupSnapshots::open(&path)?);
    assert_eq!(parts(&path)?, 0, "the store opened next removes them");
    Ok(())
}

/// The snapshot that reused the part may finish, be adopted and be dropped
/// before the one that wrote it is: the part is named by an adopted snapshot
/// then, and holds are gone, so only a rule that remembers the reuse keeps it.
#[test]
fn a_failed_snapshot_leaves_a_part_an_adopted_snapshot_reused() -> TestResult {
    let path = directory("fails-adopted")?;
    let store = GroupSnapshots::open(&path)?;
    let mut failing = store.create(1)?;
    let mut first = None;
    for index in 0_u8..64 {
        let id = failing
            .part(&[index; 1024])?
            .ok_or("the store keeps parts")?;
        first = first.or(Some(id));
    }
    let first = first.ok_or("a part was written")?;
    let mut other = store.create(2)?;
    assert!(other.reuse(first)?, "a part in place, though not yet named");
    other.finish()?;
    store.adopt(2)?;
    drop(failing);
    assert_eq!(
        read(&store, 2)?,
        vec![0; 1024],
        "the adopted snapshot's part"
    );
    assert_eq!(parts(&path)?, 1);
    Ok(())
}

/// Two snapshots that both fail leave the part one reused from the other to
/// the next collection, which knows what the kept snapshots name.
#[test]
fn a_part_two_failed_snapshots_shared_is_left_to_the_next_collection() -> TestResult {
    let path = directory("fails-shared")?;
    let store = GroupSnapshots::open(&path)?;
    let mut failing = store.create(1)?;
    let mut first = None;
    for index in 0_u8..64 {
        let id = failing
            .part(&[index; 1024])?
            .ok_or("the store keeps parts")?;
        first = first.or(Some(id));
    }
    let first = first.ok_or("a part was written")?;
    let mut other = store.create(2)?;
    assert!(other.reuse(first)?);
    drop(failing);
    drop(other);
    assert_eq!(parts(&path)?, 1, "left to the next collection");
    drop(GroupSnapshots::open(&path)?);
    assert_eq!(parts(&path)?, 0, "no kept snapshot names it");
    Ok(())
}

/// A failed `reuse` of a part that is not yet committed (still staged) must
/// not mark it shared, so dropping its writer still cleans it up.
#[test]
fn a_failed_reuse_of_an_uncommitted_part_does_not_pin_it_on_drop() -> TestResult {
    let path = directory("fails-reuse-staged")?;
    let store = GroupSnapshots::open(&path)?;
    let mut failing = store.create(1)?;
    let first = failing
        .part(&[1_u8; 1024])?
        .ok_or("the store keeps parts")?;
    // Part `first` is still staged (.part.tmp), not yet committed (.part).
    let mut other = store.create(2)?;
    assert!(!other.reuse(first)?, "staged part cannot be reused yet");
    drop(other);
    // Commit batch 1..=64, then drop `failing` unfinished.
    for index in 1_u8..64 {
        failing
            .part(&[index; 1024])?
            .ok_or("the store keeps parts")?;
    }
    assert_eq!((parts(&path)?, staged(&path)?), (64, 0));
    drop(failing);
    assert_eq!(
        parts(&path)?,
        0,
        "a failed reuse must not leave the part orphaned"
    );
    Ok(())
}

/// A base of a member's backup is its newest snapshot with the parts it names,
/// held while the store goes on (ADR-052).
#[test]
fn a_backup_holds_the_newest_snapshot_and_the_parts_it_names() -> TestResult {
    let data = directory("held")?;
    let path = data.join("group-snapshots");
    let store = GroupSnapshots::open(&path)?;
    assert!(store.hold(&data)?.is_none());
    assert_eq!(store.adopted()?, None);
    let mut sink = store.create(1)?;
    let kept = sink.part(b"kept")?.ok_or("the store keeps parts")?;
    let left = sink.part(b"left")?.ok_or("the store keeps parts")?;
    sink.finish()?;
    store.adopt(1)?;
    let mut sink = store.create(2)?;
    assert!(sink.reuse(kept)?);
    assert!(sink.reuse(kept)?, "named twice");
    sink.write_all(b"inline")?;
    sink.finish()?;
    store.adopt(2)?;
    // Finished and not adopted: not the newest yet.
    store.create(3)?.finish()?;
    assert_eq!(store.adopted()?, Some(2));
    let (newest, links) = store.hold(&data)?.ok_or("no snapshot")?;
    assert_eq!(newest, 2);
    let held: Vec<&str> = links.files().iter().map(|file| &*file.path).collect();
    assert_eq!(
        held,
        [
            format!("group-snapshots/{:020}.gsnap", 2),
            format!("group-snapshots/parts/{kept:020}.part"),
        ]
    );
    store.adopt(3)?;
    assert_eq!(parts(&path)?, 0, "{left} went with its snapshot");
    // What is held is a store of its own.
    let copy = directory("held-copy")?;
    for file in links.files() {
        let to = copy.join(&file.path);
        std::fs::create_dir_all(to.parent().ok_or("no parent")?)?;
        std::fs::copy(&file.held, to)?;
    }
    let copied = GroupSnapshots::open(&copy.join("group-snapshots"))?;
    assert_eq!(copied.newest()?, Some(2));
    assert_eq!(read(&copied, 2)?, b"keptkeptinline");
    Ok(())
}
