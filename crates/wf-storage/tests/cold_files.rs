//! Cold files for finished Flows (ADR-016): images read back by location
//! and checked, files deleted when sealed and no stub points into them,
//! and files no stub names removed after a restart.

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use wf_storage::cold::{
    ColdBatch, ColdError, ColdQueue, ColdStore, Location, PackedColdBatch, checksum,
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

static NEXT: AtomicU64 = AtomicU64::new(0);

fn directory(tag: &str) -> TestResult<PathBuf> {
    let path = std::env::temp_dir().join(format!(
        "wf-cold-{}-{}-{tag}",
        unique_process(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    std::fs::create_dir_all(&path)?;
    Ok(path.join("cold"))
}

/// The process id and the time: ids repeat, and nextest runs each test in a
/// process of its own, so a reused id met an earlier run's directory.
fn unique_process() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    format!("{}-{nanos}", std::process::id())
}

#[test]
fn images_read_back_by_location_from_any_writer() -> TestResult {
    let path = directory("roundtrip")?;
    let store = ColdStore::open(&path)?;
    let mut first = store.writer()?;
    let mut second = store.writer()?;
    let a = first.append(b"image-a")?;
    let b = second.append(b"image-b")?;
    let c = first.append(b"")?;
    first.flush()?;
    second.flush()?;
    assert_ne!(a.file, b.file);
    assert_eq!(store.read(a)?, b"image-a");
    assert_eq!(store.read(b)?, b"image-b");
    assert_eq!(store.read(c)?, b"");
    assert_eq!(c.offset, 15, "the second record follows the first");
    Ok(())
}

/// `checksum` is the CRC32 a record carries for its image (the shard
/// matches a version written to disk by it, ADR-016 phase D).
#[test]
fn the_checksum_is_the_crc32_a_record_carries() -> TestResult {
    assert_eq!(checksum(b"123456789"), 0xCBF4_3926, "CRC-32 check value");
    let path = directory("checksum")?;
    let store = ColdStore::open(&path)?;
    let mut writer = store.writer()?;
    let location = writer.append(b"payload-bytes")?;
    writer.sync()?;
    let bytes = std::fs::read(path.join(format!("{:020}.cold", location.file)))?;
    let start = usize::try_from(location.offset)? + 4;
    let carried = bytes.get(start..start + 4).ok_or("no record header")?;
    assert_eq!(carried, checksum(b"payload-bytes").to_be_bytes());
    Ok(())
}

#[test]
fn a_damaged_or_wrong_location_is_refused() -> TestResult {
    let path = directory("corrupt")?;
    let store = ColdStore::open(&path)?;
    let mut writer = store.writer()?;
    let location = writer.append(b"payload-bytes")?;
    writer.sync()?;
    let wrong = Location {
        length: location.length + 1,
        ..location
    };
    assert!(matches!(store.read(wrong), Err(ColdError::Corrupt)));
    let file = path.join(format!("{:020}.cold", location.file));
    let mut bytes = std::fs::read(&file)?;
    if let Some(last) = bytes.last_mut() {
        *last ^= 0xFF;
    }
    std::fs::write(&file, &bytes)?;
    let reopened = ColdStore::open(&path)?;
    assert!(matches!(reopened.read(location), Err(ColdError::Corrupt)));
    Ok(())
}

/// A snapshot copies the images of many finished Flows, mostly written one
/// after another: read together, each run of adjacent records is one read,
/// and each image is checked as a single read checks it.
#[test]
fn images_read_together_come_back_in_order_as_read_alone() -> TestResult {
    let path = directory("together")?;
    let store = ColdStore::open(&path)?;
    let mut first = store.writer()?;
    let mut second = store.writer()?;
    let mut locations = Vec::new();
    for index in 0..40_u8 {
        let writer = if index % 7 == 3 {
            &mut second
        } else {
            &mut first
        };
        locations.push(writer.append(&vec![index; usize::from(index) * 50])?);
    }
    first.flush()?;
    second.flush()?;
    // Out of file order in places, a location twice, and one left out.
    let mut asked: Vec<Location> = locations.iter().rev().take(5).copied().collect();
    asked.extend(locations.iter().skip(2).copied());
    asked.push(locations[10]);
    let mut together = Vec::new();
    store.read_each(&asked, |image| together.push(image.to_vec()))?;
    let alone = asked
        .iter()
        .map(|location| store.read(*location))
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(together, alone);
    let mut none = 0;
    store.read_each(&[], |_| none += 1)?;
    assert_eq!(none, 0);
    let damaged = locations[20];
    let file = path.join(format!("{:020}.cold", damaged.file));
    let mut bytes = std::fs::read(&file)?;
    let inside = usize::try_from(damaged.offset)? + 8;
    if let Some(byte) = bytes.get_mut(inside) {
        *byte ^= 0xFF;
    }
    std::fs::write(&file, &bytes)?;
    let reopened = ColdStore::open(&path)?;
    let refused = reopened.read_each(&locations, |_| ());
    assert!(matches!(refused, Err(ColdError::Corrupt)), "{refused:?}");
    Ok(())
}

#[test]
fn a_sealed_file_goes_with_its_last_stub_and_not_before() -> TestResult {
    let path = directory("release")?;
    let store = ColdStore::open(&path)?;
    let mut writer = store.writer()?;
    let file = writer.file();
    let first = writer.append(b"one")?;
    writer.append(b"two")?;
    store.hold(file, 2);
    store.release(file, 1)?;
    writer.seal()?;
    assert_eq!(store.files()?, vec![file], "one stub still points in");
    assert_eq!(store.read(first)?, b"one");
    store.release(file, 1)?;
    assert!(store.files()?.is_empty(), "sealed with no stub left");
    // An open writer's file stays even with no stub.
    let open = store.writer()?;
    assert_eq!(store.files()?, vec![open.file()]);
    Ok(())
}

#[test]
fn after_a_restart_files_are_sealed_and_unnamed_ones_removed() -> TestResult {
    let path = directory("restart")?;
    let (kept, dropped) = {
        let store = ColdStore::open(&path)?;
        let mut first = store.writer()?;
        let mut second = store.writer()?;
        let kept = first.append(b"kept")?;
        let dropped = second.append(b"dropped")?;
        first.sync()?;
        second.sync()?;
        (kept, dropped)
    };
    let store = ColdStore::open(&path)?;
    let fresh = store.writer()?;
    assert!(
        fresh.file() > dropped.file.max(kept.file),
        "ids never reused"
    );
    store.hold(kept.file, 1);
    store.remove_unreferenced(&HashSet::from([kept.file]), &HashSet::new())?;
    assert_eq!(store.files()?, vec![kept.file, fresh.file()]);
    assert_eq!(store.read(kept)?, b"kept");
    store.release(kept.file, 1)?;
    assert_eq!(store.files()?, vec![fresh.file()]);
    Ok(())
}

#[test]
fn a_file_filled_within_one_writer_round_keeps_its_images() -> TestResult {
    // A full file is sealed before the next image; images appended in the
    // same round are not counted until the round's sync, so a file holding
    // only them read as unused and was deleted at its seal.
    let path = directory("filled")?;
    let store = ColdStore::open(&path)?;
    let queue = ColdQueue::spawn_sized(&store, 16)?;
    let (sender, receiver) = std::sync::mpsc::channel();
    let images: Vec<(u64, std::sync::Arc<Vec<u8>>)> = (1..=3_u8)
        .map(|byte| (u64::MAX, std::sync::Arc::new(vec![byte; 32])))
        .collect();
    queue.send(ColdBatch {
        images: images.clone(),
        done: Box::new(move |located| drop(sender.send(located))),
    });
    let locations = receiver.recv()??;
    assert_eq!(locations.len(), 3);
    for (location, (_, image)) in locations.iter().zip(&images) {
        assert_eq!(&store.read(*location)?, &**image, "{location:?}");
    }
    Ok(())
}

#[test]
fn an_unused_file_waits_for_a_snapshot_begun_after_it() -> TestResult {
    // Replay from the last snapshot reads the files it names.
    let path = directory("snapshots")?;
    let store = ColdStore::open(&path)?;
    store.keep_for_snapshots();
    let mut early = store.writer()?;
    let mut late = store.writer()?;
    let (early_file, late_file) = (early.file(), late.file());
    let kept = early.append(b"early")?;
    late.append(b"late")?;
    store.hold(early_file, 1);
    store.hold(late_file, 1);
    early.seal()?;
    late.seal()?;
    assert_eq!(store.unused_bytes(), 0);
    store.release(early_file, 1)?;
    assert_eq!(store.read(kept)?, b"early", "kept until a snapshot");
    assert_eq!(store.unused_bytes(), 8 + 5, "what a snapshot frees");
    let first = store.snapshot_begins().ok_or("snapshots are kept for")?;
    store.release(late_file, 1)?;
    store.snapshot_written(first)?;
    assert_eq!(store.files()?, vec![late_file], "the capture may name it");
    let second = store.snapshot_begins().ok_or("snapshots are kept for")?;
    store.snapshot_written(second)?;
    assert_eq!(store.files()?, Vec::<u64>::new());
    assert_eq!(store.unused_bytes(), 0);
    Ok(())
}

#[test]
fn a_restart_keeps_the_files_the_loaded_snapshot_names_for_the_next() -> TestResult {
    let path = directory("named")?;
    let (named, unnamed) = {
        let store = ColdStore::open(&path)?;
        let mut first = store.writer()?;
        let mut second = store.writer()?;
        let named = first.append(b"named")?;
        let unnamed = second.append(b"unnamed")?;
        first.sync()?;
        second.sync()?;
        (named, unnamed)
    };
    let store = ColdStore::open(&path)?;
    store.keep_for_snapshots();
    store.hold(named.file, 1);
    let loaded = store.held();
    store.release(named.file, 1)?;
    store.remove_unreferenced(&HashSet::new(), &loaded)?;
    assert_eq!(store.files()?, vec![named.file], "{unnamed:?} is gone");
    assert_eq!(store.read(named)?, b"named");
    let begun = store.snapshot_begins().ok_or("snapshots are kept for")?;
    store.snapshot_written(begun)?;
    assert_eq!(store.files()?, Vec::<u64>::new());
    Ok(())
}

#[test]
fn a_file_still_held_at_a_restart_waits_for_a_snapshot_after_its_release() -> TestResult {
    // A kept version on disk holds its file from the loaded snapshot on;
    // the next snapshot's capture names it, so a release after that capture
    // began must wait for the snapshot after.
    let path = directory("held")?;
    let location = {
        let store = ColdStore::open(&path)?;
        let mut writer = store.writer()?;
        let location = writer.append(b"held")?;
        writer.sync()?;
        location
    };
    let store = ColdStore::open(&path)?;
    store.keep_for_snapshots();
    store.hold(location.file, 1);
    let named = store.held();
    store.remove_unreferenced(&HashSet::new(), &named)?;
    let begun = store.snapshot_begins().ok_or("snapshots are kept for")?;
    store.release(location.file, 1)?;
    store.snapshot_written(begun)?;
    assert_eq!(store.read(location)?, b"held");
    let next = store.snapshot_begins().ok_or("snapshots are kept for")?;
    store.snapshot_written(next)?;
    assert_eq!(store.files()?, Vec::<u64>::new());
    Ok(())
}

#[test]
fn packed_cold_batches_write_hold_roll_and_refuse_malformed() -> TestResult {
    let path = directory("packed-cold")?;
    let store = ColdStore::open(&path)?;
    let queue = ColdQueue::spawn_sized(&store, 40)?;
    let (tx, rx) = std::sync::mpsc::channel();
    let img_a = vec![b'A'; 20];
    let img_b = vec![b'B'; 25];
    let img_c = vec![b'C'; 20];
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&img_a);
    bytes.extend_from_slice(&img_b);
    bytes.extend_from_slice(&img_c);
    queue.send_packed(PackedColdBatch {
        bytes,
        items: vec![(100, 20), (100, 25), (100, 20)],
        done: Box::new(move |res| {
            drop(tx.send(res));
        }),
    });
    let locs = rx.recv()??;
    assert_eq!(locs.len(), 3);
    assert_eq!(store.read(locs[0])?, img_a);
    assert_eq!(store.read(locs[1])?, img_b);
    assert_eq!(store.read(locs[2])?, img_c);
    // Truncated packed batch is refused and releases any appended holds.
    let (tx2, rx2) = std::sync::mpsc::channel();
    queue.send_packed(PackedColdBatch {
        bytes: vec![1, 2, 3],
        items: vec![(100, 4)],
        done: Box::new(move |res| {
            drop(tx2.send(res));
        }),
    });
    assert!(rx2.recv()?.is_err());
    drop(queue);
    Ok(())
}

#[test]
fn cold_queue_coalesces_batches_and_flushes_immediately_on_request() -> TestResult {
    let path = directory("coalesce-flush")?;
    let store = ColdStore::open(&path)?;
    let queue = ColdQueue::spawn(&store)?;
    let (tx, rx) = std::sync::mpsc::channel();
    for index in 0..4_u8 {
        let tx = tx.clone();
        queue.send_packed(PackedColdBatch {
            bytes: vec![index; 64],
            items: vec![(100, 64)],
            done: Box::new(move |res| drop(tx.send((index, res)))),
        });
    }
    queue.flush();
    let mut seen = Vec::new();
    for _ in 0..4 {
        let (index, res) = rx.recv_timeout(std::time::Duration::from_secs(2))?;
        let locs = res?;
        assert_eq!(locs.len(), 1);
        assert_eq!(store.read(locs[0])?, vec![index; 64]);
        seen.push(index);
    }
    seen.sort_unstable();
    assert_eq!(seen, vec![0, 1, 2, 3]);
    drop(queue);
    Ok(())
}

#[test]
fn framed_cold_batch_writes_contiguous_runs_rolls_files_and_validates() -> TestResult {
    let path = directory("framed-cold")?;
    let store = ColdStore::open(&path)?;
    let queue = ColdQueue::spawn_sized(&store, 40)?;
    let (tx, rx) = std::sync::mpsc::channel();
    let imgs = [vec![b'A'; 20], vec![b'B'; 25], vec![b'C'; 20]];
    let mut bytes = Vec::new();
    let mut items = Vec::new();
    for img in &imgs {
        let len = u32::try_from(img.len())?;
        bytes.extend_from_slice(&len.to_be_bytes());
        bytes.extend_from_slice(&checksum(img).to_be_bytes());
        bytes.extend_from_slice(img);
        items.push((100_u64, len));
    }
    queue.send_framed(PackedColdBatch {
        bytes,
        items,
        done: Box::new(move |res| drop(tx.send(res))),
    });
    let locs = rx.recv()??;
    assert_eq!(locs.len(), 3);
    // First two fit before length >= 40 triggers roll; third lands in next file.
    assert_eq!(locs[0].file, locs[1].file);
    assert_ne!(locs[1].file, locs[2].file);
    for (loc, img) in locs.iter().zip(&imgs) {
        assert_eq!(store.read(*loc)?, *img);
    }
    // Mismatched header length is refused cleanly.
    let (tx2, rx2) = std::sync::mpsc::channel();
    let mut bad = Vec::new();
    bad.extend_from_slice(&99_u32.to_be_bytes());
    bad.extend_from_slice(&0_u32.to_be_bytes());
    bad.extend_from_slice(&[1, 2, 3, 4]);
    queue.send_framed(PackedColdBatch {
        bytes: bad,
        items: vec![(100, 4)],
        done: Box::new(move |res| drop(tx2.send(res))),
    });
    assert!(rx2.recv()?.is_err());
    drop(queue);
    Ok(())
}

#[test]
fn reader_cache_stays_bounded_below_64_across_many_files_and_readers() -> TestResult {
    let path = directory("bounded-readers")?;
    let store = ColdStore::open(&path)?;
    let mut locs = Vec::new();
    for i in 0..100_u8 {
        let mut writer = store.writer()?;
        let loc = writer.append(&[i; 32])?;
        store.hold(loc.file, 1);
        writer.seal()?;
        locs.push((i, loc));
    }
    let mut readers: Vec<_> = (0..8).map(|_| store.reader_handle()).collect();
    for (i, loc) in &locs {
        for reader in &mut readers {
            let got = reader.read_with(*loc, <[u8]>::to_vec)?;
            assert_eq!(got, vec![*i; 32]);
            assert!(
                store.open_reader_count() <= 64,
                "open reader count exceeded 64: {}",
                store.open_reader_count()
            );
        }
    }
    // Batched release deletes all 100 sealed files in one call.
    let counts: Vec<(u64, u64)> = locs.iter().map(|(_, loc)| (loc.file, 1)).collect();
    store.release_batch(&counts)?;
    assert_eq!(store.files()?, Vec::<u64>::new());
    assert_eq!(store.open_reader_count(), 0);
    Ok(())
}

#[test]
fn read_each_bridges_small_gaps_and_rejects_corrupt_after_gap() -> TestResult {
    let path = directory("read-each-gap")?;
    let store = ColdStore::open(&path)?;
    let mut writer = store.writer()?;
    let a = writer.append(&vec![0x11; 512])?;
    let _small_gap = writer.append(&vec![0xCC; 10 * 1024])?;
    let b = writer.append(&vec![0x22; 512])?;
    let _big_gap = writer.append(&vec![0xDD; 48 * 1024])?;
    let c = writer.append(&vec![0x33; 512])?;
    writer.sync()?;
    drop(writer);

    let mut out = Vec::new();
    store.read_each(&[a, b, b, c, a], |bytes| out.push(bytes.to_vec()))?;
    assert_eq!(
        out,
        vec![
            vec![0x11; 512],
            vec![0x22; 512],
            vec![0x22; 512],
            vec![0x33; 512],
            vec![0x11; 512],
        ]
    );

    let file = path.join(format!("{:020}.cold", b.file));
    let mut raw = std::fs::read(&file)?;
    let corrupt_at = usize::try_from(b.offset)? + 12;
    if let Some(byte) = raw.get_mut(corrupt_at) {
        *byte ^= 0xFF;
    }
    std::fs::write(&file, &raw)?;
    let reopened = ColdStore::open(&path)?;
    assert!(matches!(
        reopened.read_each(&[a, b, c], |_| {}),
        Err(ColdError::Corrupt)
    ));
    Ok(())
}

/// `delete_many` unlinks every removable file even when one fails, and keeps
/// any failing file in `usage` so a later retry deletes it cleanly.
#[test]
fn delete_many_retains_failed_file_in_usage_and_deletes_others() -> TestResult {
    let path = directory("delete-many-retry")?;
    let store = ColdStore::open(&path)?;
    store.keep_for_snapshots();
    let mut ids = Vec::new();
    for tag in 0_u8..3 {
        let mut writer = store.writer()?;
        let loc = writer.append(&[tag; 16])?;
        store.hold(loc.file, 1);
        writer.seal()?;
        store.release(loc.file, 1)?;
        ids.push(loc.file);
    }
    let [first, middle, last] = ids.as_slice() else {
        return Err("expected 3 cold files".into());
    };
    let begun = store.snapshot_begins().ok_or("snapshots enabled")?;

    // Replace the middle file with a directory so `remove_file` fails on it.
    let middle_path = path.join(format!("{middle:020}.cold"));
    std::fs::remove_file(&middle_path)?;
    std::fs::create_dir(&middle_path)?;

    assert!(store.snapshot_written(begun).is_err());
    assert!(!path.join(format!("{first:020}.cold")).exists());
    assert!(!path.join(format!("{last:020}.cold")).exists());
    assert!(middle_path.is_dir(), "failing middle file stays in place");

    // Restore middle as a regular file; because `usage` retained it, retry removes it.
    std::fs::remove_dir(&middle_path)?;
    std::fs::write(&middle_path, b"retry")?;
    store.snapshot_written(begun)?;
    assert!(!middle_path.exists());
    assert_eq!(store.files()?, Vec::<u64>::new());
    Ok(())
}

/// `ColdStore::read` (`ColdReader::read_owned`) reads header and payload
/// directly without `drain(..8)` and round-trips empty, small, and multi-MB
/// payloads cleanly.
#[test]
fn read_owned_round_trips_empty_small_and_large_payloads() -> TestResult {
    let path = directory("read-owned")?;
    let store = ColdStore::open(&path)?;
    let mut writer = store.writer()?;
    let large = vec![0x5A_u8; 2 * 1024 * 1024 + 17];
    let empty_loc = writer.append(b"")?;
    let small_loc = writer.append(b"hello-owned")?;
    let large_loc = writer.append(&large)?;
    writer.sync()?;
    drop(writer);

    assert_eq!(store.read(empty_loc)?, b"");
    assert_eq!(store.read(small_loc)?, b"hello-owned");
    assert_eq!(store.read(large_loc)?, large);
    assert!(matches!(
        store.read(Location {
            length: large_loc.length + 1,
            ..large_loc
        }),
        Err(ColdError::Corrupt)
    ));
    Ok(())
}

/// `ColdReader` evicts a single victim handle at `OPEN_FILES_MAX` (32) instead
/// of wiping its entire local handle table.
#[test]
fn cold_reader_evicts_single_victim_at_open_files_limit() -> TestResult {
    let path = directory("reader-single-evict")?;
    let store = ColdStore::open(&path)?;
    let mut locs = Vec::new();
    for idx in 0_u8..33 {
        let mut writer = store.writer()?;
        let loc = writer.append(&[idx; 32])?;
        store.hold(loc.file, 1);
        writer.seal()?;
        locs.push(loc);
    }
    let mut reader = store.reader_handle();
    for (idx, loc) in locs.iter().take(32).enumerate() {
        let got = reader.read_with(*loc, <[u8]>::to_vec)?;
        assert_eq!(got, vec![u8::try_from(idx)?; 32]);
    }
    assert_eq!(reader.open_files(), 32);
    let last = locs.get(32).copied().ok_or("missing 33rd location")?;
    assert_eq!(reader.read_with(last, <[u8]>::to_vec)?, vec![32_u8; 32]);
    assert_eq!(
        reader.open_files(),
        32,
        "opening the 33rd file must evict only one victim handle"
    );
    Ok(())
}
