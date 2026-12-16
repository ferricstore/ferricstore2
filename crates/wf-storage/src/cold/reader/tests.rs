use std::fs::OpenOptions;
use std::io::{Seek, SeekFrom, Write};
use std::sync::atomic::{AtomicU64, Ordering};

use super::super::{ColdError, ColdStore, Location};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

static NEXT: AtomicU64 = AtomicU64::new(0);

fn temp_store() -> TestResult<(std::path::PathBuf, std::sync::Arc<ColdStore>)> {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    let dir = std::env::temp_dir().join(format!(
        "wf-cold-reader-{}-{nanos}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    let store = ColdStore::open(&dir)?;
    Ok((dir, store))
}

#[test]
fn read_with_handles_small_and_large_records_and_detects_corruption() -> TestResult {
    let (dir, store) = temp_store()?;
    let mut writer = store.writer()?;
    let small = b"hello-cold-reader".to_vec();
    let large = vec![0xAB_u8; 100 * 1024];
    let loc_small = writer.append(&small)?;
    let loc_large = writer.append(&large)?;
    writer.sync()?;
    drop(writer);

    let mut reader = store.reader_handle();
    let got_small = reader.read_with(loc_small, <[u8]>::to_vec)?;
    let got_large = reader.read_with(loc_large, <[u8]>::to_vec)?;
    assert_eq!(got_small, small);
    assert_eq!(got_large, large);

    // Corrupt a payload byte inside the small record and verify CRC failure.
    let path = dir.join(format!("{:020}.cold", loc_small.file));
    let mut file = OpenOptions::new().write(true).open(&path)?;
    file.seek(SeekFrom::Start(loc_small.offset.saturating_add(10)))?;
    file.write_all(&[0xFF])?;
    file.sync_all()?;
    assert!(matches!(
        reader.read_with(loc_small, <[u8]>::to_vec),
        Err(ColdError::Corrupt)
    ));

    drop(std::fs::remove_dir_all(&dir));
    Ok(())
}

#[test]
fn read_batch_coalesces_unsorted_gaps_deduplicates_and_best_effort_skips_corrupt() -> TestResult {
    let (dir, store) = temp_store()?;
    let mut locs = Vec::new();
    let mut payloads = Vec::new();

    // File 0: interspersed records with a small gap (< 32 KiB) and a large gap (> 32 KiB).
    let mut w0 = store.writer()?;
    for idx in 0_u8..6 {
        let data = vec![idx.wrapping_add(1); 1024];
        locs.push(w0.append(&data)?);
        payloads.push(data);
        if idx == 1 {
            // 8 KiB skipped record -> bridged in one coalesced pread.
            let _ = w0.append(&vec![0xCC; 8 * 1024])?;
        }
        if idx == 3 {
            // 48 KiB skipped record -> splits into a second coalesced pread.
            let _ = w0.append(&vec![0xDD; 48 * 1024])?;
        }
    }
    w0.sync()?;
    drop(w0);

    // File 1: additional records on a second file.
    let mut w1 = store.writer()?;
    for idx in 6_u8..9 {
        let data = vec![idx.wrapping_add(1); 512];
        locs.push(w1.append(&data)?);
        payloads.push(data);
    }
    w1.sync()?;
    drop(w1);

    // Request in reverse order with duplicate locations mixed in.
    let request: Vec<Location> = vec![
        locs[8], locs[2], locs[0], locs[5], locs[2], locs[7], locs[3], locs[1], locs[0], locs[4],
        locs[6],
    ];
    let expected: Vec<&[u8]> = vec![
        &payloads[8],
        &payloads[2],
        &payloads[0],
        &payloads[5],
        &payloads[2],
        &payloads[7],
        &payloads[3],
        &payloads[1],
        &payloads[0],
        &payloads[4],
        &payloads[6],
    ];

    let mut reader = store.reader_handle();
    let mut got: Vec<Option<Vec<u8>>> = vec![None; request.len()];
    reader.read_batch(&request, |idx, bytes| {
        if let Some(slot) = got.get_mut(idx) {
            *slot = Some(bytes.to_vec());
        }
    })?;
    for (idx, exp) in expected.iter().enumerate() {
        assert_eq!(got.get(idx).and_then(Option::as_deref), Some(*exp));
    }

    // Corrupt record 2 on disk and verify best_effort skips it while returning all others.
    let path0 = dir.join(format!("{:020}.cold", locs[2].file));
    let mut f0 = OpenOptions::new().write(true).open(&path0)?;
    f0.seek(SeekFrom::Start(locs[2].offset.saturating_add(12)))?;
    f0.write_all(&[0xEE])?;
    f0.sync_all()?;

    let mut best: Vec<Option<Vec<u8>>> = vec![None; request.len()];
    reader.read_batch_best_effort(&request, |idx, bytes| {
        if let Some(slot) = best.get_mut(idx) {
            *slot = Some(bytes.to_vec());
        }
    });
    assert!(best[1].is_none());
    assert!(best[4].is_none());
    assert_eq!(best[0].as_deref(), Some(payloads[8].as_slice()));
    assert_eq!(best[2].as_deref(), Some(payloads[0].as_slice()));
    assert_eq!(best[3].as_deref(), Some(payloads[5].as_slice()));

    drop(std::fs::remove_dir_all(&dir));
    Ok(())
}

#[test]
fn reader_drops_cached_fd_after_file_deletion() -> TestResult {
    let (dir, store) = temp_store()?;
    let mut writer = store.writer()?;
    let loc = writer.append(b"ephemeral")?;
    store.hold(loc.file, 1);
    writer.seal()?;

    let mut reader = store.reader_handle();
    assert_eq!(reader.read_with(loc, <[u8]>::to_vec)?, b"ephemeral");

    // Releasing the only stub deletes the sealed file and bumps delete_epoch.
    store.release(loc.file, 1)?;
    assert!(reader.read_with(loc, <[u8]>::to_vec).is_err());

    drop(std::fs::remove_dir_all(&dir));
    Ok(())
}

/// A handle keeps the blocks of a deleted file on disk until it is dropped, and
/// a reader only looked for deleted files when it next read: an idle shard
/// pinned them for as long as it stayed idle.
#[test]
fn an_idle_reader_releases_the_handle_of_a_deleted_file() -> TestResult {
    let (dir, store) = temp_store()?;
    let mut writer = store.writer()?;
    let loc = writer.append(b"ephemeral")?;
    store.hold(loc.file, 1);
    writer.seal()?;

    let mut reader = store.reader_handle();
    assert_eq!(reader.read_with(loc, <[u8]>::to_vec)?, b"ephemeral");
    assert_eq!(reader.open_files(), 1);
    reader.release_stale();
    assert_eq!(reader.open_files(), 1, "the file is still there to read");

    store.release(loc.file, 1)?;
    assert_eq!(reader.open_files(), 1, "nothing told the reader");
    reader.release_stale();
    assert_eq!(reader.open_files(), 0, "the deleted file is let go");
    // A file that is still there is opened again by the next read.
    let mut second = store.writer()?;
    let kept = second.append(b"kept")?;
    store.hold(kept.file, 1);
    second.seal()?;
    assert_eq!(reader.read_with(kept, <[u8]>::to_vec)?, b"kept");
    assert_eq!(reader.open_files(), 1);

    drop(std::fs::remove_dir_all(&dir));
    Ok(())
}

#[test]
fn read_sorted_bridges_gaps_handles_duplicates_unsorted_large_and_corrupt() -> TestResult {
    let (dir, store) = temp_store()?;
    let mut locs = Vec::new();
    let mut payloads = Vec::new();

    let mut w0 = store.writer()?;
    for idx in 0_u8..6 {
        let data = vec![idx.wrapping_add(11); 1024];
        locs.push(w0.append(&data)?);
        payloads.push(data);
        if idx == 1 {
            let _ = w0.append(&vec![0xAA; 12 * 1024])?;
        }
        if idx == 3 {
            let _ = w0.append(&vec![0xBB; 48 * 1024])?;
        }
    }
    let big = vec![0x5A_u8; 1_200 * 1024];
    let big_loc = w0.append(&big)?;
    w0.sync()?;
    drop(w0);

    let mut w1 = store.writer()?;
    let tail_data = vec![0x77_u8; 512];
    let tail_loc = w1.append(&tail_data)?;
    w1.sync()?;
    drop(w1);

    let mut reader = store.reader_handle();
    // Pre-sorted across two files with bridged gap, split gap, consecutive duplicate, and >1 MiB record.
    let sorted_req = [
        locs[0], locs[1], locs[2], locs[2], locs[3], locs[4], locs[5], big_loc, tail_loc,
    ];
    let sorted_exp = [
        &payloads[0],
        &payloads[1],
        &payloads[2],
        &payloads[2],
        &payloads[3],
        &payloads[4],
        &payloads[5],
        &big,
        &tail_data,
    ];
    let mut got = Vec::new();
    reader.read_sorted(&sorted_req, |bytes| got.push(bytes.to_vec()))?;
    assert_eq!(got.len(), sorted_exp.len());
    for (actual, exp) in got.iter().zip(sorted_exp) {
        assert_eq!(actual, exp);
    }

    // Unsorted request still delivers results in exact caller order.
    let unsorted_req = [tail_loc, locs[5], locs[1], locs[2], locs[0]];
    let unsorted_exp = [
        &tail_data,
        &payloads[5],
        &payloads[1],
        &payloads[2],
        &payloads[0],
    ];
    let mut got_unsorted = Vec::new();
    reader.read_sorted(&unsorted_req, |bytes| got_unsorted.push(bytes.to_vec()))?;
    for (actual, exp) in got_unsorted.iter().zip(unsorted_exp) {
        assert_eq!(actual, exp);
    }
    assert!(store.open_reader_count() <= 64);

    // Corrupt a byte inside the record after the bridged 12 KiB gap -> CRC error.
    let path0 = dir.join(format!("{:020}.cold", locs[2].file));
    let mut f0 = OpenOptions::new().write(true).open(&path0)?;
    f0.seek(SeekFrom::Start(locs[2].offset.saturating_add(16)))?;
    f0.write_all(&[0xEE])?;
    f0.sync_all()?;
    assert!(matches!(
        reader.read_sorted(&sorted_req, |_| {}),
        Err(ColdError::Corrupt)
    ));

    drop(std::fs::remove_dir_all(&dir));
    Ok(())
}

/// Opening a cold file that triggers eviction inside `ReaderCache` bumps
/// `delete_epoch`; `ColdReader::file` must refresh its epoch before inserting
/// the new handle so the very next read stays a cache hit instead of wiping it.
#[test]
fn reader_stays_cached_after_triggering_global_cache_eviction() -> TestResult {
    let (dir, store) = temp_store()?;
    let mut locs = Vec::new();
    for idx in 0_u32..65 {
        let mut writer = store.writer()?;
        let loc = writer.append(&idx.to_be_bytes())?;
        store.hold(loc.file, 1);
        writer.seal()?;
        locs.push(loc);
    }
    let mut reader = store.reader_handle();
    for (idx, loc) in locs.iter().enumerate() {
        let bytes = reader.read_with(*loc, <[u8]>::to_vec)?;
        assert_eq!(bytes, u32::try_from(idx)?.to_be_bytes());
    }
    // Reading file 65 (index 64) triggered ReaderCache eviction and bumped
    // delete_epoch. `ColdReader::file` must already have synced its epoch and
    // cleared old entries before caching file 65, so `open_files() == 1` and
    // `release_stale()` leaves file 65 cached.
    assert_eq!(reader.open_files(), 1);
    reader.release_stale();
    assert_eq!(
        reader.open_files(),
        1,
        "freshly opened handle must not be wiped by the eviction it caused"
    );
    drop(std::fs::remove_dir_all(&dir));
    Ok(())
}
