//! Packed flat-buffer appends (`GroupLog::append_packed_batch`): exact replay,
//! block splitting, position tracking, big in-place records, and limit/error
//! parity with `GroupLog::append_batch`.

use wf_storage::log::{GroupLog, GroupLogError, GroupLogLimits};

use super::{TestResult, directory};

fn pack(records: &[&[u8]]) -> (Vec<u8>, Vec<u32>) {
    let mut bytes = Vec::new();
    let mut lengths = Vec::with_capacity(records.len());
    for record in records {
        bytes.extend_from_slice(record);
        lengths.push(u32::try_from(record.len()).unwrap_or(u32::MAX));
    }
    (bytes, lengths)
}

#[test]
fn packed_batches_replay_identically_to_owned_batches() -> TestResult {
    let path = directory("packed-replay")?;
    let expected: Vec<Vec<u8>> = vec![
        b"alpha".to_vec(),
        Vec::new(),
        b"beta-record".to_vec(),
        b"owned-middle".to_vec(),
        b"gamma".to_vec(),
        b"delta".to_vec(),
    ];
    {
        let (log, _) = GroupLog::open(&path, GroupLogLimits::default())?;
        log.track_positions();
        let (bytes1, lens1) = pack(&[b"alpha", b"", b"beta-record"]);
        let s1 = log.append_packed_batch(bytes1, lens1)?;
        let s2 = log.append(b"owned-middle".to_vec())?;
        let (bytes3, lens3) = pack(&[b"gamma", b"delta"]);
        let s3 = log.append_packed_batch(bytes3, lens3)?;
        log.wait_durable(s3)?;
        let p1 = log.position(s1).ok_or("missing position for s1")?;
        let p2 = log.position(s2).ok_or("missing position for s2")?;
        let p3 = log.position(s3).ok_or("missing position for s3")?;
        assert_eq!(p1.segment, p3.segment);
        let block = log.read_block(p1.segment, p1.offset)?;
        assert!(block.len() >= 3);
        assert_eq!(block[usize::try_from(p1.index)?], b"alpha");
        if p2.offset == p1.offset {
            assert_eq!(block[usize::try_from(p2.index)?], b"owned-middle");
        }
    }
    let (_log, recovered) = GroupLog::open(&path, GroupLogLimits::default())?;
    assert_eq!(recovered.records, expected);
    drop(std::fs::remove_dir_all(&path));
    Ok(())
}

#[test]
fn packed_batches_split_blocks_rotate_segments_and_handle_big_records() -> TestResult {
    let path = directory("packed-big")?;
    let big = vec![0xAB_u8; 80 * 1024];
    let small = vec![0xCD_u8; 64];
    let limits = GroupLogLimits {
        max_record_bytes: 128 * 1024,
        max_block_bytes: 160 * 1024,
        max_segment_bytes: 200 * 1024,
        max_queued_bytes: 2 * 1024 * 1024,
    };
    let mut expected = Vec::new();
    {
        let (log, _) = GroupLog::open(&path, limits)?;
        let mut last = 0;
        for round in 0..4 {
            let tag = format!("round-{round}").into_bytes();
            let (bytes, lens) = pack(&[&tag, &big, &small]);
            expected.push(tag);
            expected.push(big.clone());
            expected.push(small.clone());
            last = log.append_packed_batch(bytes, lens)?;
        }
        log.wait_durable(last)?;
        assert!(log.current_segment() >= 1);
    }
    let (_log, recovered) = GroupLog::open(&path, limits)?;
    assert_eq!(recovered.records, expected);
    drop(std::fs::remove_dir_all(&path));
    Ok(())
}

#[test]
fn packed_batches_enforce_limits_and_integrity() -> TestResult {
    let path = directory("packed-limits")?;
    let limits = GroupLogLimits {
        max_record_bytes: 16,
        max_block_bytes: 64,
        max_segment_bytes: 1024,
        max_queued_bytes: 1024,
    };
    let (log, _) = GroupLog::open(&path, limits)?;
    // Empty lengths refused.
    assert_eq!(
        log.append_packed_batch(Vec::new(), Vec::new()),
        Err(GroupLogError::EmptyBatch)
    );
    // Mismatched byte total (too few and too many bytes).
    assert_eq!(
        log.append_packed_batch(vec![1, 2, 3], vec![4]),
        Err(GroupLogError::TooLarge)
    );
    assert_eq!(
        log.append_packed_batch(vec![1, 2, 3, 4, 5], vec![4]),
        Err(GroupLogError::TooLarge)
    );
    // Record exceeding max_record_bytes refused.
    assert_eq!(
        log.append_packed_batch(vec![0; 17], vec![17]),
        Err(GroupLogError::TooLarge)
    );
    // Batch exceeding max_block_bytes (header 32 + 2*(4+16) = 72 > 64) refused.
    assert_eq!(
        log.append_packed_batch(vec![0; 32], vec![16, 16]),
        Err(GroupLogError::TooLarge)
    );
    // Valid batch succeeds and is durable.
    let seq = log.append_packed_batch(b"abcd1234".to_vec(), vec![4, 4])?;
    log.wait_durable(seq)?;
    log.close();
    assert_eq!(
        log.append_packed_batch(b"ok".to_vec(), vec![2]),
        Err(GroupLogError::Closed)
    );
    drop(log);
    let (_log, recovered) = GroupLog::open(&path, limits)?;
    assert_eq!(recovered.records, vec![b"abcd".to_vec(), b"1234".to_vec()]);
    drop(std::fs::remove_dir_all(&path));
    Ok(())
}
