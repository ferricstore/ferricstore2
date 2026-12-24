//! A capture hands its image over in blocks (ADR-054).

use std::sync::Arc;
use std::time::Duration;

use wf_application::commands::queue::Partition;
use wf_storage::cold::{ColdQueue, ColdStore};

use super::super::ShardState;
use super::Piece;
use crate::supervision::shard::command::Logged;
use crate::supervision::shard::image::{Checker, cut::BLOCK, whole};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PAYLOAD: usize = 100_000;

/// A shard of `flows` waiting Flows with big payloads.
fn shard(directory: &std::path::Path, flows: usize) -> TestResult<ShardState> {
    let store = ColdStore::open(directory).map_err(|why| format!("{why:?}"))?;
    let queue = Arc::new(ColdQueue::spawn(&store).map_err(|why| format!("{why:?}"))?);
    let mut state = ShardState::new(60_000, (store, queue, (u64::MAX, Duration::MAX)));
    for n in 0..flows {
        state.apply(&Logged::Create {
            now: 1_000,
            partition: Partition::Auto(1),
            id: format!("f{n:04}").into_bytes(),
            flow_type: b"jobs".to_vec(),
            state: b"queued".to_vec(),
            run_at: None,
            payload: Some(vec![u8::try_from(n % 251)?; PAYLOAD]),
            priority: 0,
        })?;
    }
    Ok(state)
}

#[test]
fn an_image_is_handed_over_in_blocks_of_whole_records() -> TestResult {
    let directory = std::env::temp_dir().join(format!("wf-capture-blocks-{}", std::process::id()));
    let mut state = shard(&directory, 60)?;
    let mut blocks = Vec::new();
    state
        .capture(2_000, ((1, None), u64::MAX), &mut |piece| {
            if let Piece::Image(block) = piece {
                blocks.push(block);
            }
            true
        })
        .ok_or("no capture")?;
    let largest = blocks.iter().map(Vec::len).max().unwrap_or(0);
    assert!(
        largest <= BLOCK + 2 * PAYLOAD,
        "a block of {largest} bytes in {} blocks",
        blocks.len()
    );
    let mut checker = Checker::default();
    for (at, block) in blocks.iter().enumerate() {
        assert!(!checker.whole(), "block {at} comes after the image");
        assert!(checker.block(block), "block {at} is not of whole items");
    }
    assert!(checker.whole());
    let image = whole::decode(&blocks.concat()).ok_or("the image does not decode")?;
    let ids: Vec<Vec<u8>> = image.records.into_iter().map(|record| record.id).collect();
    let expected: Vec<Vec<u8>> = (0..60).map(|n| format!("f{n:04}").into_bytes()).collect();
    assert_eq!(ids, expected);

    // Nobody takes more: the capture ends there.
    let mut sent = 0;
    let stopped = state.capture(2_000, ((2, None), u64::MAX), &mut |_| {
        sent += 1;
        sent < 3
    });
    assert!(stopped.is_none());
    assert_eq!(sent, 3);
    std::fs::remove_dir_all(directory)?;
    Ok(())
}

mod stubs;
