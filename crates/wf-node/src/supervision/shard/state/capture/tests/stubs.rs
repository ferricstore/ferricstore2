//! What a capture hands over of the finished Flows since the last one.

use super::TestResult;
use crate::supervision::shard::image::cut::BLOCK;
use crate::supervision::shard::state::export::tests::suite::{shard, stub_image};

#[test]
fn new_stubs_are_handed_over_in_pieces() -> TestResult {
    let mut state = shard()?;
    for n in 0..30_000 {
        let mut image = stub_image(1, n * 100);
        image.id = format!("finished-{n:040}").into_bytes();
        state.restore_stub(image).ok_or("no stub")?;
    }
    state.list_stubs();
    state.forget_parts();
    let (_, chunks, _) = state
        .image(2_000, (1, None), u64::MAX)
        .ok_or("no capture")?;
    let lengths: Vec<usize> = chunks.iter().map(|(_, chunk)| chunk.len()).collect();
    let largest = lengths.iter().max().copied().unwrap_or(0);
    assert!(lengths.iter().sum::<usize>() > 2 * BLOCK);
    assert!(largest <= BLOCK + BLOCK / 4, "a piece of {largest} bytes");
    Ok(())
}
