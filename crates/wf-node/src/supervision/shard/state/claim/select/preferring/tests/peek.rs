//! What a shard answers a claim that asks first what it holds (ADR-050,
//! ADR-066).

use super::states::preferring;
use super::{TestResult, any_one, create, ids, prefer, request, shard};

#[test]
fn peek_caps_ranking_per_rank_and_aligns_reclaim_order() -> TestResult {
    let mut shard = shard()?;
    for (idx, state) in ["queued", "retrying", "ready"].into_iter().enumerate() {
        let base = u64::try_from(idx)? * 10;
        for (part, tag, due) in [("a", 0, 10), ("a", 1, 40), ("b", 0, 15), ("b", 1, 45)] {
            let id = format!("{part}{idx}{tag}");
            create(&mut shard, (&id, part), (state, 0, due + base))?;
        }
    }
    create(&mut shard, ("future", "a"), ("queued", 0, 1_250))?;
    let mut req = request(2, prefer(&["a"], 60_000));
    let peeked = shard.peek(1_000, &req, 2, None);
    assert_eq!(
        (peeked.available, peeked.top, peeked.wait_ms),
        (2, Some((0, 2)), Some(250))
    );
    let ranking = peeked.ranking.ok_or("missing ranking")?;
    let mut flows = ranking.flows;
    flows.sort_unstable();
    assert_eq!((ranking.expired, ranking.priority), (false, 0));
    assert_eq!(flows, [(10, 0), (15, u8::MAX), (20, 0), (25, u8::MAX)]);
    assert_eq!(ids(&mut shard, 100, &any_one()), ["a00"]);
    req.reclaim = Some(50);
    let batch = shard.peek(2_000, &req, 2, None).ranking.ok_or("missing")?;
    assert!(batch.expired);
    req.reclaim = Some(0);
    let zero = shard.peek(2_000, &req, 2, None).ranking.ok_or("missing")?;
    assert!(!zero.expired);
    Ok(())
}

#[test]
fn a_peek_ranks_by_both_and_keeps_the_first_of_each_rank() -> TestResult {
    let mut shard = shard()?;
    // The worst ranks are the oldest, so none has two better ones ahead.
    let mut number = 0_u64;
    for (partition, state) in [
        ("b", "render"),
        ("b", "plan"),
        ("a", "render"),
        ("a", "plan"),
    ] {
        for _ in 0..3 {
            number += 1;
            let id = format!("f{number}");
            create(&mut shard, (&id, partition), (state, 0, number))?;
        }
    }
    let both = preferring(2, &["a"], &["render"], 60_000);
    let peeked = shard.peek(1_000, &both, 2, None);
    let mut flows = peeked.ranking.ok_or("missing ranking")?.flows;
    flows.sort_unstable_by_key(|&(due, rank)| (rank, due));
    let ranked = [(7, 0), (8, 0), (10, 1), (11, 1), (1, 2), (2, 2)];
    let rest = [(4, u8::MAX), (5, u8::MAX)];
    assert_eq!(flows, [ranked.as_slice(), &rest].concat());
    Ok(())
}
