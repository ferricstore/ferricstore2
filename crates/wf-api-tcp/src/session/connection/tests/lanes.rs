//! The order of a connection's lanes past 0 (ADR-039): what the two tables
//! cost a connection that has used one, and that the lanes, which keep the
//! replies they hold back in one map, do not touch one another.

use super::super::Orders;
use super::super::writer::Lanes;
use super::{LaneHarness, TestResult, make_budget};

fn harness() -> LaneHarness {
    LaneHarness {
        budget: make_budget(),
        lanes: Lanes::default(),
        frames: Vec::new(),
        written: Vec::new(),
    }
}

/// A connection keeps both tables from its first request on a lane past 0
/// to its end. The SDKs send Flow commands on such lanes, so a worker's
/// connection holds them while it waits: each fits the allocator's
/// 160-byte class.
#[test]
fn the_lane_tables_fit_160_bytes_each() {
    let (orders, lanes) = (Orders::extra_bytes(), Lanes::extra_bytes());
    assert!(
        orders <= 160 && lanes <= 160,
        "ExtraOrders = {orders}, ExtraLanes = {lanes}"
    );
}

/// A reply held back on one lane neither delays another lane's replies nor
/// goes out with them, whether the lanes are in the table or past it, and
/// though they count their replies from the same numbers.
#[test]
fn a_reply_held_back_on_one_lane_leaves_the_other_lanes_alone() -> TestResult {
    let mut h = harness();
    h.push(1, 2, false, b"a2")?;
    h.push(1, 1, false, b"a1")?;
    assert!(h.slices().is_empty(), "lane 1 sent before its first reply");

    h.push(2, 0, false, b"b0")?;
    h.push(100, 0, false, b"c0")?;
    h.push(200, 0, false, b"d0")?;
    assert_eq!(h.slices(), [b"b0".as_slice(), b"c0", b"d0"]);

    h.clear();
    h.push(2, 2, false, b"b2")?;
    h.push(100, 2, false, b"c2")?;
    h.push(200, 1, false, b"d1")?;
    h.push(100, 1, false, b"c1")?;
    assert_eq!(h.slices(), [b"d1".as_slice(), b"c1", b"c2"]);

    h.clear();
    h.push(1, 0, false, b"a0")?;
    assert_eq!(h.slices(), [b"a0".as_slice(), b"a1", b"a2"]);

    h.clear();
    h.push(2, 1, false, b"b1")?;
    assert_eq!(h.slices(), [b"b1".as_slice(), b"b2"]);
    assert_eq!(h.written.len(), 2, "each reply sent gives its bytes back");
    Ok(())
}

/// Every lane keeps its own count: sixteen in the table and any past it.
#[test]
fn every_lane_counts_its_own_replies() -> TestResult {
    let mut h = harness();
    for round in 0_u64..3 {
        for lane in (0_u32..=17).chain([1_000, u32::MAX]) {
            h.push(lane, round, false, &lane.to_be_bytes())?;
        }
    }
    assert_eq!(h.frames.len(), 60);
    assert_eq!(h.written.len(), 60);
    Ok(())
}
