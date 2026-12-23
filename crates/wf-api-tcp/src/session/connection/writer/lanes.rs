//! Per-lane reply ordering for TCP and TLS connection writers: lane 0 stays
//! inline; lanes `1..=16` use a lazily-boxed hash-free table and lanes `> 16`
//! spill to a map.
//!
//! A connection keeps the table from its first reply on a lane past 0, and
//! the SDKs send Flow commands on such lanes. So the table holds those
//! lanes' counters only, and the replies held back on any lane share one
//! map beside lane 0's counter: 160 bytes where a map for each lane took
//! 640 (ADR-039). A reply sent in its turn reads what it read before, its
//! lane's counter and whether a reply is held back.

use std::collections::BTreeMap;

use super::super::super::budget::Held;
use super::super::{Outgoing, ReplyFrame, spill_lane};

const EXTRA_INLINE_LANES: usize = 16;

/// What each lane past 0 sends next. The map for lanes past the table
/// takes three words and no memory of its own until one is used.
#[derive(Default)]
struct ExtraLanes {
    inline: [u64; EXTRA_INLINE_LANES],
    other: BTreeMap<u32, u64>,
}

#[derive(Default)]
pub(in super::super) struct Lanes {
    /// What lane 0 sends next.
    next0: u64,
    /// The replies held back until those before them on their lane have
    /// gone, by lane and order.
    held: BTreeMap<(u32, u64), (ReplyFrame, Held)>,
    extra: Option<Box<ExtraLanes>>,
}

impl Lanes {
    #[cfg(test)]
    pub(in super::super) fn has_extra(&self) -> bool {
        self.extra.is_some()
    }

    /// The bytes of the table a connection keeps from its first reply on
    /// a lane past 0.
    #[cfg(test)]
    pub(in super::super) const fn extra_bytes() -> usize {
        size_of::<ExtraLanes>()
    }

    #[cfg(test)]
    fn spilled_len(&self) -> usize {
        self.extra.as_ref().map_or(0, |extra| extra.other.len())
    }
}

fn emit_frame(
    frame: ReplyFrame,
    held: Held,
    frames: &mut Vec<ReplyFrame>,
    written: &mut Vec<Held>,
) {
    if !frame.is_empty() {
        frames.push(frame);
    }
    written.push(held);
}

/// Adds `outgoing` to `frames` immediately when it is next on its lane,
/// holding out-of-order replies until earlier ones arrive.
pub(in super::super) fn push_ordered(
    lanes: &mut Lanes,
    outgoing: Outgoing,
    frames: &mut Vec<ReplyFrame>,
    written: &mut Vec<Held>,
) {
    if outgoing.unsolicited {
        emit_frame(outgoing.frame, outgoing.held, frames, written);
        return;
    }
    let lane = outgoing.lane;
    let Lanes { next0, held, extra } = lanes;
    let (key_lane, next) = if lane == 0 {
        (0, next0)
    } else {
        let extra = extra.get_or_insert_with(Box::default);
        if let Some(slot) = usize::try_from(lane.saturating_sub(1))
            .ok()
            .and_then(|slot| extra.inline.get_mut(slot))
        {
            (lane, slot)
        } else {
            let bucket = spill_lane(lane);
            (bucket, extra.other.entry(bucket).or_insert(0))
        }
    };
    if outgoing.order == *next {
        emit_frame(outgoing.frame, outgoing.held, frames, written);
        *next = next.saturating_add(1);
        while !held.is_empty()
            && let Some((frame, bytes)) = held.remove(&(key_lane, *next))
        {
            emit_frame(frame, bytes, frames, written);
            *next = next.saturating_add(1);
        }
    } else {
        held.insert((key_lane, outgoing.order), (outgoing.frame, outgoing.held));
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::super::budget::{ConnBudget, Node};
    use super::super::super::super::{Connections, InFlight};
    use super::super::super::{MAX_SPILLED_LANES, Orders, Outgoing, ReplyFrame};
    use super::{Lanes, push_ordered};

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    #[test]
    fn spilled_lanes_stay_bounded_and_preserve_order_across_collisions() -> TestResult {
        let guards = Connections::default();
        let budget = ConnBudget::new(InFlight::default(), guards, Node::new(&guards));
        let mut orders = Orders::default();
        let mut lanes = Lanes::default();
        let mut frames = Vec::new();
        let mut written = Vec::new();

        // Flood 10,000 distinct spilled lanes (> 16); both maps stay capped.
        let cap = usize::try_from(MAX_SPILLED_LANES)?;
        for lane in 17_u32..10_017 {
            let order = orders.next(lane);
            let held = budget.charge_outbound(1).ok_or("charge failed")?;
            let out = Outgoing {
                lane,
                order,
                unsolicited: false,
                frame: ReplyFrame::from_vec(lane.to_be_bytes().to_vec()),
                held,
            };
            push_ordered(&mut lanes, out, &mut frames, &mut written);
            frames.clear();
            written.clear();
        }
        assert!(
            orders.spilled_len() <= cap,
            "orders={}",
            orders.spilled_len()
        );
        assert!(lanes.spilled_len() <= cap, "lanes={}", lanes.spilled_len());

        // Colliding spilled lanes arriving out of order still drain cleanly in order.
        let lane_a = 17_u32;
        let lane_b = lane_a.saturating_add(MAX_SPILLED_LANES);
        let order_a = orders.next(lane_a);
        let order_b = orders.next(lane_b);
        assert_eq!(order_b, order_a.saturating_add(1));

        let held_b = budget.charge_outbound(1).ok_or("charge failed")?;
        push_ordered(
            &mut lanes,
            Outgoing {
                lane: lane_b,
                order: order_b,
                unsolicited: false,
                frame: ReplyFrame::from_vec(b"second".to_vec()),
                held: held_b,
            },
            &mut frames,
            &mut written,
        );
        assert!(frames.is_empty());

        let held_a = budget.charge_outbound(1).ok_or("charge failed")?;
        push_ordered(
            &mut lanes,
            Outgoing {
                lane: lane_a,
                order: order_a,
                unsolicited: false,
                frame: ReplyFrame::from_vec(b"first".to_vec()),
                held: held_a,
            },
            &mut frames,
            &mut written,
        );
        let got: Vec<&[u8]> = frames.iter().map(ReplyFrame::as_slice).collect();
        assert_eq!(got, [b"first".as_slice(), b"second"]);
        Ok(())
    }
}
