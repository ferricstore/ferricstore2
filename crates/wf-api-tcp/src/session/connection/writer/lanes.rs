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
use super::super::{Orders, Outgoing, ReplyFrame};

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
/// holding out-of-order replies until earlier ones arrive. Reclaims spilled
/// lane entries (`lane > 16`) from both `orders` and `lanes` once every issued
/// order on that lane has been delivered.
pub(in super::super) fn push_ordered(
    lanes: &mut Lanes,
    orders: &mut Orders,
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
    let (spilled, next) = if lane == 0 {
        (false, next0)
    } else {
        let extra = extra.get_or_insert_with(Box::default);
        if let Some(slot) = usize::try_from(lane.saturating_sub(1))
            .ok()
            .and_then(|slot| extra.inline.get_mut(slot))
        {
            (false, slot)
        } else {
            (true, extra.other.entry(lane).or_insert(0))
        }
    };
    if outgoing.order != *next {
        held.insert((lane, outgoing.order), (outgoing.frame, outgoing.held));
        return;
    }
    emit_frame(outgoing.frame, outgoing.held, frames, written);
    *next = next.saturating_add(1);
    while !held.is_empty()
        && let Some((frame, bytes)) = held.remove(&(lane, *next))
    {
        emit_frame(frame, bytes, frames, written);
        *next = next.saturating_add(1);
    }
    let delivered_next = *next;
    if spilled
        && orders.reclaim_if_idle(lane, delivered_next)
        && let Some(extra) = extra.as_mut()
    {
        extra.other.remove(&lane);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::super::super::super::budget::{ConnBudget, Node};
    use super::super::super::super::{Connections, InFlight};
    use super::super::super::{Orders, Outgoing, ReplyFrame};
    use super::{Lanes, push_ordered};

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    fn outgoing(
        budget: &Arc<ConnBudget>,
        lane: u32,
        order: u64,
        payload: &[u8],
    ) -> TestResult<Outgoing> {
        let held = budget.charge_outbound(1).ok_or("charge failed")?;
        Ok(Outgoing {
            lane,
            order,
            unsolicited: false,
            frame: ReplyFrame::from_vec(payload.to_vec()),
            held,
        })
    }

    #[test]
    fn spilled_lanes_isolate_modulo_256_peers_without_hol_blocking() -> TestResult {
        let guards = Connections::default();
        let budget = ConnBudget::new(InFlight::default(), guards, Node::new(&guards));
        let mut orders = Orders::default();
        let mut lanes = Lanes::default();
        let mut frames = Vec::new();
        let mut written = Vec::new();

        // Lanes 17 and 273 (17 + 256) keep independent per-lane orders.
        let first_lane = 17_u32;
        let peer_lane = first_lane.saturating_add(256);
        let first_order_0 = orders.next(first_lane);
        let peer_order_0 = orders.next(peer_lane);
        assert_eq!((first_order_0, peer_order_0), (0, 0));
        assert_eq!(orders.spilled_len(), 2);

        // Lane 273 finishes while lane 17 is still pending: emits immediately
        // without HoL blocking and reclaims lane 273 from both maps.
        let out_peer = outgoing(&budget, peer_lane, peer_order_0, b"lane-273")?;
        push_ordered(&mut lanes, &mut orders, out_peer, &mut frames, &mut written);
        let got: Vec<&[u8]> = frames.iter().map(ReplyFrame::as_slice).collect();
        assert_eq!(got, [b"lane-273".as_slice()]);
        assert_eq!(orders.spilled_len(), 1);
        assert_eq!(lanes.spilled_len(), 0);
        frames.clear();
        written.clear();

        // Second request on lane 17 arrives before the first: held until 0
        // arrives, then both drain in order and lane 17 is reclaimed.
        let first_order_1 = orders.next(first_lane);
        assert_eq!(first_order_1, 1);
        let out_second = outgoing(&budget, first_lane, first_order_1, b"a-second")?;
        push_ordered(
            &mut lanes,
            &mut orders,
            out_second,
            &mut frames,
            &mut written,
        );
        assert!(frames.is_empty());
        assert_eq!(orders.spilled_len(), 1);
        assert_eq!(lanes.spilled_len(), 1);

        let out_first = outgoing(&budget, first_lane, first_order_0, b"a-first")?;
        push_ordered(
            &mut lanes,
            &mut orders,
            out_first,
            &mut frames,
            &mut written,
        );
        let got: Vec<&[u8]> = frames.iter().map(ReplyFrame::as_slice).collect();
        assert_eq!(got, [b"a-first".as_slice(), b"a-second"]);
        assert_eq!(orders.spilled_len(), 0);
        assert_eq!(lanes.spilled_len(), 0);

        // Reusing a reclaimed spilled lane starts cleanly at order 0.
        let reuse_order = orders.next(first_lane);
        assert_eq!(reuse_order, 0);
        frames.clear();
        written.clear();
        let out_reuse = outgoing(&budget, first_lane, reuse_order, b"a-reuse")?;
        push_ordered(
            &mut lanes,
            &mut orders,
            out_reuse,
            &mut frames,
            &mut written,
        );
        let got: Vec<&[u8]> = frames.iter().map(ReplyFrame::as_slice).collect();
        assert_eq!(got, [b"a-reuse".as_slice()]);
        assert_eq!(orders.spilled_len(), 0);
        assert_eq!(lanes.spilled_len(), 0);
        Ok(())
    }

    #[test]
    fn sequential_spilled_lanes_reclaim_orders_and_lanes_maps() -> TestResult {
        let guards = Connections::default();
        let budget = ConnBudget::new(InFlight::default(), guards, Node::new(&guards));
        let mut orders = Orders::default();
        let mut lanes = Lanes::default();
        let mut frames = Vec::new();
        let mut written = Vec::new();

        for lane in 17_u32..10_017 {
            let order = orders.next(lane);
            assert_eq!(order, 0);
            assert_eq!(orders.spilled_len(), 1);
            let out = outgoing(&budget, lane, order, &lane.to_be_bytes())?;
            push_ordered(&mut lanes, &mut orders, out, &mut frames, &mut written);
            assert_eq!(frames.len(), 1);
            assert_eq!(orders.spilled_len(), 0);
            assert_eq!(lanes.spilled_len(), 0);
            frames.clear();
            written.clear();
        }
        Ok(())
    }
}
