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
use super::super::{Outgoing, ReplyFrame};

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
    let next = if lane == 0 {
        next0
    } else {
        let extra = extra.get_or_insert_with(Box::default);
        usize::try_from(lane.saturating_sub(1))
            .ok()
            .and_then(|slot| extra.inline.get_mut(slot))
            .unwrap_or_else(|| extra.other.entry(lane).or_insert(0))
    };
    if outgoing.order == *next {
        emit_frame(outgoing.frame, outgoing.held, frames, written);
        *next = next.saturating_add(1);
        while !held.is_empty()
            && let Some((frame, bytes)) = held.remove(&(lane, *next))
        {
            emit_frame(frame, bytes, frames, written);
            *next = next.saturating_add(1);
        }
    } else {
        held.insert((lane, outgoing.order), (outgoing.frame, outgoing.held));
    }
}
