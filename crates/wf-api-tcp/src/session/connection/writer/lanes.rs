//! Per-lane reply ordering for TCP and TLS connection writers: lane 0 stays
//! inline; lanes `1..=16` use a lazily-boxed hash-free table and lanes `> 16`
//! spill to a map.

use std::collections::{BTreeMap, HashMap};

use super::super::super::budget::Held;
use super::super::{Outgoing, ReplyFrame};

#[derive(Default)]
struct Lane {
    next: u64,
    held: BTreeMap<u64, (ReplyFrame, Held)>,
}

const EXTRA_INLINE_LANES: usize = 16;

#[derive(Default)]
struct ExtraLanes {
    inline: [Lane; EXTRA_INLINE_LANES],
    other: HashMap<u32, Lane>,
}

#[derive(Default)]
pub(in super::super) struct Lanes {
    lane0: Lane,
    extra: Option<Box<ExtraLanes>>,
}

impl Lanes {
    fn get_mut(&mut self, lane: u32) -> &mut Lane {
        if lane == 0 {
            return &mut self.lane0;
        }
        let extra = self.extra.get_or_insert_with(Box::default);
        usize::try_from(lane.saturating_sub(1))
            .ok()
            .and_then(|slot| extra.inline.get_mut(slot))
            .unwrap_or_else(|| extra.other.entry(lane).or_default())
    }

    #[cfg(test)]
    pub(in super::super) fn has_extra(&self) -> bool {
        self.extra.is_some()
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
    let lane = lanes.get_mut(outgoing.lane);
    if outgoing.order == lane.next {
        emit_frame(outgoing.frame, outgoing.held, frames, written);
        lane.next = lane.next.saturating_add(1);
        while !lane.held.is_empty()
            && let Some((frame, held)) = lane.held.remove(&lane.next)
        {
            emit_frame(frame, held, frames, written);
            lane.next = lane.next.saturating_add(1);
        }
    } else {
        lane.held
            .insert(outgoing.order, (outgoing.frame, outgoing.held));
    }
}
