//! What a shard did, for the metrics (ADR-051). Whatever adds an event to a
//! Flow's history does so through [`Tally::recording`], so an event that is
//! kept is an event that is counted. The shard's thread alone adds to its
//! [`Tally`], and hands what a round decided to its [`Counted`], which any
//! thread reads.

use std::sync::atomic::{AtomicU64, Ordering};

use wf_application::commands::flow::history::HistoryKind;

use super::events::{kind_code, kind_of};

/// The history's kinds, by their codes.
const KINDS: usize = 18;
/// A claim that took over an ended lease: its event is `claimed`, too.
const RECLAIMED: usize = KINDS;
/// A finished Flow removed at its retention's end.
const EXPIRED: usize = KINDS + 1;
/// Everything counted.
const COUNTED: usize = KINDS + 2;

/// What a shard did and has not published yet.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Tally {
    counts: [u32; COUNTED],
    /// A bit for each count that is not zero.
    some: u32,
}

/// What an event is recorded with: how many events its Flow's history keeps,
/// and the tally that counts it.
pub(crate) struct Recording<'a> {
    pub(super) cap: u64,
    tally: &'a mut Tally,
    /// Whether a claim recorded here takes over an ended lease.
    again: bool,
}

impl Recording<'_> {
    /// Counts the event of `kind` that is being recorded.
    pub(super) fn count(&mut self, kind: HistoryKind) {
        let at = match usize::from(kind_code(kind)) {
            CLAIMED if self.again => RECLAIMED,
            code => code,
        };
        self.tally.add(at, 1);
    }
}

/// [`kind_code`] of a claim.
const CLAIMED: usize = 1;

impl Tally {
    fn add(&mut self, at: usize, more: u32) {
        if let (Some(count), Ok(shift)) = (self.counts.get_mut(at), u32::try_from(at)) {
            *count = count.saturating_add(more);
            self.some |= 1_u32.wrapping_shl(shift);
        }
    }

    /// Records an event in a history that keeps `cap`.
    pub(super) const fn recording(&mut self, cap: u64) -> Recording<'_> {
        self.recording_of(cap, false)
    }

    /// [`Self::recording`], a claim's being one that takes over an ended
    /// lease when the Flow was `running`.
    pub(super) const fn recording_of(&mut self, cap: u64, running: bool) -> Recording<'_> {
        Recording {
            cap,
            tally: self,
            again: running,
        }
    }

    /// Counts `removed` finished Flows.
    pub(super) fn expired(&mut self, removed: usize) {
        if removed > 0 {
            self.add(EXPIRED, u32::try_from(removed).unwrap_or(u32::MAX));
        }
    }

    /// Forgets what was not published.
    pub(crate) fn clear(&mut self) {
        if self.some != 0 {
            *self = Self::default();
        }
    }
}

/// What a shard did since the node opened. Its thread alone adds to it, so
/// adding is a load and a store.
#[derive(Default)]
pub(crate) struct Counted([AtomicU64; COUNTED]);

impl Counted {
    /// Takes what `tally` holds.
    pub(crate) fn take(&self, tally: &mut Tally) {
        while tally.some != 0 {
            let bit = tally.some.trailing_zeros();
            tally.some &= tally.some.wrapping_sub(1);
            let at = usize::try_from(bit).unwrap_or(COUNTED);
            if let (Some(count), Some(total)) = (tally.counts.get_mut(at), self.0.get(at)) {
                let more = u64::from(std::mem::take(count));
                let now = total.load(Ordering::Relaxed).saturating_add(more);
                total.store(now, Ordering::Relaxed);
            }
        }
    }

    /// Each count, by what it counts.
    pub(crate) fn read(&self) -> impl Iterator<Item = (&'static str, u64)> + '_ {
        self.0
            .iter()
            .enumerate()
            .map(|(at, count)| (name(at), count.load(Ordering::Relaxed)))
    }
}

/// The name of what count `at` counts: the history's name for its kind.
fn name(at: usize) -> &'static str {
    match at {
        RECLAIMED => "reclaimed",
        EXPIRED => "expired",
        code => u8::try_from(code)
            .ok()
            .and_then(kind_of)
            .map_or("unknown", HistoryKind::as_str),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use wf_application::commands::flow::history::HistoryKind;
    use wf_domain::history::EventKind;

    use super::super::events::{kind_code, kind_of};
    use super::{CLAIMED, COUNTED, Counted, KINDS, Tally};

    #[test]
    fn every_kind_of_event_has_a_count_of_its_own() {
        let known = (0..=u8::MAX).filter_map(kind_of).count();
        assert_eq!(known, KINDS);
        let claimed = kind_code(HistoryKind::Event(EventKind::Claimed));
        assert_eq!(usize::from(claimed), CLAIMED);
        let counted = Counted::default();
        let names: BTreeMap<_, _> = counted.read().collect();
        assert_eq!(names.len(), COUNTED, "{names:?}");
        assert!(!names.contains_key("unknown"), "{names:?}");
    }

    #[test]
    fn a_count_is_published_once_and_a_cleared_one_never() {
        let counted = Counted::default();
        let mut tally = Tally::default();
        let claim = HistoryKind::Event(EventKind::Claimed);
        tally.recording(1).count(claim);
        tally.recording_of(1, true).count(claim);
        tally.recording_of(1, true).count(HistoryKind::Signaled);
        tally.expired(3);
        tally.expired(0);
        for _ in 0..2 {
            counted.take(&mut tally);
            let some: BTreeMap<_, _> = counted.read().filter(|(_, count)| *count > 0).collect();
            let expected = [
                ("claimed", 1),
                ("expired", 3),
                ("reclaimed", 1),
                ("signaled", 1),
            ];
            assert_eq!(some, BTreeMap::from(expected));
        }
        tally.expired(1);
        tally.clear();
        counted.take(&mut tally);
        assert_eq!(counted.read().map(|(_, count)| count).sum::<u64>(), 6);
    }
}
