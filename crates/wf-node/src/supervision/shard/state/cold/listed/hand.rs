//! Handing new stubs over to a snapshot (ADR-021), a chunk at a time
//! (ADR-054). The shard keeps no list of what it handed over: a stub has the
//! mark of the capture that did, so when that capture's snapshot was not
//! written, its stubs are found by it and handed over again.

use std::collections::BTreeMap;

use wf_storage::cold::Location;

use super::super::super::super::image::{self, StubEntry, cut::BLOCK};
use super::super::super::{Key, ShardState};
use super::super::names::Names;
use super::super::{HOUR_MS, Stub};
use super::stub_mut;

/// What the chunks in hand take before they go: one that grew by doubling
/// has little room left there.
const CHUNKS: usize = BLOCK / 4 * 3;

/// Which capture handed a stub over to be written.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Mark(u8);

impl Mark {
    /// None did.
    pub(in super::super::super) const NEW: Self = Self(0);
    /// One whose snapshot is written, or an export.
    pub(in super::super::super) const WRITTEN: Self = Self(1);

    /// Whether some capture did.
    pub(in super::super::super) const fn listed(self) -> bool {
        self.0 != Self::NEW.0
    }

    /// The mark of the capture after the one with this mark; none after the
    /// last there is.
    fn next(self) -> Option<Self> {
        self.0.max(Self::WRITTEN.0).checked_add(1).map(Self)
    }
}

/// What a capture handed over.
pub(super) struct Handed {
    snapshot: u64,
    pub(super) mark: Mark,
    /// Those of its stubs that left since, as removal and location.
    pub(super) left: Vec<(u64, Location)>,
}

/// What a shard's image says of its stubs.
pub(crate) struct Stubs {
    /// The section of the image.
    pub(crate) section: Vec<u8>,
    /// The hour of the earliest removal the shard has scheduled.
    pub(crate) low_hour: u64,
}

/// New stubs on their way to the stub files of their removal hours.
struct Chunks<'a> {
    /// Each hour's chunk and the stubs in it, after room for their count.
    hours: BTreeMap<u64, (u64, Vec<u8>)>,
    bytes: usize,
    /// Takes an hour's chunk; whether it did.
    send: &'a mut dyn FnMut(u64, Vec<u8>) -> bool,
}

impl Chunks<'_> {
    fn add(&mut self, hour: u64, stub: &StubEntry<'_>) -> Option<()> {
        let (count, chunk) = self.hours.entry(hour).or_insert_with(|| (0, vec![0; 8]));
        let before = chunk.len();
        image::encode_stub(chunk, stub)?;
        *count = count.saturating_add(1);
        let added = chunk.len().saturating_sub(before);
        self.bytes = self.bytes.saturating_add(added);
        if self.bytes < CHUNKS {
            return Some(());
        }
        self.send_all()
    }

    fn send_all(&mut self) -> Option<()> {
        self.bytes = 0;
        for (hour, (count, mut chunk)) in std::mem::take(&mut self.hours) {
            chunk.get_mut(..8)?.copy_from_slice(&count.to_be_bytes());
            (self.send)(hour, chunk).then_some(())?;
        }
        Some(())
    }
}

impl ShardState {
    /// This shard's stubs for snapshot `snapshot`, told the last snapshot
    /// `written` and the hour of the `oldest` stub file that exists: hands
    /// `send` those made since the last capture, and those of a capture whose
    /// snapshot was not written again, in chunks for the stub file of an
    /// hour. `None` when one cannot be encoded or a chunk was not taken.
    pub(crate) fn capture_stubs(
        &mut self,
        (snapshot, written): (u64, Option<u64>),
        oldest: u64,
        send: &mut dyn FnMut(u64, Vec<u8>) -> bool,
    ) -> Option<Stubs> {
        self.settle_handed(written);
        let (low, low_hour) = self
            .expiries
            .first_key_value()
            .map_or((u64::MAX, u64::MAX), |((removal, _), _)| {
                (*removal, *removal / HOUR_MS)
            });
        self.cold.listed.drop_gone_before(oldest);
        let fresh = self.take_fresh();
        let mark = self.next_mark();
        self.cold.listed.pending = Some(Handed {
            snapshot,
            mark,
            left: Vec::new(),
        });
        let mut chunks = Chunks {
            hours: BTreeMap::new(),
            bytes: 0,
            send,
        };
        for key in fresh {
            let stub = stub_mut(&mut self.records, &key).filter(|stub| !stub.mark.listed());
            let Some(stub) = stub else {
                continue;
            };
            chunks.add(stub.removal / HOUR_MS, &entry(&key, stub, &self.names)?)?;
            stub.mark = mark;
        }
        chunks.send_all()?;
        // A restore skips every stub removed before `low` and lists it as
        // gone again: only the stubs that left from `low` on are written.
        let outliving: Vec<(u64, Location)> = self
            .cold
            .listed
            .gone
            .iter()
            .filter(|(removal, _)| *removal >= low)
            .copied()
            .collect();
        let mut section = Vec::new();
        image::listed::encode(&mut section, low, &outliving)?;
        Some(Stubs { section, low_hour })
    }

    /// Settles what the last capture handed over, told the last snapshot
    /// `written`: when its own was not, no stub file a snapshot names holds
    /// its stubs, so those that left were never listed and the others are
    /// new again.
    fn settle_handed(&mut self, written: Option<u64>) {
        let Some(handed) = self.cold.listed.pending.take() else {
            return;
        };
        let listed = &mut self.cold.listed;
        if written.is_some_and(|written| written >= handed.snapshot) {
            listed.gone.extend(handed.left);
            return;
        }
        listed.fresh = Vec::new();
        listed.lost = true;
        self.mark_again(|mark| mark == handed.mark, Mark::NEW);
    }

    /// Gives the stubs with a mark that is `one` the mark `mark`.
    fn mark_again(&mut self, one: impl Fn(Mark) -> bool, mark: Mark) {
        for stub in self.records.stubs_mut().filter(|stub| one(stub.mark)) {
            stub.mark = mark;
        }
    }

    /// The mark of the next capture's stubs, which no stub has: after the
    /// last there is, those of the captures before become one.
    fn next_mark(&mut self) -> Mark {
        let next = self.cold.listed.last.next().or_else(|| {
            self.mark_again(Mark::listed, Mark::WRITTEN);
            Mark::WRITTEN.next()
        });
        self.cold.listed.last = next.unwrap_or_default();
        self.cold.listed.last
    }
}

/// A stub as images encode it, with its names.
fn entry<'a>(key: &'a Key, stub: &Stub, names: &'a Names) -> Option<StubEntry<'a>> {
    Some((
        (&key.0, &key.1),
        stub.location(),
        (&**names.name(stub.flow_type)?, &**names.name(stub.state)?),
        (stub.updated_at, stub.priority, stub.removal),
        (u64::from(stub.history), u64::from(stub.values)),
    ))
}
