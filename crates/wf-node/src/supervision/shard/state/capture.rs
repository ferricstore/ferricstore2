//! Snapshot capture and restore of one shard's records (ADR-013).

use wf_application::commands::flow::history;
use wf_consensus::group::LISTS;

use super::super::image::cut::{Blocks, Cut};
use super::super::image::{self, Carried, Kept, Restored};
use super::cold::Slot;
use super::cold::listed::Mark;
use super::events::History;
use super::{Entry, Key, ShardState, flow_key};

/// What a shard hands over as it captures (ADR-054).
pub(crate) enum Piece {
    /// The next block of its image.
    Image(Vec<u8>),
    /// Stubs made since its last capture: a chunk to append to the stub file
    /// of a removal hour (ADR-021).
    Stubs(u64, Vec<u8>),
}

/// Chunks of new stubs, each with its removal hour.
#[cfg(test)]
pub(crate) type Chunks = Vec<(u64, Vec<u8>)>;

/// What a snapshot says of a shard beside its image: the hour of its earliest
/// scheduled removal, and the newest format level whose forms it stored.
pub(crate) struct Captured {
    pub(crate) low_hour: u64,
    pub(crate) level: u16,
}

/// Encodes one Flow record with its history streamed directly into `out`,
/// avoiding intermediate `Vec<HistoryEvent>` allocations, in a form of format
/// level `level` at most; whether that is the one of [`LISTS`].
pub(super) fn encode_record_with_history(
    out: &mut Vec<u8>,
    key: &Key,
    entry: &Entry,
    (kept, level): (Kept<'_>, u16),
) -> Option<bool> {
    image::encode_record(
        out,
        &key.0,
        &key.1,
        entry.priority,
        (&entry.record, entry.meta.as_deref(), None),
        kept,
    )?;
    // `encode_record` ends with `0` when `events` is `None`; flip it to what
    // follows and stream the snapshot history directly in place.
    let flag = out.last_mut()?;
    if *flag != 0 {
        return None;
    }
    let shares = entry.history.shares(level);
    if shares {
        *flag = image::SHARES;
        entry.history.encode_shared_into(out)?;
    } else {
        *flag = 1;
        entry.history.encode_snapshot_into(out)?;
    }
    Some(shares)
}

impl ShardState {
    /// Writes the records in memory; whether any took a form of [`LISTS`].
    fn encode_hot_records(&self, to: &mut impl Cut) -> Option<bool> {
        let level = self.active_level();
        let mut entries: Vec<(&Key, &Entry)> = Vec::with_capacity(self.records.hot_len());
        entries.extend(self.records.in_memory());
        entries.sort_unstable_by_key(|(_, entry)| entry.sequence);
        image::count(to, entries.len())?;
        let mut shares = false;
        for (key, entry) in entries {
            // Versions on disk are named in their own section.
            let form = (Kept::Resident, level);
            shares |= encode_record_with_history(to.out(), key, entry, form)?;
            to.cut()?;
        }
        Some(shares)
    }

    /// Sends the shard's image, every record in creation order, a block at a
    /// time (ADR-054) to `send`, which says whether it took it; before it, the
    /// stubs made since the last capture, for snapshot `snapshot` after the
    /// last snapshot `written`, when the oldest stub file that exists is of
    /// hour `oldest`. `None` when a record cannot be imaged or a piece was
    /// not taken.
    pub(crate) fn capture(
        &mut self,
        now: u64,
        (snapshot, oldest): ((u64, Option<u64>), u64),
        send: &mut dyn FnMut(Piece) -> bool,
    ) -> Option<Captured> {
        self.records.shrink();
        self.prune_empty_indexes();
        let stubs = self.capture_stubs(snapshot, oldest, &mut |hour, chunk| {
            send(Piece::Stubs(hour, chunk))
        })?;
        let estimated = self
            .records
            .hot_len()
            .saturating_mul(256)
            .saturating_add(128);
        let mut send = |block| send(Piece::Image(block));
        let mut blocks = Blocks::new(estimated, &mut send);
        if self.encode_hot_records(&mut blocks)? {
            self.stored_at(LISTS);
        }
        self.encode_tail(now, &mut blocks)?;
        blocks.out().extend_from_slice(&stubs.section);
        blocks.cut()?;
        self.encode_holdings(&mut blocks)?;
        image::encode_stored(&mut blocks, &self.kept_on_disk())?;
        blocks.end()?;
        Some(Captured {
            low_hour: stubs.low_hour,
            level: self.stored_level(),
        })
    }

    /// The shard's image in one piece, with the chunks of new stubs and what
    /// [`Self::capture`] says beside it.
    #[cfg(test)]
    pub(crate) fn image(
        &mut self,
        now: u64,
        snapshot: (u64, Option<u64>),
        oldest: u64,
    ) -> Option<(Vec<u8>, Chunks, Captured)> {
        let (mut image, mut chunks) = (Vec::new(), Vec::new());
        let captured = self.capture(now, (snapshot, oldest), &mut |piece| {
            match piece {
                Piece::Image(block) => image.extend_from_slice(&block),
                Piece::Stubs(hour, chunk) => chunks.push((hour, chunk)),
            }
            true
        })?;
        Some((image, chunks, captured))
    }

    /// The holdings section (audit gap G10), after the stubs.
    pub(super) fn encode_holdings(&self, to: &mut impl Cut) -> Option<()> {
        let holdings: Vec<image::HoldingEntry<'_>> = self
            .holdings()
            .into_iter()
            .map(|(key, refs)| ((&key.0, &*key.1), refs))
            .collect();
        image::encode_holdings(to, &holdings)
    }

    /// The parts of an image after its records: shared values, policies and
    /// governance records.
    pub(super) fn encode_tail(&mut self, now: u64, to: &mut impl Cut) -> Option<()> {
        self.flush_dirty_limits()?;
        let shared: Vec<image::SharedEntry<'_>> = self
            .shared_values(now)
            .into_iter()
            .map(|(reference, value)| {
                (
                    &value.partition,
                    reference.as_slice(),
                    value.bytes.as_slice(),
                    value.expires_at,
                )
            })
            .collect();
        image::encode_shared(to, &shared)?;
        let mut policies = Vec::new();
        for installed in self.policies() {
            let mut encoded = Vec::new();
            installed.policy.term().encode(&mut encoded)?;
            policies.push((
                installed.flow_type.as_slice(),
                installed.generation,
                encoded,
            ));
        }
        image::encode_policies(to, &policies)?;
        let records: Vec<(u8, &[u8], &[u8])> = self.governance_records().collect();
        image::encode_governance(to, records.into_iter())?;
        Some(())
    }

    /// Restores a finished Flow on disk from a stub file (ADR-016, ADR-021).
    /// None once every name number is taken (ADR-026).
    pub(crate) fn restore_stub(&mut self, image: image::StubImage) -> Option<()> {
        let key = flow_key(image.partition, image.id);
        let sequence = self.sequence();
        let mut stub = self.stub(
            image.location,
            (&image.flow_type, &image.state),
            (image.updated_at, sequence, image.priority, image.removal),
            (image.history, image.values),
        )?;
        self.catalog_insert_id(
            (stub.flow_type, stub.state),
            &key,
            (image.updated_at, sequence),
        );
        self.attr_index.record_restored_stub(stub.flow_type);
        stub.restored = true;
        self.removals.insert((image.removal, sequence), key.clone());
        self.cold_store().hold(image.location.file, 1);
        // Restored from a stub file (ADR-021); a replicated member's
        // snapshots write none.
        if self.lists_stubs() {
            stub.mark = Mark::WRITTEN;
        }
        self.records.insert(key, Slot::Cold(stub));
        Some(())
    }

    /// The ids of the stubs this shard holds, in order.
    #[cfg(test)]
    pub(crate) fn stub_ids(&self) -> Vec<Vec<u8>> {
        let mut ids: Vec<Vec<u8>> = self
            .records
            .stubs()
            .map(|(key, _)| key.1.to_vec())
            .collect();
        ids.sort();
        ids
    }

    /// Stores a record from a snapshot image, indexed like any other.
    pub(crate) fn restore(&mut self, restored: Restored) {
        let key = flow_key(restored.partition, restored.id);
        let mut meta = restored.meta.map(Box::new);
        // A snapshot names where values on disk are (ADR-029).
        self.hold_placed(&restored.record, &mut meta);
        let kept = meta.as_deref().map_or(0, |meta| meta.retained.weight().1);
        if self.keeps_too_much(kept) {
            // Another member's has their bytes (ADR-018): they go to disk
            // here as well.
            self.kept_new(&key);
        }
        match restored.history {
            Some(carried) => {
                let cap = meta
                    .as_ref()
                    .map_or(history::default_cap(), |meta| meta.history_max_events);
                let events = match carried {
                    Carried::Events(events) => History::of(&events, cap),
                    Carried::Shared(history) => history.capped(cap),
                };
                self.reinstate(key, (restored.record, restored.priority, meta, events));
            }
            None => {
                let _new = self.put(key, (restored.record, restored.priority, meta), None);
            }
        }
    }
}

#[cfg(test)]
mod tests;
