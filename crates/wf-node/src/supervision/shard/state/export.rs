//! A shard's portable image (ADR-018 phase 3): every Flow as a record, so
//! another member can install it without this one's files; and its
//! installation into a fresh shard, whose finished Flows move to its own
//! cold files as they arrive. Both go a block at a time (`image::blocks`),
//! so neither holds the shard's whole image.
//!
//! The export (ADR-022): the head, the shard's earliest scheduled removal
//! and the finished Flows that left its parts out of removal order, its hot
//! Flows, an empty block, its finished Flows, an empty block, the trailer.
//! Finished Flows go in parts the snapshot store keeps apart: the parts of
//! earlier exports are named again, and the Flows finished since go in new
//! ones, each a finished block (removal, cold location, record), read back
//! from their cold files once. Install skips a finished Flow that left.

use std::collections::HashSet;
use std::sync::mpsc;
use std::time::Duration;

use wf_storage::cold::Location;

use super::super::Part;
use super::super::image::{self, Kept, blocks, listed};
use super::cold::Slot;
use super::{Entry, Key, ShardState};

/// Records an install restores between moving finished Flows to disk.
const COOL_EVERY: usize = 1024;
/// How long an install waits for those Flows' images to be durable.
const COOL_WAIT: Duration = Duration::from_secs(60);
/// Bytes of finished blocks one new part takes before the next starts.
const PART_BYTES: usize = 16 * 1024 * 1024;
/// Fewer new finished Flows of one removal hour than this, in fewer bytes
/// than [`MIN_PART_BYTES`], go in the snapshot itself and wait for more:
/// each part costs a file and its sync, and every later snapshot names it.
const MIN_PART_FLOWS: usize = 64;
const MIN_PART_BYTES: usize = 1024 * 1024;

/// What a shard's export hands the snapshot writer.
pub(crate) enum Exported {
    /// A block, written in place.
    Block(Vec<u8>),
    /// Framed blocks, written in place.
    Framed(Vec<u8>),
    /// Framed finished blocks as a new part; the writer answers its id, or
    /// `None` when the store keeps no parts.
    Part(Vec<u8>, mpsc::Sender<Option<u64>>),
    /// Parts earlier exports wrote, named again; the writer answers whether
    /// the store still keeps every one.
    Reuse(Vec<u64>, mpsc::Sender<bool>),
}

/// A Flow for the image: held in memory, or read from its cold file.
enum Held<'a> {
    Here(&'a Entry),
    Loaded(Box<Entry>),
}

impl Held<'_> {
    fn entry(&self) -> &Entry {
        match self {
            Self::Here(entry) => entry,
            Self::Loaded(entry) => entry,
        }
    }
}

fn frame(out: &mut Vec<u8>, block: &[u8]) -> Option<()> {
    out.extend_from_slice(&u32::try_from(block.len()).ok()?.to_be_bytes());
    out.extend_from_slice(block);
    Some(())
}

impl ShardState {
    fn encode_entry(&self, out: &mut Vec<u8>, key: &Key, entry: &Entry) -> Option<()> {
        let events = entry.history.events();
        image::encode_record(
            out,
            &key.0,
            &key.1,
            entry.priority,
            (
                &entry.record,
                entry.meta.as_deref(),
                Some(events.as_slice()),
            ),
            Kept::All(self.cold_store()),
        )
    }

    /// The finished block of the stub under `key`, framed onto `out`.
    fn finished_block(&self, out: &mut Vec<u8>, key: &Key) -> Option<()> {
        let (removal, location, held) = match self.records.get(&**key)? {
            Slot::Warm(entry, stub) => (stub.removal, stub.location, Held::Here(entry)),
            Slot::Cold(stub) => (
                stub.removal,
                stub.location,
                Held::Loaded(self.load(stub).ok()?),
            ),
            Slot::Hot(_) => return None,
        };
        let mut block = Vec::new();
        listed::encode_finished(&mut block, removal, location);
        self.encode_entry(&mut block, key, held.entry())?;
        frame(out, &block)
    }

    /// Sends the shard to `send`; `None` when a Flow cannot be read or
    /// imaged, a part the store no longer keeps, or `send` refusing (the
    /// writer stopped). Once the finished Flows made since the last export
    /// were taken, a failure has the next export write every finished Flow
    /// again.
    pub(crate) fn export_to(
        &mut self,
        now: u64,
        send: &mut dyn FnMut(Exported) -> bool,
    ) -> Option<()> {
        let mut first = Vec::new();
        self.encode_tail(now, &mut first)?;
        send(Exported::Block(first)).then_some(())?;
        let stubs = self.export_stubs()?;
        let exported = self.export_rest(stubs, send);
        if exported.is_none() {
            self.forget_parts();
        }
        exported
    }

    fn export_rest(
        &mut self,
        (section, named, fresh): super::cold::Exporting,
        send: &mut dyn FnMut(Exported) -> bool,
    ) -> Option<()> {
        send(Exported::Block(section)).then_some(())?;
        let mut hot: Vec<(&Key, &Entry)> = self
            .records
            .iter()
            .filter_map(|(key, slot)| match slot {
                Slot::Hot(entry) => Some((key, &**entry)),
                Slot::Warm(..) | Slot::Cold(_) => None,
            })
            .collect();
        hot.sort_unstable_by_key(|(_, entry)| entry.sequence);
        for (key, entry) in hot {
            let mut block = Vec::new();
            self.encode_entry(&mut block, key, entry)?;
            send(Exported::Block(block)).then_some(())?;
        }
        send(Exported::Block(Vec::new())).then_some(())?;
        if !named.is_empty() {
            let (answer, kept) = mpsc::channel();
            send(Exported::Reuse(named, answer)).then_some(())?;
            kept.recv().ok().filter(|kept| *kept)?;
        }
        for (hour, keys) in fresh {
            let mut start = 0;
            while start < keys.len() {
                let (part, end) = self.part_from(&keys, start)?;
                self.send_part(send, (hour, keys.get(start..end)?), part)?;
                start = end;
            }
        }
        send(Exported::Block(Vec::new())).then_some(())?;
        let mut trailer = Vec::new();
        image::encode_stubs(&mut trailer, &[])?;
        self.encode_holdings(&mut trailer)?;
        image::encode_stored(&mut trailer, &[])?;
        send(Exported::Block(trailer)).then_some(())
    }

    /// Sends `part`, the finished blocks of `written` (Flows of `hour`): as
    /// a new part, or, when small, in place, to be written again next time.
    fn send_part(
        &mut self,
        send: &mut dyn FnMut(Exported) -> bool,
        (hour, written): (u64, &[Key]),
        part: Vec<u8>,
    ) -> Option<()> {
        if written.len() < MIN_PART_FLOWS && part.len() < MIN_PART_BYTES {
            send(Exported::Framed(part)).then_some(())?;
            self.exported_part(hour, None, written);
            return Some(());
        }
        let (answer, id) = mpsc::channel();
        send(Exported::Part(part, answer)).then_some(())?;
        self.exported_part(hour, id.recv().ok()?, written);
        Some(())
    }

    /// The finished blocks of `keys` from `start` until about
    /// [`PART_BYTES`], and where they stop.
    fn part_from(&self, keys: &[Key], start: usize) -> Option<(Vec<u8>, usize)> {
        let mut part = Vec::new();
        let mut end = start;
        for key in keys.get(start..)? {
            self.finished_block(&mut part, key)?;
            end = end.checked_add(1)?;
            if part.len() >= PART_BYTES {
                break;
            }
        }
        Some((part, end))
    }

    /// Builds a fresh shard from the blocks `next` yields, as
    /// [`Self::export_to`] sends them, and replaces this one with it once
    /// they end in a commit; `None`, leaving the shard as it was, when a
    /// block does not decode or restore, or the blocks stop first.
    pub(crate) fn install_from(&mut self, next: &mut dyn FnMut() -> Option<Part>) -> Option<()> {
        let mut block = || match next()? {
            Part::Block(block) => Some(block),
            Part::Commit => None,
        };
        let mut fresh = Self::new(self.retention_ms, self.cold.handles());
        if self.lists_stubs() {
            fresh.list_stubs();
        }
        let head = blocks::head(&block()?)?;
        for value in head.shared {
            fresh.store_shared(
                value.partition,
                value.reference,
                value.bytes,
                value.expires_at,
            );
        }
        for (flow_type, generation, policy) in head.policies {
            fresh.restore_policy(&flow_type, generation, &policy).ok()?;
        }
        for (kind, name, value) in head.governance {
            fresh.restore_governance(kind, &name, Some(value)).ok()?;
        }
        let kept = listed::decode_section(&block()?)?;
        let gone: HashSet<(u64, Location)> = kept.gone.into_iter().collect();
        let mut restored: usize = 0;
        let mut restore = |fresh: &mut Self, record| {
            fresh.restore(record);
            restored = restored.wrapping_add(1);
            if restored.is_multiple_of(COOL_EVERY) {
                fresh.cool();
                fresh.settle_cold(COOL_WAIT);
            }
        };
        loop {
            let record = block()?;
            if record.is_empty() {
                break;
            }
            restore(&mut fresh, blocks::record(&record)?);
        }
        loop {
            let finished = block()?;
            if finished.is_empty() {
                break;
            }
            let (removal, location, record) = listed::decode_finished(&finished)?;
            if removal >= kept.low && !gone.contains(&(removal, location)) {
                restore(&mut fresh, record);
            }
        }
        let trailer = blocks::trailer(&block()?)?;
        for stub in trailer.stubs {
            fresh.restore_stub(stub);
        }
        for holding in trailer.holdings {
            fresh.restore_holdings(holding.partition, holding.id, &holding.refs);
        }
        for kept in trailer.stored {
            fresh.restore_stored(kept.partition, kept.id, (kept.kept, kept.location));
        }
        if !matches!(next(), Some(Part::Commit)) {
            return None;
        }
        *self = fresh;
        Some(())
    }
}
