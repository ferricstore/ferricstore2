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
//! ones, each a finished block (removal, cold location, then its cold image
//! copied as its cold file holds it, each run of adjacent images read at
//! once). Install skips a finished Flow that left.

use std::collections::HashSet;
use std::sync::mpsc;
use std::time::Duration;

use wf_storage::cold::Location;

use super::super::Part;
use super::super::image::{self, Kept, blocks, listed};
use super::records::Placed;
use super::{Entry, Key, ShardState, cold, flow_key};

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
/// Target chunk size when framing hot Flows into [`Exported::Framed`] batches
/// so shards export in parallel without per-Flow allocations or channel sends.
const HOT_CHUNK_BYTES: usize = 256 * 1024;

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

/// Frames the finished block of a Flow due for removal at `removal`,
/// whose cold `image` is at `location`, onto `out`.
fn finished_block(
    out: &mut Vec<u8>,
    (removal, location): (u64, Location),
    image: &[u8],
) -> Option<()> {
    let length = image.len().checked_add(listed::FINISHED_IDENTITY)?;
    out.extend_from_slice(&u32::try_from(length).ok()?.to_be_bytes());
    listed::encode_finished(out, removal, location);
    out.extend_from_slice(image);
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

    /// Packs hot Flows as `[u32_be len][record]` frames into ~256 KiB
    /// [`Exported::Framed`] chunks for bit-identical snapshot bytes with far
    /// fewer allocations and channel round-trips.
    fn export_hot_chunks(
        &self,
        hot: &[(&Key, &Entry)],
        send: &mut dyn FnMut(Exported) -> bool,
    ) -> Option<()> {
        let initial = HOT_CHUNK_BYTES.min(hot.len().saturating_mul(256));
        let mut chunk = Vec::with_capacity(initial);
        for &(key, entry) in hot {
            let header = chunk.len();
            chunk.extend_from_slice(&[0_u8; 4]);
            self.encode_entry(&mut chunk, key, entry)?;
            let body_len = chunk.len().checked_sub(header.checked_add(4)?)?;
            let length = u32::try_from(body_len).ok()?;
            let slot = chunk.get_mut(header..header.checked_add(4)?)?;
            slot.copy_from_slice(&length.to_be_bytes());
            if chunk.len() >= HOT_CHUNK_BYTES {
                let flushed = std::mem::replace(&mut chunk, Vec::with_capacity(HOT_CHUNK_BYTES));
                send(Exported::Framed(flushed)).then_some(())?;
            }
        }
        if !chunk.is_empty() {
            send(Exported::Framed(chunk)).then_some(())?;
        }
        Some(())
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
        self.records.shrink();
        self.prune_empty_indexes();
        let mut hot: Vec<(&Key, &Entry)> = self.records.in_memory().collect();
        hot.sort_unstable_by_key(|(_, entry)| entry.sequence);
        self.export_hot_chunks(&hot, send)?;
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
    /// [`PART_BYTES`], and where they stop: each Flow's cold image as its
    /// cold file holds it, each run of adjacent images read at once.
    fn part_from(&self, keys: &[Key], start: usize) -> Option<(Vec<u8>, usize)> {
        let mut finished = Vec::new();
        let mut bytes: usize = 0;
        for key in keys.get(start..)? {
            let stub = match self.records.get(key)? {
                Placed::Warm(_, stub) | Placed::Cold(stub) => stub,
                Placed::Hot(_) => return None,
            };
            let location = stub.location();
            finished.push((stub.removal, location));
            bytes = bytes
                .saturating_add(usize::try_from(location.length).ok()?)
                .saturating_add(listed::FINISHED_IDENTITY);
            if bytes >= PART_BYTES {
                break;
            }
        }
        let locations: Vec<Location> = finished.iter().map(|(_, location)| *location).collect();
        let mut part = Vec::with_capacity(bytes.saturating_add(finished.len().saturating_mul(4)));
        let mut identities = finished.iter();
        let mut framed = true;
        self.cold_store()
            .read_each(&locations, |image| {
                framed &= identities
                    .next()
                    .and_then(|identity| finished_block(&mut part, *identity, image))
                    .is_some();
            })
            .ok()?;
        let end = start.checked_add(finished.len())?;
        framed.then_some((part, end))
    }

    /// Restores the finished Flow whose cold image a part carried.
    fn restore_finished(&mut self, image: &[u8]) -> Option<()> {
        let (restored, history) = cold::image_parts(image)?;
        let key = flow_key(restored.partition, restored.id);
        let meta = restored.meta.map(Box::new);
        self.reinstate(key, (restored.record, restored.priority, meta, history));
        Some(())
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
        let mut counted = |fresh: &mut Self| {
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
            fresh.restore(blocks::record(&record)?);
            counted(&mut fresh);
        }
        loop {
            let finished = block()?;
            if finished.is_empty() {
                break;
            }
            let (removal, location, image) = listed::decode_finished(&finished)?;
            if removal >= kept.low && !gone.contains(&(removal, location)) {
                fresh.restore_finished(image)?;
                counted(&mut fresh);
            }
        }
        let trailer = blocks::trailer(&block()?)?;
        for stub in trailer.stubs {
            fresh.restore_stub(stub)?;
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
        fresh.pack_indexes();
        if let Some((users, active)) = self.users.take() {
            fresh.keep_users(users, active);
        }
        *self = fresh;
        Some(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use wf_application::commands::queue::Partition;
    use wf_storage::cold::{ColdQueue, ColdStore};

    use super::{Exported, Part, ShardState};
    use crate::supervision::shard::command::Logged;

    static NEXT: AtomicU64 = AtomicU64::new(0);

    fn shard() -> Result<ShardState, Box<dyn std::error::Error>> {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| since.as_nanos());
        let dir = std::env::temp_dir().join(format!(
            "wf-export-chunk-{}-{nanos}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        let store = ColdStore::open(&dir).map_err(|e| format!("{e:?}"))?;
        let queue = Arc::new(ColdQueue::spawn(&store).map_err(|e| format!("{e:?}"))?);
        Ok(ShardState::new(
            60_000,
            (store, queue, (16 * 1024, Duration::ZERO)),
        ))
    }

    fn unpack_framed(mut rest: &[u8], parts: &mut Vec<Part>) -> bool {
        while let Some((head, tail)) = rest.split_first_chunk::<4>() {
            let Some((body, after)) = usize::try_from(u32::from_be_bytes(*head))
                .ok()
                .and_then(|n| tail.split_at_checked(n))
            else {
                return false;
            };
            parts.push(Part::Block(body.to_vec()));
            rest = after;
        }
        rest.is_empty()
    }

    #[test]
    fn export_hot_chunks_batches_frames_identically_and_round_trips()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut live = shard()?;
        let part = Partition::Auto(1);
        let payload = vec![b'x'; 2048];
        for idx in 0_u32..350 {
            live.apply(&Logged::Create {
                now: u64::from(idx).saturating_add(1),
                partition: part.clone(),
                id: format!("flow-{idx:04}").into_bytes(),
                flow_type: b"jobs".to_vec(),
                state: b"queued".to_vec(),
                run_at: None,
                payload: Some(payload.clone()),
                priority: 0,
            })?;
        }
        let (mut framed_chunks, mut parts) = (0_usize, Vec::new());
        live.export_to(1000, &mut |item| match item {
            Exported::Block(bytes) => {
                parts.push(Part::Block(bytes));
                true
            }
            Exported::Framed(bytes) => {
                framed_chunks = framed_chunks.saturating_add(1);
                unpack_framed(&bytes, &mut parts)
            }
            Exported::Part(_, reply) => reply.send(None).is_ok(),
            Exported::Reuse(_, reply) => reply.send(true).is_ok(),
        })
        .ok_or("export_to returned None")?;
        assert!((2..20).contains(&framed_chunks));
        parts.push(Part::Commit);
        let (mut restored, mut iter) = (shard()?, parts.into_iter());
        restored
            .install_from(&mut || iter.next())
            .ok_or("install_from")?;
        assert_eq!(restored.ready, live.ready);
        assert_eq!(restored.records.in_memory().count(), 350);
        Ok(())
    }
}
