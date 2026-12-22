//! Snapshot capture and restore of one shard's records (ADR-013).

use wf_application::commands::flow::history;

use super::super::image::{self, Kept, Restored};
use super::cold::Slot;
use super::events::History;
use super::{Entry, Key, ShardState, flow_key};

/// A shard's share of a snapshot: its image, the chunks of stubs made since
/// its last capture to append to stub files by removal hour (ADR-021), the
/// hour of its earliest scheduled removal, and the newest format level whose
/// forms it stored.
pub(crate) struct Captured {
    pub(crate) image: Vec<u8>,
    pub(crate) chunks: Vec<(u64, Vec<u8>)>,
    pub(crate) low_hour: u64,
    pub(crate) level: u16,
}

impl ShardState {
    /// Encodes every record in creation order and hands over the stubs made
    /// since the last capture, for snapshot `snapshot` after the last
    /// snapshot `written`, when the oldest stub file that exists is of hour
    /// `oldest`; `None` when one cannot be imaged.
    pub(crate) fn image(
        &mut self,
        now: u64,
        snapshot: (u64, Option<u64>),
        oldest: u64,
    ) -> Option<Captured> {
        self.records.shrink();
        self.prune_empty_indexes();
        let mut out = Vec::new();
        {
            let mut entries: Vec<(&Key, &Entry)> = self.records.in_memory().collect();
            entries.sort_unstable_by_key(|(_, entry)| entry.sequence);
            out.extend_from_slice(&u64::try_from(entries.len()).ok()?.to_be_bytes());
            for (key, entry) in entries {
                let events = entry.history.events();
                image::encode_record(
                    &mut out,
                    &key.0,
                    &key.1,
                    entry.priority,
                    (
                        &entry.record,
                        entry.meta.as_deref(),
                        Some(events.as_slice()),
                    ),
                    // Versions on disk are named in their own section.
                    Kept::Resident,
                )?;
            }
        }
        self.encode_tail(now, &mut out)?;
        let stubs = self.capture_stubs(snapshot, oldest)?;
        out.extend_from_slice(&stubs.section);
        self.encode_holdings(&mut out)?;
        image::encode_stored(&mut out, &self.kept_on_disk())?;
        Some(Captured {
            image: out,
            chunks: stubs.chunks,
            low_hour: stubs.low_hour,
            level: self.stored_level(),
        })
    }

    /// The holdings section (audit gap G10), after the stubs.
    pub(super) fn encode_holdings(&self, out: &mut Vec<u8>) -> Option<()> {
        let holdings: Vec<image::HoldingEntry<'_>> = self
            .holdings()
            .into_iter()
            .map(|(key, refs)| ((&key.0, &*key.1), refs))
            .collect();
        image::encode_holdings(out, &holdings)
    }

    /// The parts of an image after its records: shared values, policies and
    /// governance records.
    pub(super) fn encode_tail(&mut self, now: u64, out: &mut Vec<u8>) -> Option<()> {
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
        image::encode_shared(out, &shared)?;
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
        image::encode_policies(out, &policies)?;
        let records: Vec<(u8, &[u8], &[u8])> = self.governance_records().collect();
        image::encode_governance(out, records.into_iter())?;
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
        self.attr_index
            .record_restored_stub(stub.flow_type, sequence, key.clone());
        self.expiries.insert((image.removal, sequence), key.clone());
        self.cold_store().hold(image.location.file, 1);
        // Restored from a stub file (ADR-021); a replicated member's
        // snapshots write none.
        stub.listed = self.lists_stubs();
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
        match restored.history {
            Some(events) => {
                let cap = meta
                    .as_ref()
                    .map_or(history::default_cap(), |meta| meta.history_max_events);
                let events = History::of(&events, cap);
                self.reinstate(key, (restored.record, restored.priority, meta, events));
            }
            None => self.put(key, (restored.record, restored.priority, meta), None),
        }
    }
}
