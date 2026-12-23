//! A shard on hold (ADR-049): what it holds stays as it is until a client
//! changes it. The node's setting, not a change: nothing is logged. Also holds
//! cold-file verification for backup checks.

use wf_application::commands::flow::record::Retained;
use wf_application::commands::queue::ServiceError;
use wf_domain::workflow::{FlowValue, ValueSlot};
use wf_storage::cold::{ColdReader, Location};

use crate::composition::NodeError;

use super::super::image;
use super::kept;
use super::{Entry, ShardState};

/// Locations verified per coalesced [`ColdReader::read_batch`] call, matching
/// `ColdReader`'s retained sorted-index cap.
const VERIFY_BATCH_LEN: usize = 4_096;

fn verify_stub_batch(reader: &mut ColdReader, batch: &mut Vec<Location>) -> Result<(), NodeError> {
    if batch.is_empty() {
        return Ok(());
    }
    let mut all_valid = true;
    reader
        .read_batch(batch, |_, bytes| {
            if all_valid && !image::validate_cold_image(bytes) {
                all_valid = false;
            }
        })
        .map_err(|_| NodeError::Cold)?;
    batch.clear();
    if all_valid {
        Ok(())
    } else {
        Err(NodeError::Cold)
    }
}

fn verify_value_batch(reader: &mut ColdReader, batch: &mut Vec<Location>) -> Result<(), NodeError> {
    if batch.is_empty() {
        return Ok(());
    }
    reader
        .read_batch(batch, |_, _| ())
        .map_err(|_| NodeError::Cold)?;
    batch.clear();
    Ok(())
}

fn push_stub(
    reader: &mut ColdReader,
    batch: &mut Vec<Location>,
    location: Location,
) -> Result<(), NodeError> {
    batch.push(location);
    if batch.len() >= VERIFY_BATCH_LEN {
        verify_stub_batch(reader, batch)?;
    }
    Ok(())
}

fn push_value(
    reader: &mut ColdReader,
    batch: &mut Vec<Location>,
    location: Location,
) -> Result<(), NodeError> {
    batch.push(location);
    if batch.len() >= VERIFY_BATCH_LEN {
        verify_value_batch(reader, batch)?;
    }
    Ok(())
}

fn collect_entry_cold(
    reader: &mut ColdReader,
    entry: &Entry,
    batch: &mut Vec<Location>,
) -> Result<(), NodeError> {
    for slot in ValueSlot::ALL {
        if let Some(place) = entry.record.value(slot).and_then(FlowValue::on_disk) {
            let location = Location {
                file: place.file,
                offset: place.offset,
                length: place.length,
            };
            push_value(reader, batch, location)?;
        }
    }
    let Some(meta) = entry.meta.as_deref() else {
        return Ok(());
    };
    for version in meta.retained.values() {
        if let Retained::Stored(stored) = version {
            push_value(reader, batch, kept::location(stored))?;
        }
    }
    Ok(())
}

impl ShardState {
    /// Puts the shard on hold for as long as the node runs.
    pub(crate) const fn put_on_hold(&mut self) {
        self.on_hold = true;
    }

    /// Whether the shard hands out no work and removes nothing by itself.
    pub(crate) const fn on_hold(&self) -> bool {
        self.on_hold
    }

    /// Refuses what would lease a Flow to its caller.
    pub(super) fn may_lease(&self) -> Result<(), ServiceError> {
        if self.on_hold {
            return Err(ServiceError::rejected(
                "ERR the node is on hold (--hold)".to_owned(),
            ));
        }
        Ok(())
    }

    /// Verifies every cold file reference held by this shard: finished Flow
    /// stubs (file existence, CRC32 and zero-allocation image validation),
    /// placed big values of in-memory Flows, and kept replaced value versions
    /// on disk. Returns the number of finished Flows verified on disk.
    ///
    /// # Errors
    /// [`NodeError::Cold`] when any referenced cold file or record is missing,
    /// corrupt, or fails to validate.
    pub(crate) fn verify_cold(&self) -> Result<u64, NodeError> {
        let mut reader = self.cold.store.reader_handle();
        let mut batch = Vec::with_capacity(self.records.len().min(VERIFY_BATCH_LEN));
        let mut finished = 0_u64;
        for (_, stub) in self.records.stubs() {
            finished = finished.saturating_add(1);
            push_stub(&mut reader, &mut batch, stub.location())?;
        }
        verify_stub_batch(&mut reader, &mut batch)?;

        for (_, entry) in self.records.in_memory() {
            collect_entry_cold(&mut reader, entry, &mut batch)?;
        }
        verify_value_batch(&mut reader, &mut batch)?;
        Ok(finished)
    }
}

#[cfg(test)]
mod tests {
    use wf_application::commands::queue::Partition;
    use wf_domain::history::EventKind;
    use wf_domain::workflow::admission::{AdmissionLimits, MAX_INLINE_BYTES};
    use wf_domain::workflow::restoration::{WorkflowRecordData, restore_record};
    use wf_types::identity::RecordId;
    use wf_types::version::{Fence, TimestampMillis};

    use super::super::super::image::{self, Kept};
    use super::super::cold::image_parts;
    use super::super::events::History;
    use super::super::tally::Tally;

    fn sample_cold_image() -> Result<Vec<u8>, String> {
        let limits =
            AdmissionLimits::new(MAX_INLINE_BYTES, usize::MAX, 1).map_err(|e| format!("{e:?}"))?;
        let record = restore_record(
            WorkflowRecordData {
                id: RecordId::new(b"done-1".to_vec()).map_err(|e| format!("{e:?}"))?,
                workflow_type: b"jobs".to_vec(),
                state: b"completed".to_vec(),
                version: 1,
                fence: Fence::new(0),
                attempts: 0,
                created_at: TimestampMillis::new(100),
                updated_at: TimestampMillis::new(200),
                next_run_at: None,
                run_state: None,
                lease: None,
                payload: None,
                result: None,
                error: None,
                latest_kind: EventKind::Completed,
                latest_version: 1,
                latest_fence: Fence::new(0),
            },
            limits,
        )
        .map_err(|e| format!("{e:?}"))?;
        let partition = Partition::Auto(1);
        let mut history = History::default();
        history.push_record(
            &record,
            0,
            None,
            &partition,
            Tally::default().recording(100),
        );
        let rec_bytes = image::encode_one(
            &partition,
            b"done-1",
            0,
            (&record, None, None),
            Kept::Resident,
        )
        .ok_or("encode_one")?;
        let mut out = Vec::new();
        out.extend_from_slice(
            &u32::try_from(rec_bytes.len())
                .map_err(|e| e.to_string())?
                .to_be_bytes(),
        );
        out.extend_from_slice(&rec_bytes);
        history.encode_packed_into(&mut out);
        Ok(out)
    }

    #[test]
    fn validate_cold_image_matches_image_parts_on_valid_and_corrupt_inputs() -> Result<(), String> {
        let valid = sample_cold_image()?;
        assert!(image::validate_cold_image(&valid));
        assert!(image_parts(&valid).is_some());

        for cut in 0..valid.len() {
            let prefix = valid.get(..cut).ok_or("prefix")?;
            assert_eq!(
                image::validate_cold_image(prefix),
                image_parts(prefix).is_some(),
                "mismatch at cut {cut}"
            );
        }

        // Trailing extra byte inside record_len fails both.
        let mut bad_rec_len = valid.clone();
        if let Some(len_slot) = bad_rec_len.first_chunk_mut::<4>() {
            let bumped = u32::from_be_bytes(*len_slot).saturating_add(1);
            *len_slot = bumped.to_be_bytes();
        }
        assert_eq!(
            image::validate_cold_image(&bad_rec_len),
            image_parts(&bad_rec_len).is_some()
        );

        // Zero history count with non-empty packed bytes fails both.
        let rec_len = usize::try_from(u32::from_be_bytes(*valid.first_chunk::<4>().ok_or("len")?))
            .map_err(|e| e.to_string())?;
        let mut zero_count = valid;
        if let Some(count_slot) = zero_count.get_mut(4 + rec_len..8 + rec_len) {
            count_slot.copy_from_slice(&0_u32.to_be_bytes());
        }
        assert!(!image::validate_cold_image(&zero_count));
        assert!(image_parts(&zero_count).is_none());
        Ok(())
    }
}
