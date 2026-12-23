//! A shard on hold (ADR-049): what it holds stays as it is until a client
//! changes it. The node's setting, not a change: nothing is logged. Also holds
//! cold-file verification for backup checks.

use wf_application::commands::flow::record::Retained;
use wf_application::commands::queue::ServiceError;
use wf_domain::workflow::{FlowValue, ValueSlot};
use wf_storage::cold::{ColdReader, Location};

use crate::composition::NodeError;

use super::cold::image_parts;
use super::kept;
use super::{Entry, ShardState};

fn verify_entry_cold(reader: &mut ColdReader, entry: &Entry) -> Result<(), NodeError> {
    for slot in ValueSlot::ALL {
        let Some(place) = entry.record.value(slot).and_then(FlowValue::on_disk) else {
            continue;
        };
        let location = Location {
            file: place.file,
            offset: place.offset,
            length: place.length,
        };
        reader
            .read_with(location, |_| ())
            .map_err(|_| NodeError::Cold)?;
    }
    let Some(meta) = entry.meta.as_deref() else {
        return Ok(());
    };
    for version in meta.retained.values() {
        if let Retained::Stored(stored) = version {
            reader
                .read_with(kept::location(stored), |_| ())
                .map_err(|_| NodeError::Cold)?;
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
    /// stubs (file existence, CRC32 and image decode), placed big values of
    /// in-memory Flows, and kept replaced value versions on disk. Returns the
    /// number of finished Flows verified on disk.
    ///
    /// # Errors
    /// [`NodeError::Cold`] when any referenced cold file or record is missing,
    /// corrupt, or fails to decode.
    pub(crate) fn verify_cold(&self) -> Result<u64, NodeError> {
        let mut reader = self.cold.store.reader_handle();
        let mut finished = 0_u64;
        for (_, stub) in self.records.stubs() {
            let decoded = reader
                .read_with(stub.location(), |bytes| image_parts(bytes).is_some())
                .map_err(|_| NodeError::Cold)?;
            if !decoded {
                return Err(NodeError::Cold);
            }
            finished = finished.saturating_add(1);
        }
        for (_, entry) in self.records.in_memory() {
            verify_entry_cold(&mut reader, entry)?;
        }
        Ok(finished)
    }
}
