//! A replicated member's finished Flows in snapshot parts (ADR-022): each
//! export writes the finished Flows made since the last one to new parts,
//! names the parts of earlier exports still holding a Flow the shard keeps,
//! and names the earliest removal the shard has scheduled and the Flows
//! that left a part out of removal order.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::super::super::image;
use super::super::{Key, ShardState};
use super::listed::stub_mut;
use super::{HOUR_MS, Slot};

/// An export's view of its finished Flows: its section (earliest removal
/// and gone Flows), the parts it names again, and the finished Flows made
/// since the last export by removal hour.
pub(in super::super) type Exporting = (Vec<u8>, Vec<u64>, Vec<(u64, Vec<Key>)>);

impl ShardState {
    /// Takes the finished Flows made since the last export (now listed),
    /// and drops the parts and gone Flows the earliest scheduled removal
    /// passed.
    pub(in super::super) fn export_stubs(&mut self) -> Option<Exporting> {
        let low = self
            .expiries
            .first_key_value()
            .map_or(u64::MAX, |((removal, _), _)| *removal);
        let listed = &mut self.cold.listed;
        listed.gone.retain(|(removal, _)| *removal >= low);
        listed.parts = listed.parts.split_off(&(low / HOUR_MS));
        let mut section = Vec::new();
        image::listed::encode(&mut section, low, &listed.gone)?;
        let named = listed.parts.values().flatten().copied().collect();
        let mut hours: BTreeMap<u64, Vec<Key>> = BTreeMap::new();
        for key in self.take_fresh() {
            if let Some(stub) = stub_mut(&mut self.records, &key).filter(|stub| !stub.listed) {
                stub.listed = true;
                hours.entry(stub.removal / HOUR_MS).or_default().push(key);
            }
        }
        Some((section, named, hours.into_iter().collect()))
    }

    /// Records that part `id` holds `keys`' finished Flows of `hour`; with
    /// no id (a store that keeps no parts) they are written again next
    /// time.
    pub(in super::super) fn exported_part(&mut self, hour: u64, id: Option<u64>, keys: &[Key]) {
        if let Some(id) = id {
            self.cold.listed.parts.entry(hour).or_default().push(id);
            return;
        }
        for key in keys {
            if let Some(stub) = stub_mut(&mut self.records, key).filter(|stub| stub.listed) {
                stub.listed = false;
                self.cold.listed.fresh.push(Arc::clone(key));
            }
        }
    }

    /// After an export failed or a part it named was gone: the next export
    /// writes every finished Flow again.
    pub(in super::super) fn forget_parts(&mut self) {
        let listed = &mut self.cold.listed;
        listed.parts.clear();
        listed.gone.clear();
        listed.fresh = Vec::new();
        listed.lost = true;
        for slot in self.records.values_mut() {
            if let Slot::Cold(stub) | Slot::Warm(_, stub) = slot {
                stub.listed = false;
            }
        }
    }
}
