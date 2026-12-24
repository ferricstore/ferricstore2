//! A replicated member's finished Flows in snapshot parts (ADR-022): each
//! export writes the finished Flows made since the last one to new parts,
//! names the parts of earlier exports still holding a Flow the shard keeps,
//! and names the earliest removal the shard has scheduled and the Flows
//! that left a part out of removal order.

use std::collections::BTreeMap;

use wf_storage::cold::Location;

use super::super::super::image;
use super::super::{Key, ShardState};
use super::HOUR_MS;
use super::listed::{Lead, Mark, stub_mut};

/// One finished Flow stub scheduled for snapshot export, carrying its removal
/// deadline and cold file location so parts are grouped and read in ascending
/// `(file, offset, length)` order without re-probing the records table.
pub(in super::super) struct ExportStub {
    pub(in super::super) key: Key,
    pub(in super::super) removal: u64,
    pub(in super::super) location: Location,
}

/// An export's view of its finished Flows: its section (earliest removal
/// and gone Flows), the parts it names again, and the finished Flows made
/// since the last export by removal hour (each sorted by cold location).
pub(in super::super) type Exporting = (Vec<u8>, Vec<u64>, Vec<(u64, Vec<ExportStub>)>);

impl ShardState {
    /// Takes the finished Flows made since the last export (now listed),
    /// sorted per removal hour by `(file, offset, length)` for sequential
    /// gap-bridged reads, and drops the parts and gone Flows the earliest
    /// scheduled removal passed. When the shard led since its last export
    /// following, or when that removal lies below one already dropped from
    /// `gone`, it forgets the parts first ([`Self::forget_parts`]).
    pub(in super::super) fn export_stubs(&mut self) -> Option<Exporting> {
        // Its member may have adopted a follower's snapshot while it led
        // (ADR-046), and may still while it leads: what an export writes then
        // is written again once it follows.
        match self.cold.listed.lead {
            Lead::Follows => {}
            Lead::Leads => self.forget_parts(),
            Lead::Led => {
                self.forget_parts();
                self.cold.listed.lead = Lead::Follows;
            }
        }
        let low = if let Some(((removal, _), _)) = self.expiries.first_key_value() {
            let low = *removal;
            if low < self.cold.listed.pruned_below {
                // A Flow was scheduled behind a removal pruned from `gone` (a
                // shorter retention than the Flows before it, a clock that went
                // back): a part may still hold that stub, and no snapshot would
                // skip it, so every finished Flow is written again.
                self.forget_parts();
            }
            let listed = &mut self.cold.listed;
            listed.prune_gone(low);
            listed.parts = listed.parts.split_off(&(low / HOUR_MS));
            low
        } else {
            // No finished Flows are scheduled: every old part and gone entry
            // (including `removal == u64::MAX`) can be dropped at once.
            let listed = &mut self.cold.listed;
            listed.parts.clear();
            listed.gone = Vec::new();
            listed.gone_limit = 0;
            listed.pruned_below = 0;
            u64::MAX
        };
        let listed = &mut self.cold.listed;
        let mut section = Vec::new();
        image::listed::encode(&mut section, low, &listed.gone)?;
        let named = listed.parts.values().flatten().copied().collect();
        let mut hours: BTreeMap<u64, Vec<ExportStub>> = BTreeMap::new();
        for key in self.take_fresh() {
            if let Some(stub) = stub_mut(&mut self.records, &key).filter(|stub| !stub.mark.listed())
            {
                stub.mark = Mark::WRITTEN;
                let item = ExportStub {
                    key,
                    removal: stub.removal,
                    location: stub.location(),
                };
                hours.entry(item.removal / HOUR_MS).or_default().push(item);
            }
        }
        for stubs in hours.values_mut() {
            stubs.sort_unstable_by_key(|item| {
                (
                    item.location.file,
                    item.location.offset,
                    item.location.length,
                )
            });
        }
        Some((section, named, hours.into_iter().collect()))
    }

    /// Records that part `id` holds `stubs`' finished Flows of `hour`; with
    /// no id (a store that keeps no parts) they are written again next
    /// time.
    pub(in super::super) fn exported_part(
        &mut self,
        hour: u64,
        id: Option<u64>,
        stubs: &[ExportStub],
    ) {
        if let Some(id) = id {
            self.cold.listed.parts.entry(hour).or_default().push(id);
            return;
        }
        for item in stubs {
            if let Some(stub) =
                stub_mut(&mut self.records, &item.key).filter(|stub| stub.mark.listed())
            {
                stub.mark = Mark::NEW;
                self.cold.listed.fresh.push(item.key.clone());
            }
        }
    }

    /// After an export failed, a part it named was gone, or a Flow was
    /// scheduled behind a stub dropped from `gone`: the next export writes
    /// every finished Flow again.
    pub(crate) fn forget_parts(&mut self) {
        let listed = &mut self.cold.listed;
        listed.parts.clear();
        listed.gone = Vec::new();
        listed.gone_limit = 0;
        listed.pruned_below = 0;
        listed.fresh = Vec::new();
        listed.lost = true;
        for stub in self.records.stubs_mut() {
            stub.mark = Mark::NEW;
        }
    }

    /// How many entries `gone` has room for.
    #[cfg(test)]
    pub(crate) fn gone_room(&self) -> usize {
        self.cold.listed.gone.capacity()
    }
}
