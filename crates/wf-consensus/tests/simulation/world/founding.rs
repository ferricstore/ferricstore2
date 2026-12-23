//! A member whose disk is replaced by data it founds a group with (ADR-052).

use std::collections::BTreeSet;
use std::sync::Arc;

use wf_consensus::group::found;
use wf_ports::consensus::log::SnapshotStore;

use super::super::TestResult;
use super::super::machine::Copy;
use super::World;

impl World {
    /// Loses the disk of member `id`, which is down, and has it found a group
    /// of every voter with the writes `values`, which clients hold as
    /// acknowledged by the node they come from (ADR-052).
    pub(crate) fn found(&mut self, id: u64, values: &[u64]) -> TestResult {
        let voters: BTreeSet<u64> = self
            .slots
            .iter()
            .filter(|(_, slot)| slot.voter)
            .map(|(id, _)| *id)
            .collect();
        let slot = self.slots.get(&id).ok_or("no such member")?;
        if slot.running.is_some() {
            return Err(format!("m{id} runs").into());
        }
        slot.disk.wipe();
        slot.shelf.wipe();
        let store: Arc<dyn SnapshotStore> = Arc::new(slot.shelf.open());
        let writes = values
            .iter()
            .map(|value| value.to_be_bytes().to_vec())
            .collect();
        found(&store, &voters, Box::new(Copy(writes)))?;
        self.acknowledged.extend(values);
        self.note(&format!("m{id} holds {} writes", values.len()));
        Ok(())
    }
}
