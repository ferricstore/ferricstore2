//! What a limited caller may touch (ADR-062): the shard knows the partition a
//! value's reference tells the hash of, and the type of a Flow, and asks the
//! caller's rights about them before it runs the command.

use wf_application::authorization::Reader;
use wf_application::commands::flow::value;
use wf_application::commands::queue::{Partition, ServiceError};

use super::ShardState;
use super::key::KeyRef;
use super::records::Placed;
use super::value::owner_of;

impl ShardState {
    /// The type of the Flow `id` in `partition`, if there is one.
    fn type_of(&self, id: &[u8], partition: &Partition) -> Option<&[u8]> {
        let type_id = match self.records.get(&KeyRef::new(partition, id))? {
            Placed::Hot(entry) | Placed::Warm(entry) => entry.type_id,
            Placed::Cold(stub) => stub.flow_type,
        };
        self.names.name(type_id).map(AsRef::as_ref)
    }

    /// Refuses `FLOW.GET` of a Flow, or a named value for one, whose type is
    /// not the caller's. Its key was checked when the command arrived.
    pub(crate) fn check_flow_type(
        &self,
        reader: Option<&Reader>,
        id: &[u8],
        partition: &Partition,
    ) -> Result<(), ServiceError> {
        let Some(reader) = reader else {
            return Ok(());
        };
        self.type_of(id, partition)
            .map_or(Ok(()), |flow_type| reader.check_type(flow_type))
    }

    /// Refuses `FLOW.VALUE.MGET` when one of `refs` names a value the caller
    /// may not read. One that is no reference names nothing.
    pub(crate) fn check_values_read(
        &mut self,
        reader: Option<&Reader>,
        refs: &[(usize, Vec<u8>)],
    ) -> Result<(), ServiceError> {
        let Some(reader) = reader else {
            return Ok(());
        };
        refs.iter()
            .try_for_each(|(_, reference)| self.check_value_read(reader, reference))
    }

    fn check_value_read(&mut self, reader: &Reader, reference: &[u8]) -> Result<(), ServiceError> {
        let Some(parsed) = value::parse_ref(reference) else {
            return Ok(());
        };
        // A shared value, or one kept for others after its Flow was removed,
        // knows its partition; so does a partition with Flows in it.
        let kept = self.shared.get(reference);
        let partition = kept
            .map(|kept| kept.partition.clone())
            .or_else(|| self.partition_for_tag(&parsed.tag));
        let owner = owner_of(&parsed.target);
        reader.check_value(partition.as_ref(), owner)?;
        let (Some(partition), Some(owner)) = (partition, owner) else {
            return Ok(());
        };
        self.check_flow_type(Some(reader), owner, &partition)
    }
}
