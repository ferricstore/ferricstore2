//! What a limited caller may touch (ADR-062): the shard knows the partition a
//! value's reference tells the hash of, and the type of a Flow, and asks the
//! caller's rights about them before it runs the command. What it does not
//! know it refuses to one limited to some types.

use wf_application::authorization::Reader;
use wf_application::commands::flow::value;
use wf_application::commands::queue::{Partition, ServiceError};

use super::ShardState;
use super::key::{Key, KeyRef};
use super::records::Placed;
use super::value::{auto_for_tag, owner_of};

impl ShardState {
    /// The type of the Flow `id` in `partition`, if there is one.
    fn type_of(&self, id: &[u8], partition: &Partition) -> Option<&[u8]> {
        let named = match self.records.get(&KeyRef::new(partition, id))? {
            Placed::Hot(entry) | Placed::Warm(entry) => Some(entry.record.workflow_type()),
            Placed::Cold(stub) => self.names.name(stub.flow_type).map(AsRef::as_ref),
        };
        // No type is named so.
        Some(named.unwrap_or(b""))
    }

    /// The type of the Flow `reference` is a value of. None is known of one
    /// that is kept for others: its own Flow is gone, and another may have
    /// taken the id since.
    fn type_behind(&self, reference: &[u8], owner: &[u8], partition: &Partition) -> Option<&[u8]> {
        if self.shared.contains_key(reference) {
            return None;
        }
        self.type_of(owner, partition)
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
            .map_or(Ok(()), |flow_type| reader.check_type(Some(flow_type)))
    }

    /// Refuses to attach to a Flow of `partition` one of `references` that
    /// the caller may not read: the Flow's readers will read it there. What
    /// `holder` holds already, the Flow the caller acts on, it may pass on.
    pub(super) fn check_attached<'a>(
        &self,
        reader: Option<&Reader>,
        (partition, holder): (&Partition, Option<&Key>),
        mut references: impl Iterator<Item = &'a Vec<u8>>,
    ) -> Result<(), ServiceError> {
        let Some(reader) = reader else {
            return Ok(());
        };
        references.try_for_each(|reference| {
            let passed_on = holder.is_some_and(|holder| self.held.has(holder, reference));
            match value::parse_ref(reference) {
                Some(parsed) if !passed_on => {
                    self.check_to_attach(reader, partition, (reference, &parsed))
                }
                _ => Ok(()),
            }
        })
    }

    fn check_to_attach(
        &self,
        reader: &Reader,
        partition: &Partition,
        (reference, parsed): (&Vec<u8>, &value::ParsedRef),
    ) -> Result<(), ServiceError> {
        let owner = owner_of(&parsed.target);
        // Whoever reads the Flow reads its partition. An auto bucket is
        // none: its Flows' keys are their ids.
        let own = matches!(partition, Partition::Named(_))
            && partition.tag().as_bytes() == parsed.tag.as_slice();
        let from = if own {
            Some(partition.clone())
        } else {
            let kept = self.shared.get(reference);
            let from = kept.map(|kept| kept.partition.clone());
            let from = from.or_else(|| auto_for_tag(&parsed.tag));
            reader.check_value(from.as_ref(), owner)?;
            from
        };
        match (from, owner) {
            (Some(from), Some(owner)) => {
                reader.check_type(self.type_behind(reference, owner, &from))
            }
            _ => Ok(()),
        }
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
        reader.check_type(self.type_behind(reference, owner, &partition))
    }
}
