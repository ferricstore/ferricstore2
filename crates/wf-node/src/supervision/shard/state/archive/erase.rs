//! `FLOW.ARCHIVE.ERASE` on the shard (ADR-068, decision 16): what the node still
//! has of a Flow that is erased from the packs. One that finished is marked as
//! from a pack that is none, so that it goes without one when its time comes.

use wf_application::commands::flow::archive::erase::OnNode;
use wf_application::commands::flow::archive::read::Span;
use wf_application::commands::flow::record::FromPack;
use wf_application::commands::queue::ServiceError;
use wf_consensus::group::ARCHIVE;

use super::super::retention::ended;
use super::super::{Logged, Parts, ShardState, flow_key};

#[cfg(test)]
mod tests;

impl ShardState {
    /// What there is of the Flow `erased`, if it finished in `finished` or runs;
    /// one that finished is not archived any more. And the change to log.
    ///
    /// # Errors
    /// It cannot be read, or the group does not write the archive's level yet.
    pub(crate) fn erase_here(
        &mut self,
        erased: &Parts,
        finished: Span,
    ) -> Result<(Option<OnNode>, Option<Logged>), ServiceError> {
        let (partition, id) = erased;
        let key = flow_key(partition.clone(), id.clone());
        self.warm(&key)?;
        let defaults = self.defaults();
        let Some(entry) = self.hot(&key) else {
            return Ok((None, None));
        };
        let record = entry.record.clone();
        if !ended(record.status()) {
            return Ok((Some(OnNode::Running), None));
        }
        if !finished.has(record.updated_at().get()) {
            return Ok((None, None));
        }
        let from = FromPack {
            pack: Vec::new(),
            version: record.version(),
        };
        let mut meta = entry.meta.as_deref().cloned().unwrap_or(defaults);
        if meta.from_pack.as_deref() == Some(&from) {
            return Ok((Some(OnNode::Finished), None));
        }
        self.require_level(ARCHIVE, "FLOW.ARCHIVE.ERASE")?;
        // A few bytes, for which there is room below the limit of a record (ADR-055):
        // its size refuses no Flow here, or a large one could not be erased.
        meta.from_pack = Some(Box::new(from));
        let flow = (record, entry.priority, Some(Box::new(meta)));
        let was = self.put(key.clone(), flow, None);
        self.writes_at(ARCHIVE);
        let logged = self.after_image_events(&key, 0, was)?;
        Ok((Some(OnNode::Finished), Some(logged)))
    }
}
