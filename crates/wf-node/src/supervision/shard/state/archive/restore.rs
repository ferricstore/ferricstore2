//! `FLOW.ARCHIVE.RESTORE` on the shard (ADR-068, decision 15): a finished Flow
//! comes back from the body that its pack has of it, as it was.
//!
//! The values it refers to may be gone by now, since other Flows had them. Those
//! come back with it and go with it. One that is here is only held, as when the
//! Flow was made; a shared one that a client put is not even that, for what no
//! Flow holds any more is removed, and that one is the client's.

use wf_application::commands::flow::Term;
use wf_application::commands::flow::record::{FromPack, Include};
use wf_application::commands::flow::value::parse_ref;
use wf_application::commands::queue::ServiceError;
use wf_consensus::group::ARCHIVE;
use wf_domain::workflow::Outcome;

use super::super::super::command::Restored;
use super::super::cold::form::image_parts;
use super::super::size::too_large;
use super::super::value::owner;
use super::super::{Key, Logged, Parts, ShardState, flow_key};
use super::body::{Body, about, parts};
use super::{Unshown, Value};

#[cfg(test)]
mod tests;

/// A Flow that is to come back.
#[derive(Debug)]
pub(crate) struct Restore {
    pub(crate) key: Parts,
    /// How long it stays; as long as it did before when nothing is said.
    pub(crate) retention_ttl_ms: Option<u64>,
    /// The pack that has it.
    pub(crate) pack: Vec<u8>,
    /// What the pack has of it.
    pub(crate) body: Vec<u8>,
}

fn unusable(why: Unshown) -> ServiceError {
    ServiceError::rejected(format!("ERR it cannot come back: {why}"))
}

fn another(reference: &[u8]) -> ServiceError {
    ServiceError::rejected(format!(
        "ERR the Flow refers to {}, which names another value by now",
        String::from_utf8_lossy(reference)
    ))
}

impl ShardState {
    /// Of the values that a pack has for the Flow under `key`: those that are
    /// gone, and the references that the Flow is to hold.
    fn values_back(
        &mut self,
        now: u64,
        key: &Key,
        body: &Body<'_>,
    ) -> Result<(Vec<Value>, Vec<Vec<u8>>), ServiceError> {
        let own = Some((key.0.tag().into_bytes(), key.1.to_vec()));
        let (mut gone, mut held) = (Vec::new(), Vec::new());
        for (reference, bytes) in &body.values {
            let owner = owner(reference);
            if owner == own || parse_ref(reference).is_none() {
                continue;
            }
            let reference = reference.to_vec();
            // One that cannot be read here is well in the pack.
            let here = self.stored_value(now, &reference).ok().flatten();
            if here.as_ref().is_some_and(|here| here != bytes) {
                return Err(another(&reference));
            }
            if here.is_none() {
                gone.push((reference.clone(), bytes.to_vec()));
            }
            if here.is_none() || owner.is_some() || self.held.is_held(&reference) {
                held.push(reference);
            }
        }
        Ok((gone, held))
    }

    /// Decides a restore: what `FLOW.GET` tells of the Flow now, and the change
    /// to log.
    ///
    /// # Errors
    /// There is a Flow of the id, or it cannot come back whole.
    pub(crate) fn restore_packed(
        &mut self,
        now: u64,
        restore: &Restore,
    ) -> Result<(Term, Logged), ServiceError> {
        let (partition, id) = &restore.key;
        let body = parts(&restore.body).map_err(unusable)?;
        self.require_level(ARCHIVE.max(body.level), "FLOW.ARCHIVE.RESTORE")?;
        let its_own = about(body.image).is_some_and(|about| about.key == restore.key);
        let flow = image_parts(body.image).filter(|_| its_own);
        let (flow, _) = flow.ok_or_else(|| unusable(Unshown::Damaged))?;
        let key = flow_key(partition.clone(), id.clone());
        if self.records.contains_key(&key) {
            return Err(ServiceError::rejected("ERR flow already exists".to_owned()));
        }
        let before = flow.meta.map(|meta| meta.retention_ttl_ms);
        let stays = restore.retention_ttl_ms.or(before);
        let (values, held) = self.values_back(now, &key, &body)?;
        let restored = Restored {
            partition: partition.clone(),
            until: now.saturating_add(stays.unwrap_or(self.retention_ms)),
            pack: restore.pack.clone(),
            image: body.image.to_vec(),
            values,
            held,
        };
        let logged = Logged::Restored(Box::new(restored));
        let size = logged.encoded_len().ok_or(ServiceError::Unavailable)?;
        if size > self.largest {
            return Err(too_large(size, self.largest));
        }
        self.apply(&logged)?;
        let told = self.record_term(&key, &Include::default());
        Ok((told.ok_or(ServiceError::Unavailable)?, logged))
    }

    /// Puts a Flow of a pack back, as every member does it.
    pub(in crate::supervision::shard::state) fn put_restored(
        &mut self,
        restored: &Restored,
    ) -> Result<Outcome, ServiceError> {
        let (flow, history) = image_parts(&restored.image).ok_or(ServiceError::Unavailable)?;
        let version = flow.record.version();
        let key = flow_key(flow.partition, flow.id);
        if self.records.contains_key(&key) {
            return Ok(Outcome::NotEligible);
        }
        let mut meta = flow.meta.unwrap_or_else(|| self.defaults());
        meta.terminal_until = Some(restored.until);
        meta.from_pack = Some(Box::new(FromPack {
            pack: restored.pack.clone(),
            version,
        }));
        for (reference, bytes) in &restored.values {
            let (reference, bytes) = (reference.clone(), bytes.clone());
            self.store_shared(restored.partition.clone(), reference, bytes, None);
        }
        self.hold_all(&key, &restored.held);
        self.writes_at(ARCHIVE);
        // Nothing hears of it: its parent did, and so did whoever waited for it.
        self.reinstate(
            key,
            (flow.record, flow.priority, Some(Box::new(meta)), history),
        );
        Ok(Outcome::Changed)
    }
}
