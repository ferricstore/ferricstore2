//! Named and shared values on the owning shard (ADR-014 step 5).
//!
//! A named value belongs to its Flow: writing different bytes needs the
//! override, raises the value's own version, the record's version and update
//! time, and adds a `value_put` history event; the same bytes change nothing.
//! A shared value lives under its reference until its optional deadline.
//! Reads resolve a reference's hash tag to a partition of this shard.

use wf_application::commands::flow::history::{HistoryEvent, HistoryKind};
use wf_application::commands::flow::keys;
use wf_application::commands::flow::record::{FlowMeta, NamedValue, RETAINED_NAMED};
use wf_application::commands::flow::term::{Term, map};
use wf_application::commands::flow::value::ValuePut;
use wf_application::commands::queue::{Partition, ServiceError};
use wf_domain::workflow;
use wf_types::version::TimestampMillis;

mod attached;
mod held;
mod payload_ref;
mod read;
mod versions;

pub(super) use attached::{attach, attached_with, requested_refs};
pub(crate) use held::Held;
pub(super) use held::{check_slot, owner};
pub(super) use payload_ref::{payload_ref_of, payload_with};
pub(crate) use read::Unread;
pub(super) use read::{ReadOutcome, auto_for_tag, outcome_from_bytes, owner_of};
pub(super) use versions::{
    EncodedValueCache, ValueCache, hydrate_encoded_values, version_bytes, with_values,
};

use super::super::command::Logged;
use super::catalog::catalog_remove_in;
use super::children::terminal;
use super::flow::Executed;
use super::{Key, ShardState, flow_key, size};

/// A shared value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Shared {
    /// The partition its reference names, which routes it on restore.
    pub(crate) partition: Partition,
    pub(crate) bytes: Vec<u8>,
    /// When it stops being readable, if ever.
    pub(crate) expires_at: Option<u64>,
}

fn named_put_reply(
    partition: &Partition,
    owner: &[u8],
    name: &[u8],
    version: u64,
    stored: bool,
    created: bool,
) -> Term {
    map(vec![
        ("name", Term::Bin(name.to_vec())),
        ("version", Term::int(version)),
        (
            "ref",
            Term::Bin(keys::named_value_ref(partition, owner, name, version)),
        ),
        ("partition_key", Term::Bin(partition.name().to_vec())),
        ("owner_flow_id", Term::Bin(owner.to_vec())),
        ("stored", Term::Bool(stored)),
        ("created", Term::Bool(created)),
    ])
}

fn conflict(name: &[u8]) -> ServiceError {
    ServiceError::rejected(format!(
        "ERR flow value {} already exists with different digest; use OVERRIDE true",
        String::from_utf8_lossy(name)
    ))
}

/// Drops named values and attached references, keeping the values' last
/// versions readable.
pub(super) fn drop_values(meta: &mut FlowMeta, names: &[Vec<u8>]) {
    for name in names {
        meta.value_refs.remove(name);
        if let Some(value) = meta.values.remove(name) {
            meta.retain((RETAINED_NAMED, name, value.version), &value.bytes);
        }
    }
}

/// Writes named values into `meta` with Elixir's rules, by the change that makes
/// the Flow's version `made`; a value's own version follows from the ones the
/// name had ([`FlowMeta::next_named_version`]).
pub(super) fn write_values<'a>(
    meta: &mut FlowMeta,
    values: impl IntoIterator<Item = (&'a Vec<u8>, &'a Vec<u8>)>,
    overrides: &[Vec<u8>],
    made: u64,
) -> Result<(), ServiceError> {
    for (name, bytes) in values {
        match meta.values.get(name) {
            Some(existing) if existing.bytes == *bytes => continue,
            Some(_) if !overrides.contains(name) => return Err(conflict(name)),
            // The replaced version reads on while something names it
            // (ADR-069).
            Some(existing) => {
                let (kept, bytes) = (existing.version, existing.bytes.clone());
                meta.retain((RETAINED_NAMED, name, kept), &bytes);
            }
            None => {}
        }
        // An own value replaces an attached reference of the name (G9).
        meta.value_refs.remove(name);
        let version = meta.next_named_version(name, made);
        meta.values
            .insert(name.clone(), NamedValue::new(version, bytes.clone()));
    }
    Ok(())
}

impl ShardState {
    /// `FLOW.VALUE.PUT` on the shard owning its Flow or reference.
    pub(crate) fn value_put(
        &mut self,
        wall: u64,
        put: &ValuePut,
        partition: Partition,
    ) -> Executed {
        let result = match &put.named {
            Some((owner, name)) => self
                .check_flow_type(put.reader.as_ref(), owner, &partition)
                .and_then(|()| self.named_put(wall, put, (owner, name), partition)),
            None => Ok(self.shared_put(wall, put, &partition)),
        };
        match result {
            Ok((reply, logged)) => (Ok(reply), logged),
            Err(error) => (Err(error), None),
        }
    }

    fn named_put_in_place(
        &mut self,
        now: u64,
        put: &ValuePut,
        (owner, name): (&[u8], &[u8]),
        key: &Key,
    ) -> Result<(Term, Option<Logged>), ServiceError> {
        let defaults = self.defaults();
        let (old_updated, new_updated, bucket, seq, (before, made)) = {
            let entry = self
                .records
                .hot_key(key)
                .ok_or_else(|| ServiceError::rejected("ERR flow not found".to_owned()))?;
            let before = entry
                .meta
                .as_deref()
                .and_then(|meta| meta.values.get(name))
                .map(|existing| (existing.version, existing.bytes == put.value));
            if let Some((version, true)) = before {
                return Ok((
                    named_put_reply(&key.0, owner, name, version, false, false),
                    None,
                ));
            }
            if before.is_some() && !put.override_value {
                return Err(conflict(name));
            }
            self.fits_with(key, entry, size::named(key, name, put.value.len()))?;
            let made = entry.record.version().checked_add(1);
            let made = made.ok_or(ServiceError::Unavailable)?;
            let old = entry.record.updated_at().get();
            (
                old,
                now.max(old),
                (entry.type_id, entry.state_id, entry.part_id),
                entry.sequence,
                (before.map(|(v, _)| v), made),
            )
        };
        if new_updated != old_updated {
            catalog_remove_in(&mut self.catalog, bucket, (old_updated, seq));
            self.attr_index.remove(seq, old_updated);
        }
        let was = self.hot(key).map(|entry| self.before(entry));
        let (version, retained_grew, event) = {
            let entry = self
                .records
                .hot_mut_key(key)
                .ok_or(ServiceError::Unavailable)?;
            let meta = entry.meta.get_or_insert_with(|| Box::new(defaults));
            let prev_retained = meta.retained.len();
            if let Some(existing) = meta.values.get(name) {
                let (kept, bytes) = (existing.version, existing.bytes.clone());
                meta.retain((RETAINED_NAMED, name, kept), &bytes);
            }
            meta.value_refs.remove(name);
            let version = meta.next_named_version(name, made);
            meta.values
                .insert(name.to_vec(), NamedValue::new(version, put.value.clone()));
            workflow::touch_in_place(&mut entry.record, TimestampMillis::new(now), None)
                .map_err(|_| ServiceError::Unavailable)?;
            let mut event =
                HistoryEvent::of(&entry.record, entry.priority, meta, (&key.0, &self.lists));
            event.kind = HistoryKind::ValuePut;
            let recording = self.tally.recording(meta.history_max_events);
            entry.history.push_clamped(&mut event, recording);
            let retained_grew = meta.retained.len() > prev_retained;
            self.old.note(key, entry);
            (version, retained_grew, event)
        };
        if new_updated != old_updated {
            self.reinsert_updated_indexes(key);
        }
        if retained_grew {
            self.kept_new(key);
        }
        let logged = self.after_image_with_events(key, std::slice::from_ref(&event), was)?;
        let created = before.is_none();
        Ok((
            named_put_reply(&key.0, owner, name, version, true, created),
            Some(logged),
        ))
    }

    fn named_put(
        &mut self,
        wall: u64,
        put: &ValuePut,
        (owner, name): (&[u8], &[u8]),
        partition: Partition,
    ) -> Result<(Term, Option<Logged>), ServiceError> {
        let now = put.now_ms.unwrap_or(wall);
        let key: Key = flow_key(partition, owner.to_vec());
        if let Some(entry) = self.records.hot_key(&key)
            && !terminal(entry.record.state())
            && self.policy_indexed_matches(entry)
        {
            return self.named_put_in_place(now, put, (owner, name), &key);
        }
        let defaults = self.defaults();
        let entry = self
            .hot(&key)
            .ok_or_else(|| ServiceError::rejected("ERR flow not found".to_owned()))?;
        let mut meta = entry.meta.as_deref().cloned().unwrap_or(defaults);
        let before = meta.values.get(name).map(|value| value.version);
        let overrides = if put.override_value {
            vec![name.to_vec()]
        } else {
            Vec::new()
        };
        let made = entry.record.version().saturating_add(1);
        write_values(&mut meta, [(&name.to_vec(), &put.value)], &overrides, made)?;
        let version = meta.values.get(name).map_or(1, |value| value.version);
        let stored = before != Some(version);
        if !stored {
            return Ok((
                named_put_reply(&key.0, owner, name, version, false, false),
                None,
            ));
        }
        let priority = entry.priority;
        let mut record = entry.record.clone();
        workflow::touch_in_place(&mut record, TimestampMillis::new(now), None)
            .map_err(|_| ServiceError::Unavailable)?;
        let mut event = HistoryEvent::of(&record, priority, &meta, (&key.0, &self.lists));
        event.kind = HistoryKind::ValuePut;
        let events = std::slice::from_ref(&event);
        self.fits(&key, (&record, priority, Some(&meta)), events)?;
        let was = self.put(
            key.clone(),
            (record, priority, Some(Box::new(meta))),
            Some(&event),
        );
        let logged = self.after_image_with_events(&key, events, was)?;
        Ok((
            named_put_reply(&key.0, owner, name, version, true, before.is_none()),
            Some(logged),
        ))
    }

    fn shared_put(
        &mut self,
        wall: u64,
        put: &ValuePut,
        partition: &Partition,
    ) -> (Term, Option<Logged>) {
        let Some(reference) = put.shared_ref.clone() else {
            return (Term::Nil, None);
        };
        let now = put.now_ms.unwrap_or(wall);
        let expires_at = put.ttl_ms.map(|ttl| now.saturating_add(ttl));
        self.store_shared(
            partition.clone(),
            reference.clone(),
            put.value.clone(),
            expires_at,
        );
        let mut entries = vec![
            ("ref", Term::Bin(reference.clone())),
            (
                "partition_key",
                Term::optional_bin(put.partition_key.as_deref()),
            ),
        ];
        if let Some(owner) = &put.shared_owner {
            entries.push(("owner_flow_id", Term::Bin(owner.clone())));
        }
        let reply = map(entries);
        let logged = Logged::Shared {
            partition: partition.clone(),
            reference,
            bytes: put.value.clone(),
            expires_at,
        };
        (reply, Some(logged))
    }

    /// Stores a shared value, live or from the log.
    pub(crate) fn store_shared(
        &mut self,
        partition: Partition,
        reference: Vec<u8>,
        bytes: Vec<u8>,
        expires_at: Option<u64>,
    ) {
        self.shared.insert(
            reference,
            Shared {
                partition,
                bytes,
                expires_at,
            },
        );
    }

    /// The shared values for a snapshot image, unexpired at `now`.
    pub(crate) fn shared_values(&self, now: u64) -> Vec<(&Vec<u8>, &Shared)> {
        let mut values: Vec<(&Vec<u8>, &Shared)> = self
            .shared
            .iter()
            .filter(|(_, value)| value.expires_at.is_none_or(|at| at > now))
            .collect();
        values.sort_unstable_by(|left, right| left.0.cmp(right.0));
        values
    }
}
