//! Values other Flows hold (audit gap G10): a value a Flow attaches by
//! reference stays readable while that Flow exists, even after the Flow
//! that owns it is removed.
//!
//! A Flow holds every reference it has attached since it was created
//! (history keeps the earlier ones), to a named value or a payload, result
//! or error of another Flow on this shard (attachments share the holder's
//! slot: [`check_slot`]). When retention removes an owner whose values are
//! held, they move to the shard's shared values under their references; a
//! value moved there goes when retention removes its last holder. Both steps
//! run inside the logged removal, so replay and every replica repeat them.

use wf_application::commands::flow::pages::Pages;
use wf_application::commands::flow::record::FlowMeta;
use wf_application::commands::flow::value::{self, ValueRef};
use wf_application::commands::queue::{Partition, ServiceError, slot_for_tag};

use super::super::ShardState;
use super::super::key::{Key, Map, Parts};
use super::Unread;

/// The references Flows on this shard hold to values they do not own.
#[derive(Default)]
pub(crate) struct Held {
    /// Each holding Flow's references, in the order it attached them.
    by_flow: Map<Key, Vec<Vec<u8>>>,
    /// How many Flows hold each reference.
    holders: Map<Vec<u8>, u32>,
    /// How many held references each owner (hash tag, id) has.
    owners: Map<(Vec<u8>, Vec<u8>), u32>,
}

impl Held {
    /// Whether the Flow under `key` holds `reference`.
    pub(in crate::supervision::shard::state) fn has(&self, key: &Key, reference: &Vec<u8>) -> bool {
        let refs = self.by_flow.get(key);
        refs.is_some_and(|refs| refs.contains(reference))
    }

    /// Whether any Flow holds `reference`.
    pub(in crate::supervision::shard::state) fn is_held(&self, reference: &Vec<u8>) -> bool {
        self.holders.contains_key(reference)
    }

    /// Whether any Flow holds a value of the Flow under `key`.
    pub(in crate::supervision::shard::state) fn of(&self, key: &Key) -> bool {
        let owner = || (key.0.tag().into_bytes(), key.1.to_vec());
        !self.owners.is_empty() && self.owners.contains_key(&owner())
    }

    /// The references the Flow under `key` holds, as it attached them.
    pub(in crate::supervision::shard::state) fn refs(&self, key: &Key) -> &[Vec<u8>] {
        self.by_flow.get(key).map_or(&[], Vec::as_slice)
    }

    /// One reference to `owner`'s values is no longer held.
    fn forget_owner(&mut self, owner: &(Vec<u8>, Vec<u8>)) {
        let Some(count) = self.owners.get_mut(owner) else {
            return;
        };
        *count = count.saturating_sub(1);
        if *count == 0 {
            self.owners.remove(owner);
        }
    }
}

/// The owner (hash tag, id) of a reference to a Flow's value; `None` for a
/// shared value's, which lives on its own.
pub(in crate::supervision::shard::state) fn owner(reference: &[u8]) -> Option<(Vec<u8>, Vec<u8>)> {
    let parsed = value::parse_ref(reference)?;
    match parsed.target {
        ValueRef::Named { owner, .. } => Some((parsed.tag, owner)),
        ValueRef::Flow { id, .. } => Some((parsed.tag, id)),
        ValueRef::Shared => None,
    }
}

/// Refuses an attached reference outside the Flow's slot: values are read
/// on the Flow's own shard under any shard count.
///
/// # Errors
/// `CROSSSLOT` for a reference whose hash tag routes to another slot.
pub(in crate::supervision::shard::state) fn check_slot(
    partition: &Partition,
    reference: &[u8],
) -> Result<(), ServiceError> {
    let slot = value::parse_ref(reference).map(|parsed| slot_for_tag(&parsed.tag));
    if slot.is_some_and(|slot| slot != partition.slot()) {
        return Err(ServiceError::rejected(
            "CROSSSLOT Flow shared value refs must hash to the Flow shard".to_owned(),
        ));
    }
    Ok(())
}

impl ShardState {
    /// Records what the Flow under `key` holds with the fields it has `now` and
    /// did not with those it `had`: what a Flow held it holds until it is gone.
    pub(in crate::supervision::shard::state) fn hold_added(
        &mut self,
        key: &Key,
        now: Option<&FlowMeta>,
        had: Option<&FlowMeta>,
    ) {
        let Some(now) = now else {
            return;
        };
        let none = Pages::new();
        let before = had.map_or(&none, |had| &had.value_refs);
        let added = now.value_refs.changes(before).into_iter();
        let payload = had.and_then(|had| had.payload_ref.as_ref());
        let payload = now.payload_ref.iter().filter(|now| payload != Some(*now));
        let mut added = added.filter_map(|(_, set)| set).chain(payload).peekable();
        if added.peek().is_some() {
            self.hold(key, added);
        }
    }

    /// Records that the Flow under `key` holds `refs`. Its own values are not
    /// held, nor is a shared one: that stays as long as who put it said. Only one
    /// that is here because a Flow came back from the archive with it is, for it
    /// goes with the last Flow that holds it.
    pub(in crate::supervision::shard::state) fn hold<'a>(
        &mut self,
        key: &Key,
        refs: impl IntoIterator<Item = &'a Vec<u8>>,
    ) {
        let tag = key.0.tag().into_bytes();
        for reference in refs {
            let owner = owner(reference);
            let held = match &owner {
                Some((of, id)) => *of != tag || *id != *key.1,
                None => self.held.is_held(reference),
            };
            if held {
                self.hold_one(key, reference, owner);
            }
        }
    }

    /// Records that the Flow under `key` holds `refs`, all of them: also the
    /// shared values that came back from the archive with a Flow, which are here
    /// for no other reason.
    pub(in crate::supervision::shard::state) fn hold_all(&mut self, key: &Key, refs: &[Vec<u8>]) {
        for reference in refs {
            self.hold_one(key, reference, owner(reference));
        }
    }

    fn hold_one(&mut self, key: &Key, reference: &Vec<u8>, owner: Option<(Vec<u8>, Vec<u8>)>) {
        let held = self.held.by_flow.entry(key.clone()).or_default();
        if held.contains(reference) {
            return;
        }
        held.push(reference.clone());
        let holders = self.held.holders.entry(reference.clone()).or_default();
        *holders = holders.saturating_add(1);
        if let Some(owner) = owner {
            let references = self.held.owners.entry(owner).or_default();
            *references = references.saturating_add(1);
        }
    }

    /// The Flow under `key` is gone: it holds nothing, and a moved value
    /// no Flow holds any more goes too.
    pub(in crate::supervision::shard::state) fn release<Q: super::super::key::KeyLookup>(
        &mut self,
        key: &Q,
    ) {
        if self.held.by_flow.is_empty() {
            return;
        }
        let lookup: &dyn super::super::key::KeyLookup = key;
        let Some(refs) = self.held.by_flow.remove(lookup) else {
            return;
        };
        for reference in refs {
            if let Some(owner) = owner(&reference) {
                self.held.forget_owner(&owner);
            }
            let Some(count) = self.held.holders.get_mut(&reference) else {
                continue;
            };
            *count = count.saturating_sub(1);
            if *count == 0 {
                self.held.holders.remove(&reference);
                self.shared.remove(&reference);
            }
        }
    }

    /// Before retention removes the Flow under `key`, moves its values that
    /// other Flows hold to the shared values. One of a Flow that had the id before
    /// makes room: the reference named this Flow's since it was made.
    pub(in crate::supervision::shard::state) fn keep_held(&mut self, now: u64, key: &Parts) {
        if self.held.owners.is_empty() {
            return;
        }
        let owner = (key.0.tag().into_bytes(), key.1.clone());
        if !self.held.owners.contains_key(&owner) {
            return;
        }
        let refs: Vec<Vec<u8>> = self
            .held
            .holders
            .keys()
            .filter(|reference| self::owner(reference).as_ref() == Some(&owner))
            .cloned()
            .collect();
        for reference in refs {
            match self.stored_value(now, &reference) {
                Ok(Some(bytes)) => {
                    self.store_shared(key.0.clone(), reference, bytes, None);
                }
                Ok(None) => {}
                // An earlier one is not it either.
                Err(Unread) => {
                    self.shared.remove(&reference);
                }
            }
        }
    }

    /// Every holding Flow and its references, for a shard image.
    pub(crate) fn holdings(&self) -> Vec<(&Key, &[Vec<u8>])> {
        let mut holdings: Vec<(&Key, &[Vec<u8>])> = self
            .held
            .by_flow
            .iter()
            .map(|(key, refs)| (key, refs.as_slice()))
            .collect();
        holdings.sort_unstable_by(|left, right| {
            (left.0.0.name(), &left.0.1).cmp(&(right.0.0.name(), &right.0.1))
        });
        holdings
    }

    /// Restores a Flow's holdings from a shard image.
    pub(crate) fn restore_holdings(&mut self, partition: Partition, id: Vec<u8>, refs: &[Vec<u8>]) {
        let key = super::super::flow_key(partition, id);
        self.hold_all(&key, refs);
    }
}
