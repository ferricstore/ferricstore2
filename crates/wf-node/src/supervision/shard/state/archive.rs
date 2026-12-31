//! What a shard does for the archive (ADR-068): it sets the finished Flows of
//! a type with a class aside once their retention ended, says where their
//! images are, and removes those that are in a pack.

use std::collections::BTreeMap;

use wf_domain::workflow::Outcome;
use wf_storage::cold::Location;

use super::cold::settle;
use super::value::Unread;
use super::{Key, Logged, Parts, ShardState, flow_key};

mod body;
mod erase;
mod restore;
mod shown;
#[cfg(test)]
mod tests;

pub(crate) use super::removals::{Ends, Waiting};
pub(crate) use body::{about, body};
pub(crate) use restore::Restore;
pub(crate) use shown::{Ask, Unshown, shown};

/// Where a Flow's image is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Image {
    /// In a cold file, which this names.
    Cold(Location),
    /// Here: the Flow, of this version, never went to disk.
    Here(u64, Vec<u8>),
    /// Nowhere it can be read.
    Lost,
}

/// The most due Flows one turn looks at for those that wait for the archive.
const LOOK: usize = 1024;

/// A Flow that waits for the archive.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Taken {
    pub(crate) ends: Ends,
    pub(crate) key: Parts,
    pub(crate) image: Image,
    /// The values of others that it ever referred to: its history names them.
    pub(crate) held: Vec<Vec<u8>>,
}

/// A Flow a pack has, and the image that it has of it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Packed {
    pub(crate) key: Parts,
    pub(crate) image: Imaged,
}

/// What tells an image from every other of its Flow.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Imaged {
    Cold(Location),
    /// It never went to disk: its version, and when its retention ends, which
    /// tells it from a later Flow of the same id.
    Here {
        version: u64,
        ends: Ends,
    },
}

/// The reference of a value and its bytes, as they are stored.
pub(crate) type Value = (Vec<u8>, Vec<u8>);

/// How much is taken at once.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Most {
    pub(crate) flows: usize,
    pub(crate) bytes: u64,
}

impl ShardState {
    /// The class of the archive that a type's policy names.
    pub(super) fn archive_class(&self, type_id: u32) -> Option<&str> {
        if !self.archive.wanted {
            return None;
        }
        let installed = self.policy(self.names.name(type_id)?)?;
        installed.policy.archive.as_deref()
    }

    /// The class of the Flow under `key` and the bytes of its image, none yet
    /// for one that is not on disk.
    fn class_of(&self, key: &Key) -> Option<(&str, u32)> {
        let (type_id, bytes) = match self.records.stub(key) {
            Some(stub) => (stub.flow_type, stub.length),
            None => (self.records.hot_key(key)?.type_id, 0),
        };
        Some((self.archive_class(type_id)?, bytes))
    }

    /// Of the first Flows due by `now`, sets those aside whose type has a
    /// class, until it found `max` others or looked at enough; how many of
    /// those there are, now the first ones due, and how many it set aside.
    pub(super) fn set_aside(&mut self, now: u64, max: usize) -> (usize, usize) {
        if !self.archive.wanted {
            return (max, 0);
        }
        let mut others = 0_usize;
        let mut leaving = Vec::new();
        for (ends, key) in self.removals.due(now).take(LOOK.max(max)) {
            if others == max {
                break;
            }
            match self.class_of(key) {
                Some((class, bytes)) => leaving.push((*ends, class.to_owned(), bytes)),
                None => others = others.saturating_add(1),
            }
        }
        let aside = leaving.len();
        for (ends, class, bytes) in leaving {
            self.removals.set_aside(ends, &class, bytes);
        }
        (others, aside)
    }

    /// Makes the Flows due again whose type has another class now, or none.
    pub(super) fn sort_aside(&mut self) {
        let mut removals = std::mem::take(&mut self.removals);
        removals.take_back(|class, key| self.class_of(key).is_none_or(|(now, _)| now != class));
        self.removals = removals;
    }

    /// What waits for the archive, by class.
    pub(crate) fn waiting(&self) -> BTreeMap<String, Waiting> {
        self.removals.waiting()
    }

    /// The first Flows that wait for `class` after `after`, up to `most`, and
    /// at most one that has to be written down here.
    pub(crate) fn take_aside(&self, class: &str, after: Option<Ends>, most: Most) -> Vec<Taken> {
        let mut taken = Vec::new();
        let mut bytes = 0_u64;
        for (ends, key) in self.removals.aside(class, after).take(most.flows) {
            let (image, size) = self.aside_image(key);
            taken.push(Taken {
                ends: *ends,
                key: key.to_parts(),
                image,
                held: self.held.refs(key).to_vec(),
            });
            bytes = bytes.saturating_add(size);
            if bytes >= most.bytes {
                break;
            }
        }
        taken
    }

    /// The image of the Flow under `key`, and what it counts for: all there may
    /// be when it has to be written down.
    fn aside_image(&self, key: &Key) -> (Image, u64) {
        if let Some(stub) = self.records.stub(key) {
            return (Image::Cold(stub.location()), u64::from(stub.length));
        }
        let form = (self.cold_store(), self.active_level());
        let written = self.records.hot_key(key).and_then(|entry| {
            let bytes = settle::image_of(key, entry, form)?;
            Some(Image::Here(entry.record.version(), bytes))
        });
        (written.unwrap_or(Image::Lost), u64::MAX)
    }

    /// The values `refs` name, those that are not gone. A client gets a value as
    /// it sent it; a pack has it as it is stored.
    ///
    /// # Errors
    /// One of them is here and cannot be read.
    pub(crate) fn values_of(&mut self, now: u64, refs: Vec<Vec<u8>>) -> Result<Vec<Value>, Unread> {
        let mut values = Vec::with_capacity(refs.len());
        for reference in refs {
            if let Some(bytes) = self.stored_value(now, &reference)? {
                values.push((reference, bytes));
            }
        }
        Ok(values)
    }

    /// Whether the Flow is still the one a pack has: finished, and its image the
    /// same.
    fn is_packed(&self, packed: &Packed) -> bool {
        let (partition, id) = &packed.key;
        let key = flow_key(partition.clone(), id.clone());
        match packed.image {
            Imaged::Cold(location) => {
                let stub = self.records.stub(&key);
                stub.is_some_and(|stub| stub.location() == location)
            }
            Imaged::Here { version, ends } => {
                let entry = self.records.hot_key(&key);
                entry.is_some_and(|entry| {
                    entry.record.version() == version && self.removal_slot(entry) == Some(ends)
                })
            }
        }
    }

    /// Removes the Flows a stored pack has that did not change since it was
    /// made; the change to log, if any.
    pub(crate) fn remove_packed(&mut self, now: u64, packed: Vec<Packed>) -> Option<Logged> {
        let still = packed.into_iter().filter(|packed| self.is_packed(packed));
        let keys: Vec<Parts> = still.map(|packed| packed.key).collect();
        (self.expire(&keys, Some(now)) == Outcome::Changed).then_some(Logged::Expire { now, keys })
    }
}
