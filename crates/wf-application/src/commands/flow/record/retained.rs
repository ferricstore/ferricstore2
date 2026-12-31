//! Replaced value versions a Flow keeps while something names them (ADR-016
//! phase C, ADR-069), so their references still read, a rewind restores them
//! and history shows them; in memory, or on disk once a running Flow keeps
//! too many (phase D).

use std::sync::Arc;

use wf_domain::workflow::{FlowValue, OnDisk};

use super::FlowMeta;
use crate::commands::flow::pages::{Pages, Weigh};

/// A replaced payload in [`FlowMeta::retained`].
pub const RETAINED_PAYLOAD: u8 = b'p';
/// A replaced result.
pub const RETAINED_RESULT: u8 = b'r';
/// A replaced error.
pub const RETAINED_ERROR: u8 = b'e';
/// A replaced or dropped named value.
pub const RETAINED_NAMED: u8 = b'n';

/// The kinds of a payload, a result and an error, as an event has them.
pub(super) const KINDS: [u8; 3] = [RETAINED_PAYLOAD, RETAINED_RESULT, RETAINED_ERROR];

/// A kept version's kind, name and version.
pub type RetainedKey = (u8, Vec<u8>, u64);

/// Kept versions by kind, name and version.
pub type RetainedMap = Pages<RetainedKey, Retained>;

/// One kept value version, in the value codec's stored form.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Retained {
    /// The stored bytes, in memory.
    Bytes(Vec<u8>),
    /// Where the stored bytes are on disk (ADR-016 phase D).
    Stored(Arc<StoredValue>),
}

/// Kept versions shorter than this stay in memory: one on disk costs about as
/// much.
pub const MIN_STORED_BYTES: usize = 64;

/// The bytes that could go to disk (ADR-016 phase D).
impl Weigh for Retained {
    fn weight(&self) -> usize {
        match self {
            Self::Bytes(bytes) if bytes.len() >= MIN_STORED_BYTES => bytes.len(),
            Self::Bytes(_) | Self::Stored(_) => 0,
        }
    }
}

/// The files kept versions on disk are in.
pub trait ValueFiles: Send + Sync {
    /// One kept version of `length` bytes is there.
    fn keep(&self, length: u32);
    /// The one of `length` bytes in `file` is gone.
    fn release(&self, file: u64, length: u32);
}

/// Where a kept version's stored bytes are on disk. It holds its file:
/// dropping it releases the hold.
pub struct StoredValue {
    /// The file.
    pub file: u64,
    /// Where its record starts in the file.
    pub offset: u64,
    /// The length of the stored bytes.
    pub length: u32,
    files: Arc<dyn ValueFiles>,
}

impl StoredValue {
    /// A version at `file`, `offset` and `length` whose hold on its file
    /// `files` already counts.
    #[must_use]
    pub fn new((file, offset, length): (u64, u64, u32), files: Arc<dyn ValueFiles>) -> Self {
        files.keep(length);
        Self {
            file,
            offset,
            length,
            files,
        }
    }
}

impl Drop for StoredValue {
    fn drop(&mut self) {
        self.files.release(self.file, self.length);
    }
}

impl PartialEq for StoredValue {
    fn eq(&self, other: &Self) -> bool {
        (self.file, self.offset, self.length) == (other.file, other.offset, other.length)
    }
}

impl Eq for StoredValue {}

impl std::fmt::Debug for StoredValue {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StoredValue")
            .field("file", &self.file)
            .field("offset", &self.offset)
            .field("length", &self.length)
            .finish_non_exhaustive()
    }
}

/// The holds of a Flow's current payload, result and error on disk
/// (ADR-029), by kind, each beside the record's place for it. Boxed, so a
/// Flow with none on disk spends one pointer on them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Placed(Option<Box<[Option<Arc<StoredValue>>; 3]>>);

impl Placed {
    /// The slot of a payload, result or error kind.
    #[must_use]
    pub const fn slot(kind: u8) -> Option<usize> {
        match kind {
            RETAINED_PAYLOAD => Some(0),
            RETAINED_RESULT => Some(1),
            RETAINED_ERROR => Some(2),
            _ => None,
        }
    }

    /// Holds the value in `slot` on disk.
    pub fn set(&mut self, slot: usize, stored: Arc<StoredValue>) {
        if let Some(held) = self.0.get_or_insert_default().get_mut(slot) {
            *held = Some(stored);
        }
    }

    /// The hold of the value in `slot` at `place`, taken out.
    pub fn take(&mut self, slot: usize, place: OnDisk) -> Option<Arc<StoredValue>> {
        let held = self.0.as_mut()?.get_mut(slot)?;
        held.as_ref().filter(|stored| at(stored, place))?;
        let stored = held.take();
        self.tidy();
        stored
    }

    /// Whether no value is held.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_none()
    }

    /// Drops the holds of values the record no longer has on disk where
    /// they are.
    pub fn keep(&mut self, places: [Option<OnDisk>; 3]) {
        let Some(holds) = self.0.as_mut() else {
            return;
        };
        for (held, place) in holds.iter_mut().zip(places) {
            if held
                .as_ref()
                .is_some_and(|stored| place.is_none_or(|place| !at(stored, place)))
            {
                *held = None;
            }
        }
        self.tidy();
    }

    /// No box once nothing is held.
    fn tidy(&mut self) {
        if self
            .0
            .as_deref()
            .is_some_and(|holds| holds.iter().all(Option::is_none))
        {
            self.0 = None;
        }
    }
}

fn at(stored: &StoredValue, place: OnDisk) -> bool {
    (stored.file, stored.offset, stored.length) == (place.file, place.offset, place.length)
}

impl FlowMeta {
    /// Keeps a replaced version for as long as something names it: an event
    /// of the Flow's history, or a Flow that points at it ([`super::Unnamed`],
    /// ADR-069). The version waits in [`FlowMeta::retained_unlogged`] for the
    /// next logged after-image.
    pub fn retain(&mut self, (kind, name, version): (u8, &[u8], u64), bytes: &[u8]) {
        if version == 0 {
            return;
        }
        let key = (kind, name.to_vec(), version);
        self.retained_unlogged.push(key.clone());
        self.retained.insert(key, Retained::Bytes(bytes.to_vec()));
    }

    /// Keeps a replaced current value, as [`Self::retain`] does its bytes.
    /// One on disk (ADR-029) stays there: its hold passes to the kept
    /// version, which waits for an after-image as any new one does.
    pub fn retain_value(&mut self, key: (u8, &[u8], u64), value: &FlowValue) {
        match value {
            FlowValue::Bytes(bytes) => self.retain(key, bytes),
            FlowValue::OnDisk(place) => {
                let (kind, name, version) = key;
                let held = Placed::slot(kind).and_then(|slot| self.placed.take(slot, **place));
                if let (Some(stored), true) = (held, version != 0) {
                    let key = (kind, name.to_vec(), version);
                    self.retained_unlogged.push(key.clone());
                    self.retained.insert(key, Retained::Stored(stored));
                }
            }
        }
    }

    /// A kept version, if any.
    #[must_use]
    pub fn retained(&self, kind: u8, name: &[u8], version: u64) -> Option<&Retained> {
        self.retained.get(&(kind, name.to_vec(), version))
    }

    /// The version of a named value that is set by the change that makes the
    /// Flow's own version `version`: one more than its newest. A Flow whose
    /// history has been full may have freed newer ones, or all there were of
    /// the name, so there it is no less than the Flow's version, which no value
    /// has had: a reference never names two values.
    ///
    /// ```
    /// use wf_application::commands::flow::record::FlowMeta;
    /// let meta = FlowMeta { history_max_events: 10, ..FlowMeta::default() };
    /// assert_eq!(meta.next_named_version(b"photo", 10), 1);
    /// assert_eq!(meta.next_named_version(b"photo", 11), 11);
    /// ```
    #[must_use]
    pub fn next_named_version(&self, name: &[u8], version: u64) -> u64 {
        let next = self.newest_named_version(name).saturating_add(1);
        if version > self.history_max_events {
            next.max(version)
        } else {
            next
        }
    }

    /// The newest version a named value has that is still here, kept or current.
    fn newest_named_version(&self, name: &[u8]) -> u64 {
        let kept = self
            .retained
            .up_to(&(RETAINED_NAMED, name.to_vec(), u64::MAX))
            .filter(|((kind, kept, _), _)| *kind == RETAINED_NAMED && kept.as_slice() == name)
            .map_or(0, |((_, _, version), _)| *version);
        self.values
            .get(name)
            .map_or(kept, |value| value.version.max(kept))
    }
}

#[cfg(test)]
mod tests {
    use super::Placed;

    #[test]
    fn a_flow_with_no_value_on_disk_spends_one_pointer_on_their_holds() {
        assert_eq!(size_of::<Placed>(), size_of::<usize>());
    }
}
