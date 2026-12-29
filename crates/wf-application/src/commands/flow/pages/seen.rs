//! Telling whether a map is still the one seen before.

use std::sync::{Arc, Weak};

use super::{Inner, Pages};

/// A map as it was seen. It keeps none of the entries, and tells of a map
/// whether it is that one, or a copy of it, with nothing changed since.
///
/// ```
/// use wf_application::commands::flow::pages::Pages;
/// let mut map: Pages<Vec<u8>, Vec<u8>> = [(b"a".to_vec(), b"1".to_vec())].into();
/// let seen = map.seen();
/// assert!(seen.is(&map) && seen.is(&map.clone()));
/// map.insert(b"a".to_vec(), b"2".to_vec());
/// assert!(!seen.is(&map));
/// ```
#[derive(Debug)]
pub struct Seen<K, V>(Option<Weak<Inner<K, V>>>);

impl<K, V> Pages<K, V> {
    /// The map as it is now.
    #[must_use]
    pub fn seen(&self) -> Seen<K, V> {
        Seen(self.0.as_ref().map(Arc::downgrade))
    }
}

impl<K, V> Seen<K, V> {
    /// Whether `map` is the one seen. A change moves a map that anyone has
    /// seen to another place, and no other map comes to the place of this one
    /// before it is forgotten.
    #[must_use]
    pub fn is(&self, map: &Pages<K, V>) -> bool {
        match (&self.0, &map.0) {
            (None, None) => true,
            (Some(seen), Some(inner)) => std::ptr::eq(seen.as_ptr(), Arc::as_ptr(inner)),
            _ => false,
        }
    }
}
