//! A sorted map whose copies share what they have in common (ADR-059).
//!
//! A Flow's values, signal keys, effects and children are many and change one
//! at a time. A command decides on a copy of the Flow, and what it logs is how
//! the copy differs. So a copy costs one pointer; a change copies the page its
//! entry is in and nothing else; and two copies are compared by the pages they
//! do not share.

mod edit;
mod seen;
#[cfg(test)]
mod tests;
mod walk;

use std::borrow::Borrow;
use std::fmt;
use std::sync::Arc;

pub use seen::Seen;
pub use walk::Iter;

/// The most entries of a page. A change copies one page and the list of the
/// pages, so it is about the square root of the most a Flow has.
const MOST: usize = 64;

/// The bytes a key or a value brings to its Flow, for the limit on a Flow's
/// size (ADR-055).
///
/// ```
/// use wf_application::commands::flow::pages::Weigh;
/// assert_eq!(b"receipt".to_vec().weight(), 7);
/// ```
pub trait Weigh {
    /// How many bytes it brings.
    fn weight(&self) -> usize;
}

impl Weigh for Vec<u8> {
    fn weight(&self) -> usize {
        self.len()
    }
}

impl Weigh for (u8, Vec<u8>, u64) {
    fn weight(&self) -> usize {
        self.1.len()
    }
}

type Entry<K, V> = Arc<(K, V)>;
type Page<K, V> = Arc<Vec<Entry<K, V>>>;

/// The pages of a map that has entries, none of them empty.
#[derive(Debug)]
struct Inner<K, V> {
    pages: Vec<Page<K, V>>,
    len: usize,
    keys: usize,
    values: usize,
}

impl<K, V> Clone for Inner<K, V> {
    fn clone(&self) -> Self {
        Self {
            pages: self.pages.clone(),
            len: self.len,
            keys: self.keys,
            values: self.values,
        }
    }
}

/// A sorted map whose copies share the pages they have in common.
///
/// ```
/// use wf_application::commands::flow::pages::Pages;
/// let before: Pages<Vec<u8>, Vec<u8>> = [(b"a".to_vec(), b"1".to_vec())].into();
/// let mut after = before.clone();
/// after.insert(b"b".to_vec(), b"2".to_vec());
/// assert_eq!(after.changes(&before), [(&b"b".to_vec(), Some(&b"2".to_vec()))]);
/// ```
pub struct Pages<K, V>(Option<Arc<Inner<K, V>>>);

impl<K, V> Clone for Pages<K, V> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<K, V> Default for Pages<K, V> {
    fn default() -> Self {
        Self(None)
    }
}

impl<K: fmt::Debug, V: fmt::Debug> fmt::Debug for Pages<K, V> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_map().entries(self).finish()
    }
}

impl<K: PartialEq, V: PartialEq> PartialEq for Pages<K, V> {
    fn eq(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (Some(one), Some(two)) if Arc::ptr_eq(one, two) => true,
            _ => self.len() == other.len() && self.iter().eq(other),
        }
    }
}

impl<K: Eq, V: Eq> Eq for Pages<K, V> {}

impl<K, V> Pages<K, V> {
    /// A map with nothing in it, which takes no memory of its own.
    #[must_use]
    pub const fn new() -> Self {
        Self(None)
    }

    /// How many entries it has.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.as_ref().map_or(0, |inner| inner.len)
    }

    /// Whether it has none.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.0.is_none()
    }

    /// The bytes its keys bring, and those its values do.
    #[must_use]
    pub fn weight(&self) -> (usize, usize) {
        self.0
            .as_ref()
            .map_or((0, 0), |inner| (inner.keys, inner.values))
    }

    fn pages(&self) -> &[Page<K, V>] {
        self.0.as_ref().map_or(&[], |inner| &inner.pages)
    }

    /// The entries in the order of their keys.
    #[must_use]
    pub fn iter(&self) -> Iter<'_, K, V> {
        Iter::of(self.pages())
    }

    /// The keys in order.
    pub fn keys(&self) -> impl Iterator<Item = &K> + Clone {
        self.iter().map(|(key, _)| key)
    }

    /// The values in the order of their keys.
    pub fn values(&self) -> impl Iterator<Item = &V> + Clone {
        self.iter().map(|(_, value)| value)
    }
}

/// Where a key is, or where it would go: its page and its place there.
type Place = Result<(usize, usize), (usize, usize)>;

impl<K: Ord, V> Pages<K, V> {
    fn place<Q: Ord + ?Sized>(&self, key: &Q) -> Place
    where
        K: Borrow<Q>,
    {
        let pages = self.pages();
        let begins = |page: &Page<K, V>| page.first().is_some_and(|first| first.0.borrow() <= key);
        let at = pages.partition_point(begins).saturating_sub(1);
        let Some(page) = pages.get(at) else {
            return Err((0, 0));
        };
        match page.binary_search_by(|entry| entry.0.borrow().cmp(key)) {
            Ok(slot) => Ok((at, slot)),
            Err(slot) => Err((at, slot)),
        }
    }

    fn at(&self, (page, slot): (usize, usize)) -> Option<&Entry<K, V>> {
        self.pages().get(page)?.get(slot)
    }

    /// The entry of `key`.
    #[must_use]
    pub fn get_key_value<Q: Ord + ?Sized>(&self, key: &Q) -> Option<(&K, &V)>
    where
        K: Borrow<Q>,
    {
        let entry = self.at(self.place(key).ok()?)?;
        Some((&entry.0, &entry.1))
    }

    /// The value of `key`.
    #[must_use]
    pub fn get<Q: Ord + ?Sized>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
    {
        self.get_key_value(key).map(|(_, value)| value)
    }

    /// Whether `key` has a value.
    #[must_use]
    pub fn contains_key<Q: Ord + ?Sized>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
    {
        self.place(key).is_ok()
    }

    /// The entry of `key`, or else of the last key before it.
    #[must_use]
    pub fn up_to<Q: Ord + ?Sized>(&self, key: &Q) -> Option<(&K, &V)>
    where
        K: Borrow<Q>,
    {
        let place = match self.place(key) {
            Ok(place) => place,
            Err((page, slot)) => (page, slot.checked_sub(1)?),
        };
        self.at(place).map(|entry| (&entry.0, &entry.1))
    }

    /// The first entry.
    #[must_use]
    pub fn first(&self) -> Option<(&K, &V)> {
        let entry = self.pages().first()?.first()?;
        Some((&entry.0, &entry.1))
    }

    /// The last entry.
    #[must_use]
    pub fn last(&self) -> Option<(&K, &V)> {
        let entry = self.pages().last()?.last()?;
        Some((&entry.0, &entry.1))
    }
}
