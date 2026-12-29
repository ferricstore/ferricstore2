//! Going through a map in pages, and through two for what differs.

use std::cmp::Ordering;
use std::slice;
use std::sync::Arc;

use super::{Entry, Page, Pages};

/// A map's entries in the order of their keys.
pub struct Iter<'a, K, V> {
    pages: slice::Iter<'a, Page<K, V>>,
    page: slice::Iter<'a, Entry<K, V>>,
}

impl<K, V> Clone for Iter<'_, K, V> {
    fn clone(&self) -> Self {
        Self {
            pages: self.pages.clone(),
            page: self.page.clone(),
        }
    }
}

impl<'a, K, V> Iter<'a, K, V> {
    /// The entries of `pages`.
    pub(super) fn of(pages: &'a [Page<K, V>]) -> Self {
        Self {
            pages: pages.iter(),
            page: [].iter(),
        }
    }

    /// The entry to come, left where it is.
    fn peek(&mut self) -> Option<&'a Entry<K, V>> {
        if self.page.as_slice().is_empty() {
            self.page = self.pages.next()?.iter();
        }
        self.page.as_slice().first()
    }

    /// Passes the pages to come that `other` has too, when both are between
    /// pages.
    fn pass_shared(&mut self, other: &mut Self) {
        while self.page.as_slice().is_empty() && other.page.as_slice().is_empty() {
            let (mine, theirs) = (self.pages.as_slice(), other.pages.as_slice());
            match (mine.first(), theirs.first()) {
                (Some(mine), Some(theirs)) if Arc::ptr_eq(mine, theirs) => {
                    let _shared = (self.pages.next(), other.pages.next());
                }
                _ => return,
            }
        }
    }
}

impl<'a, K, V> Iterator for Iter<'a, K, V> {
    type Item = (&'a K, &'a V);

    fn next(&mut self) -> Option<Self::Item> {
        self.peek()?;
        self.page.next().map(|entry| (&entry.0, &entry.1))
    }
}

impl<'a, K, V> IntoIterator for &'a Pages<K, V> {
    type Item = (&'a K, &'a V);
    type IntoIter = Iter<'a, K, V>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

/// The entries themselves: moved out of the pages no copy has, else copied.
impl<K: Clone, V: Clone> IntoIterator for Pages<K, V> {
    type Item = (K, V);
    type IntoIter = std::vec::IntoIter<(K, V)>;

    fn into_iter(self) -> Self::IntoIter {
        let inner = self.0.map(Arc::unwrap_or_clone);
        let pages = inner.map_or_else(Vec::new, |inner| inner.pages);
        let entries = pages.into_iter().flat_map(Arc::unwrap_or_clone);
        let owned: Vec<_> = entries.map(Arc::unwrap_or_clone).collect();
        owned.into_iter()
    }
}

impl<K: Ord, V> Pages<K, V> {
    /// What it has that `was` had not, and what it has not any more: each key
    /// in order, with its value now, or none. Pages both have are passed over
    /// without a look at them.
    #[must_use]
    pub fn changes<'a>(&'a self, was: &'a Self) -> Vec<(&'a K, Option<&'a V>)>
    where
        V: PartialEq,
    {
        let (mut new, mut old) = (self.iter(), was.iter());
        let mut changes = Vec::new();
        loop {
            new.pass_shared(&mut old);
            let order = match (new.peek(), old.peek()) {
                (None, None) => return changes,
                (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (Some(new), Some(old)) if Arc::ptr_eq(new, old) => Ordering::Equal,
                (Some(new), Some(old)) => new.0.cmp(&old.0),
            };
            let set = (order != Ordering::Greater).then(|| new.next()).flatten();
            let had = (order != Ordering::Less).then(|| old.next()).flatten();
            match (set, had) {
                (None, Some((key, _))) => changes.push((key, None)),
                (Some((_, value)), Some((_, had))) if std::ptr::eq(value, had) || value == had => {}
                (Some((key, value)), _) => changes.push((key, Some(value))),
                (None, None) => {}
            }
        }
    }
}
