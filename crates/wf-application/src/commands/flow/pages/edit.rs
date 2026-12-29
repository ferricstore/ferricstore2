//! Changing a map in pages: what a copy shares is copied first.

use std::borrow::Borrow;
use std::sync::Arc;

use super::{Entry, Inner, MOST, Pages, Weigh};

impl<K: Ord + Weigh, V: Weigh> Pages<K, V> {
    fn inner(&mut self) -> &mut Inner<K, V> {
        Arc::make_mut(self.0.get_or_insert_with(|| {
            Arc::new(Inner {
                pages: Vec::new(),
                len: 0,
                keys: 0,
                values: 0,
            })
        }))
    }

    /// Gives `key` this value; the one it had.
    pub fn insert(&mut self, key: K, value: V) -> Option<V>
    where
        V: Clone,
    {
        let place = self.place(&key);
        let inner = self.inner();
        inner.values = inner.values.saturating_add(value.weight());
        let entry = |key| Arc::new((key, value));
        match place {
            Ok((page, slot)) => {
                let held = Arc::make_mut(inner.pages.get_mut(page)?).get_mut(slot)?;
                let had = std::mem::replace(held, entry(key));
                inner.values = inner.values.saturating_sub(had.1.weight());
                Some(Arc::try_unwrap(had).map_or_else(|had| had.1.clone(), |(_, value)| value))
            }
            Err((page, slot)) => {
                inner.len = inner.len.saturating_add(1);
                inner.keys = inner.keys.saturating_add(key.weight());
                inner.add(page, slot, entry(key));
                None
            }
        }
    }

    /// Takes `key` away; the value it had.
    pub fn remove<Q: Ord + ?Sized>(&mut self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
        V: Clone,
    {
        let place = self.place(key).ok()?;
        let inner = self.inner();
        let entry = inner.take(place)?;
        inner.len = inner.len.saturating_sub(1);
        inner.keys = inner.keys.saturating_sub(entry.0.weight());
        inner.values = inner.values.saturating_sub(entry.1.weight());
        if inner.len == 0 {
            self.0 = None;
        }
        Some(Arc::try_unwrap(entry).map_or_else(|entry| entry.1.clone(), |(_, value)| value))
    }

    /// Changes the value of `key` where it is; what `change` answers.
    pub fn update<Q: Ord + ?Sized, R>(
        &mut self,
        key: &Q,
        change: impl FnOnce(&mut V) -> R,
    ) -> Option<R>
    where
        K: Borrow<Q> + Clone,
        V: Clone,
    {
        let (page, slot) = self.place(key).ok()?;
        let inner = self.inner();
        let held = Arc::make_mut(inner.pages.get_mut(page)?).get_mut(slot)?;
        let value = &mut Arc::make_mut(held).1;
        let had = value.weight();
        let answer = change(value);
        let has = value.weight();
        inner.values = inner.values.saturating_sub(had).saturating_add(has);
        Some(answer)
    }
}

impl<K, V> Inner<K, V> {
    /// Puts `entry` in its page at `slot`. A full page is cut in two, but for
    /// the last one when `entry` goes behind it: keys that come in order fill
    /// their pages.
    fn add(&mut self, at: usize, slot: usize, entry: Entry<K, V>) {
        let last = at.saturating_add(1) >= self.pages.len();
        let Some(page) = self.pages.get_mut(at) else {
            self.pages.push(Arc::new(vec![entry]));
            return;
        };
        if page.len() < MOST {
            Arc::make_mut(page).insert(slot, entry);
            return;
        }
        let next = at.saturating_add(1);
        if last && slot == page.len() {
            self.pages.push(Arc::new(vec![entry]));
            return;
        }
        let first = Arc::make_mut(page);
        let mut second = first.split_off(MOST >> 1);
        match slot.checked_sub(first.len()) {
            Some(slot) => second.insert(slot, entry),
            None => first.insert(slot, entry),
        }
        self.pages.insert(next, Arc::new(second));
    }

    /// Takes the entry at a place away, and its page when that was the last
    /// one there. A page left with few joins the one after it.
    fn take(&mut self, (at, slot): (usize, usize)) -> Option<Entry<K, V>> {
        let page = self.pages.get_mut(at)?;
        let entry = (slot < page.len()).then(|| Arc::make_mut(page).remove(slot))?;
        let left = page.len();
        let next = at.saturating_add(1);
        if left == 0 {
            self.pages.remove(at);
        } else if let Some(after) = self.pages.get(next)
            && left.saturating_add(after.len()) <= MOST >> 1
        {
            let after = self.pages.remove(next);
            Arc::make_mut(self.pages.get_mut(at)?).extend(after.iter().cloned());
        }
        Some(entry)
    }
}

impl<K: Ord + Weigh, V: Weigh + Clone> Extend<(K, V)> for Pages<K, V> {
    fn extend<T: IntoIterator<Item = (K, V)>>(&mut self, entries: T) {
        for (key, value) in entries {
            self.insert(key, value);
        }
    }
}

impl<K: Ord + Weigh, V: Weigh + Clone> FromIterator<(K, V)> for Pages<K, V> {
    fn from_iter<T: IntoIterator<Item = (K, V)>>(entries: T) -> Self {
        let mut pages = Self::new();
        pages.extend(entries);
        pages
    }
}

impl<K: Ord + Weigh, V: Weigh + Clone, const N: usize> From<[(K, V); N]> for Pages<K, V> {
    fn from(entries: [(K, V); N]) -> Self {
        entries.into_iter().collect()
    }
}
