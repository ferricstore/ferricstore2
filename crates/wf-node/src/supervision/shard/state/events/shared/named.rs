//! What the events of a history name of their Flow's old values (ADR-069).

use wf_application::commands::flow::json::Listed;
use wf_application::commands::flow::record::Unnamed;

use super::super::packed::{Cursor, EncodedHistory, skip_head};
use super::super::{History, Repr};
use super::way::Back;
use super::{SHARED, halves, lengths};

/// The length of the value references, the first text of a list with `head`: 0
/// with none.
fn values(head: &[u8]) -> Option<usize> {
    let [length, ..] = lengths(&mut Cursor(head))?;
    Some(length.unwrap_or(0))
}

/// The lists of a history, one after the other from the newest back.
struct Lists {
    /// The texts of the one it is at.
    texts: Vec<u8>,
    /// How long its value references are, the first of them.
    values: usize,
    listed: Listed,
}

impl Lists {
    /// At `list`, the newest, with what it names taken out of `unnamed`.
    fn at(list: &[u8], unnamed: &mut Unnamed) -> Option<Self> {
        let (head, texts) = halves(list)?;
        let values = values(head)?;
        Some(Self {
            texts: texts.to_vec(),
            values,
            listed: unnamed.list(texts.get(..values)?)?,
        })
    }

    /// Goes to the list before, by the way an event holds, and takes what that
    /// one names and this one did not out of `unnamed`.
    fn back(&mut self, way: &[u8], unnamed: &mut Unnamed) -> Option<()> {
        let back = Back::of(way)?;
        let values = values(back.head)?;
        let had = back.start..self.texts.len().checked_sub(back.end)?;
        let has = back.start..back.start.checked_add(back.between.len())?;
        self.texts.get(had.clone())?;
        // The value references end before the texts do.
        let start = back.start.min(values).min(self.values);
        let changed = start..has.end.clamp(start, values.max(start));
        let before = start..had.end.clamp(start, self.values.max(start));
        if had == has {
            self.texts.get_mut(had)?.copy_from_slice(back.between);
        } else {
            self.texts.splice(had, back.between.iter().copied());
        }
        self.values = values;
        let list = self.texts.get(..values)?;
        unnamed.relist(&mut self.listed, list, changed, before.len())
    }
}

impl History {
    /// Takes what any event names out of `unnamed`. `None` when an event
    /// cannot be read: then what is left may be named there.
    pub(crate) fn name(&self, unnamed: &mut Unnamed) -> Option<()> {
        if unnamed.is_empty() {
            return Some(());
        }
        if let Repr::Encoded(encoded) = &self.0 {
            return encoded.name(unnamed);
        }
        for event in self.events() {
            unnamed.event(event.refs.map(Option::unwrap_or_default));
            if let Some(list) = &event.extras[0] {
                let _ = unnamed.list(list)?;
            }
        }
        Some(())
    }
}

/// Passes over one event and takes what it names out of `unnamed`, but for a
/// list it shares: that one's way back goes to `ways`.
fn event<'a>(
    cursor: &mut Cursor<'a>,
    ways: &mut Vec<&'a [u8]>,
    unnamed: &mut Unnamed,
) -> Option<()> {
    unnamed.event(skip_head(cursor)?);
    let present = cursor.u8()?;
    if present & SHARED != 0 {
        ways.push(cursor.bytes()?);
    }
    if present & 1 != 0 {
        let _ = unnamed.list(cursor.bytes()?)?;
    }
    let others = present & !SHARED & !1;
    for _ in 0..others.count_ones() {
        let _ = cursor.bytes()?;
    }
    Some(())
}

impl EncodedHistory {
    /// [`History::name`]: the events once from the oldest on, then the lists
    /// they share from the newest back.
    fn name(&self, unnamed: &mut Unnamed) -> Option<()> {
        let mut cursor = Cursor(&self.bytes);
        let mut ways = Vec::new();
        for _ in 0..self.count {
            event(&mut cursor, &mut ways, unnamed)?;
        }
        // The way from the oldest list leads to one that is gone.
        let Some((_, ways)) = ways.split_first() else {
            return Some(());
        };
        let mut lists = Lists::at(&self.list, unnamed)?;
        // An empty way leads to the same list.
        for way in ways.iter().rev().filter(|way| !way.is_empty()) {
            if unnamed.is_empty() {
                break;
            }
            lists.back(way, unnamed)?;
        }
        Some(())
    }
}
