//! The way from a list to the one before it ([`super`]): the head of the older
//! one, how many bytes of the texts stay at each end, and what was between.

use super::super::packed::{Cursor, varint};
use super::{CARRIED, halves, lengths};

#[cfg(test)]
mod tests;

/// How many bytes are compared at once.
const STEP: usize = 64;

/// How many of these pairs are of the same, up to the first that is not.
fn alike<T: PartialEq>(pairs: impl Iterator<Item = (T, T)>) -> usize {
    pairs.take_while(|(left, right)| left == right).count()
}

/// How many bytes `left` and `right` have in common from the start.
fn same_start(left: &[u8], right: &[u8]) -> usize {
    let steps = left.as_chunks::<STEP>().0.iter();
    let sure = alike(steps.zip(right.as_chunks::<STEP>().0)).saturating_mul(STEP);
    let left = left.get(sure..).unwrap_or_default().iter();
    let right = right.get(sure..).unwrap_or_default().iter();
    sure.saturating_add(alike(left.zip(right)))
}

/// How many they have in common at the end.
fn same_end(left: &[u8], right: &[u8]) -> usize {
    let steps = left.as_rchunks::<STEP>().1.iter().rev();
    let sure = alike(steps.zip(right.as_rchunks::<STEP>().1.iter().rev())).saturating_mul(STEP);
    let head = |text: &[u8]| text.len().saturating_sub(sure);
    let left = left.get(..head(left)).unwrap_or_default().iter().rev();
    let right = right.get(..head(right)).unwrap_or_default().iter().rev();
    sure.saturating_add(alike(left.zip(right)))
}

/// The way from the list `new` back to `old`; back to nothing when there
/// was no list.
pub(super) fn way_back(old: &[u8], new: &[u8]) -> Vec<u8> {
    let (old_head, old) = halves(old).unwrap_or((&[0], &[]));
    let (_, new) = halves(new).unwrap_or_default();
    let start = same_start(old, new);
    let old_rest = old.get(start..).unwrap_or_default();
    let new_rest = new.get(start..).unwrap_or_default();
    let end = same_end(old_rest, new_rest);
    let between = old_rest
        .get(..old_rest.len().saturating_sub(end))
        .unwrap_or_default();
    let mut way = Vec::with_capacity(between.len().saturating_add(16));
    way.extend_from_slice(old_head);
    varint(&mut way, u64::try_from(start).unwrap_or(u64::MAX));
    varint(&mut way, u64::try_from(end).unwrap_or(u64::MAX));
    way.extend_from_slice(between);
    way
}

/// How many bytes the texts of the list take that `back` leads to, and how
/// many it takes from the one it starts at; `None` when it is no way back.
pub(in super::super) fn way(back: &[u8]) -> Option<(usize, usize)> {
    let mut cursor = Cursor(back);
    let lengths = lengths(&mut cursor)?;
    let told = lengths
        .into_iter()
        .flatten()
        .try_fold(0, usize::checked_add)?;
    let start = usize::try_from(cursor.varint()?).ok()?;
    let takes = start.checked_add(usize::try_from(cursor.varint()?).ok()?)?;
    let whole = takes.checked_add(cursor.0.len())? == told;
    (back.first()? & !CARRIED == 0 && whole).then_some((told, takes))
}

/// A way back, taken apart: the head of the list it leads to, how many bytes
/// of the texts stay at each end, and what was between.
pub(super) struct Back<'a> {
    pub(super) head: &'a [u8],
    pub(super) start: usize,
    pub(super) end: usize,
    pub(super) between: &'a [u8],
}

impl<'a> Back<'a> {
    pub(super) fn of(way: &'a [u8]) -> Option<Self> {
        let (head, rest) = halves(way)?;
        let mut cursor = Cursor(rest);
        let start = usize::try_from(cursor.varint()?).ok()?;
        let end = usize::try_from(cursor.varint()?).ok()?;
        let between = cursor.0;
        Some(Self {
            head,
            start,
            end,
            between,
        })
    }
}

/// The list before `list`, by the way back an event holds.
pub(super) fn before(list: &[u8], way: &[u8]) -> Option<Vec<u8>> {
    let back = Back::of(way)?;
    let (_, texts) = halves(list)?;
    let end = texts.len().checked_sub(back.end)?;
    let (start, end) = (texts.get(..back.start)?, texts.get(end..)?);
    Some([back.head, start, back.between, end].concat())
}
