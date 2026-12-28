//! The part of an event that says what the Flow carries: its value names,
//! attributes and state metadata (ADR-058).
//!
//! Most events carry what the one before did, or almost: a renewed lease
//! changes nothing, a value set again changes one version. In memory only
//! the newest event's list is held in full; an event whose list is another
//! than the one before says what the one before had in its place. The
//! oldest events can go without touching the rest, since nothing newer
//! depends on them. A file of a format level below 3 has each event with its
//! own list ([`super::stored`]).
//!
//! An event's `present` byte says which of its seven extras follow. With
//! [`SHARED`] set, the first three are in the list, and before the rest
//! comes the way back: empty for the same list, or the head of the one
//! before, how many bytes of the texts stay at each end, and what was
//! between them.
//!
//! A list is a head and its texts one after another. The head is a bit for
//! each text there is, then each one's length: apart from the texts, since
//! a longer list differs in its length and otherwise only where it grew.

use std::borrow::Cow;

use wf_application::commands::flow::history::HistoryEvent;

use super::packed::{Cursor, EncodedHistory, bytes, decode, skip_head, skip_one, varint};

/// The first three extras are in the history's list.
pub(super) const SHARED: u8 = 1 << 7;

/// The bits of the extras that go to the list.
const CARRIED: u8 = 0b111;

/// A cold image shorter than this is taken as it is: its lists are short,
/// and most Flows come back from disk to end.
pub(super) const WORTH_SHARING: usize = 1_024;

type Extras = [Option<Vec<u8>>; 7];

/// Which of `extras` are there, a bit each.
fn present(extras: &Extras) -> u8 {
    extras
        .iter()
        .rev()
        .fold(0, |bits, extra| (bits << 1) | u8::from(extra.is_some()))
}

fn carried(extras: &Extras) -> impl Iterator<Item = &Vec<u8>> {
    extras.iter().take(3).flatten()
}

/// The lengths a list's head gives its texts; the cursor is then at them.
fn lengths(cursor: &mut Cursor<'_>) -> Option<[Option<usize>; 3]> {
    let bits = cursor.u8()?;
    let mut lengths = [None; 3];
    for (bit, length) in (0_u32..).zip(&mut lengths) {
        if bits & 1_u8.checked_shl(bit)? != 0 {
            *length = Some(usize::try_from(cursor.varint()?).ok()?);
        }
    }
    Some(lengths)
}

/// A list's head and its texts.
fn halves(list: &[u8]) -> Option<(&[u8], &[u8])> {
    let mut cursor = Cursor(list);
    let _ = lengths(&mut cursor)?;
    list.split_at_checked(list.len().checked_sub(cursor.0.len())?)
}

/// Whether `list` is what `extras` carry.
fn same(list: &[u8], extras: &Extras) -> bool {
    let mut cursor = Cursor(list);
    let Some(lengths) = lengths(&mut cursor) else {
        return false;
    };
    lengths.iter().zip(extras).all(|(length, extra)| {
        let text = length.map(|length| cursor.take(length).unwrap_or_default());
        text == extra.as_deref()
    })
}

/// What `extras` carry, as a list.
fn list_of(extras: &Extras) -> Box<[u8]> {
    let size = carried(extras).map(|extra| extra.len().saturating_add(10));
    let mut list = Vec::with_capacity(size.fold(1, usize::saturating_add));
    list.push(present(extras) & CARRIED);
    for extra in carried(extras) {
        varint(&mut list, u64::try_from(extra.len()).unwrap_or(u64::MAX));
    }
    for extra in carried(extras) {
        list.extend_from_slice(extra);
    }
    list.into_boxed_slice()
}

/// How many bytes `left` and `right` have in common from the start.
fn common<'a>(left: impl Iterator<Item = &'a u8>, right: impl Iterator<Item = &'a u8>) -> usize {
    left.zip(right).take_while(|(l, r)| l == r).count()
}

/// The way from the list `new` back to `old`; back to nothing when there
/// was no list.
fn way_back(old: &[u8], new: &[u8]) -> Vec<u8> {
    let (old_head, old) = halves(old).unwrap_or((&[0], &[]));
    let (_, new) = halves(new).unwrap_or_default();
    let start = common(old.iter(), new.iter());
    let old_rest = old.get(start..).unwrap_or_default();
    let new_rest = new.get(start..).unwrap_or_default();
    let end = common(old_rest.iter().rev(), new_rest.iter().rev());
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

/// How many bytes the texts of `list` take; `None` when it is no list.
pub(super) fn texts(list: &[u8]) -> Option<usize> {
    let mut cursor = Cursor(list);
    let lengths = lengths(&mut cursor)?;
    let told = lengths
        .into_iter()
        .flatten()
        .try_fold(0, usize::checked_add)?;
    let bits = list.first().copied()?;
    (bits & !CARRIED == 0 && told == cursor.0.len()).then_some(told)
}

/// How many bytes the texts of the list take that `back` leads to, and how
/// many it takes from the one it starts at; `None` when it is no way back.
pub(super) fn way(back: &[u8]) -> Option<(usize, usize)> {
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

/// The list before `list`, by the way back an event holds.
fn before(list: &[u8], way: &[u8]) -> Option<Vec<u8>> {
    let (head, rest) = halves(way)?;
    let (_, texts) = halves(list)?;
    let mut cursor = Cursor(rest);
    let start = usize::try_from(cursor.varint()?).ok()?;
    let end = usize::try_from(cursor.varint()?).ok()?;
    let end = texts.len().checked_sub(end)?;
    Some([head, texts.get(..start)?, cursor.0, texts.get(end..)?].concat())
}

/// An event in memory: everything before its `present` byte, that byte, the
/// way back when its list is shared, and the extras of its own.
pub(super) struct Parts<'a> {
    head: &'a [u8],
    present: u8,
    way: &'a [u8],
    own: &'a [u8],
}

impl<'a> Parts<'a> {
    /// The first event of `stream`, and what comes after it.
    pub(super) fn split(stream: &'a [u8]) -> Option<(Self, &'a [u8])> {
        let mut cursor = Cursor(stream);
        skip_one(&mut cursor)?;
        let rest = cursor.0;
        let event = stream.get(..stream.len().checked_sub(rest.len())?)?;
        let mut cursor = Cursor(event);
        skip_head(&mut cursor)?;
        let head = event.get(..event.len().checked_sub(cursor.0.len())?)?;
        let present = cursor.u8()?;
        let way = if present & SHARED == 0 {
            &[]
        } else {
            cursor.bytes()?
        };
        let own = cursor.0;
        let parts = Self {
            head,
            present,
            way,
            own,
        };
        Some((parts, rest))
    }

    /// The way back to the list before, when the event has another.
    pub(super) fn back(&self) -> Option<&'a [u8]> {
        (!self.way.is_empty()).then_some(self.way)
    }

    /// Appends the event as the files hold it, with `list` in full.
    fn write(&self, out: &mut Vec<u8>, list: &[u8]) {
        out.extend_from_slice(self.head);
        if self.present & SHARED == 0 {
            out.push(self.present);
        } else {
            out.push((self.present & !SHARED) | list.first().copied().unwrap_or(0));
            let mut texts = Cursor(list);
            let lengths = lengths(&mut texts).unwrap_or_default();
            for length in lengths.into_iter().flatten() {
                bytes(out, texts.take(length).unwrap_or_default());
            }
        }
        out.extend_from_slice(self.own);
    }
}

/// A history as the cold files hold it: every event with its own list.
#[derive(PartialEq, Eq)]
pub(super) struct Plain<'a> {
    pub(super) bytes: Cow<'a, [u8]>,
    pub(super) count: u32,
    pub(super) last_start: u32,
}

impl EncodedHistory {
    /// Appends the extras of `event`: what it carries goes to the list.
    pub(super) fn push_extras(&mut self, event: &HistoryEvent) {
        let present = present(&event.extras);
        if present & CARRIED == 0 {
            self.bytes.push(present);
        } else {
            self.bytes.push((present & !CARRIED) | SHARED);
            if same(&self.list, &event.extras) {
                bytes(&mut self.bytes, &[]);
            } else {
                let list = list_of(&event.extras);
                bytes(&mut self.bytes, &way_back(&self.list, &list));
                self.list = list;
            }
        }
        for extra in event.extras.iter().skip(3).flatten() {
            bytes(&mut self.bytes, extra);
        }
    }

    /// The history with the lists of its events shared, when it is long
    /// enough and its newest event carries any.
    pub(super) fn shared(self) -> Self {
        let carries = |event: HistoryEvent| carried(&event.extras).next().is_some();
        if self.bytes.len() < WORTH_SHARING || !self.last().is_some_and(carries) {
            return self;
        }
        let mut shared = Self::default();
        let mut cursor = Cursor(&self.bytes);
        while !cursor.0.is_empty() {
            // What cannot be read stays as it is.
            let Some(event) = decode(&mut cursor) else {
                return self;
            };
            shared.push(&event, u64::MAX);
        }
        shared.bytes.shrink_to_fit();
        shared
    }

    /// The events from the one at `skip`, oldest first, up to the first one
    /// that cannot be read, each as the files hold it.
    fn plain_from(&self, skip: usize) -> Option<Plain<'_>> {
        let mut cursor = Cursor(&self.bytes);
        for _ in 0..skip {
            skip_one(&mut cursor)?;
        }
        if self.list.is_empty() {
            return Some(Plain {
                bytes: Cow::Borrowed(cursor.0),
                count: self.count,
                last_start: self.last_start,
            });
        }
        let mut events = Vec::new();
        let mut stream = cursor.0;
        while let Some((parts, rest)) = Parts::split(stream) {
            events.push(parts);
            stream = rest;
        }
        // From the newest back: each list by the one after it. `lists`
        // holds every list that differs, and how many events have it.
        let mut lists: Vec<(Cow<'_, [u8]>, usize)> = vec![(Cow::Borrowed(&*self.list), 0)];
        let mut size = 0_usize;
        for parts in events.iter().rev() {
            let (list, users) = lists.last_mut()?;
            *users = users.saturating_add(1);
            size = size
                .saturating_add(parts.head.len())
                .saturating_add(1)
                .saturating_add(parts.own.len());
            if parts.present & SHARED != 0 {
                size = size.saturating_add(list.len());
            }
            if !parts.way.is_empty() {
                // The way from the oldest event leads to one that is gone.
                let older = before(list, parts.way).unwrap_or_default();
                lists.push((Cow::Owned(older), 0));
            }
        }
        let mut out = Vec::with_capacity(size);
        let mut last_start = 0;
        let mut each = events.iter();
        for (list, users) in lists.iter().rev() {
            for parts in each.by_ref().take(*users) {
                last_start = out.len();
                parts.write(&mut out, list);
            }
        }
        Some(Plain {
            bytes: Cow::Owned(out),
            count: u32::try_from(events.len()).unwrap_or(u32::MAX),
            last_start: u32::try_from(last_start).unwrap_or(u32::MAX),
        })
    }

    /// The whole history as the cold files hold it.
    pub(super) fn plain(&self) -> Plain<'_> {
        self.plain_from(0).unwrap_or(Plain {
            bytes: Cow::Borrowed(&[]),
            count: 0,
            last_start: 0,
        })
    }

    /// Every event, oldest first; stops at the first undecodable one.
    pub(super) fn events(&self) -> Vec<HistoryEvent> {
        self.events_from(0)
    }

    /// The newest `count` events, oldest first; the ones before are passed
    /// over without a heap allocation.
    pub(super) fn last_n(&self, count: usize) -> Vec<HistoryEvent> {
        let total = usize::try_from(self.count).unwrap_or(0);
        match count {
            0 => Vec::new(),
            1 => self.last().into_iter().collect(),
            _ => self.events_from(total.saturating_sub(count)),
        }
    }

    fn events_from(&self, skip: usize) -> Vec<HistoryEvent> {
        let Some(plain) = self.plain_from(skip) else {
            return Vec::new();
        };
        let total = usize::try_from(self.count).unwrap_or(0);
        let mut events = Vec::with_capacity(total.saturating_sub(skip));
        let mut cursor = Cursor(&plain.bytes);
        while !cursor.0.is_empty() {
            match decode(&mut cursor) {
                Some(event) => events.push(event),
                None => break,
            }
        }
        events
    }

    /// The newest event.
    pub(super) fn last(&self) -> Option<HistoryEvent> {
        let start = usize::try_from(self.last_start).ok()?;
        let stream = self.bytes.get(start..)?;
        if self.list.is_empty() {
            return decode(&mut Cursor(stream));
        }
        let (parts, _) = Parts::split(stream)?;
        let mut plain = Vec::new();
        parts.write(&mut plain, &self.list);
        decode(&mut Cursor(&plain))
    }

    /// About how many bytes [`Self::plain`] takes, or more.
    pub(super) fn plain_estimate(&self) -> usize {
        let events = usize::try_from(self.count).unwrap_or(usize::MAX);
        let lists = events.saturating_mul(self.list.len());
        self.bytes.len().saturating_add(lists)
    }
}

/// The same events, whichever of them share a list.
impl PartialEq for EncodedHistory {
    fn eq(&self, other: &Self) -> bool {
        self.plain() == other.plain()
    }
}

impl Eq for EncodedHistory {}
