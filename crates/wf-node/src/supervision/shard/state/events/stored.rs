//! How a file holds a history whose events share lists (ADR-058): as memory
//! does, the newest list once and with each event the way back to the one
//! before, so a snapshot takes about what its Flows do in memory. Releases
//! before format level 3 (ADR-047) do not read it, so a file has it only at
//! that level, and only where each event's own list would take much more.
//!
//! Layout: the count of events and where the newest begins as `u32`, then
//! the list and the events, each a `u32` length and its bytes.

use wf_consensus::group::LISTS;

use super::super::super::command::{Malformed, Reader, bin};
use super::packed::EncodedHistory;
use super::shared::{Parts, WORTH_SHARING, texts, way};
use super::{History, Repr};

/// A history as a file holds it with its lists shared.
pub(crate) struct Shared<'a> {
    count: u32,
    last_start: u32,
    list: &'a [u8],
    stream: &'a [u8],
}

impl<'a> Shared<'a> {
    /// The next one of `reader`.
    ///
    /// # Errors
    /// The bytes end inside it, or are no such history.
    pub(in crate::supervision::shard) fn read(reader: &mut Reader<'a>) -> Result<Self, Malformed> {
        let read = Self {
            count: u32::from_be_bytes(reader.array()?),
            last_start: u32::from_be_bytes(reader.array()?),
            list: reader.bin()?,
            stream: reader.bin()?,
        };
        read.whole().then_some(read).ok_or(Malformed)
    }

    /// How many events it has.
    pub(crate) const fn count(&self) -> u32 {
        self.count
    }

    /// Whether every event can be read and leads back to the one before,
    /// without building a list.
    fn whole(&self) -> bool {
        self.check() == Some(true)
    }

    fn check(&self) -> Option<bool> {
        let (mut rest, mut count, mut start) = (self.stream, 0_u32, 0_usize);
        // What the last way back takes from the list it starts at, which the
        // next way back leads to.
        let mut needs = 0;
        while !rest.is_empty() {
            start = self.stream.len().checked_sub(rest.len())?;
            let (parts, after) = Parts::split(rest)?;
            if let Some(back) = parts.back() {
                let (leads_to, takes) = way(back)?;
                leads_to.checked_sub(needs)?;
                needs = takes;
            }
            count = count.checked_add(1)?;
            rest = after;
        }
        let last_start = u32::try_from(start).ok()?;
        let newest = texts(self.list)?;
        let told = (count, last_start) == (self.count, self.last_start);
        Some(count > 0 && told && needs <= newest)
    }

    /// The history, in memory.
    pub(crate) fn history(&self) -> History {
        History(Repr::Encoded(EncodedHistory {
            bytes: self.stream.to_vec(),
            list: self.list.into(),
            count: self.count,
            last_start: self.last_start,
        }))
    }
}

impl History {
    /// Whether a file of format level `level` holds it with its lists shared.
    pub(crate) fn shares(&self, level: u16) -> bool {
        let Repr::Encoded(encoded) = &self.0 else {
            return false;
        };
        let more = usize::try_from(encoded.count.saturating_sub(1)).unwrap_or(usize::MAX);
        level >= LISTS && more.saturating_mul(encoded.list.len()) >= WORTH_SHARING
    }

    /// Appends the form [`Shared`] reads; `None` for a history that shares
    /// nothing, or when a part is longer than `u32::MAX`.
    pub(crate) fn encode_shared_into(&self, out: &mut Vec<u8>) -> Option<()> {
        let Repr::Encoded(encoded) = &self.0 else {
            return None;
        };
        if encoded.list.is_empty() {
            return None;
        }
        out.extend_from_slice(&encoded.count.to_be_bytes());
        out.extend_from_slice(&encoded.last_start.to_be_bytes());
        bin(out, &encoded.list)?;
        bin(out, &encoded.bytes)
    }

    /// The history without its oldest events past `cap`.
    pub(crate) fn capped(mut self, cap: u64) -> Self {
        if let Repr::Encoded(encoded) = &mut self.0 {
            while u64::from(encoded.count) > cap.max(1) && encoded.drop_first() {}
        }
        self
    }
}
