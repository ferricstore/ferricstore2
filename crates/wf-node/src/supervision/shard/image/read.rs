//! Reading images item by item from where they are kept (ADR-054): in memory
//! are the item in hand and what was read ahead of it, never an image.

use std::io::Read;

use wf_domain::workflow::admission::AdmissionLimits;
use wf_storage::cold::Location;

use super::super::command::{Malformed, Reader};
use super::{
    Governed, Holding, Policy, Restored, SharedValue, Stored, blocks, decode_record, holdings,
    limits, listed, stored,
};

/// The bytes read at once, when no item needs more.
const PIECE: usize = 1024 * 1024;

/// Why an item was not read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Unread {
    /// What holds the image could not be read.
    Unavailable,
    /// It is not such an item.
    Malformed,
}

/// The items of a snapshot's body, in order.
pub(crate) struct Items<'a> {
    source: &'a mut dyn Read,
    /// Bytes read, of which the first `passed` are done with.
    read: Vec<u8>,
    passed: usize,
    position: u64,
    /// The source has no more.
    ended: bool,
}

impl<'a> Items<'a> {
    pub(crate) const fn of(source: &'a mut dyn Read) -> Self {
        Self {
            source,
            read: Vec::new(),
            passed: 0,
            position: 0,
            ended: false,
        }
    }

    /// The bytes of the items read so far.
    pub(crate) const fn position(&self) -> u64 {
        self.position
    }

    fn ahead(&self) -> &[u8] {
        self.read.get(self.passed..).unwrap_or_default()
    }

    fn pass(&mut self, bytes: usize) {
        self.passed = self.passed.saturating_add(bytes);
        self.position = self
            .position
            .saturating_add(u64::try_from(bytes).unwrap_or(u64::MAX));
    }

    /// Reads on, as much again as is ahead and a piece at least; whether
    /// there was more.
    fn more(&mut self) -> Result<bool, Unread> {
        self.read.drain(..self.passed);
        self.passed = 0;
        let wanted = self.read.len().max(PIECE);
        self.read.reserve(wanted);
        let read = (&mut *self.source)
            .take(u64::try_from(wanted).unwrap_or(u64::MAX))
            .read_to_end(&mut self.read)
            .map_err(|_| Unread::Unavailable)?;
        self.ended = read < wanted;
        Ok(read > 0)
    }

    /// The next item, as `decode` reads one.
    fn next<T>(
        &mut self,
        decode: impl Fn(&mut Reader<'_>) -> Result<T, Malformed>,
    ) -> Result<T, Unread> {
        loop {
            let mut reader = Reader(self.ahead());
            let ahead = reader.0.len();
            if let Ok(item) = decode(&mut reader) {
                let size = ahead.saturating_sub(reader.0.len());
                self.pass(size);
                return Ok(item);
            }
            // Cut short where the bytes read end, or malformed: the source
            // has the answer.
            if self.ended || !self.more()? {
                return Err(Unread::Malformed);
            }
        }
    }

    /// Whether nothing is left.
    pub(crate) fn at_end(&mut self) -> Result<bool, Unread> {
        Ok(self.ahead().is_empty() && (self.ended || !self.more()?))
    }

    pub(crate) fn byte(&mut self) -> Result<u8, Unread> {
        self.next(|reader| reader.array().map(|[byte]| byte))
    }

    pub(crate) fn short(&mut self) -> Result<u16, Unread> {
        self.next(|reader| reader.array().map(u16::from_be_bytes))
    }

    /// A number, such as the count each section begins with.
    pub(crate) fn number(&mut self) -> Result<u64, Unread> {
        self.next(|reader| reader.array().map(u64::from_be_bytes))
    }

    pub(crate) fn record(&mut self, limits: AdmissionLimits) -> Result<Restored, Unread> {
        self.next(|reader| decode_record(reader, limits, None))
    }

    pub(crate) fn shared(&mut self) -> Result<SharedValue, Unread> {
        self.next(blocks::shared)
    }

    pub(crate) fn policy(&mut self) -> Result<Policy, Unread> {
        self.next(blocks::policy)
    }

    pub(crate) fn governed(&mut self) -> Result<Governed, Unread> {
        self.next(blocks::governed)
    }

    /// A stub that left: its removal and cold location.
    pub(crate) fn gone(&mut self) -> Result<(u64, Location), Unread> {
        self.next(listed::gone)
    }

    pub(crate) fn holding(&mut self) -> Result<Holding, Unread> {
        self.next(holdings::holding)
    }

    pub(crate) fn stored(&mut self) -> Result<Stored, Unread> {
        self.next(stored::kept)
    }
}

/// The limits an image's records are decoded under.
pub(crate) fn record_limits() -> Result<AdmissionLimits, Unread> {
    limits().ok_or(Unread::Malformed)
}

#[cfg(test)]
mod tests;
