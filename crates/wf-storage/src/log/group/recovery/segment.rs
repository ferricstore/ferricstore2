//! One segment read a piece at a time (ADR-054): in memory are the block in
//! hand and what was read ahead of it, never the segment.

use super::super::storage::SegmentStorage;
use super::super::{GroupLogError, Position, block};

/// The bytes read at once, when no block needs more.
const PIECE: usize = 1024 * 1024;

/// How far a segment's whole blocks go.
pub(super) struct Prefix {
    pub(super) bytes: u64,
    pub(super) records: usize,
}

pub(super) struct Segment<'a> {
    storage: &'a dyn SegmentStorage,
    number: u64,
    max_block_bytes: usize,
    /// The bytes in the segment.
    length: u64,
    /// Bytes read, of which the first `passed` are done with.
    read: Vec<u8>,
    passed: usize,
    /// Where in the segment the first byte not passed is.
    at: u64,
}

fn unavailable<E>(_: E) -> GroupLogError {
    GroupLogError::Unavailable
}

impl<'a> Segment<'a> {
    pub(super) fn open(
        storage: &'a dyn SegmentStorage,
        number: u64,
        max_block_bytes: usize,
    ) -> Result<Self, GroupLogError> {
        Ok(Self {
            storage,
            number,
            max_block_bytes,
            length: storage.length(number).map_err(unavailable)?,
            read: Vec::new(),
            passed: 0,
            at: 0,
        })
    }

    /// The bytes in the segment.
    pub(super) const fn length(&self) -> u64 {
        self.length
    }

    /// What is read and not passed.
    fn ahead(&self) -> &[u8] {
        self.read.get(self.passed..).unwrap_or_default()
    }

    /// Reads on until `wanted` bytes are ahead, or all the segment has left.
    fn reach(&mut self, wanted: usize) -> Result<(), GroupLogError> {
        let ahead = self.ahead().len();
        let next = self
            .at
            .saturating_add(u64::try_from(ahead).map_err(unavailable)?);
        let left = usize::try_from(self.length.saturating_sub(next)).unwrap_or(usize::MAX);
        if ahead >= wanted || left == 0 {
            return Ok(());
        }
        self.read.drain(..self.passed);
        self.passed = 0;
        let more = wanted.saturating_sub(ahead).max(PIECE).min(left);
        self.read.resize(ahead.saturating_add(more), 0);
        let into = self.read.get_mut(ahead..).unwrap_or_default();
        self.storage
            .read_into(self.number, next, into)
            .map_err(unavailable)
    }

    fn pass(&mut self, bytes: usize) {
        let bytes = bytes.min(self.ahead().len());
        self.passed = self.passed.saturating_add(bytes);
        self.at = self
            .at
            .saturating_add(u64::try_from(bytes).unwrap_or(u64::MAX));
    }

    /// Reads on until the block that may start here is ahead; not for one
    /// longer than a block is or than what the segment has left.
    fn reach_block(&mut self) -> Result<(), GroupLogError> {
        self.reach(block::BLOCK_HEADER_BYTES)?;
        let left = usize::try_from(self.length.saturating_sub(self.at)).unwrap_or(usize::MAX);
        let most = self.max_block_bytes.min(left);
        match block::block_size(self.ahead()).filter(|size| *size <= most) {
            Some(size) => self.reach(size),
            None => Ok(()),
        }
    }

    /// What the segment is refused with for damage at the byte in hand.
    const fn corrupt(&self) -> GroupLogError {
        GroupLogError::Corrupt {
            segment: self.number,
            offset: self.at,
        }
    }

    /// Hands `each` every record of the whole blocks the segment starts
    /// with, and where it is; the bytes after them are a torn tail and space
    /// set aside after it.
    ///
    /// # Errors
    /// A damaged block that precedes a block of a later write, a whole block
    /// in another format version, and the first error of `each`.
    pub(super) fn replay<E: From<GroupLogError>>(
        mut self,
        each: &mut impl FnMut(Position, &[u8]) -> Result<(), E>,
    ) -> Result<Prefix, E> {
        let mut records = 0_usize;
        while self.at < self.length {
            self.reach_block()?;
            let Some((size, count)) = self.hand_over(each)? else {
                break;
            };
            records = records.saturating_add(count);
            self.pass(size);
        }
        let (bytes, corrupt) = (self.at, self.corrupt());
        if self.at < self.length && self.later_write()? {
            return Err(corrupt.into());
        }
        Ok(Prefix { bytes, records })
    }

    /// Hands `each` the records of the block in hand; its bytes and how many
    /// records it held, and none for one that is not whole and valid.
    fn hand_over<E: From<GroupLogError>>(
        &self,
        each: &mut impl FnMut(Position, &[u8]) -> Result<(), E>,
    ) -> Result<Option<(usize, usize)>, E> {
        let found = match block::first(self.ahead(), self.max_block_bytes) {
            Ok(found) => found,
            Err(true) => return Err(self.corrupt().into()),
            Err(false) => return Ok(None),
        };
        let mut place = Position {
            segment: self.number,
            offset: self.at,
            index: 0,
        };
        let whole = found.visit(&mut |record| {
            each(place, record)?;
            place.index = place.index.saturating_add(1);
            Ok::<(), E>(())
        })?;
        if whole {
            Ok(Some((found.size(), found.count())))
        } else {
            Err(self.corrupt().into())
        }
    }

    /// Whether a whole block of a write that began after here follows: the
    /// bad one is then damage, not the torn end of the last write.
    fn later_write(&mut self) -> Result<bool, GroupLogError> {
        let bad = self.at;
        self.pass(1);
        while self.reach_magic()? {
            self.reach_block()?;
            let later = block::first(self.ahead(), self.max_block_bytes)
                .is_ok_and(|found| found.write_start() > bad);
            if later {
                return Ok(true);
            }
            self.pass(1);
        }
        Ok(false)
    }

    /// Passes to what every block starts with; whether the segment has it.
    fn reach_magic(&mut self) -> Result<bool, GroupLogError> {
        loop {
            self.reach(block::BLOCK_HEADER_BYTES)?;
            let ahead = self.ahead();
            if let Some(start) = block::magic_in(ahead) {
                self.pass(start);
                return Ok(true);
            }
            // The last bytes may begin what the next piece ends.
            let kept = block::BLOCK_HEADER_BYTES.saturating_sub(1);
            let passed = ahead.len().saturating_sub(kept);
            if passed == 0 {
                return Ok(false);
            }
            self.pass(passed);
        }
    }
}
