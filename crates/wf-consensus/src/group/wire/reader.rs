//! Reading a peer message's fields in order (the encoding `wire`
//! describes).

use std::io;

use openraft::type_config::alias::{LogIdOf, SnapshotMetaOf, VoteOf};
use wf_ports::consensus::log::EntryId;

use super::super::{Config, codec, snapshot};
use super::invalid;

/// Reads a message's fields in order.
pub(super) struct Reader<'a>(pub(super) &'a [u8]);

impl<'a> Reader<'a> {
    pub(super) fn take(&mut self, length: usize) -> io::Result<&'a [u8]> {
        if self.0.len() < length {
            return Err(invalid());
        }
        let (head, rest) = self.0.split_at(length);
        self.0 = rest;
        Ok(head)
    }

    pub(super) fn u8(&mut self) -> io::Result<u8> {
        self.take(1)?.first().copied().ok_or_else(invalid)
    }

    /// A yes or no, as 1 or 0.
    pub(super) fn flag(&mut self) -> io::Result<bool> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(invalid()),
        }
    }

    pub(super) fn u16(&mut self) -> io::Result<u16> {
        Ok(u16::from_be_bytes(
            self.take(2)?.try_into().map_err(|_| invalid())?,
        ))
    }

    pub(super) fn u32(&mut self) -> io::Result<u32> {
        Ok(u32::from_be_bytes(
            self.take(4)?.try_into().map_err(|_| invalid())?,
        ))
    }

    pub(super) fn u64(&mut self) -> io::Result<u64> {
        Ok(u64::from_be_bytes(
            self.take(8)?.try_into().map_err(|_| invalid())?,
        ))
    }

    pub(super) fn vote(&mut self) -> io::Result<VoteOf<Config>> {
        codec::vote(self.take(17)?)
    }

    pub(super) fn entry_id(&mut self) -> io::Result<Option<EntryId>> {
        match self.u8()? {
            0 => Ok(None),
            1 => Ok(Some(EntryId {
                term: self.u64()?,
                node: self.u64()?,
                index: self.u64()?,
            })),
            _ => Err(invalid()),
        }
    }

    pub(super) fn log_id(&mut self) -> io::Result<Option<LogIdOf<Config>>> {
        Ok(self.entry_id()?.map(codec::log_id))
    }

    pub(super) fn bytes(&mut self) -> io::Result<&'a [u8]> {
        let length = usize::try_from(self.u32()?).map_err(|_| invalid())?;
        self.take(length)
    }

    /// Reads a length-prefixed byte slice and returns its `(offset, length)`
    /// inside a backing buffer of `total_len` bytes without copying.
    pub(super) fn bytes_span(&mut self, total_len: usize) -> io::Result<(usize, usize)> {
        let length = usize::try_from(self.u32()?).map_err(|_| invalid())?;
        let start = total_len.checked_sub(self.0.len()).ok_or_else(invalid)?;
        let _ = self.take(length)?;
        Ok((start, length))
    }

    /// A snapshot's metadata and length.
    pub(super) fn snapshot(&mut self) -> io::Result<(SnapshotMetaOf<Config>, u64)> {
        let meta = snapshot::parse_meta(self.bytes()?)?;
        Ok((meta, self.u64()?))
    }

    pub(super) fn done<T>(&self, value: T) -> io::Result<T> {
        if self.0.is_empty() {
            Ok(value)
        } else {
            Err(invalid())
        }
    }
}
