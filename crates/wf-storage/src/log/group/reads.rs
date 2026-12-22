//! Reading a running log back: a block by its place (ADR-024), and, for a
//! backup, the bytes each segment is durable up to (ADR-049).

use super::{GroupLog, GroupLogError, block};

impl GroupLog {
    /// The records of the block at `offset` of `segment`.
    ///
    /// # Errors
    /// [`GroupLogError::Unavailable`] when it cannot be read, and
    /// [`GroupLogError::Corrupt`] when it is not a whole valid block.
    pub fn read_block(&self, segment: u64, offset: u64) -> Result<Vec<Vec<u8>>, GroupLogError> {
        let corrupt = GroupLogError::Corrupt { segment, offset };
        let header = self
            .storage
            .read_at(segment, offset, block::BLOCK_HEADER_BYTES)
            .map_err(|_| GroupLogError::Unavailable)?;
        let size = block::block_size(&header).ok_or(corrupt)?;
        let bytes = self
            .storage
            .read_at(segment, offset, size)
            .map_err(|_| GroupLogError::Unavailable)?;
        block::read(&bytes, self.limits.max_block_bytes).ok_or(corrupt)
    }

    /// How far the log is durable: the current segment and the length of its
    /// synced blocks. The space set aside after them (ADR-027) and blocks
    /// written but not synced yet are past it.
    #[must_use]
    pub fn durable_end(&self) -> (u64, u64) {
        self.shared.end()
    }

    /// The length `segment` is durable up to: whole for one before the
    /// current segment, and `None` for one that is not there.
    ///
    /// # Errors
    /// [`GroupLogError::Unavailable`] when the segment cannot be asked.
    pub fn durable_length(&self, segment: u64) -> Result<Option<u64>, GroupLogError> {
        let (current, length) = self.durable_end();
        if segment >= current {
            return Ok((segment == current).then_some(length));
        }
        // Cut to its blocks before the segment after it was created.
        match self.storage.length(segment) {
            Ok(length) => Ok(Some(length)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(_) => Err(GroupLogError::Unavailable),
        }
    }

    /// `length` bytes of `segment` from `offset`; the caller stays within
    /// [`Self::durable_length`].
    ///
    /// # Errors
    /// [`GroupLogError::Unavailable`] when the segment cannot be read there.
    pub fn read_range(
        &self,
        segment: u64,
        offset: u64,
        length: usize,
    ) -> Result<Vec<u8>, GroupLogError> {
        self.storage
            .read_at(segment, offset, length)
            .map_err(|_| GroupLogError::Unavailable)
    }
}
