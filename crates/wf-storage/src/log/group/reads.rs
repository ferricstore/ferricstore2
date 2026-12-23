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
        let size = block::block_size(&header)
            .filter(|&size| {
                size >= block::BLOCK_HEADER_BYTES && size <= self.limits.max_block_bytes
            })
            .ok_or(corrupt)?;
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

    /// The oldest segment there is.
    ///
    /// # Errors
    /// [`GroupLogError::Unavailable`] when they cannot be listed.
    pub fn oldest_segment(&self) -> Result<u64, GroupLogError> {
        let segments = self.storage.segments();
        let segments = segments.map_err(|_| GroupLogError::Unavailable)?;
        Ok(segments.into_iter().min().unwrap_or(0))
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

    /// Reads `buffer.len()` bytes of `segment` from `offset` into `buffer`;
    /// the caller stays within [`Self::durable_length`].
    ///
    /// Returns `Ok(true)` on success and `Ok(false)` when `segment` is not
    /// present (for example after [`Self::remove_before`]).
    ///
    /// # Errors
    /// [`GroupLogError::Unavailable`] when the read fails for any reason other
    /// than a missing segment.
    pub fn read_into(
        &self,
        segment: u64,
        offset: u64,
        buffer: &mut [u8],
    ) -> Result<bool, GroupLogError> {
        match self.storage.read_into(segment, offset, buffer) {
            Ok(()) => Ok(true),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(_) => Err(GroupLogError::Unavailable),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs::{self, File};
    use std::io;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::super::block::{Scratch, encode_into, scan_valid, visit_valid};
    use super::super::record::RawBatch;
    use super::super::storage::SegmentWriter;
    use super::super::{stream_whole_blocks, whole_blocks};

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;
    static NEXT_FILE: AtomicU64 = AtomicU64::new(0);

    #[derive(Default)]
    struct Capture(Vec<u8>);

    impl SegmentWriter for Capture {
        fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
            self.0.extend_from_slice(bytes);
            Ok(())
        }
        fn sync(&mut self) -> io::Result<()> {
            Ok(())
        }
        fn seal(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    struct TempFile(PathBuf);

    impl TempFile {
        fn write(tag: &str, bytes: &[u8]) -> TestResult<Self> {
            let id = NEXT_FILE.fetch_add(1, Ordering::SeqCst);
            let path =
                std::env::temp_dir().join(format!("wf-blk-{}-{id}-{tag}.wfgl", std::process::id()));
            fs::write(&path, bytes)?;
            Ok(Self(path))
        }
    }

    impl Drop for TempFile {
        fn drop(&mut self) {
            drop(fs::remove_file(&self.0));
        }
    }

    fn encode_block(records: Vec<Vec<u8>>, write_start: u64) -> TestResult<Vec<u8>> {
        let batch = [RawBatch::Owned(records).validate(4_096, 65_536)?];
        let mut scratch = Scratch::default();
        let encoded = encode_into(&batch, 65_536, write_start, &mut scratch)?;
        let mut out = Capture::default();
        encoded.write_to(&mut out)?;
        Ok(out.0)
    }

    #[test]
    fn whole_blocks_validates_and_rejects_corrupt_streams() -> TestResult {
        assert!(whole_blocks(&[], 65_536));
        let first = encode_block(vec![b"one".to_vec(), b"two".to_vec()], 0)?;
        let second = encode_block(vec![b"three".to_vec()], u64::try_from(first.len())?)?;
        let mut both = first.clone();
        both.extend_from_slice(&second);
        assert!(whole_blocks(&first, 65_536) && whole_blocks(&both, 65_536));
        assert!(!whole_blocks(&both, first.len().saturating_sub(1)));
        assert!(!whole_blocks(
            both.get(..both.len().saturating_sub(1)).unwrap_or(&[]),
            65_536
        ));
        let mut mutated = both.clone();
        mutated.push(0);
        assert!(!whole_blocks(&mutated, 65_536));
        let mut bad_crc = both;
        if let Some(last) = bad_crc.last_mut() {
            *last ^= 0xFF;
        }
        assert!(!whole_blocks(&bad_crc, 65_536));
        for (offset, value) in [(4_usize, 2_u8), (5, 1)] {
            let mut bad = first.clone();
            if let Some(byte) = bad.get_mut(offset) {
                *byte = value;
            }
            assert!(!whole_blocks(&bad, 65_536));
        }
        Ok(())
    }

    #[test]
    fn stream_whole_blocks_streams_valid_and_rejects_bad() -> TestResult {
        let first = encode_block(vec![vec![0xAB; 512]], 0)?;
        let first_len = u64::try_from(first.len())?;
        let second = encode_block(vec![b"beta".to_vec(), b"gamma".to_vec()], first_len)?;
        let mut both = first.clone();
        both.extend_from_slice(&second);
        let full_len = u64::try_from(both.len())?;
        let file = TempFile::write("valid", &both)?;

        let mut buffer = Vec::new();
        let mut pieces = Vec::new();
        let mut reader = io::BufReader::new(File::open(&file.0)?);
        assert!(stream_whole_blocks(
            &mut reader,
            0,
            65_536,
            &mut buffer,
            &mut |p| {
                pieces.push(p.to_vec());
                Ok(())
            }
        )?);
        assert_eq!(pieces, Vec::<Vec<u8>>::new());
        assert!(stream_whole_blocks(
            &mut reader,
            full_len,
            65_536,
            &mut buffer,
            &mut |p| {
                pieces.push(p.to_vec());
                Ok(())
            }
        )?);
        assert_eq!(pieces, vec![first.clone(), second]);
        // Grow-only buffer retained its high-water length after a smaller second block.
        assert_eq!(buffer.len(), first.len());

        let mut prefix = Vec::new();
        assert!(stream_whole_blocks(
            &mut File::open(&file.0)?,
            first_len,
            65_536,
            &mut buffer,
            &mut |p| {
                prefix.extend_from_slice(p);
                Ok(())
            }
        )?);
        assert_eq!(prefix, first);

        for (len, max_block) in [
            (first_len.saturating_sub(1), 65_536),
            (first_len + 5, 65_536),
            (full_len + 1, 65_536),
            (full_len, first.len().saturating_sub(1)),
        ] {
            assert!(!stream_whole_blocks(
                &mut File::open(&file.0)?,
                len,
                max_block,
                &mut buffer,
                &mut |_| Ok(())
            )?);
        }

        let mut damaged = both;
        if let Some(last) = damaged.last_mut() {
            *last ^= 0x01;
        }
        let corrupt = TempFile::write("corrupt", &damaged)?;
        assert!(!stream_whole_blocks(
            &mut File::open(&corrupt.0)?,
            full_len,
            65_536,
            &mut buffer,
            &mut |_| Ok(())
        )?);
        Ok(())
    }

    #[test]
    fn scan_valid_and_visit_valid_match_torn_tail_and_corruption_rules() -> TestResult {
        let first = encode_block(vec![b"r1".to_vec(), b"r2".to_vec()], 0)?;
        let second = encode_block(vec![b"r3".to_vec()], u64::try_from(first.len())?)?;
        let mut with_tail = first.clone();
        with_tail.extend_from_slice(&[0_u8; 64]);
        let valid = scan_valid(&with_tail, 65_536).map_err(|at| format!("unexpected err {at}"))?;
        assert_eq!(valid.bytes, first.len());
        assert_eq!(valid.records, 2);
        let mut visited = Vec::new();
        let ok = visit_valid(with_tail.get(..valid.bytes).unwrap_or(&[]), &mut |rec| {
            visited.push(rec.to_vec());
            Ok::<(), ()>(())
        })
        .map_err(|()| "visit error")?;
        assert!(ok);
        assert_eq!(visited, vec![b"r1".to_vec(), b"r2".to_vec()]);

        // Damaged first block before a later write is reported as corruption at offset 0.
        let mut middle_corrupt = first;
        if let Some(last) = middle_corrupt.last_mut() {
            *last ^= 0xFF;
        }
        middle_corrupt.extend_from_slice(&second);
        assert_eq!(scan_valid(&middle_corrupt, 65_536), Err(0));
        Ok(())
    }
}
