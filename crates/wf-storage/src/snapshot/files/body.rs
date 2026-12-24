//! Reading a snapshot's body in pieces (ADR-054).

use std::fs::File;
use std::io::{self, ErrorKind, Read, Seek, SeekFrom};
use std::path::Path;

use sha2::{Digest, Sha256};

use super::{
    DIGEST_BYTES, DIGEST_BYTES_U64, HEADER_BYTES, HEADER_BYTES_U64, MAGIC, PIECE, SnapshotError,
    unavailable,
};

/// A snapshot's body, its checksum verified, to read from its start to its
/// end.
#[derive(Debug)]
pub struct Body {
    file: File,
    left: u64,
}

fn read_exact_or_corrupt(file: &mut File, buf: &mut [u8], id: u64) -> Result<(), SnapshotError> {
    match file.read_exact(buf) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == ErrorKind::UnexpectedEof => {
            Err(SnapshotError::Corrupt { id })
        }
        Err(_) => Err(SnapshotError::Unavailable),
    }
}

/// The length of the body after `header`, of a file of `file_len` bytes.
fn body_length(header: &[u8; HEADER_BYTES], id: u64, file_len: u64) -> Option<u64> {
    let (magic, rest) = header.split_first_chunk::<8>()?;
    let (named, length) = rest.split_first_chunk::<8>()?;
    let length = u64::from_be_bytes(<[u8; 8]>::try_from(length).ok()?);
    let expected = HEADER_BYTES_U64
        .checked_add(length)?
        .checked_add(DIGEST_BYTES_U64)?;
    let valid = magic == MAGIC && u64::from_be_bytes(*named) == id && expected == file_len;
    valid.then_some(length)
}

impl Body {
    /// The body of snapshot `id` at `path`, once every byte of its file was
    /// read and its checksum holds.
    pub(super) fn verified(path: &Path, id: u64) -> Result<Self, SnapshotError> {
        let mut file = File::open(path).map_err(unavailable)?;
        let file_len = file.metadata().map_err(unavailable)?.len();
        let mut header = [0_u8; HEADER_BYTES];
        read_exact_or_corrupt(&mut file, &mut header, id)?;
        let length = body_length(&header, id, file_len).ok_or(SnapshotError::Corrupt { id })?;
        let mut hasher = Sha256::new();
        hasher.update(header);
        let mut body = Self { file, left: length };
        let mut piece = vec![0_u8; PIECE];
        while body.left > 0 {
            let most = body.at_most(PIECE);
            let into = piece.get_mut(..most).ok_or(SnapshotError::Unavailable)?;
            read_exact_or_corrupt(&mut body.file, into, id)?;
            hasher.update(&*into);
            body.took(most);
        }
        let mut digest = [0_u8; DIGEST_BYTES];
        read_exact_or_corrupt(&mut body.file, &mut digest, id)?;
        if hasher.finalize().as_slice() != digest.as_slice() {
            return Err(SnapshotError::Corrupt { id });
        }
        body.file
            .seek(SeekFrom::Start(HEADER_BYTES_U64))
            .map_err(unavailable)?;
        body.left = length;
        Ok(body)
    }

    /// `wanted` bytes, or what the body has left.
    fn at_most(&self, wanted: usize) -> usize {
        usize::try_from(self.left).map_or(wanted, |left| left.min(wanted))
    }

    fn took(&mut self, bytes: usize) {
        let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
        self.left = self.left.saturating_sub(bytes);
    }
}

impl Read for Body {
    fn read(&mut self, into: &mut [u8]) -> io::Result<usize> {
        let most = self.at_most(into.len());
        let read = self.file.read(into.get_mut(..most).unwrap_or_default())?;
        if read == 0 && most > 0 {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        self.took(read);
        Ok(read)
    }
}
