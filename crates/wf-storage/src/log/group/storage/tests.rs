//! A write of several pieces goes out whole whatever the vectored write
//! does on the way: interrupted, it is tried again, as `write_all_at` does;
//! taking part of the pieces, the rest follow.

use std::io::{self, Cursor, ErrorKind, IoSlice, Seek, SeekFrom, Write};

use super::write_pieces_at;

/// A file that refuses its first vectored write as interrupted, then takes
/// at most `most` bytes a call.
struct Stuttering {
    inner: Cursor<Vec<u8>>,
    interrupt: bool,
    most: usize,
}

impl Write for Stuttering {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let most = bytes.len().min(self.most);
        self.inner.write(bytes.get(..most).unwrap_or(bytes))
    }

    fn write_vectored(&mut self, slices: &[IoSlice<'_>]) -> io::Result<usize> {
        if std::mem::take(&mut self.interrupt) {
            return Err(ErrorKind::Interrupted.into());
        }
        let first = slices.iter().find(|slice| !slice.is_empty());
        first.map_or(Ok(0), |slice| self.write(slice))
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Seek for Stuttering {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.inner.seek(position)
    }
}

#[test]
fn an_interrupted_vectored_write_is_tried_again() -> io::Result<()> {
    let mut file = Stuttering {
        inner: Cursor::new(vec![0; 2]),
        interrupt: true,
        most: usize::MAX,
    };
    write_pieces_at(&mut file, &[b"ab", b"", b"cd"], 2)?;
    assert_eq!(file.inner.get_ref().as_slice(), b"\0\0abcd");
    Ok(())
}

#[test]
fn a_vectored_write_taking_part_of_the_pieces_goes_on_with_the_rest() -> io::Result<()> {
    let mut file = Stuttering {
        inner: Cursor::new(Vec::new()),
        interrupt: false,
        most: 1,
    };
    write_pieces_at(&mut file, &[b"abc", b"de"], 0)?;
    assert_eq!(file.inner.get_ref().as_slice(), b"abcde");
    Ok(())
}
