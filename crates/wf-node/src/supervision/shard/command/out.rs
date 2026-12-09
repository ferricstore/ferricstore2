//! Where a logged change's record goes: its bytes, or only their count,
//! so a record is counted, then written into a buffer of its exact size
//! (ADR-032). A binary is a `u32` length and bytes, an option a `0`/`1`
//! byte then the value; integers are big-endian.

/// Where a record goes.
pub(in super::super) trait Out {
    /// Adds `bytes`.
    fn put(&mut self, bytes: &[u8]);

    /// Adds one byte.
    fn byte(&mut self, byte: u8) {
        self.put(&[byte]);
    }
}

impl Out for Vec<u8> {
    #[inline]
    fn put(&mut self, bytes: &[u8]) {
        self.extend_from_slice(bytes);
    }

    #[inline]
    fn byte(&mut self, byte: u8) {
        self.push(byte);
    }
}

/// Counts the bytes a record takes.
pub(in super::super) struct Count(pub(in super::super) usize);

impl Out for Count {
    fn put(&mut self, bytes: &[u8]) {
        self.0 = self.0.saturating_add(bytes.len());
    }
}

#[inline]
pub(in super::super) fn bin(out: &mut impl Out, bytes: &[u8]) -> Option<()> {
    out.put(&u32::try_from(bytes.len()).ok()?.to_be_bytes());
    out.put(bytes);
    Some(())
}

#[inline]
pub(in super::super) fn optional_bin(out: &mut impl Out, bytes: Option<&[u8]>) -> Option<()> {
    match bytes {
        None => out.byte(0),
        Some(bytes) => {
            out.byte(1);
            bin(out, bytes)?;
        }
    }
    Some(())
}

#[inline]
pub(in super::super) fn optional_u64(out: &mut impl Out, value: Option<u64>) {
    match value {
        None => out.byte(0),
        Some(value) => {
            out.byte(1);
            out.put(&value.to_be_bytes());
        }
    }
}
