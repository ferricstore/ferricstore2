//! Safe inline byte buffer for short workflow fields (`workflow_type`,
//! `state`, `run_state`, `LeaseToken`): values up to 22 bytes live inline
//! without heap allocation or cross-thread frees; longer values spill to an
//! exact-size `Box<[u8]>`. Total size is 24 bytes (same as `Vec<u8>`, and
//! `Option<SmallBytes>` stays 24 bytes via enum niche optimization).

use std::fmt;
use std::ops::Deref;

/// Maximum inline payload length (1B discriminant + 1B len + 22B data = 24B).
const INLINE_CAP: usize = 22;

/// Compact owned bytes, inline up to 22 bytes with zero `unsafe`.
#[derive(Clone)]
pub(crate) enum SmallBytes {
    Inline { len: u8, buf: [u8; INLINE_CAP] },
    Heap(Box<[u8]>),
}

impl SmallBytes {
    /// Copies `bytes` inline when `<= 22` bytes, else allocates exact-size.
    #[inline]
    pub(crate) fn from_slice(bytes: &[u8]) -> Self {
        if let Some(len) = u8::try_from(bytes.len())
            .ok()
            .filter(|_| bytes.len() <= INLINE_CAP)
        {
            let mut buf = [0_u8; INLINE_CAP];
            if let Some(dst) = buf.get_mut(..bytes.len()) {
                dst.copy_from_slice(bytes);
            }
            Self::Inline { len, buf }
        } else {
            Self::Heap(bytes.to_vec().into_boxed_slice())
        }
    }

    /// Moves `bytes` without copying when longer than inline capacity; copies
    /// inline when short so short strings avoid keeping heap allocations alive.
    #[inline]
    pub(crate) fn from_vec(bytes: Vec<u8>) -> Self {
        if bytes.len() <= INLINE_CAP {
            Self::from_slice(&bytes)
        } else {
            Self::Heap(bytes.into_boxed_slice())
        }
    }

    /// Moves `bytes` directly without copying, preserving its buffer pointer
    /// for owner-moving restoration APIs when `len == capacity`.
    #[inline]
    pub(crate) fn from_vec_move(bytes: Vec<u8>) -> Self {
        Self::Heap(bytes.into_boxed_slice())
    }

    /// Replaces the contents with `bytes` in place without heap allocation when
    /// `bytes.len() <= 22`.
    #[inline]
    pub(crate) fn set_slice(&mut self, bytes: &[u8]) {
        *self = Self::from_slice(bytes);
    }

    /// Borrows the stored bytes.
    #[inline]
    pub(crate) fn as_slice(&self) -> &[u8] {
        match self {
            Self::Inline { len, buf } => buf.get(..usize::from(*len)).unwrap_or_default(),
            Self::Heap(boxed) => boxed,
        }
    }
}

impl Deref for SmallBytes {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl AsRef<[u8]> for SmallBytes {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl PartialEq for SmallBytes {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl Eq for SmallBytes {}

impl PartialEq<[u8]> for SmallBytes {
    #[inline]
    fn eq(&self, other: &[u8]) -> bool {
        self.as_slice() == other
    }
}

impl PartialEq<&[u8]> for SmallBytes {
    #[inline]
    fn eq(&self, other: &&[u8]) -> bool {
        self.as_slice() == *other
    }
}

impl<const N: usize> PartialEq<[u8; N]> for SmallBytes {
    #[inline]
    fn eq(&self, other: &[u8; N]) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl<const N: usize> PartialEq<&[u8; N]> for SmallBytes {
    #[inline]
    fn eq(&self, other: &&[u8; N]) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl PartialEq<Vec<u8>> for SmallBytes {
    #[inline]
    fn eq(&self, other: &Vec<u8>) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl PartialEq<SmallBytes> for Vec<u8> {
    #[inline]
    fn eq(&self, other: &SmallBytes) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl fmt::Debug for SmallBytes {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.as_slice().fmt(formatter)
    }
}

#[cfg(test)]
#[test]
fn small_bytes_and_option_stay_24_bytes() {
    assert_eq!(std::mem::size_of::<SmallBytes>(), 24);
    assert_eq!(std::mem::size_of::<Option<SmallBytes>>(), 24);
}
