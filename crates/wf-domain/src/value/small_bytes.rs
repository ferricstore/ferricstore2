//! Safe inline byte buffers for short workflow fields (`workflow_type`,
//! `state`, `run_state`, `Lease.worker` at 22B inline = 24B total;
//! `LeaseToken` at 30B inline = 32B total): short values live inline without
//! heap allocation or cross-thread frees; longer values spill to an exact-size
//! `Box<[u8]>`. `Option<InlineBytes<N>>` keeps the same size via enum niche
//! optimization.

use std::fmt;
use std::ops::Deref;

#[derive(Clone)]
enum InlineRepr<const CAP: usize> {
    Inline { len: u8, buf: [u8; CAP] },
    Heap(Box<[u8]>),
}

/// Compact owned bytes, inline up to `CAP` bytes with zero `unsafe`.
#[derive(Clone)]
pub struct InlineBytes<const CAP: usize>(InlineRepr<CAP>);

/// 24-byte inline buffer (up to 22 bytes inline) for workflow type/state/worker
/// names.
pub type SmallBytes = InlineBytes<22>;

/// 32-byte inline buffer (up to 30 bytes inline) for opaque lease tokens
/// (`<worker>:<timestamp_ms>:<fence>`, typically 24–28 bytes).
pub(crate) type TokenBytes = InlineBytes<30>;

impl<const CAP: usize> InlineBytes<CAP> {
    /// Copies `bytes` inline when `<= CAP` bytes, else allocates exact-size.
    #[must_use]
    #[inline]
    pub fn from_slice(bytes: &[u8]) -> Self {
        if let Some(len) = u8::try_from(bytes.len())
            .ok()
            .filter(|_| bytes.len() <= CAP)
        {
            let mut buf = [0_u8; CAP];
            if let Some(dst) = buf.get_mut(..bytes.len()) {
                dst.copy_from_slice(bytes);
            }
            Self(InlineRepr::Inline { len, buf })
        } else {
            Self(InlineRepr::Heap(bytes.to_vec().into_boxed_slice()))
        }
    }

    /// Moves `bytes` without copying when longer than inline capacity; copies
    /// inline when short so short strings avoid keeping heap allocations alive.
    #[must_use]
    #[inline]
    pub fn from_vec(bytes: Vec<u8>) -> Self {
        if bytes.len() <= CAP {
            Self::from_slice(&bytes)
        } else {
            Self(InlineRepr::Heap(bytes.into_boxed_slice()))
        }
    }

    /// Moves `bytes` directly without copying, preserving its buffer pointer
    /// for owner-moving restoration APIs when `len == capacity`.
    #[inline]
    pub(crate) fn from_vec_move(bytes: Vec<u8>) -> Self {
        Self(InlineRepr::Heap(bytes.into_boxed_slice()))
    }

    /// Replaces the contents with `bytes` in place without heap allocation when
    /// `bytes.len() <= CAP`.
    #[inline]
    pub(crate) fn set_slice(&mut self, bytes: &[u8]) {
        *self = Self::from_slice(bytes);
    }

    /// Borrows the stored bytes.
    #[must_use]
    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        match &self.0 {
            InlineRepr::Inline { len, buf } => buf.get(..usize::from(*len)).unwrap_or_default(),
            InlineRepr::Heap(boxed) => boxed,
        }
    }
}

impl<const CAP: usize> From<Vec<u8>> for InlineBytes<CAP> {
    #[inline]
    fn from(bytes: Vec<u8>) -> Self {
        Self::from_vec(bytes)
    }
}

impl<const CAP: usize> From<&[u8]> for InlineBytes<CAP> {
    #[inline]
    fn from(bytes: &[u8]) -> Self {
        Self::from_slice(bytes)
    }
}

impl<const CAP: usize, const N: usize> From<&[u8; N]> for InlineBytes<CAP> {
    #[inline]
    fn from(bytes: &[u8; N]) -> Self {
        Self::from_slice(bytes.as_slice())
    }
}

impl<const CAP: usize> Deref for InlineBytes<CAP> {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl<const CAP: usize> AsRef<[u8]> for InlineBytes<CAP> {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl<const CAP: usize> PartialEq for InlineBytes<CAP> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl<const CAP: usize> Eq for InlineBytes<CAP> {}

impl<const CAP: usize> PartialEq<[u8]> for InlineBytes<CAP> {
    #[inline]
    fn eq(&self, other: &[u8]) -> bool {
        self.as_slice() == other
    }
}

impl<const CAP: usize> PartialEq<&[u8]> for InlineBytes<CAP> {
    #[inline]
    fn eq(&self, other: &&[u8]) -> bool {
        self.as_slice() == *other
    }
}

impl<const CAP: usize, const N: usize> PartialEq<[u8; N]> for InlineBytes<CAP> {
    #[inline]
    fn eq(&self, other: &[u8; N]) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl<const CAP: usize, const N: usize> PartialEq<&[u8; N]> for InlineBytes<CAP> {
    #[inline]
    fn eq(&self, other: &&[u8; N]) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl<const CAP: usize> PartialEq<Vec<u8>> for InlineBytes<CAP> {
    #[inline]
    fn eq(&self, other: &Vec<u8>) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl<const CAP: usize> PartialEq<InlineBytes<CAP>> for Vec<u8> {
    #[inline]
    fn eq(&self, other: &InlineBytes<CAP>) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl<const CAP: usize> fmt::Debug for InlineBytes<CAP> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.as_slice().fmt(formatter)
    }
}

#[cfg(test)]
#[test]
fn inline_bytes_sizes_and_boundaries() {
    assert_eq!(std::mem::size_of::<SmallBytes>(), 24);
    assert_eq!(std::mem::size_of::<Option<SmallBytes>>(), 24);
    assert_eq!(std::mem::size_of::<TokenBytes>(), 32);
    assert_eq!(std::mem::size_of::<Option<TokenBytes>>(), 32);
    assert_eq!(std::mem::size_of::<crate::lease::LeaseToken>(), 32);
    assert_eq!(std::mem::size_of::<Option<crate::lease::LeaseToken>>(), 32);
    assert_eq!(std::mem::size_of::<crate::lease::Lease>(), 64);
    assert_eq!(std::mem::size_of::<Option<crate::lease::Lease>>(), 64);
    let worker = b"worker-15";
    assert!(matches!(
        SmallBytes::from_slice(worker).0,
        InlineRepr::Inline { len: 9, .. }
    ));
    let token = b"worker-15:1765320000000:1";
    assert_eq!(token.len(), 25);
    assert!(matches!(
        TokenBytes::from_slice(token).0,
        InlineRepr::Inline { len: 25, .. }
    ));
    let exact = [b'x'; 30];
    assert!(matches!(
        TokenBytes::from_slice(&exact).0,
        InlineRepr::Inline { len: 30, .. }
    ));
    assert_eq!(TokenBytes::from_slice(&exact).as_slice(), &exact);
    let spill = [b'y'; 31];
    assert!(matches!(
        TokenBytes::from_slice(&spill).0,
        InlineRepr::Heap(_)
    ));
    assert_eq!(TokenBytes::from_slice(&spill).as_slice(), &spill);
}
