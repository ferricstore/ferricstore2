//! Safe inline byte buffers for workflow fields (`workflow_type`, `state`,
//! `run_state` at 22B inline = 24B; `Lease.worker` at 62B inline = 64B;
//! `LeaseToken` at 78B inline = 80B): typical worker ids (up to 62B, incl.
//! UUID-prefixed SDK workers) and `<worker>:<ts>:<fence>` lease tokens (up to
//! 78B) live inline inside `Lease` (boxed behind `Option<Box<Lease>>` per
//! ADR-025 so queued Flows pay 8B instead of 152B), avoiding nested
//! `String`/`Vec` heap allocations on Claim and Complete; longer values spill
//! to an exact-size `Box<[u8]>`. `Option<InlineBytes<N>>` keeps the same size
//! via enum niche optimization.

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

/// 24-byte inline buffer (up to 22 bytes inline) for workflow type/state names.
pub type SmallBytes = InlineBytes<22>;

/// 64-byte inline buffer (up to 62 bytes inline) for `Lease.worker`, fitting
/// UUID-prefixed worker names (`~55B`) inline without heap allocation.
pub type WorkerBytes = InlineBytes<62>;

/// 80-byte inline buffer (up to 78 bytes inline) for `LeaseToken`, fitting
/// `<worker>:<timestamp_ms>:<fence>` tokens (`~71B`) inline without heap
/// allocation.
pub(crate) type TokenBytes = InlineBytes<78>;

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
fn inline_bytes_sizes_and_sdk_worker_token_boundaries() {
    assert_eq!(std::mem::size_of::<SmallBytes>(), 24);
    assert_eq!(std::mem::size_of::<Option<SmallBytes>>(), 24);
    assert_eq!(std::mem::size_of::<WorkerBytes>(), 64);
    assert_eq!(std::mem::size_of::<Option<WorkerBytes>>(), 64);
    assert_eq!(std::mem::size_of::<crate::lease::LeaseToken>(), 80);
    assert_eq!(std::mem::size_of::<Option<crate::lease::LeaseToken>>(), 80);
    assert_eq!(std::mem::size_of::<crate::lease::Lease>(), 152);
    assert_eq!(std::mem::size_of::<Option<crate::lease::Lease>>(), 152);
    let worker = b"py-sdk-bench-0123456789abcdef0123456789abcdef:worker:15";
    assert_eq!(worker.len(), 55);
    assert!(matches!(
        WorkerBytes::from_slice(worker).0,
        InlineRepr::Inline { len: 55, .. }
    ));
    let token = b"py-sdk-bench-0123456789abcdef0123456789abcdef:worker:15:1765320000000:1";
    assert_eq!(token.len(), 71);
    assert!(matches!(
        TokenBytes::from_slice(token).0,
        InlineRepr::Inline { len: 71, .. }
    ));
    let spill_worker = [b'w'; 63];
    assert!(matches!(
        WorkerBytes::from_slice(&spill_worker).0,
        InlineRepr::Heap(_)
    ));
    let spill_token = [b't'; 79];
    assert!(matches!(
        TokenBytes::from_slice(&spill_token).0,
        InlineRepr::Heap(_)
    ));
}
