//! Explicit opaque lease identity and lease-extension inputs.

use wf_types::version::{Fence, TimestampMillis};

use crate::value::small_bytes::{TokenBytes, WorkerBytes};
use crate::value::{DomainError, InputField};

/// Opaque bytes supplied by named claims or derived by the apply-selected phase.
/// Named Claim/Reclaim inputs remain explicitly supplied; tokens are never parsed.
#[derive(Clone, Eq, PartialEq)]
pub struct LeaseToken(TokenBytes);

impl std::fmt::Debug for LeaseToken {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("LeaseToken(<redacted>)")
    }
}

impl LeaseToken {
    /// Checks a nonempty binary token, including non-UTF-8 bytes.
    ///
    /// # Errors
    /// Returns the exact source empty-token rejection for an empty input.
    pub fn new(bytes: Vec<u8>) -> Result<Self, DomainError> {
        if bytes.is_empty() {
            Err(DomainError::EmptyValue(InputField::LeaseToken))
        } else {
            Ok(Self(TokenBytes::from_vec(bytes)))
        }
    }

    /// Checks a nonempty binary token borrowed from a slice, storing inline
    /// when short (`<= 78B`) and exact-size on the heap otherwise.
    ///
    /// # Errors
    /// Returns the exact source empty-token rejection for an empty input.
    pub fn from_slice(bytes: &[u8]) -> Result<Self, DomainError> {
        if bytes.is_empty() {
            Err(DomainError::EmptyValue(InputField::LeaseToken))
        } else {
            Ok(Self(TokenBytes::from_slice(bytes)))
        }
    }

    /// Borrows the opaque token bytes.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        self.0.as_slice()
    }
}

/// The exact current lease identity plus fencing generation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LeaseGuard {
    /// Caller-observed opaque lease token.
    pub token: LeaseToken,
    /// Caller-observed fencing generation.
    pub fence: Fence,
}

/// An immutable authoritative lease observation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Lease {
    /// Worker that owns this lease, stored inline up to 62 bytes.
    pub worker: WorkerBytes,
    /// Opaque supplied or apply-derived token, never interpreted as authority alone.
    pub token: LeaseToken,
    /// Durable expiration deadline, used to enable explicit reclaim.
    pub deadline: TimestampMillis,
}

/// Extension replaces the deadline with committed time plus duration.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExtendLease {
    /// Current ownership proof.
    pub guard: LeaseGuard,
    /// Positive lease duration in milliseconds.
    pub lease_ms: u64,
}
