//! Where packs of finished Flows are kept (ADR-068): an object store that
//! writes an object whole, reads a part of one and deletes one by its name.
//!
//! ```
//! use std::time::Duration;
//! use wf_ports::archive::{PackStore, Part, StoreError};
//!
//! /// The first bytes of an object, or nothing when it is not there.
//! fn begins(store: &dyn PackStore, name: &str) -> Result<Option<Vec<u8>>, StoreError> {
//!     let part = Part { name: name.to_owned(), range: Some(0..8) };
//!     match store.read(&[part], Duration::from_secs(10)).pop() {
//!         Some(Err(StoreError::Missing)) | None => Ok(None),
//!         Some(read) => read.map(Some),
//!     }
//! }
//! ```

use std::fmt;
use std::ops::Range;
use std::time::Duration;

/// Why an object was not written, read or deleted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoreError {
    /// There is no such object.
    Missing,
    /// It is in a storage class that must be thawed before it is read.
    Frozen,
    /// It ends before the part that was asked for.
    Short,
    /// Anything else, in words for the operator. A write may have been done.
    Failed(String),
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing => f.write_str("there is no such object"),
            Self::Frozen => f.write_str("the object is in a storage class that must be thawed"),
            Self::Short => f.write_str("the object is shorter than it was"),
            Self::Failed(why) => f.write_str(why),
        }
    }
}

impl std::error::Error for StoreError {}

/// What to read of an object.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Part {
    /// The object's name in the store.
    pub name: String,
    /// Which bytes; all of them when it is not said.
    pub range: Option<Range<u64>>,
}

/// An object store. Each call waits for its answer, so it is not for a thread
/// that serves requests.
pub trait PackStore: Send + Sync {
    /// Writes an object whole. When it returns, the store has it and compared
    /// its checksum.
    ///
    /// # Errors
    /// The store's. The object may be there all the same.
    fn put(&self, name: &str, bytes: Vec<u8>) -> Result<(), StoreError>;

    /// Reads several parts at once; the answers are in their order. A part that
    /// did not come within `limit` failed.
    fn read(&self, parts: &[Part], limit: Duration) -> Vec<Result<Vec<u8>, StoreError>>;

    /// Deletes an object. One that is not there is deleted.
    ///
    /// # Errors
    /// The store's. The object may be gone all the same.
    fn delete(&self, name: &str) -> Result<(), StoreError>;

    /// Ends the calls that wait and refuses every later one: the node that has
    /// the store stops. A store whose calls cannot wait long has nothing to end.
    ///
    /// ```
    /// # use wf_ports::archive::{PackStore, StoreError};
    /// fn stops(store: &dyn PackStore) {
    ///     store.close();
    ///     // Each answer is now that the store is closed.
    /// }
    /// ```
    fn close(&self) {}
}
