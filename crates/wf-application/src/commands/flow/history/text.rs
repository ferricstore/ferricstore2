//! The texts an event carries beside its fields.

use std::fmt;
use std::ops::Deref;
use std::sync::Arc;

/// A text an event says. One that many events of a Flow say may be shared
/// between them: then a copy costs nothing, and two that share are equal
/// without a look at their bytes.
///
/// ```
/// use wf_application::commands::flow::history::Text;
/// let text = Text::from(b"{}".to_vec());
/// assert_eq!(&*text, b"{}");
/// assert_eq!(text, text.clone());
/// ```
#[derive(Clone)]
pub enum Text {
    /// The event's own.
    Own(Vec<u8>),
    /// One of a Flow's.
    Shared(Arc<[u8]>),
}

impl Text {
    /// Whether both are one text in memory.
    ///
    /// ```
    /// use wf_application::commands::flow::history::Text;
    /// let shared = Text::Shared(b"{}".as_slice().into());
    /// assert!(shared.shares(&shared.clone()));
    /// assert!(!shared.shares(&Text::from(b"{}".to_vec())));
    /// ```
    #[must_use]
    pub fn shares(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Shared(one), Self::Shared(two)) => Arc::ptr_eq(one, two),
            _ => false,
        }
    }
}

impl Deref for Text {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match self {
            Self::Own(bytes) => bytes,
            Self::Shared(bytes) => bytes,
        }
    }
}

impl From<Vec<u8>> for Text {
    fn from(bytes: Vec<u8>) -> Self {
        Self::Own(bytes)
    }
}

impl PartialEq for Text {
    fn eq(&self, other: &Self) -> bool {
        self.shares(other) || **self == **other
    }
}

impl Eq for Text {}

impl fmt::Debug for Text {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "\"{}\"", self.escape_ascii())
    }
}
