//! A Flow's payload, result or error: its bytes in memory, or where the
//! node keeps them on disk once they are durable there (ADR-029). The
//! domain only carries the place; reading the bytes back and holding the
//! file are the node's.

/// Where a value's bytes are on disk: one record in a node's value file.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct OnDisk {
    /// Node-wide file id.
    pub file: u64,
    /// Where the record starts in the file.
    pub offset: u64,
    /// The length of the bytes.
    pub length: u32,
}

/// Which of a record's values: its payload, result or error.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ValueSlot {
    /// The payload.
    Payload,
    /// The successful result.
    Result,
    /// The error.
    Error,
}

impl ValueSlot {
    /// Every slot, in the order images write them.
    pub const ALL: [Self; 3] = [Self::Payload, Self::Result, Self::Error];
}

/// A payload, result or error.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FlowValue {
    /// The bytes, in memory.
    Bytes(Vec<u8>),
    /// Where the bytes are on disk. Boxed, so a value in memory, as nearly
    /// every one is, takes no more room than its bytes did.
    OnDisk(Box<OnDisk>),
}

impl FlowValue {
    /// The bytes, when they are in memory.
    #[must_use]
    pub fn bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Bytes(bytes) => Some(bytes),
            Self::OnDisk(_) => None,
        }
    }

    /// Where the bytes are, when they are on disk.
    #[must_use]
    pub fn on_disk(&self) -> Option<OnDisk> {
        match self {
            Self::Bytes(_) => None,
            Self::OnDisk(place) => Some(**place),
        }
    }

    /// The length of the bytes, wherever they are.
    #[must_use]
    pub fn len(&self) -> usize {
        match self {
            Self::Bytes(bytes) => bytes.len(),
            Self::OnDisk(place) => usize::try_from(place.length).unwrap_or(usize::MAX),
        }
    }

    /// Whether the value has no bytes.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl From<Vec<u8>> for FlowValue {
    fn from(bytes: Vec<u8>) -> Self {
        Self::Bytes(bytes)
    }
}

impl From<&[u8]> for FlowValue {
    fn from(bytes: &[u8]) -> Self {
        Self::Bytes(bytes.to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::{FlowValue, OnDisk};

    #[test]
    fn a_value_takes_no_more_room_than_its_bytes_did() {
        assert_eq!(size_of::<Option<FlowValue>>(), size_of::<Option<Vec<u8>>>());
    }

    #[test]
    fn a_value_on_disk_has_its_length_and_no_bytes() {
        let place = OnDisk {
            file: 3,
            offset: 40,
            length: 70_000,
        };
        let value = FlowValue::OnDisk(Box::new(place));
        assert_eq!(value.len(), 70_000);
        assert_eq!(value.bytes(), None);
        assert_eq!(value.on_disk(), Some(place));
        assert_eq!(FlowValue::from(vec![1, 2]).bytes(), Some(&[1, 2][..]));
    }
}
