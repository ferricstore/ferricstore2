//! A Flow's payload, result or error: its bytes in memory, or where the
//! node keeps them on disk once they are durable there (ADR-029). The
//! domain only carries the place; reading the bytes back and holding the
//! file are the node's.

use super::WorkflowRecord;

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

/// The record's values by slot. They live here, with the value type, so the
/// record's own file stays within its size limit; this module is a child of
/// the record's, which is what lets it reach the private fields.
impl WorkflowRecord {
    /// Borrows the optional successful result.
    #[must_use]
    pub const fn result(&self) -> Option<&FlowValue> {
        self.result.as_ref()
    }
    /// Borrows the optional error.
    #[must_use]
    pub fn error(&self) -> Option<&FlowValue> {
        self.error.as_deref()
    }
    /// Borrows the value in `slot`.
    #[must_use]
    pub fn value(&self, slot: ValueSlot) -> Option<&FlowValue> {
        match slot {
            ValueSlot::Payload => self.payload.as_ref(),
            ValueSlot::Result => self.result.as_ref(),
            ValueSlot::Error => self.error.as_deref(),
        }
    }
    /// Replaces the error with `new`, returning the one it held. The one
    /// way the error changes, so the reducers need not know how it is
    /// stored.
    pub(super) fn replace_error(&mut self, new: Option<FlowValue>) -> Option<FlowValue> {
        std::mem::replace(&mut self.error, new.map(Box::new)).map(|old| *old)
    }
    /// Names where the value in `slot` is on disk instead of holding its
    /// bytes, when `same` accepts the bytes it holds (ADR-029): the value
    /// stays what it was, only its bytes move. Returns whether it moved.
    pub fn put_on_disk(
        &mut self,
        slot: ValueSlot,
        place: OnDisk,
        same: impl FnOnce(&[u8]) -> bool,
    ) -> bool {
        let Some(value) = (match slot {
            ValueSlot::Payload => self.payload.as_mut(),
            ValueSlot::Result => self.result.as_mut(),
            ValueSlot::Error => self.error.as_deref_mut(),
        }) else {
            return false;
        };
        let FlowValue::Bytes(bytes) = &*value else {
            return false;
        };
        if usize::try_from(place.length).is_ok_and(|length| length == bytes.len()) && same(bytes) {
            *value = FlowValue::OnDisk(Box::new(place));
            true
        } else {
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use wf_types::identity::RecordId;
    use wf_types::version::{Fence, TimestampMillis};

    use super::{FlowValue, OnDisk, ValueSlot};
    use crate::history::EventKind;
    use crate::lease::{Lease, LeaseToken};
    use crate::workflow::WorkflowRecord;
    use crate::workflow::admission::AdmissionLimits;
    use crate::workflow::restoration::{WorkflowRecordData, restore_record};

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    /// A leased running record holding `values` as payload, result and error.
    fn leased(values: [Option<&[u8]>; 3]) -> Result<WorkflowRecord, Box<dyn std::error::Error>> {
        let [payload, result, error] = values.map(|bytes| bytes.map(FlowValue::from));
        Ok(restore_record(
            WorkflowRecordData {
                id: RecordId::new(b"values".to_vec())?,
                workflow_type: b"jobs".to_vec(),
                state: b"running".to_vec(),
                version: 6,
                fence: Fence::new(3),
                attempts: 2,
                created_at: TimestampMillis::new(10),
                updated_at: TimestampMillis::new(20),
                next_run_at: Some(TimestampMillis::new(500)),
                run_state: Some(b"work".to_vec()),
                lease: Some(Lease {
                    worker: b"worker-a".to_vec().into(),
                    token: LeaseToken::new(b"token-a".to_vec())?,
                    deadline: TimestampMillis::new(500),
                }),
                payload,
                result,
                error,
                latest_kind: EventKind::Claimed,
                latest_version: 6,
                latest_fence: Fence::new(3),
            },
            AdmissionLimits::default(),
        )?)
    }

    fn place(length: usize) -> Result<OnDisk, Box<dyn std::error::Error>> {
        Ok(OnDisk {
            file: 7,
            offset: 64,
            length: u32::try_from(length)?,
        })
    }

    #[test]
    fn a_value_takes_no_more_room_than_its_bytes_did() {
        assert_eq!(size_of::<Option<FlowValue>>(), size_of::<Option<Vec<u8>>>());
    }

    /// A leased Flow is a small share of those in memory, and few carry an
    /// error, so both are out of line (ADR-025): the record is 232 bytes,
    /// not 392. The result stays inline: a Flow that completes with one
    /// would pay an allocation for it.
    #[test]
    fn a_record_in_memory_keeps_its_lease_and_error_out_of_line() {
        assert_eq!(size_of::<Option<Box<Lease>>>(), 8);
        assert_eq!(size_of::<Option<Box<FlowValue>>>(), 8);
        assert!(
            size_of::<WorkflowRecord>() <= 232,
            "{}",
            size_of::<WorkflowRecord>()
        );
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

    #[test]
    fn replace_error_swaps_the_error_and_hands_back_the_old_one() -> TestResult {
        let mut record = leased([Some(b"in"), Some(b"out"), Some(b"first")])?;
        let second = FlowValue::from(b"second".to_vec());
        assert_eq!(
            record.replace_error(Some(second.clone())),
            Some(FlowValue::from(b"first".to_vec()))
        );
        assert_eq!(record.error(), Some(&second));
        assert_eq!(record.payload(), Some(&FlowValue::from(b"in".to_vec())));
        assert_eq!(record.result(), Some(&FlowValue::from(b"out".to_vec())));
        // An error already on disk comes back as it is, and none clears it.
        assert!(record.put_on_disk(ValueSlot::Error, place(6)?, |_| true));
        let on_disk = FlowValue::OnDisk(Box::new(place(6)?));
        assert_eq!(record.replace_error(None), Some(on_disk));
        assert_eq!(record.error(), None);
        assert_eq!(record.replace_error(None), None);
        assert_eq!(record.value(ValueSlot::Error), None);
        Ok(())
    }

    /// `record` is `whole` with only `slot` moved to `place`.
    fn assert_only_moved(
        record: &WorkflowRecord,
        whole: &WorkflowRecord,
        slot: ValueSlot,
        place: OnDisk,
    ) {
        for other in ValueSlot::ALL {
            let expected = (other == slot)
                .then(|| FlowValue::OnDisk(Box::new(place)))
                .or_else(|| whole.value(other).cloned());
            assert_eq!(record.value(other).cloned(), expected, "{slot:?} {other:?}");
        }
        assert_eq!(record.lease(), whole.lease());
        assert_eq!(record.version(), whole.version());
    }

    /// Each slot goes to disk only when its bytes are the length the place
    /// names and `same` accepts them; nothing else about the record moves.
    #[test]
    fn put_on_disk_moves_each_slot_only_when_length_and_bytes_match() -> TestResult {
        let values: [&[u8]; 3] = [b"payload-bytes", b"the-result", b"an-error!"];
        for (slot, bytes) in ValueSlot::ALL.into_iter().zip(values) {
            let whole = leased(values.map(Some))?;
            let (mut record, mut seen) = (whole.clone(), None);
            let moved = record.put_on_disk(slot, place(bytes.len())?, |held| {
                seen = Some(held.to_vec());
                true
            });
            assert!(moved, "{slot:?}");
            assert_eq!(seen.as_deref(), Some(bytes), "{slot:?}");
            assert_only_moved(&record, &whole, slot, place(bytes.len())?);
            // Already on disk: nothing to move.
            let on_disk = record.clone();
            assert!(!record.put_on_disk(slot, place(bytes.len())?, |_| true));
            assert_eq!(record, on_disk);
            // A wrong length or bytes that differ leave the value alone.
            let mut refused = whole.clone();
            assert!(!refused.put_on_disk(slot, place(bytes.len() + 1)?, |_| true));
            assert!(!refused.put_on_disk(slot, place(bytes.len())?, |_| false));
            assert_eq!(refused, whole);
        }
        Ok(())
    }

    #[test]
    fn put_on_disk_on_an_empty_slot_changes_nothing() -> TestResult {
        for (index, slot) in ValueSlot::ALL.into_iter().enumerate() {
            let mut values: [Option<&[u8]>; 3] = [Some(b"a"), Some(b"b"), Some(b"c")];
            if let Some(empty) = values.get_mut(index) {
                *empty = None;
            }
            let mut record = leased(values)?;
            let before = record.clone();
            assert!(!record.put_on_disk(slot, place(1)?, |_| true), "{slot:?}");
            assert_eq!(record, before);
            assert_eq!(record.value(slot), None);
        }
        Ok(())
    }

    /// A clone is deep: it keeps the lease, result and error, and a clone
    /// without the payload drops only the payload (rollback in a batch
    /// relies on it).
    #[test]
    fn a_clone_keeps_lease_result_and_error_and_a_clone_without_payload_drops_only_the_payload()
    -> TestResult {
        let record = leased([Some(b"in"), Some(b"out"), Some(b"err")])?;
        assert_eq!(record.clone(), record);
        let bare = record.clone_without_payload();
        assert_eq!(bare.payload(), None);
        assert_eq!(bare.lease(), record.lease());
        assert_eq!(bare.result(), record.result());
        assert_eq!(bare.error(), record.error());
        assert_eq!(bare.fence(), record.fence());
        assert_eq!(bare.run_state(), record.run_state());
        assert_ne!(bare, record);

        let mut copy = record.clone();
        let Some(lease) = copy.lease.as_mut() else {
            return Err("the clone lost its lease".into());
        };
        lease.deadline = TimestampMillis::new(999);
        assert_eq!(copy.lease_deadline(), TimestampMillis::new(999));
        assert_eq!(record.lease_deadline(), TimestampMillis::new(500));
        assert_eq!(record.lease().map(|lease| lease.deadline.get()), Some(500));
        Ok(())
    }
}
