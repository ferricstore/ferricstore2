//! A record's payload, result and error in an image (ADR-029): absent
//! (`0`), the bytes (`1`), where they are on disk (`3`, a snapshot only),
//! or the value the Flow has (`4`, a logged after-image only). `2` is a
//! payload logged once beside its after-images (perf note P1,
//! [`super::SHARED_PAYLOAD`]), put back before decoding.

use std::borrow::Cow;
use std::cell::OnceCell;

use wf_application::commands::flow::history::LastLists;
use wf_application::commands::flow::record::FlowMeta;
use wf_application::commands::queue::Partition;
use wf_domain::workflow::{FlowValue, OnDisk, ValueSlot, WorkflowRecord};
use wf_storage::cold::Location;

use super::super::command::{Malformed, Reader, bin};
use super::Kept;

/// The mark of a value on disk, with its file, offset and length.
const ON_DISK: u8 = 3;
/// The mark of the value the Flow has: a member applying the after-image
/// has it from the change that set it, earlier in the log. Every release
/// since 0.2.0 reads it.
const THE_FLOWS: u8 = 4;

/// A Flow as this member has it.
pub(crate) enum Found<'a> {
    /// In memory.
    Held(&'a WorkflowRecord, Option<&'a FlowMeta>),
    /// Read from its cold image.
    Loaded(Box<(WorkflowRecord, Option<Box<FlowMeta>>)>),
}

impl Found<'_> {
    pub(crate) fn record(&self) -> &WorkflowRecord {
        match self {
            Self::Held(record, _) => record,
            Self::Loaded(flow) => &flow.0,
        }
    }

    /// Its version and its fields, or those of a Flow without any.
    pub(super) fn fields(&self) -> (u64, Cow<'_, FlowMeta>) {
        let meta = match self {
            Self::Held(_, meta) => *meta,
            Self::Loaded(flow) => flow.1.as_deref(),
        };
        (
            self.record().version(),
            meta.map_or_else(Cow::default, Cow::Borrowed),
        )
    }
}

/// How the Flow under a partition and id is found.
type Find<'a> = dyn Fn((&Partition, &[u8])) -> Option<Found<'a>> + 'a;

/// The Flow a logged change left from, looked for once and only when the
/// change names something it left as it was.
pub(crate) struct Current<'a> {
    find: &'a Find<'a>,
    found: OnceCell<Option<Found<'a>>>,
    /// The lists the shard made last.
    lists: &'a LastLists,
}

impl<'a> Current<'a> {
    pub(crate) const fn new(find: &'a Find<'a>, lists: &'a LastLists) -> Self {
        Self {
            find,
            found: OnceCell::new(),
            lists,
        }
    }

    pub(super) fn found(&self, key: (&Partition, &[u8])) -> Option<&Found<'a>> {
        self.found.get_or_init(|| (self.find)(key)).as_ref()
    }

    pub(super) const fn lists(&self) -> &LastLists {
        self.lists
    }
}

/// Appends one value: a value on disk as a snapshot names it, as an
/// after-image names it, or its bytes read back for an image that holds
/// the whole Flow; `None` when those cannot be read.
#[inline]
pub(super) fn encode(
    out: &mut Vec<u8>,
    (slot, value): (ValueSlot, Option<&FlowValue>),
    kept: Kept<'_>,
) -> Option<()> {
    match (value, kept) {
        (None, _) => out.push(0),
        (Some(value), Kept::Unlogged(_, Some(since))) if since.had(slot, value) => {
            out.push(THE_FLOWS);
        }
        (Some(FlowValue::Bytes(bytes)), _) => {
            let [l0, l1, l2, l3] = u32::try_from(bytes.len()).ok()?.to_be_bytes();
            out.extend_from_slice(&[1, l0, l1, l2, l3]);
            out.extend_from_slice(bytes);
        }
        (Some(FlowValue::OnDisk(place)), Kept::Resident) => {
            let [f0, f1, f2, f3, f4, f5, f6, f7] = place.file.to_be_bytes();
            let [o0, o1, o2, o3, o4, o5, o6, o7] = place.offset.to_be_bytes();
            let [l0, l1, l2, l3] = place.length.to_be_bytes();
            out.extend_from_slice(&[
                ON_DISK, f0, f1, f2, f3, f4, f5, f6, f7, o0, o1, o2, o3, o4, o5, o6, o7, l0, l1,
                l2, l3,
            ]);
        }
        (Some(FlowValue::OnDisk(_)), Kept::Unlogged(..)) => out.push(THE_FLOWS),
        (Some(FlowValue::OnDisk(place)), Kept::All(store)) => {
            let bytes = store
                .read(Location {
                    file: place.file,
                    offset: place.offset,
                    length: place.length,
                })
                .ok()?;
            out.push(1);
            bin(out, &bytes)?;
        }
    }
    Some(())
}

/// Validates one value slot without allocating; returns the byte length when
/// present (matching `FlowValue::len`). `THE_FLOWS` is rejected because full
/// snapshot images decode with `current = None`.
#[inline]
pub(super) fn validate(reader: &mut Reader<'_>) -> Result<Option<usize>, Malformed> {
    match reader.u8()? {
        0 => Ok(None),
        1 => Ok(Some(reader.bin()?.len())),
        ON_DISK => {
            reader.take(16)?;
            let length = u32::from_be_bytes(reader.array()?);
            Ok(Some(usize::try_from(length).unwrap_or(usize::MAX)))
        }
        _ => Err(Malformed),
    }
}

/// Reads one value of the Flow under `key`; one an after-image names takes
/// the Flow's own from `current`, and fails without it.
pub(super) fn decode(
    reader: &mut Reader<'_>,
    (key, slot): ((&Partition, &[u8]), ValueSlot),
    current: Option<&Current<'_>>,
) -> Result<Option<FlowValue>, Malformed> {
    Ok(match reader.u8()? {
        0 => None,
        1 => Some(FlowValue::Bytes(reader.bin()?.to_vec())),
        ON_DISK => Some(FlowValue::OnDisk(Box::new(OnDisk {
            file: reader.u64()?,
            offset: reader.u64()?,
            length: u32::from_be_bytes(reader.array()?),
        }))),
        THE_FLOWS => {
            let found = current.and_then(|current| current.found(key));
            let value = found.and_then(|flow| flow.record().value(slot).cloned());
            Some(value.ok_or(Malformed)?)
        }
        _ => return Err(Malformed),
    })
}
