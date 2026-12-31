//! A pack written again without some of its Flows (ADR-068, decision 16).

use super::index::{Entry, Index};
use super::write::{self, Summary};
use super::{PackError, Packed, Packer, Taken, flows as each_flow};

/// What a pack is without some of its Flows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rest {
    /// The pack of the others; `None` when there are none.
    pub packed: Option<Packed>,
    /// How many were left out.
    pub gone: u64,
}

/// The pack whose Flows are in `data`, `flows` of them, without those that are
/// `gone`. The others are as if they had been packed alone.
///
/// ```
/// use wf_archive::pack::{About, Flow, Packer, without};
///
/// let about = About {
///     flow_type: b"mail",
///     state: b"completed",
///     created_at_ms: 1_000,
///     finished_at_ms: 2_000,
///     version: 3,
/// };
/// let mut packer = Packer::new();
/// for id in [b"mail-1", b"mail-2"] {
///     packer.add(&Flow { partition: b"acme", id, about, body: b"its image" })?;
/// }
/// let packed = packer.finish()?;
///
/// let rest = without(&packed.data, 2, |flow| flow.id == b"mail-1")?;
/// assert_eq!(rest.gone, 1);
/// assert_eq!(rest.packed.map(|packed| packed.summary.flows), Some(1));
/// # Ok::<(), wf_archive::pack::PackError>(())
/// ```
///
/// # Errors
/// Bytes that are not what was written, and fewer or more than `flows`: an
/// object that lost its end reads well as far as it goes.
pub fn without(
    data: &[u8],
    flows: u64,
    mut gone: impl FnMut(&Taken) -> bool,
) -> Result<Rest, PackError> {
    let (mut others, mut left_out, mut added) = (Packer::new(), 0_u64, Ok(()));
    each_flow(data, |flow| {
        if gone(&flow) {
            left_out = left_out.saturating_add(1);
        } else if added.is_ok() {
            added = others.add(&flow.flow());
        }
    })?;
    added?;
    let left = others.flows();
    if write::long(left).saturating_add(left_out) != flows {
        return Err(PackError::Damaged);
    }
    let packed = (left > 0).then(|| others.finish()).transpose()?;
    Ok(Rest {
        packed,
        gone: left_out,
    })
}

/// The same of a pack whose Flows were deleted in the store and whose `index` is
/// still there: the object of the Flows is empty, and is not to be written.
///
/// ```
/// use wf_archive::pack::{Index, index_without};
///
/// assert_eq!(index_without(Index::default(), |_| true)?.packed, None);
/// # Ok::<(), wf_archive::pack::PackError>(())
/// ```
///
/// # Errors
/// More than an index has room for.
pub fn index_without(
    mut index: Index,
    mut gone: impl FnMut(&Entry) -> bool,
) -> Result<Rest, PackError> {
    let before = index.entries.len();
    index.entries.retain(|entry| !gone(entry));
    let gone = write::long(before.saturating_sub(index.entries.len()));
    if index.entries.is_empty() {
        return Ok(Rest { packed: None, gone });
    }
    let mut summary = Summary::default();
    for entry in &index.entries {
        summary.count(entry);
    }
    let packed = write::finished(Vec::new(), index, &summary)?;
    Ok(Rest {
        packed: Some(packed),
        gone,
    })
}
