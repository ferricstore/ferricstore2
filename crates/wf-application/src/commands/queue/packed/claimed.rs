//! Packed claimed-Flow reply slab.

use super::super::ClaimedFlow;
use crate::commands::flow::Term;

use super::ByteSpan;

/// One claimed Flow inside a [`PackedClaimedFlows`] reply.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PackedClaimedItem {
    /// Flow id span inside `PackedClaimedFlows::data`.
    pub id: ByteSpan,
    /// Partition name span.
    pub partition: ByteSpan,
    /// Lease token span.
    pub lease_token: ByteSpan,
    /// Fencing token to present on completion.
    pub fence: u64,
    /// Logical state the Flow was claimed from.
    pub run_state: ByteSpan,
    /// Its claim priority. No reply carries it.
    pub priority: u8,
    /// Whether it was taken from a worker whose lease ended. No reply carries
    /// it.
    pub reclaimed: bool,
    /// Its attributes as an encoded map, when the claim asked for records;
    /// an empty span otherwise.
    pub attributes: ByteSpan,
}

/// Claimed Flows packed into a single contiguous byte buffer so replying drops
/// one buffer instead of `4 * N` per-Flow `Vec<u8>`s across threads.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PackedClaimedFlows {
    /// Backing slab for all claimed Flow fields.
    pub data: Vec<u8>,
    /// Claimed Flow descriptors, in reply order.
    pub items: Vec<PackedClaimedItem>,
}

fn append_bytes(data: &mut Vec<u8>, bytes: &[u8]) -> Option<ByteSpan> {
    let start = u32::try_from(data.len()).ok()?;
    let len = u32::try_from(bytes.len()).ok()?;
    let _end = start.checked_add(len)?;
    data.extend_from_slice(bytes);
    Some(ByteSpan::new(start, len))
}

impl PackedClaimedFlows {
    /// An empty packed claim reply.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            data: Vec::new(),
            items: Vec::new(),
        }
    }

    /// An empty packed claim reply pre-sized for `items` Flows and `bytes` of
    /// field data.
    #[must_use]
    pub fn with_capacity(items: usize, bytes: usize) -> Self {
        Self {
            data: Vec::with_capacity(bytes),
            items: Vec::with_capacity(items),
        }
    }

    /// Number of claimed Flows.
    #[must_use]
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// Whether no Flows were claimed.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// Appends one claimed Flow into the slab; returns `None` if the slab
    /// would exceed `u32::MAX` bytes.
    pub fn push(
        &mut self,
        id: &[u8],
        partition: &[u8],
        lease_token: &[u8],
        fence: u64,
        (run_state, priority, reclaimed): (&[u8], u8, bool),
    ) -> Option<()> {
        let saved = self.data.len();
        let added = (|| {
            let id = append_bytes(&mut self.data, id)?;
            let partition = append_bytes(&mut self.data, partition)?;
            let lease_token = append_bytes(&mut self.data, lease_token)?;
            let run_state = append_bytes(&mut self.data, run_state)?;
            Some(PackedClaimedItem {
                id,
                partition,
                lease_token,
                fence,
                run_state,
                priority,
                reclaimed,
                attributes: ByteSpan::default(),
            })
        })();
        if let Some(item) = added {
            self.items.push(item);
            Some(())
        } else {
            self.data.truncate(saved);
            None
        }
    }

    /// Appends every claimed Flow from `other` with one buffer copy and span
    /// shift; returns `None` if the combined slab exceeds `u32::MAX` bytes.
    pub fn append(&mut self, other: &Self) -> Option<()> {
        if other.items.is_empty() {
            return Some(());
        }
        let base = u32::try_from(self.data.len()).ok()?;
        let other_len = u32::try_from(other.data.len()).ok()?;
        let _total = base.checked_add(other_len)?;
        self.data.extend_from_slice(&other.data);
        self.items.reserve(other.items.len());
        for item in &other.items {
            self.items.push(PackedClaimedItem {
                id: item.id.shifted(base)?,
                partition: item.partition.shifted(base)?,
                lease_token: item.lease_token.shifted(base)?,
                fence: item.fence,
                run_state: item.run_state.shifted(base)?,
                priority: item.priority,
                reclaimed: item.reclaimed,
                attributes: item.attributes.shifted(base)?,
            });
        }
        Some(())
    }

    /// Flow id bytes for `item`.
    #[must_use]
    pub fn item_id(&self, item: &PackedClaimedItem) -> &[u8] {
        item.id.slice(&self.data)
    }

    /// Partition name bytes for `item`.
    #[must_use]
    pub fn item_partition(&self, item: &PackedClaimedItem) -> &[u8] {
        item.partition.slice(&self.data)
    }

    /// Lease token bytes for `item`.
    #[must_use]
    pub fn item_lease_token(&self, item: &PackedClaimedItem) -> &[u8] {
        item.lease_token.slice(&self.data)
    }

    /// Logical run state bytes for `item`.
    #[must_use]
    pub fn item_run_state(&self, item: &PackedClaimedItem) -> &[u8] {
        item.run_state.slice(&self.data)
    }

    /// The encoded attributes map of `item`; empty when the claim did not ask
    /// for records.
    #[must_use]
    pub fn item_attributes(&self, item: &PackedClaimedItem) -> &[u8] {
        item.attributes.slice(&self.data)
    }

    /// Adds the attributes of `record` to the Flow pushed last.
    fn attach_attributes(&mut self, record: &Term) -> Option<()> {
        let attributes = record.get(b"attributes")?;
        let saved = self.data.len();
        let start = u32::try_from(saved).ok()?;
        let span = attributes
            .encode(&mut self.data)
            .and_then(|()| u32::try_from(self.data.len()).ok()?.checked_sub(start));
        if let (Some(len), Some(item)) = (span, self.items.last_mut()) {
            item.attributes = ByteSpan::new(start, len);
            Some(())
        } else {
            self.data.truncate(saved);
            None
        }
    }

    /// Packs owned [`ClaimedFlow`]s into a single slab, with the attributes of
    /// those that have a record.
    #[must_use]
    pub fn from_unpacked(flows: &[ClaimedFlow]) -> Self {
        let bytes = flows.iter().fold(0_usize, |acc, flow| {
            acc.saturating_add(flow.id.len())
                .saturating_add(flow.partition.len())
                .saturating_add(flow.lease_token.len())
                .saturating_add(flow.run_state.len())
        });
        let mut packed = Self::with_capacity(flows.len(), bytes);
        for flow in flows {
            let pushed = packed.push(
                &flow.id,
                &flow.partition,
                &flow.lease_token,
                flow.fence,
                (&flow.run_state, flow.priority, flow.reclaimed),
            );
            if let (Some(()), Some(record)) = (pushed, &flow.record) {
                let _attached = packed.attach_attributes(record);
            }
        }
        packed
    }

    /// Materializes owned [`ClaimedFlow`]s (without attached record terms).
    #[must_use]
    pub fn into_unpacked(self) -> Vec<ClaimedFlow> {
        self.items
            .iter()
            .map(|item| ClaimedFlow {
                id: self.item_id(item).to_vec(),
                partition: self.item_partition(item).to_vec(),
                lease_token: self.item_lease_token(item).to_vec(),
                fence: item.fence,
                run_state: self.item_run_state(item).to_vec(),
                priority: item.priority,
                reclaimed: item.reclaimed,
                record: None,
            })
            .collect()
    }
}
