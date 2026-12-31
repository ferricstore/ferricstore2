//! Accumulated WAL records for one shard round (`RoundLog`): fast-path rounds
//! pack `[u32_be len][record]...` into one flat `raw_bytes` buffer (reserving
//! the 9-byte `[NORMAL, epoch]` Raft entry header in replicated mode so the
//! buffer wraps directly into a zero-copy `Proposal`). A retention `Expire`
//! or an `Unnamed` is written into that buffer by the same `Logged::write` the
//! mixed path uses (Wave 12A), so it keeps the round flat; any other record (`Put`, `Group`,
//! `Shared`, `Policy`, `Governance`, `Marker`, or a fast-path record that is
//! not already encoded) makes the round mixed and flushes it cleanly to
//! `other`.

use wf_application::commands::queue::Partition;

use super::Logged;
use super::raw::{
    raw_is_create, write_claim_raw, write_complete_raw, write_create_raw, write_start_and_claim_raw,
};

/// Accumulated WAL records for one shard round: flat rounds (fast-path records
/// and retention `Expire`s) pack `[u32_be len][record]...` in `raw_bytes`;
/// mixed rounds flush to `other`.
#[derive(Default)]
pub(crate) struct RoundLog {
    pub(crate) raw_bytes: Vec<u8>,
    pub(crate) raw_count: usize,
    pub(crate) raw_has_create: bool,
    /// Leading reserved bytes written at the front of `raw_bytes` (9 in
    /// replicated mode for `[NORMAL, epoch_be]`, 0 in local mode).
    pub(crate) raw_prefix: usize,
    group_prefix: Option<[u8; 9]>,
    pub(crate) other: Vec<Logged>,
    /// The bytes the records in `other` take, framed.
    other_bytes: usize,
}

impl RoundLog {
    /// The bytes the round's records take in the log, framed: what is not
    /// encoded yet as it would be alone.
    pub(crate) const fn bytes(&self) -> usize {
        self.raw_bytes.len().saturating_add(self.other_bytes)
    }

    /// Adds `change` to the records that are not flat.
    fn push_other(&mut self, change: Logged) {
        let length = change.encoded_len().unwrap_or(0);
        self.other_bytes = self.other_bytes.saturating_add(length).saturating_add(4);
        self.other.push(change);
    }

    /// Configures the optional 9-byte `[NORMAL, epoch_be]` prefix to place at
    /// offset 0 of `raw_bytes` when this round logs any raw records.
    pub(crate) const fn set_group_prefix(&mut self, prefix: Option<[u8; 9]>) {
        self.group_prefix = prefix;
    }

    /// Tops the flat slab up for `bytes` more framed records, once and exactly: the
    /// round's retention `Expire` may already hold the front of it.
    pub(crate) fn reserve_raw(&mut self, bytes: usize) {
        if self.other.is_empty() {
            self.raw_bytes
                .reserve_exact(bytes.saturating_add(self.prefix_lead()));
        }
    }

    /// The changes the round has so far: a request that leaves it as it was
    /// changed nothing.
    pub(crate) const fn changes(&self) -> usize {
        self.raw_count.saturating_add(self.other.len())
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.raw_count == 0 && self.other.is_empty()
    }

    /// Resets the buffer for the next round, keeping modest capacities warm.
    pub(crate) fn reset(&mut self) {
        self.raw_bytes.clear();
        if self.raw_bytes.capacity() > 65_536 {
            self.raw_bytes.shrink_to(8_192);
        }
        (self.raw_count, self.raw_has_create, self.raw_prefix) = (0, false, 0);
        self.group_prefix = None;
        self.other_bytes = 0;
        self.other.clear();
        if self.other.capacity() > 4_096 {
            self.other.shrink_to(256);
        }
    }

    fn ensure_prefix(&mut self) {
        if self.raw_bytes.is_empty()
            && let Some(prefix) = self.group_prefix
        {
            self.raw_bytes.extend_from_slice(&prefix);
            self.raw_prefix = prefix.len();
        }
    }

    fn flush_raw_to_other(&mut self) {
        if self.raw_count == 0 {
            self.raw_bytes.clear();
            self.raw_prefix = 0;
            return;
        }
        let mut cursor = self.raw_bytes.get(self.raw_prefix..).unwrap_or_default();
        while let Some((prefix, tail)) = cursor.split_first_chunk::<4>() {
            let Ok(len) = usize::try_from(u32::from_be_bytes(*prefix)) else {
                break;
            };
            let Some((record, rest)) = tail.split_at_checked(len) else {
                break;
            };
            let framed = record.len().saturating_add(4);
            self.other_bytes = self.other_bytes.saturating_add(framed);
            self.other.push(Logged::Raw(record.to_vec()));
            cursor = rest;
        }
        self.raw_bytes.clear();
        (self.raw_count, self.raw_has_create, self.raw_prefix) = (0, false, 0);
    }

    /// Appends `change`, framing raw records and retention `Expire`s while flat.
    pub(crate) fn push(&mut self, change: Logged) {
        if self.other.is_empty() && self.push_flat(&change) {
            return;
        }
        self.flush_raw_to_other();
        self.push_other(change);
    }

    /// Writes `change` to the flat slab when it has a flat form; `false` leaves it alone.
    fn push_flat(&mut self, change: &Logged) -> bool {
        match change {
            Logged::Raw(bytes) => self.push_framed(bytes),
            Logged::Expire { .. } | Logged::Delta(_) | Logged::Unnamed { .. } => {
                self.push_encoded(change).is_some()
            }
            _ => false,
        }
    }

    /// Frames an already-encoded record into the flat slab.
    #[inline]
    fn push_framed(&mut self, bytes: &[u8]) -> bool {
        let Ok(len) = u32::try_from(bytes.len()) else {
            return false;
        };
        if raw_is_create(bytes) {
            self.raw_has_create = true;
        }
        self.ensure_prefix();
        self.raw_bytes.reserve(bytes.len().saturating_add(4));
        self.raw_bytes.extend_from_slice(&len.to_be_bytes());
        self.raw_bytes.extend_from_slice(bytes);
        self.raw_count = self.raw_count.saturating_add(1);
        true
    }

    /// Writes one `[u32 len][record]` at the record's exact size (ADR-032) with the
    /// same `Logged::write` the mixed path uses; `None` leaves no record in the slab.
    fn push_encoded(&mut self, change: &Logged) -> Option<()> {
        let len = change.encoded_len()?;
        let framed = u32::try_from(len).ok()?;
        let total = len.checked_add(4)?;
        // One allocation for the prefix and the record.
        self.raw_bytes
            .reserve(total.saturating_add(self.prefix_lead()));
        self.ensure_prefix();
        let start = self.raw_bytes.len();
        self.raw_bytes.extend_from_slice(&framed.to_be_bytes());
        if change.write(&mut self.raw_bytes).is_none() {
            if self.raw_count == 0 {
                self.raw_bytes.clear();
                self.raw_prefix = 0;
            } else {
                self.raw_bytes.truncate(start);
            }
            return None;
        }
        self.raw_count = self.raw_count.saturating_add(1);
        Some(())
    }

    /// Bytes `ensure_prefix` is about to write: the group prefix while the slab is empty.
    fn prefix_lead(&self) -> usize {
        self.group_prefix
            .filter(|_| self.raw_bytes.is_empty())
            .map_or(0, |prefix| prefix.len())
    }

    /// Puts `change` before what the round has already.
    pub(crate) fn put_first(&mut self, change: Logged) {
        self.flush_raw_to_other();
        self.push_other(change);
        self.other.rotate_right(1);
    }

    pub(crate) fn extend(&mut self, changes: impl IntoIterator<Item = Logged>) {
        for change in changes {
            self.push(change);
        }
    }

    /// Appends every record from `unit` into `self` and clears `unit`, copying
    /// framed raw slabs directly when both logs are pure-raw.
    pub(crate) fn append_from(&mut self, unit: &mut Self) {
        if self.other.is_empty() && unit.other.is_empty() {
            if unit.raw_count > 0
                && let Some(body) = unit.raw_bytes.get(unit.raw_prefix..)
            {
                self.ensure_prefix();
                self.raw_bytes.extend_from_slice(body);
                self.raw_count = self.raw_count.saturating_add(unit.raw_count);
                self.raw_has_create |= unit.raw_has_create;
            }
            unit.reset();
            return;
        }
        for raw in unit.raw_slices() {
            self.push(Logged::Raw(raw.to_vec()));
        }
        self.extend(unit.other.drain(..));
        unit.reset();
    }

    pub(super) fn push_raw(
        &mut self,
        create: bool,
        write: impl FnOnce(&mut Vec<u8>, bool) -> Option<()>,
    ) {
        if self.other.is_empty() {
            self.ensure_prefix();
            if write(&mut self.raw_bytes, true).is_some() {
                self.raw_count = self.raw_count.saturating_add(1);
                self.raw_has_create |= create;
            }
            return;
        }
        let mut bytes = Vec::new();
        if write(&mut bytes, false).is_some() {
            self.push_other(Logged::Raw(bytes));
        }
    }

    /// Encodes a fast-path `Create` directly into this round's framed slab.
    pub(crate) fn push_create_raw(
        &mut self,
        now: u64,
        partition: &Partition,
        id: &[u8],
        shape: (&[u8], &[u8], Option<u64>, u8),
        payload: Option<&[u8]>,
    ) {
        self.push_raw(true, |out, framed| {
            write_create_raw((out, framed), (now, partition, id), shape, payload)
        });
    }

    /// Encodes a fast-path `Claim`/`Reclaim` directly into this round's framed slab.
    pub(crate) fn push_claim_raw(
        &mut self,
        now: u64,
        partition: &Partition,
        id: &[u8],
        fields: (&[u8], &[u8], &[u8]),
        lease_ms: u64,
        reclaim: bool,
    ) {
        self.push_raw(false, |out, framed| {
            write_claim_raw(
                (out, framed),
                (now, partition, id),
                fields,
                lease_ms,
                reclaim,
            )
        });
    }

    /// Encodes a fast-path `Complete` directly into this round's framed slab.
    pub(crate) fn push_complete_raw(
        &mut self,
        now: u64,
        partition: &Partition,
        id: &[u8],
        token: &[u8],
        fence: u64,
        result: Option<&[u8]>,
    ) {
        self.push_raw(false, |out, framed| {
            write_complete_raw((out, framed), (now, partition, id), token, fence, result)
        });
    }

    /// Encodes a plain `StartAndClaim` directly into this round's framed slab.
    pub(crate) fn push_start_and_claim_raw(
        &mut self,
        now: u64,
        partition: &Partition,
        id: &[u8],
        fields: (&[u8], &[u8], &[u8]),
        lease_priority: (u64, u8),
        payload: Option<&[u8]>,
    ) {
        self.push_raw(false, |out, framed| {
            write_start_and_claim_raw(
                (out, framed),
                (now, partition, id),
                fields,
                lease_priority,
                payload,
            )
        });
    }

    /// Whether any record in this round created or put a Flow.
    pub(crate) fn has_create(&self) -> bool {
        self.raw_has_create || self.other.iter().any(super::stored::creates)
    }

    /// Iterates borrowed slices of all framed raw records in this round.
    pub(crate) fn raw_slices(&self) -> impl Iterator<Item = &[u8]> {
        let mut cursor = self.raw_bytes.get(self.raw_prefix..).unwrap_or_default();
        std::iter::from_fn(move || {
            let (prefix, tail) = cursor.split_first_chunk::<4>()?;
            let len = usize::try_from(u32::from_be_bytes(*prefix)).ok()?;
            let (slice, rest) = tail.split_at_checked(len)?;
            cursor = rest;
            Some(slice)
        })
    }
}

#[cfg(test)]
mod tests;
