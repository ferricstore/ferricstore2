//! One shared copy of each type and state name a shard holds, each by a
//! number kept in four bytes for stubs, hot entries, queues and catalog
//! keys (ADR-026).

use std::sync::Arc;

use wf_application::commands::queue::Partition;

use super::super::super::super::waiters::Waiters;
use super::super::Map;

/// Built-in state ids pre-interned at fixed numbers so hot transitions avoid
/// map lookups and byte comparisons.
pub(in super::super) const STATE_RUNNING: u32 = 0;
pub(in super::super) const STATE_COMPLETED: u32 = 1;
pub(in super::super) const STATE_FAILED: u32 = 2;
pub(in super::super) const STATE_CANCELLED: u32 = 3;
pub(in super::super) const STATE_QUEUED: u32 = 4;

const BUILTINS: [&[u8]; 5] = [b"running", b"completed", b"failed", b"cancelled", b"queued"];

pub(in super::super) struct Names {
    ids: Map<Arc<[u8]>, u32>,
    by_id: Vec<Arc<[u8]>>,
    epoch_buckets: Vec<u8>,
}

impl Default for Names {
    fn default() -> Self {
        let mut names = Self {
            ids: Map::default(),
            by_id: Vec::with_capacity(BUILTINS.len()),
            epoch_buckets: Vec::with_capacity(BUILTINS.len()),
        };
        for builtin in BUILTINS {
            let _id = names.intern(builtin);
        }
        names
    }
}

/// Fast-path id of a built-in state name without touching the map.
pub(in super::super) fn builtin_state_id(bytes: &[u8]) -> Option<u32> {
    match bytes {
        b"running" => Some(STATE_RUNNING),
        b"completed" => Some(STATE_COMPLETED),
        b"failed" => Some(STATE_FAILED),
        b"cancelled" => Some(STATE_CANCELLED),
        b"queued" => Some(STATE_QUEUED),
        _ => None,
    }
}

/// Built-in state bytes for fixed state ids without touching `Names` or
/// cloning `Arc<[u8]>`.
#[inline]
pub(in super::super) const fn builtin_state_bytes(state_id: u32) -> Option<&'static [u8]> {
    match state_id {
        STATE_RUNNING => Some(b"running"),
        STATE_COMPLETED => Some(b"completed"),
        STATE_FAILED => Some(b"failed"),
        STATE_CANCELLED => Some(b"cancelled"),
        STATE_QUEUED => Some(b"queued"),
        _ => None,
    }
}

/// Whether `state_id` is one of the terminal states (`completed`, `failed`,
/// `cancelled`).
pub(in super::super) const fn is_terminal_id(state_id: u32) -> bool {
    matches!(state_id, STATE_COMPLETED | STATE_FAILED | STATE_CANCELLED)
}

impl Names {
    fn intern(&mut self, bytes: &[u8]) -> Option<u32> {
        let id = u32::try_from(self.by_id.len()).ok()?;
        let name: Arc<[u8]> = Arc::from(bytes);
        self.by_id.push(Arc::clone(&name));
        self.epoch_buckets
            .push(u8::try_from(Waiters::bucket_for(bytes)).unwrap_or(0));
        self.ids.insert(name, id);
        Some(id)
    }

    /// The number of the name `bytes`, numbered now if new; none once
    /// every number is taken.
    pub(in super::super) fn id(&mut self, bytes: &[u8]) -> Option<u32> {
        if let Some(id) = builtin_state_id(bytes) {
            return Some(id);
        }
        if let Some(id) = self.ids.get(bytes) {
            return Some(*id);
        }
        self.intern(bytes)
    }

    /// The number of `bytes` if already interned, without mutating.
    pub(in super::super) fn lookup(&self, bytes: &[u8]) -> Option<u32> {
        builtin_state_id(bytes).or_else(|| self.ids.get(bytes).copied())
    }

    /// The name numbered `id`.
    pub(in super::super) fn name(&self, id: u32) -> Option<&Arc<[u8]>> {
        self.by_id.get(usize::try_from(id).ok()?)
    }

    /// Cached waiter epoch bucket (`0..128`) for the interned name `id`.
    #[inline]
    pub(in super::super) fn epoch_bucket(&self, id: u32) -> u8 {
        usize::try_from(id)
            .ok()
            .and_then(|idx| self.epoch_buckets.get(idx).copied())
            .unwrap_or(0)
    }
}

/// Sentinel in [`Partitions::auto_ids`] for an uninterned auto bucket.
const UNSET_PART: u32 = u32::MAX;

/// Interned shard partitions numbered by `u32` so catalog keys compare and
/// hash integers instead of hashing partition bytes on every transition. A
/// partition no Flow is in any more gives its number back at the next
/// pruning ([`Self::keep_only`]), so the table holds the partitions in use,
/// not every partition the shard ever saw.
pub(in super::super) struct Partitions {
    ids: Map<Partition, u32>,
    /// Each number's partition; `None` once given back.
    by_id: Vec<Option<Partition>>,
    /// Numbers given back, for the next new partitions.
    free: Vec<u32>,
    /// Direct O(1) lookup table for `Partition::Auto(0..=255)`.
    auto_ids: [u32; 256],
    /// Reusable MRU name buffer for `Partition::Named`, avoiding per-miss heap
    /// clones under interleaved multi-tenant traffic.
    last_named_buf: Vec<u8>,
    last_named_id: Option<u32>,
}

impl Default for Partitions {
    fn default() -> Self {
        Self {
            ids: Map::default(),
            by_id: Vec::new(),
            free: Vec::new(),
            auto_ids: [UNSET_PART; 256],
            last_named_buf: Vec::new(),
            last_named_id: None,
        }
    }
}

fn forget_auto(auto_ids: &mut [u32; 256], partition: &Partition) {
    if let Partition::Auto(bucket) = partition
        && let Some(cached) = auto_ids.get_mut(usize::from(*bucket))
    {
        *cached = UNSET_PART;
    }
}

impl Partitions {
    fn cache_named(&mut self, name: &[u8], id: u32) {
        self.last_named_buf.clear();
        self.last_named_buf.extend_from_slice(name);
        self.last_named_id = Some(id);
    }

    fn remember(&mut self, partition: &Partition, id: u32) {
        match partition {
            Partition::Auto(bucket) => {
                if let Some(slot) = self.auto_ids.get_mut(usize::from(*bucket)) {
                    *slot = id;
                }
            }
            Partition::Named(name) => self.cache_named(name, id),
        }
    }

    /// The number of `partition`, interning it when new.
    #[inline]
    pub(in super::super) fn id(&mut self, partition: &Partition) -> u32 {
        match partition {
            Partition::Auto(bucket) => {
                if let Some(&cached) = self.auto_ids.get(usize::from(*bucket))
                    && cached != UNSET_PART
                {
                    return cached;
                }
            }
            Partition::Named(name) => {
                if let Some(id) = self.last_named_id
                    && self.last_named_buf.as_slice() == name.as_slice()
                {
                    return id;
                }
            }
        }
        if let Some(&id) = self.ids.get(partition) {
            self.remember(partition, id);
            return id;
        }
        let reused = self.free.pop().and_then(|id| {
            let slot = self.by_id.get_mut(usize::try_from(id).ok()?)?;
            *slot = Some(partition.clone());
            Some(id)
        });
        let id = reused.unwrap_or_else(|| {
            let id = u32::try_from(self.by_id.len()).unwrap_or(u32::MAX);
            self.by_id.push(Some(partition.clone()));
            id
        });
        self.ids.insert(partition.clone(), id);
        self.remember(partition, id);
        id
    }

    /// Gives back the number of every partition `used` does not name.
    pub(in super::super) fn keep_only(&mut self, used: impl IntoIterator<Item = u32>) {
        self.last_named_id = None;
        let mut kept = vec![false; self.by_id.len()];
        for id in used {
            if let Some(slot) = usize::try_from(id).ok().and_then(|at| kept.get_mut(at)) {
                *slot = true;
            }
        }
        for ((slot, kept), id) in self.by_id.iter_mut().zip(kept).zip(0_u32..) {
            if kept {
                continue;
            }
            if let Some(partition) = slot.take() {
                forget_auto(&mut self.auto_ids, &partition);
                self.ids.remove(&partition);
                self.free.push(id);
            }
        }
        while self.by_id.last().is_some_and(Option::is_none) {
            self.by_id.pop();
        }
        let bound = u32::try_from(self.by_id.len()).unwrap_or(u32::MAX);
        self.free.retain(|&id| id < bound);
        if self.by_id.capacity() / 4 > self.by_id.len().max(16) {
            self.by_id.shrink_to(self.by_id.len().saturating_mul(2));
        }
        if self.free.capacity() / 4 > self.free.len().max(16) {
            self.free.shrink_to(self.free.len().saturating_mul(2));
        }
        super::super::upkeep::shrink_map(&mut self.ids);
    }

    /// The number of `partition` if already interned, without mutating.
    pub(in super::super) fn lookup(&self, partition: &Partition) -> Option<u32> {
        self.ids.get(partition).copied()
    }

    /// The partition numbered `id`.
    pub(in super::super) fn get(&self, id: u32) -> Option<&Partition> {
        self.by_id.get(usize::try_from(id).ok()?)?.as_ref()
    }

    /// Every currently interned named partition on this shard.
    pub(in super::super) fn iter_named(&self) -> impl Iterator<Item = &Partition> {
        self.by_id
            .iter()
            .flatten()
            .filter(|partition| matches!(partition, Partition::Named(_)))
    }

    /// How many partitions hold a number now.
    #[cfg(test)]
    pub(in super::super) fn len(&self) -> usize {
        self.ids.len()
    }

    #[cfg(test)]
    pub(in super::super) fn capacity(&self) -> usize {
        self.ids.capacity().max(self.by_id.capacity())
    }
}

#[cfg(test)]
mod tests {
    use super::{Names, STATE_COMPLETED, STATE_QUEUED, STATE_RUNNING};

    #[test]
    fn a_name_keeps_its_number() {
        let mut names = Names::default();
        assert_eq!(names.id(b"running"), Some(STATE_RUNNING));
        assert_eq!(names.id(b"completed"), Some(STATE_COMPLETED));
        assert_eq!(names.id(b"queued"), Some(STATE_QUEUED));
        let order = names.id(b"order");
        assert!(order.is_some());
        assert_eq!(names.id(b"order"), order);
        assert_eq!(
            names.name(STATE_COMPLETED).map(|name| &**name),
            Some(&b"completed"[..])
        );
        assert_eq!(names.name(99), None);
    }
}
