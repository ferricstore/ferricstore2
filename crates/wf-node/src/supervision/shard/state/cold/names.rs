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

/// Interned shard partitions numbered by `u32` so catalog keys compare and
/// hash integers instead of hashing partition bytes on every transition. A
/// partition no Flow is in any more gives its number back at the next
/// pruning ([`Self::keep_only`]), so the table holds the partitions in use,
/// not every partition the shard ever saw.
#[derive(Default)]
pub(in super::super) struct Partitions {
    ids: Map<Partition, u32>,
    /// Each number's partition; `None` once given back.
    by_id: Vec<Option<Partition>>,
    /// Numbers given back, for the next new partitions.
    free: Vec<u32>,
    /// One-entry MRU cache so single-partition shards skip hashing `Partition`
    /// on every Create; cleared on [`Self::keep_only`].
    last: Option<(Partition, u32)>,
}

impl Partitions {
    /// The number of `partition`, interning it when new.
    #[inline]
    pub(in super::super) fn id(&mut self, partition: &Partition) -> u32 {
        if let Some((cached, id)) = &self.last
            && cached == partition
        {
            return *id;
        }
        if let Some(&id) = self.ids.get(partition) {
            self.last = Some((partition.clone(), id));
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
        self.last = Some((partition.clone(), id));
        id
    }

    /// Gives back the number of every partition `used` does not name.
    pub(in super::super) fn keep_only(&mut self, used: impl IntoIterator<Item = u32>) {
        self.last = None;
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
                self.ids.remove(&partition);
                self.free.push(id);
            }
        }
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
