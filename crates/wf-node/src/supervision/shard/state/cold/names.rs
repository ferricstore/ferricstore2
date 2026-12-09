//! One shared copy of each type and state name a shard holds, each by a
//! number kept in four bytes for stubs, hot entries, queues and catalog
//! keys (ADR-026).

use std::sync::Arc;

use wf_application::commands::queue::Partition;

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
    names: Vec<Arc<[u8]>>,
}

impl Default for Names {
    fn default() -> Self {
        let mut names = Self {
            ids: Map::default(),
            names: Vec::with_capacity(BUILTINS.len()),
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

/// Whether `state_id` is one of the terminal states (`completed`, `failed`,
/// `cancelled`).
pub(in super::super) const fn is_terminal_id(state_id: u32) -> bool {
    matches!(state_id, STATE_COMPLETED | STATE_FAILED | STATE_CANCELLED)
}

impl Names {
    fn intern(&mut self, bytes: &[u8]) -> Option<u32> {
        let id = u32::try_from(self.names.len()).ok()?;
        let name: Arc<[u8]> = Arc::from(bytes);
        self.names.push(Arc::clone(&name));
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
        self.names.get(usize::try_from(id).ok()?)
    }
}

/// Interned shard partitions numbered by `u32` so catalog keys compare and
/// hash integers instead of hashing partition bytes on every transition.
#[derive(Default)]
pub(in super::super) struct Partitions {
    ids: Map<Partition, u32>,
    partitions: Vec<Partition>,
}

impl Partitions {
    /// The number of `partition`, interning it when new.
    pub(in super::super) fn id(&mut self, partition: &Partition) -> u32 {
        if let Some(&id) = self.ids.get(partition) {
            return id;
        }
        let id = u32::try_from(self.partitions.len()).unwrap_or(u32::MAX);
        self.partitions.push(partition.clone());
        self.ids.insert(partition.clone(), id);
        id
    }

    /// The number of `partition` if already interned, without mutating.
    pub(in super::super) fn lookup(&self, partition: &Partition) -> Option<u32> {
        self.ids.get(partition).copied()
    }

    /// The partition numbered `id`.
    pub(in super::super) fn get(&self, id: u32) -> Option<&Partition> {
        self.partitions.get(usize::try_from(id).ok()?)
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
