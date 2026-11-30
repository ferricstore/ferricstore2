//! One shared copy of each type and state name a shard's stubs hold, each
//! by a number a stub keeps in four bytes (ADR-026).

use std::sync::Arc;

use super::super::Map;

#[derive(Default)]
pub(in super::super) struct Names {
    ids: Map<Arc<[u8]>, u32>,
    names: Vec<Arc<[u8]>>,
}

impl Names {
    /// The number of the name `bytes`, numbered now if new; none once
    /// every number is taken.
    pub(super) fn id(&mut self, bytes: &[u8]) -> Option<u32> {
        if let Some(id) = self.ids.get(bytes) {
            return Some(*id);
        }
        let id = u32::try_from(self.names.len()).ok()?;
        let name: Arc<[u8]> = Arc::from(bytes);
        self.names.push(Arc::clone(&name));
        self.ids.insert(name, id);
        Some(id)
    }

    /// The name numbered `id`.
    pub(in super::super) fn name(&self, id: u32) -> Option<&Arc<[u8]>> {
        self.names.get(usize::try_from(id).ok()?)
    }
}

#[cfg(test)]
mod tests {
    use super::Names;

    #[test]
    fn a_name_keeps_its_number() {
        let mut names = Names::default();
        assert_eq!(names.id(b"order"), Some(0));
        assert_eq!(names.id(b"completed"), Some(1));
        assert_eq!(names.id(b"order"), Some(0));
        assert_eq!(names.name(1).map(|name| &**name), Some(&b"completed"[..]));
        assert_eq!(names.name(2), None);
    }
}
