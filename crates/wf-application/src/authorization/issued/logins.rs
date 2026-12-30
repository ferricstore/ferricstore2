//! The temporary logins a node keeps (ADR-062), by name and by issuer.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::super::compiled::CompiledUser;

/// The temporary logins.
#[derive(Debug, Default)]
pub(in super::super) struct Logins {
    kept: BTreeMap<Vec<u8>, Arc<CompiledUser>>,
    /// Each issuer's logins.
    issued: BTreeMap<Vec<u8>, BTreeSet<Vec<u8>>>,
    /// Every login by when it ends, the first first.
    ends: BTreeSet<(u64, Vec<u8>)>,
}

/// When `login` ends, as it was kept.
fn end(login: &CompiledUser) -> u64 {
    login.user().expires_at_ms().unwrap_or(0)
}

impl Logins {
    pub(in super::super) fn get(&self, name: &[u8]) -> Option<&Arc<CompiledUser>> {
        self.kept.get(name)
    }

    /// Keeps `login`; the one it replaces.
    pub(in super::super) fn insert(
        &mut self,
        name: Vec<u8>,
        login: Arc<CompiledUser>,
    ) -> Option<Arc<CompiledUser>> {
        let before = self.remove(&name);
        if let Some(issuer) = login.user().issuer() {
            self.issued
                .entry(issuer.to_vec())
                .or_default()
                .insert(name.clone());
        }
        self.ends.insert((end(&login), name.clone()));
        self.kept.insert(name, login);
        before
    }

    pub(in super::super) fn remove(&mut self, name: &[u8]) -> Option<Arc<CompiledUser>> {
        let login = self.kept.remove(name)?;
        self.ends.remove(&(end(&login), name.to_vec()));
        if let Some(issuer) = login.user().issuer()
            && let Some(names) = self.issued.get_mut(issuer)
        {
            names.remove(name);
            if names.is_empty() {
                self.issued.remove(issuer);
            }
        }
        Some(login)
    }

    pub(in super::super) fn len(&self) -> usize {
        self.kept.len()
    }

    pub(in super::super) fn names(&self) -> impl Iterator<Item = &Vec<u8>> {
        self.kept.keys()
    }

    /// The logins of `issuer`.
    pub(in super::super) fn of(&self, issuer: &[u8]) -> impl Iterator<Item = &Vec<u8>> {
        self.issued.get(issuer).into_iter().flatten()
    }

    pub(in super::super) fn count_of(&self, issuer: &[u8]) -> usize {
        self.issued.get(issuer).map_or(0, BTreeSet::len)
    }

    /// The logins that ended by `at_ms`, the first first.
    pub(in super::super) fn ended(&self, at_ms: u64) -> impl Iterator<Item = &Vec<u8>> {
        self.ends
            .iter()
            .take_while(move |(end, _)| *end <= at_ms)
            .map(|(_, name)| name)
    }
}
