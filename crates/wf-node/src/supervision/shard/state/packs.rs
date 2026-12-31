//! The registry of packs on shard 0 (ADR-068, decision 10): each pack a
//! governance record of its own kind, decided, stored and logged here, as
//! users are, so that the group has it and snapshots hold it.

use std::sync::Arc;

use wf_application::commands::flow::archive::pack::{Pack, Stored};
use wf_application::commands::flow::governance::Kind;
use wf_application::commands::queue::{Partition, ServiceError};
use wf_consensus::group::ARCHIVE;

use super::super::super::packs::Packs;
use super::super::command::Logged;
use super::ShardState;

#[cfg(test)]
mod tests;

/// What a shard knows of the archive.
#[derive(Default)]
pub(super) struct Known {
    /// Whether the policy of some type names a class.
    pub(super) wanted: bool,
    /// The node-wide view of the packs, on shard 0.
    pub(super) view: Option<Arc<Packs>>,
}

/// A change to the packs there are.
#[derive(Clone, Debug)]
pub(crate) enum PackChange {
    /// The first byte of the pack named so is about to be sent.
    Begin {
        name: String,
        class: String,
        at: u64,
    },
    /// The store has it.
    Store { name: String, stored: Stored },
    /// It will not be stored: what there is of it is about to be deleted.
    GiveUp { name: String },
    /// The pack `old`, which is stored, was written again without some of its
    /// Flows: the one begun as `by` is stored in its place, or none when it had
    /// no others. The old one is given up.
    Replace {
        old: String,
        by: Option<(String, Stored)>,
    },
    /// It was given up, and what there was of it is deleted.
    Forget { name: String },
}

/// There is no pack `name` that stands so.
fn none(name: &str, stands: &str) -> ServiceError {
    ServiceError::rejected(format!(
        "ERR the archive has no pack {name} that was {stands}"
    ))
}

impl ShardState {
    /// Keeps `packs` current: the packs stored now, then every change.
    pub(crate) fn keep_packs(&mut self, packs: Arc<Packs>) {
        let all = self.governance.iter();
        let kept = all.filter(|((kind, _), _)| *kind == Kind::Pack);
        let mut kept = kept
            .map(|((_, name), value)| (name.as_slice(), value.as_slice()))
            .peekable();
        let any = kept.peek().is_some();
        packs.replace(kept);
        packs.want(self.archive.wanted);
        self.archive.view = Some(packs);
        if any {
            self.stored_at(ARCHIVE);
        }
    }

    /// Puts a stored pack in the view, or takes one that is gone out, if this
    /// shard keeps one.
    pub(super) fn show_pack(&self, name: &[u8], value: Option<&[u8]>) {
        if let Some(packs) = &self.archive.view {
            packs.show(name, value);
        }
    }

    /// Tells the view whether the policy of some type names a class.
    pub(super) fn show_wanted(&self) {
        if let Some(packs) = &self.archive.view {
            packs.want(self.archive.wanted);
        }
    }

    fn known(&self, name: &str) -> Option<Pack> {
        let key = (Kind::Pack, name.as_bytes().to_vec());
        Pack::decode(self.governance.get(&key)?)
    }

    /// The pack `name`, if it is not stored.
    fn unstored(&self, name: &str) -> Option<Pack> {
        self.known(name).filter(|pack| pack.stored.is_none())
    }

    /// The pack `name` once the store has it as `stored`.
    fn store_pack(&self, name: &str, stored: Stored) -> Result<Pack, ServiceError> {
        // One that was given up may have lost an object by now.
        let begun = self.unstored(name).filter(|pack| !pack.given_up);
        let begun = begun.ok_or_else(|| none(name, "begun"))?;
        Ok(Pack {
            stored: Some(stored),
            ..begun
        })
    }

    /// The packs `change` makes of what there is, by their names; `None` for one
    /// that is gone.
    fn decide_pack(&self, change: PackChange) -> Result<Vec<(String, Option<Pack>)>, ServiceError> {
        match change {
            PackChange::Begin { name, class, at } => {
                self.require_level(ARCHIVE, "a pack of the archive")?;
                let key = (Kind::Pack, name.as_bytes().to_vec());
                if self.governance.contains_key(&key) {
                    return Err(ServiceError::rejected(format!(
                        "ERR the archive has a pack {name} already"
                    )));
                }
                Ok(vec![(name, Some(Pack::begin(&class, at)))])
            }
            PackChange::Store { name, stored } => {
                let pack = self.store_pack(&name, stored)?;
                Ok(vec![(name, Some(pack))])
            }
            PackChange::GiveUp { name } => {
                let begun = self.unstored(&name).ok_or_else(|| none(&name, "begun"))?;
                let pack = Pack {
                    given_up: true,
                    ..begun
                };
                Ok(vec![(name, Some(pack))])
            }
            PackChange::Replace { old, by } => {
                let before = self.known(&old).filter(|pack| pack.stored.is_some());
                let before = before.ok_or_else(|| none(&old, "stored"))?;
                let given_up = Pack {
                    stored: None,
                    given_up: true,
                    ..before
                };
                // The new one first: who looks between the two finds one of them.
                let mut packs = Vec::with_capacity(2);
                if let Some((name, stored)) = by {
                    let pack = self.store_pack(&name, stored)?;
                    packs.push((name, Some(pack)));
                }
                packs.push((old, Some(given_up)));
                Ok(packs)
            }
            PackChange::Forget { name } => {
                let given_up = self.unstored(&name).filter(|pack| pack.given_up);
                given_up.ok_or_else(|| none(&name, "given up"))?;
                Ok(vec![(name, None)])
            }
        }
    }

    /// Decides `change`: its reply and the change to log.
    pub(crate) fn change_pack(
        &mut self,
        change: PackChange,
    ) -> (Result<(), ServiceError>, Option<Logged>) {
        let packs = match self.decide_pack(change) {
            Ok(decided) => decided,
            Err(error) => return (Err(error), None),
        };
        self.writes_at(ARCHIVE);
        let mut logged = Vec::with_capacity(packs.len());
        for (name, pack) in packs {
            let value = pack.map(|pack| pack.encode());
            logged.push(Logged::Governance {
                partition: Partition::parse(name.as_bytes()),
                kind: Kind::Pack.tag(),
                name: name.clone().into_bytes(),
                value: value.clone(),
            });
            self.store_governance((Kind::Pack, name.into_bytes()), value);
        }
        let one = (logged.len() == 1).then(|| logged.pop()).flatten();
        (Ok(()), Some(one.unwrap_or(Logged::Group(logged))))
    }
}
