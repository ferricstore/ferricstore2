//! Rebuilding shard state from the log after an optional snapshot (ADR-013).
//!
//! Without a snapshot every logged change is applied. With one, a change
//! whose owning shard (under the snapshot's shard count) has not logged its
//! marker yet is already in the snapshot and is skipped. Every shard of the
//! snapshot must have logged its marker, or the log does not match the
//! snapshot and the node refuses to open.

use std::sync::Arc;

use wf_application::commands::flow::governance::Kind;
use wf_application::commands::queue::Partition;
use wf_domain::workflow::Outcome;

use crate::supervision::shard::command::Logged;
use crate::supervision::shard::state::ShardState;
use crate::supervision::shard::state::cold::pace::Pace;

use super::NodeError;
use super::cold::SETTLE;
use super::router::shard_index;

#[cfg(test)]
mod tests;

/// The loaded snapshot, as replay sees it.
pub(crate) struct Cut {
    pub(crate) id: u64,
    pub(crate) base: u64,
    shards: u16,
    seen: Vec<bool>,
}

impl Cut {
    pub(crate) fn new(id: u64, base: u64, shards: u16) -> Self {
        Self {
            id,
            base,
            shards,
            seen: vec![false; usize::from(shards)],
        }
    }

    /// Whether a change to `partition` at this point of the log is already
    /// in the snapshot.
    fn holds(&self, partition: &Partition) -> bool {
        shard_index(partition, self.shards).is_some_and(|index| self.awaits(index))
    }

    /// Whether `change` is already in the snapshot. A user or a pack is the
    /// first shard's, wherever its name hashes to.
    fn holds_change(&self, change: &Logged) -> bool {
        if is_first_s(change) {
            return self.awaits(0);
        }
        change
            .partition()
            .is_some_and(|partition| self.holds(partition))
    }

    /// Whether shard `index` has not logged its marker yet.
    fn awaits(&self, index: usize) -> bool {
        self.seen.get(index).is_some_and(|seen| !seen)
    }
}

/// Rebuilds the shards' states from the log, a segment at a time (ADR-049).
pub(crate) struct Replay<'a> {
    states: &'a mut [ShardState],
    shards: u16,
    cut: Option<&'a mut Cut>,
    /// Records replayed so far.
    position: usize,
    newest_marker: u64,
    /// When finished Flows and big values go to disk (ADR-054).
    pace: Pace,
}

impl<'a> Replay<'a> {
    pub(crate) fn new(states: &'a mut [ShardState], shards: u16, cut: Option<&'a mut Cut>) -> Self {
        Self {
            states,
            shards,
            cut,
            position: 0,
            newest_marker: 0,
            pace: Pace::new(),
        }
    }

    /// Applies one logged record if the snapshot does not already hold it.
    pub(crate) fn apply(&mut self, record: &[u8]) -> Result<(), NodeError> {
        let failed = NodeError::Replay {
            record: self.position,
        };
        if self.record(record).is_none() {
            return Err(failed);
        }
        self.position = self.position.saturating_add(1);
        self.cool(record.len());
        Ok(())
    }

    /// Moves the finished Flows and big values of the log applied so far to
    /// disk once enough of it, `applied` bytes more, was.
    fn cool(&mut self, applied: usize) {
        let Some(due) = self.pace.arrived(applied) else {
            return;
        };
        for state in self.states.iter_mut().filter(|state| state.needs_cool()) {
            state.cool_noted_by(Some(due.noted_by));
        }
        if due.wait {
            for state in self.states.iter_mut() {
                state.settle_noted_by(Some(due.noted_by), SETTLE);
            }
        }
    }

    /// Applies one record; `None` when it does not decode or apply.
    fn record(&mut self, record: &[u8]) -> Option<()> {
        let logged = Logged::decode(record)?;
        if let Logged::Marker { snapshot, shard } = logged {
            self.newest_marker = self.newest_marker.max(snapshot);
            if let Some(cut) = self.cut.as_deref_mut()
                && cut.id == snapshot
            {
                *cut.seen.get_mut(usize::from(shard))? = true;
            }
            return Some(());
        }
        let logged = match self.cut.as_deref() {
            Some(cut) => unheld(logged, cut),
            None => Some(logged),
        };
        let Some(logged) = logged else {
            return Some(());
        };
        for (index, change) in by_shard(logged, self.shards)? {
            let state = self.states.get_mut(index)?;
            if state.apply(&change) != Ok(Outcome::Changed) {
                return None;
            }
        }
        Some(())
    }

    /// Ends the replay: every shard of the snapshot must have logged its
    /// marker. Returns the highest snapshot id named by a marker, or 0.
    pub(crate) fn finish(self) -> Result<u64, NodeError> {
        if let Some(cut) = self.cut
            && let Some(shard) = cut.seen.iter().position(|seen| !seen)
        {
            return Err(NodeError::MissingMarker {
                shard: u16::try_from(shard).unwrap_or(u16::MAX),
            });
        }
        // Replay is done: every shard holds shard 0's policies, and later
        // changes are live.
        let policies: Vec<_> = self
            .states
            .first()
            .map(|owner| owner.policies().cloned().collect())
            .unwrap_or_default();
        for state in self.states.iter_mut() {
            for installed in &policies {
                state.install_policy(Arc::clone(installed));
            }
            state.pack_indexes();
            state.go_live();
        }
        Ok(self.newest_marker)
    }
}

/// The part of a change the snapshot does not hold, if any.
fn unheld(logged: Logged, cut: &Cut) -> Option<Logged> {
    match logged {
        Logged::Expire { now, keys } => {
            let keys: Vec<_> = keys
                .into_iter()
                .filter(|(partition, _)| !cut.holds(partition))
                .collect();
            (!keys.is_empty()).then_some(Logged::Expire { now, keys })
        }
        Logged::Group(changes) => {
            let changes: Vec<Logged> = changes
                .into_iter()
                .filter_map(|change| unheld(change, cut))
                .collect();
            (!changes.is_empty()).then_some(Logged::Group(changes))
        }
        other => (!cut.holds_change(&other)).then_some(other),
    }
}

/// Whether the first shard keeps the record `change` is of, wherever its name
/// hashes to: a user (ADR-030) or a pack of the archive (ADR-068).
fn is_first_s(change: &Logged) -> bool {
    let Logged::Governance { kind, .. } = change else {
        return false;
    };
    Kind::from_tag(*kind).is_some_and(Kind::on_first_shard)
}

/// The shard a change is applied on: policies, the format level (ADR-047),
/// users (ADR-030) and packs are shard 0's, whichever log holds them; any other
/// change its partition's.
fn owner(change: &Logged, shards: u16) -> Option<usize> {
    if matches!(change, Logged::Policy { .. } | Logged::Level(_)) || is_first_s(change) {
        return Some(0);
    }
    shard_index(change.partition()?, shards)
}

/// Appends `logged` directly into `per_shard` without allocating a 1-element
/// routing `Vec` for ordinary single-Flow changes (follower apply hot path).
/// A policy goes to every shard: a follower answers reads that go by it, as
/// the leader's shards do, which copy it before the set is answered.
pub(crate) fn route_into(logged: Logged, shards: u16, per_shard: &mut [Vec<Logged>]) -> Option<()> {
    match logged {
        Logged::Group(_) | Logged::Expire { .. } => {
            for (index, change) in by_shard(logged, shards)? {
                per_shard.get_mut(index)?.push(change);
            }
        }
        Logged::Policy { .. } => {
            for shard in per_shard {
                shard.push(logged.clone());
            }
        }
        other => {
            let index = owner(&other, shards)?;
            per_shard.get_mut(index)?.push(other);
        }
    }
    Some(())
}

/// Routes a logged change to the shards owning its Flows; a sweep is split
/// into one sweep per shard.
pub(crate) fn by_shard(logged: Logged, shards: u16) -> Option<Vec<(usize, Logged)>> {
    if let Logged::Group(changes) = logged {
        // Each shard's part of a group stays one change.
        let mut parts: Vec<(usize, Vec<Logged>)> = Vec::new();
        for change in changes {
            let index = owner(&change, shards)?;
            match parts.iter_mut().find(|(owner, _)| *owner == index) {
                Some((_, part)) => part.push(change),
                None => parts.push((index, vec![change])),
            }
        }
        return Some(
            parts
                .into_iter()
                .map(|(index, part)| (index, Logged::Group(part)))
                .collect(),
        );
    }
    let Logged::Expire { now, keys } = logged else {
        let index = owner(&logged, shards)?;
        return Some(vec![(index, logged)]);
    };
    let mut parts: Vec<(usize, Logged)> = Vec::new();
    for key in keys {
        let index = shard_index(&key.0, shards)?;
        match parts.iter_mut().find(|(owner, _)| *owner == index) {
            Some((_, Logged::Expire { keys, .. })) => keys.push(key),
            _ => parts.push((
                index,
                Logged::Expire {
                    now,
                    keys: vec![key],
                },
            )),
        }
    }
    Some(parts)
}
