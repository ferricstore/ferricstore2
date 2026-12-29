//! A node's memory and disk as its group sees them (ADR-060): what it has
//! left, which entries and snapshots of others its disk takes, and, while it
//! leads, what most of the members have left.

use std::sync::Arc;
use std::time::Instant;

use wf_ports::consensus::reserves::{Common, Left, Reserves};

use super::watcher::{tell, tell_changes};
use super::{Level, Pressure, Resource};
use crate::supervision::shard::role::Role;
use crate::supervision::shard::sink::Backlog;

/// Why a leader that may have room itself refuses clients.
const MOST: &str = "most members of the group have too little memory or disk left";

/// A group's member, as its consensus layer asks and tells it.
pub(crate) struct Member {
    pressure: Arc<Pressure>,
    /// What its shards proposed and the group has not committed.
    backlog: Arc<Backlog>,
    /// Whether they decide what clients ask for now.
    role: Role,
}

impl Member {
    /// The node that is short as `pressure` says and whose shards, in `role`,
    /// have what they proposed in `backlog`.
    pub(crate) fn new(pressure: Arc<Pressure>, backlog: Arc<Backlog>, role: Role) -> Self {
        Self {
            pressure,
            backlog,
            role,
        }
    }

    /// How far `resource` has run down: 0 with room for new Flows, and one
    /// more for each level it reached.
    fn level(&self, resource: Resource) -> u8 {
        let reached = Level::ALL
            .into_iter()
            .filter(|level| self.pressure.at(resource, *level));
        u8::try_from(reached.count()).unwrap_or(u8::MAX)
    }
}

/// The level another member's `count` of them stands for.
fn level(count: u8) -> Option<Level> {
    let last = usize::from(count).checked_sub(1)?;
    Some(Level::ALL.get(last).copied().unwrap_or(Level::End))
}

impl Reserves for Member {
    fn left(&self) -> Left {
        Left {
            memory: self.level(Resource::Memory),
            disk: self.level(Resource::Disk),
            small: self.pressure.has_room(false),
            large: self.pressure.has_room(true),
            room: self.pressure.log().for_entries(),
        }
    }

    fn take(&self, bytes: u64) -> bool {
        self.pressure.log().take(bytes)
    }

    fn fits(&self, others: u64, own: bool) -> bool {
        self.pressure.snapshots().fits(others, own)
    }

    fn wants_snapshot(&self) -> bool {
        self.pressure.wants_snapshot()
    }

    fn given(&self) -> u64 {
        // What is not committed may not have reached the others.
        let given = self.pressure.log().given();
        given.saturating_sub(self.backlog.bytes())
    }

    fn group(&self, common: Option<Common>) {
        let level = common.and_then(|common| level(common.level));
        self.pressure.mark(Resource::Group, level);
        let lets = common.map_or([false; 2], |common| [common.small, common.large]);
        self.pressure.let_one(Resource::Group, lets);
        let until = common.and_then(|common| common.until);
        self.pressure.log().limit_group(until);
        // One that hands leadership on leads a little longer than it serves.
        if common.is_some() && self.role.serves() {
            let (leads, why) = ((Instant::now(), true), || MOST.to_owned());
            tell(&self.pressure, leads, level, why);
            tell_changes(&self.pressure, leads, self.pressure.log().left() == 0, why);
        }
    }
}
