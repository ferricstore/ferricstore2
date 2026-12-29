//! What a group's members have left of their memory and disks (ADR-060):
//! this one's own, as its node says, and what the others said while it
//! leads. A change is committed once a majority of the voters holds it, so a
//! group has as much left as the voter with the least of its best majority:
//! a member that runs short alone holds nobody up, and once most have, the
//! leader's node knows. The leader's own disk holds up all of them, so one
//! that stays short hands leadership on to a member that is not.

#[cfg(test)]
mod tests;
mod writing;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use openraft::EntryPayload;
use openraft::type_config::alias::EntryOf;
use tokio::time::Instant;
use wf_ports::consensus::reserves::{Ample, Common, Left, Reserves};

pub(super) use self::writing::Turn;
use self::writing::Writing;
use super::Config;

/// How long a voter may say nothing before it is none of the majority a
/// change needs.
pub(super) const SILENT: Duration = Duration::from_secs(2);

/// How long a leader's disk is short before it hands leadership on to a
/// member that is short of nothing: a snapshot, or whoever looks after the
/// machine, may free some first.
pub(super) const YIELDS_AFTER: Duration = Duration::from_secs(10);

/// More than a log writes of an entry beside what it holds: its place, its
/// length and, when it is alone, the head of its block.
const AROUND: u64 = 80;

/// How soon a member's disk needs its log let go, and so a snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Need {
    /// It has room.
    None,
    /// It is short, and new Flows are refused.
    Soon,
    /// So is more, or its log can take nothing before.
    Now,
}

/// What another member said, and when.
#[derive(Clone, Copy, Debug)]
struct Heard {
    at: Instant,
    left: Left,
    /// What this node may have given its log in all when that member's has
    /// no more room.
    until: Option<u64>,
}

impl Heard {
    fn lately(&self) -> bool {
        self.at.elapsed() < SILENT
    }
}

/// Whether a member that has `left` is short of anything.
fn short(left: &Left) -> bool {
    left.level() > 0 || left.room == Some(0)
}

/// The group a member leads, as its Raft knows it.
pub(super) struct Led {
    /// The member, and the term it leads in.
    pub(super) own: u64,
    pub(super) term: u64,
    /// The voters, each with whether it holds all that is committed.
    pub(super) voters: BTreeMap<u64, bool>,
}

/// What a member knows while it leads.
#[derive(Default)]
struct Others {
    /// Since when this member leads: a voter that has not said anything yet
    /// is waited for a while.
    since: Option<Instant>,
    /// The term it leads in, which the next two are of.
    term: u64,
    /// Since when its own disk is short.
    short: Option<Instant>,
    /// Whether it hands leadership on for that. It decides no more requests
    /// then, so it does until it leads no more.
    yields: bool,
    heard: BTreeMap<u64, Heard>,
}

/// This member's reserves, and what it knows of the others'.
pub(super) struct Supplies {
    own: Arc<dyn Reserves>,
    others: Mutex<Others>,
    /// When a leader last asked for a snapshot, and how soon it needs one.
    asked: Mutex<Option<(Instant, Need)>>,
    /// The snapshots it writes now.
    writing: Writing,
}

impl Default for Supplies {
    fn default() -> Self {
        Self::of(Arc::new(Ample))
    }
}

/// The value `most` of `values` are at or before, by `before`.
fn reached<T: Copy>(
    mut values: Vec<T>,
    most: usize,
    before: impl Fn(&T, &T) -> std::cmp::Ordering,
) -> Option<T> {
    values.sort_by(before);
    values.get(most.checked_sub(1)?).copied()
}

/// What is said of a group most of whose voters say nothing. A change waits
/// for them to come back (ADR-018), and why they are gone is not known.
const UNKNOWN: Common = Common {
    level: 0,
    small: true,
    large: true,
    until: None,
};

/// What `most` of the voters that have `lefts` have at the least; each with
/// where the leader's log ends when that voter's has no more room.
fn common(lefts: &[(Left, Option<u64>)], most: usize) -> Common {
    if lefts.len() < most {
        return UNKNOWN;
    }
    let count = |holds: fn(&Left) -> bool| lefts.iter().filter(|(left, _)| holds(left)).count();
    let levels = lefts.iter().map(|(left, _)| left.level()).collect();
    // No limit is the farthest there is.
    let untils = lefts.iter().map(|(_, until)| until.unwrap_or(u64::MAX));
    let until = reached(untils.collect(), most, |one, other| other.cmp(one));
    Common {
        level: reached(levels, most, Ord::cmp).unwrap_or(UNKNOWN.level),
        small: count(|left| left.small) >= most,
        large: count(|left| left.large) >= most,
        until: until.filter(|until| *until != u64::MAX),
    }
}

impl Supplies {
    /// Those of a member whose node has `own`.
    pub(super) fn of(own: Arc<dyn Reserves>) -> Self {
        Self {
            own,
            others: Mutex::default(),
            asked: Mutex::default(),
            writing: Writing::default(),
        }
    }

    fn others(&self) -> MutexGuard<'_, Others> {
        self.others.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether this member's log takes `entries`, which it then counts; an
    /// append without any changes nothing and is always taken.
    pub(super) fn take(&self, entries: &[EntryOf<Config>]) -> bool {
        let bytes = entries.iter().fold(0_u64, |all, entry| {
            let own = match &entry.payload {
                EntryPayload::Normal(proposal) => proposal.bytes().len(),
                EntryPayload::Blank | EntryPayload::Membership(_) => 0,
            };
            let own = u64::try_from(own).unwrap_or(u64::MAX);
            all.saturating_add(own).saturating_add(AROUND)
        });
        entries.is_empty() || self.own.take(bytes)
    }

    /// Whether this member may write a snapshot of its own now.
    pub(super) fn may_write_own(&self) -> bool {
        self.writing.may_own(&*self.own)
    }

    /// The turn of one it writes now, if it may.
    pub(super) fn writes_own(&self) -> Option<Turn> {
        self.writing.own(&*self.own)
    }

    /// The turn of one of `bytes` another member sends, if there is room.
    pub(super) fn receives(&self, bytes: u64) -> Option<Turn> {
        self.writing.another(&*self.own, bytes)
    }

    /// How soon this member's own disk needs a snapshot.
    pub(super) fn needs(&self) -> Need {
        let left = self.own.left();
        if !self.own.wants_snapshot() {
            Need::None
        } else if left.disk > 1 || left.room == Some(0) {
            Need::Now
        } else {
            Need::Soon
        }
    }

    /// What this member has left, told a leader whose own disk has `need`.
    pub(super) fn answer(&self, need: Need) -> Left {
        let asked = (need != Need::None).then(|| (Instant::now(), need));
        *self.asked.lock().unwrap_or_else(PoisonError::into_inner) = asked;
        self.own.left()
    }

    /// How soon a snapshot of this member is needed, by itself or by a
    /// leader that asked lately.
    pub(super) fn needed(&self) -> Need {
        let asked = *self.asked.lock().unwrap_or_else(PoisonError::into_inner);
        let theirs = asked.filter(|(at, _)| at.elapsed() < SILENT);
        self.needs()
            .max(theirs.map_or(Need::None, |(_, need)| need))
    }

    /// The bytes this node gave its log, to pass to [`Self::heard`] with what
    /// is asked for now.
    pub(super) fn given(&self) -> u64 {
        self.own.given()
    }

    /// Member `member` said it has `left` when asked, which was once this
    /// node had `given` its log that many bytes.
    pub(super) fn heard(&self, member: u64, left: Left, given: u64) {
        let heard = Heard {
            at: Instant::now(),
            left,
            until: left.room.map(|room| given.saturating_add(room)),
        };
        self.others().heard.insert(member, heard);
    }

    /// What each member said lately.
    pub(super) fn lately(&self) -> BTreeMap<u64, Left> {
        let others = self.others();
        let lately = others.heard.iter();
        lately
            .filter(|(_, heard)| heard.lately())
            .map(|(member, heard)| (*member, heard.left))
            .collect()
    }

    /// Whether member `member` said lately that it is short of nothing.
    pub(super) fn has_room(&self, member: u64) -> bool {
        let others = self.others();
        let heard = others.heard.get(&member);
        heard.is_some_and(|heard| heard.lately() && !short(&heard.left))
    }

    /// Whether this member, which leads in `term`, is to hand leadership on
    /// to one whose disk has room.
    pub(super) fn yields(&self, term: u64) -> bool {
        let others = self.others();
        others.yields && others.term == term
    }

    /// This member leads the group `led`: tells its node what most of the
    /// voters have. Whether any member is short, and so is to be asked again
    /// soon.
    pub(super) fn leads(&self, led: &Led) -> bool {
        let voters = &led.voters;
        let mine = self.own.left();
        let given = self.own.given();
        let mut others = self.others();
        let since = *others.since.get_or_insert_with(Instant::now);
        if others.term != led.term {
            // Elected again, it takes requests again.
            (others.term, others.short, others.yields) = (led.term, None, false);
        }
        let disk = mine.disk > 0 || mine.room == Some(0);
        others.short = disk.then(|| others.short.unwrap_or_else(Instant::now));
        let stays = others.short.is_some_and(|at| at.elapsed() >= YIELDS_AFTER);
        let left = |voter: &u64| {
            if *voter == led.own {
                return Some((mine, mine.room.map(|room| given.saturating_add(room))));
            }
            let heard = others.heard.get(voter);
            (heard.map_or(since, |heard| heard.at).elapsed() < SILENT)
                .then(|| heard.map_or((Left::AMPLE, None), |heard| (heard.left, heard.until)))
        };
        let lefts: Vec<_> = voters.keys().filter_map(left).collect();
        drop(others);
        // One that is behind could not lead before it caught up.
        let mut whole = voters.iter().filter(|(_, whole)| **whole);
        if stays && whole.any(|(voter, _)| self.has_room(*voter)) {
            self.others().yields = true;
        }
        let most = voters.len().div_euclid(2).saturating_add(1);
        self.own.group(Some(common(&lefts, most)));
        short(&mine) || self.lately().values().any(short)
    }

    /// This member does not lead: what the others said is over.
    pub(super) fn follows(&self) {
        *self.others() = Others::default();
        self.own.group(None);
    }
}
