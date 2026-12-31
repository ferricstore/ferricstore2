//! What a node tells of itself when asked, for its metrics (ADR-051).

use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use wf_consensus::group::{Member, Status};
use wf_storage::log::{LogGauge, LogReading};
use wf_storage::usage::{Disk, Space};

use crate::supervision::pressure::{Level, Pressure, Resource};
use crate::supervision::shard::Request;

pub use super::archive::ArchiveStanding;
pub use super::backup::BackupStanding;

use super::QueueNode;
use super::router::{Router, WakeMask};

/// How long the shards have to say how long their Flows wait. One that takes
/// longer is left out: a page without it says more than none.
const ANSWER_WAIT: Duration = Duration::from_secs(1);

/// What a node tells of itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Measures {
    /// Its shards, by their numbers.
    pub shards: Vec<ShardMeasures>,
    /// What its shards decided since it was opened, by the history's names,
    /// `reclaimed` and `expired`.
    pub events: Vec<(&'static str, u64)>,
    /// Requests that start Flows it refused as busy.
    pub busy_new: u64,
    /// Other requests it refused as busy.
    pub busy_other: u64,
    /// Its log.
    pub log: LogReading,
    /// Its files.
    pub disk: Disk,
    /// The disk they are on; `None` when it cannot be told.
    pub space: Option<Space>,
    /// The memory the process may hold, when the node keeps to it.
    pub memory_limit: Option<u64>,
    /// What it can be short of, and whether it is and refuses new Flows for
    /// it (ADR-054): `memory`, `disk` and, of a group's member, `group`, what
    /// most of the members have least of, while it leads (ADR-060).
    pub short: Vec<(&'static str, bool)>,
    /// Whether hardly any of each is left, and it refuses what only adds to
    /// Flows too (ADR-056, ADR-057).
    pub full: Vec<(&'static str, bool)>,
    /// Its place in its group; `None` on its own.
    pub group: Option<Status>,
    /// Its backup of itself; `None` without one.
    pub backup: Option<BackupStanding>,
    /// Its archive of finished Flows; `None` without one.
    pub archive: Option<ArchiveStanding>,
}

/// What one shard tells of itself.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShardMeasures {
    /// Flows that wait for a worker, now or for their time.
    pub waiting: u64,
    /// Flows a worker holds.
    pub leased: u64,
    /// Items sent to the shard that it has not taken yet.
    pub backlog: u64,
    /// How long the Flow that waits longest has been due, in milliseconds: 0
    /// with none, `None` when the shard did not answer in time.
    pub oldest_due_ms: Option<u64>,
}

/// What a node's measures are read from, beside its parts.
pub(super) struct Measured {
    data: PathBuf,
    pub(super) log: LogGauge,
}

impl Measured {
    /// Those of the node in `directory` whose log is read by `log`.
    pub(super) fn new(directory: &Path, log: LogGauge) -> Self {
        let data = directory.to_path_buf();
        Self { data, log }
    }
}

/// How long each shard's longest waiting Flow has been due.
fn oldest_due(router: &Router) -> Vec<Option<u64>> {
    let (sender, answers) = mpsc::channel();
    let mut wakes = WakeMask::default();
    for index in 0..router.shards.len() {
        let sender = sender.clone();
        let done = Box::new(move |waited| {
            // The page may have been given without it.
            let _told = sender.send((index, waited));
        });
        router.send_deferred(index, Request::OldestDue { done }, &mut wakes);
    }
    router.flush_wakes(&mut wakes);
    drop(sender);
    let mut oldest = vec![None; router.shards.len()];
    let started = Instant::now();
    while let Some(left) = ANSWER_WAIT.checked_sub(started.elapsed())
        && let Ok((index, waited)) = answers.recv_timeout(left)
    {
        if let Some(slot) = oldest.get_mut(index) {
            *slot = Some(waited);
        }
    }
    oldest
}

/// Whether each thing a node can be short of is at `level` or past it; a
/// `member` can be of what its group has.
fn at(pressure: Option<&Pressure>, member: bool, level: Level) -> Vec<(&'static str, bool)> {
    let own = [("memory", Resource::Memory), ("disk", Resource::Disk)];
    let group = member.then_some(("group", Resource::Group));
    let each = own.into_iter().chain(group);
    each.map(|(name, of)| (name, pressure.is_some_and(|now| now.at(of, level))))
        .collect()
}

impl QueueNode {
    /// What the node tells of itself now. It looks at each file of its data
    /// directory and waits up to a second for its shards, so it is not for a
    /// thread that must not wait.
    #[must_use]
    pub fn measure(&self) -> Measures {
        let router = self.router.as_deref();
        let oldest = router.map(oldest_due).unwrap_or_default();
        let links = router.map_or(&[][..], |router| &router.shards);
        let mut events: Vec<(&'static str, u64)> = Vec::new();
        for link in links {
            for (at, (name, count)) in link.counted.read().enumerate() {
                match events.get_mut(at) {
                    Some((_, total)) => *total = total.saturating_add(count),
                    None => events.push((name, count)),
                }
            }
        }
        let shards = links.iter().zip(oldest).map(|(link, oldest_due_ms)| {
            let summary = &link.summary;
            let backlog = summary.backlog.load(Ordering::Relaxed);
            ShardMeasures {
                waiting: summary.ready.load(Ordering::Relaxed),
                leased: summary.leased.load(Ordering::Relaxed),
                backlog: u64::try_from(backlog).unwrap_or(u64::MAX),
                oldest_due_ms,
            }
        });
        let shards = shards.collect();
        let [busy_new, busy_other] = router.map_or([0; 2], Router::refused);
        let pressure = router.map(|router| &*router.pressure);
        let member = self.group.as_ref().and_then(|group| group.member.as_ref());
        Measures {
            shards,
            events,
            busy_new,
            busy_other,
            log: self.measured.log.read(),
            disk: Disk::of(&self.measured.data),
            space: Space::of(&self.measured.data),
            memory_limit: pressure.and_then(Pressure::limit),
            short: at(pressure, member.is_some(), Level::Short),
            full: at(pressure, member.is_some(), Level::Full),
            group: member.map(Member::status),
            backup: self.backup.as_ref().map(super::backup::Running::standing),
            archive: router.and_then(super::archive::measured),
        }
    }
}
