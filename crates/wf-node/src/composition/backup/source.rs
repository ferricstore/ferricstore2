//! What a backup copies, and up to where: a lone node's log and the snapshots
//! taken for it (ADR-049), or a group member's log and its newest snapshot
//! (ADR-052).

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use wf_consensus::group::Reader;
use wf_storage::backup::{BackupError, Links, MemberBase, Reach};
use wf_storage::log::{EntryLog, GroupLog};
use wf_storage::snapshot::files::group::GroupSnapshots;
use wf_storage::unsynced::Unsynced;

use crate::composition::QueueNodeConfig;
use crate::composition::router::Router;
use crate::composition::schedule::wall_ms;
use crate::composition::snapshot::{Keep, Snapshots};

/// How long a member waits to hear that it applied everything committed: past
/// the time its reader takes to say that it cannot know.
const CURRENT: Duration = Duration::from_secs(15);
/// As [`CURRENT`], for a node that is stopping.
const LAST: Duration = Duration::from_secs(2);
/// How often a waiting backup looks whether its node is stopping, and a member
/// whether its log has what it applied.
const LOOK: Duration = Duration::from_millis(20);
/// How often a member's newest snapshot is held again after its log went for a
/// newer one.
const TRIES: usize = 8;

/// The node's parts a backup reads.
pub(in crate::composition) struct Parts {
    pub(super) data: PathBuf,
    pub(super) shards: u16,
    /// What a file of the backup may have waiting for the disk.
    pub(super) unsynced: Unsynced,
    pub(super) log: Arc<GroupLog>,
    pub(super) keep: Arc<Keep>,
    pub(super) source: Source,
}

/// Whose log it is.
pub(super) enum Source {
    /// A lone node's, which takes a snapshot for each base.
    Alone(Alone),
    /// A group member's, whose bases are the snapshots it has.
    Member(Member),
}

pub(super) struct Alone {
    snapshots: Arc<Snapshots>,
    router: Weak<Router>,
}

/// What a backup reads of a group's member.
pub(in crate::composition) struct Member {
    /// Its id.
    pub(in crate::composition) id: u64,
    /// Its snapshots.
    pub(in crate::composition) snapshots: GroupSnapshots,
    /// Its log.
    pub(in crate::composition) entries: Arc<EntryLog>,
    /// Tells when it has applied everything committed.
    pub(in crate::composition) reader: Reader,
}

/// Where a copy ends: everything acknowledged by `time` is in the log before
/// `end`.
#[derive(Clone, Copy, Debug)]
pub(super) struct Mark {
    /// In milliseconds since 1970.
    pub(super) time: u64,
    /// The segment and the length it is durable up to.
    pub(super) end: (u64, u64),
    /// Which entries of a member's log count.
    pub(super) reach: Option<Reach>,
}

/// A snapshot whose files are held while they are copied.
pub(super) struct Held {
    pub(super) links: Links,
    /// The base's number.
    pub(super) number: u64,
    /// The segment its log starts at.
    pub(super) segment: u64,
    pub(super) member: Option<MemberBase>,
}

impl Parts {
    /// Those of the lone node of `config` in `data`.
    pub(in crate::composition) fn alone(
        (data, config): (PathBuf, &QueueNodeConfig),
        (log, keep): (&Arc<GroupLog>, Arc<Keep>),
        snapshots: &Arc<Snapshots>,
        router: &Arc<Router>,
    ) -> Self {
        Self {
            data,
            shards: config.shards,
            unsynced: config.guard.unsynced(),
            log: Arc::clone(log),
            keep,
            source: Source::Alone(Alone {
                snapshots: Arc::clone(snapshots),
                router: Arc::downgrade(router),
            }),
        }
    }

    /// Those of the group's member of `config` in `data`.
    pub(in crate::composition) fn member(
        (data, config): (PathBuf, &QueueNodeConfig),
        keep: Arc<Keep>,
        member: Member,
    ) -> Self {
        Self {
            data,
            shards: config.shards,
            unsynced: config.guard.unsynced(),
            log: Arc::clone(member.entries.group_log()),
            keep,
            source: Source::Member(member),
        }
    }

    /// Where a copy made now ends. A member asks its leader first, and gives
    /// up soon once `stopping` is set.
    pub(super) fn mark(&self, stopping: &AtomicBool) -> Result<Mark, BackupError> {
        let time = wall_ms();
        let reach = match &self.source {
            Source::Alone(_) => None,
            Source::Member(member) => {
                let applied = member.applied(stopping)?;
                let end = self.log.durable_end();
                // A purge the log holds by `end` is known by now.
                let from = member.entries.goes_on_from();
                let reach = Some(Reach { from, applied });
                return Ok(Mark { time, end, reach });
            }
        };
        let end = self.log.durable_end();
        Ok(Mark { time, end, reach })
    }

    /// Holds a snapshot for a base after the one numbered `last`.
    pub(super) fn hold(&self, last: Option<u64>) -> Result<Held, BackupError> {
        match &self.source {
            Source::Alone(alone) => {
                let Some(router) = alone.router.upgrade() else {
                    return Err(BackupError::Stopped);
                };
                let mut links = Links::open(&self.data)?;
                // The snapshot removed the log before it, so its markers are
                // durable once it returns.
                let taken = alone
                    .snapshots
                    .take_held(&router, &mut links)
                    .map_err(|error| {
                        BackupError::Io(format!("the snapshot for a base: {error}"))
                    })?;
                taken.held?;
                Ok(Held {
                    links,
                    number: taken.id,
                    segment: taken.base,
                    member: None,
                })
            }
            Source::Member(member) => {
                let (entry, segment, links) = member.hold(&self.data, &self.keep)?;
                Ok(Held {
                    links,
                    number: last.map_or(1, |last| last.saturating_add(1)),
                    segment,
                    member: Some(MemberBase {
                        id: member.id,
                        entry,
                    }),
                })
            }
        }
    }
}

impl Member {
    /// Whether a snapshot newer than that of entry `entry` is there.
    pub(super) fn has_newer(&self, entry: u64) -> Result<bool, BackupError> {
        Ok(self
            .snapshots
            .adopted()?
            .is_some_and(|newest| newest > entry))
    }

    /// The last entry the member applied, once that is everything committed
    /// when this was called, and durable in its log.
    fn applied(&self, stopping: &AtomicBool) -> Result<u64, BackupError> {
        let started = Instant::now();
        let expired = || {
            let longest = if stopping.load(Ordering::Acquire) {
                LAST
            } else {
                CURRENT
            };
            started.elapsed() >= longest
        };
        let (told, answered) = mpsc::channel();
        self.reader.when_current(Box::new(move |current| {
            // The backup may have stopped waiting.
            let _told = told.send(current);
        }));
        let current = loop {
            match answered.recv_timeout(LOOK) {
                Ok(current) => break current,
                Err(RecvTimeoutError::Timeout) if !expired() => {}
                Err(_) => break false,
            }
        };
        if !current {
            return Err(BackupError::Io(
                "no leader says what the group committed by now".to_owned(),
            ));
        }
        let applied = self.reader.applied();
        // An installed snapshot is applied before the log says that the
        // entries up to it are gone.
        while self.last() < Some(applied) {
            if expired() {
                return Err(BackupError::Io(format!(
                    "the member's log does not reach entry {applied} yet"
                )));
            }
            std::thread::sleep(LOOK);
        }
        self.entries
            .settle()
            .map_err(|error| BackupError::Io(error.to_string()))?;
        Ok(applied)
    }

    /// The last entry in the log, or the one it goes on from.
    fn last(&self) -> Option<u64> {
        self.entries.bounds().1.map(|last| last.index)
    }

    /// Holds the newest snapshot, and has `keep` hold the log after it: the
    /// entry the snapshot ends at, 0 without one, and the log's segment.
    fn hold(&self, data: &std::path::Path, keep: &Keep) -> Result<(u64, u64, Links), BackupError> {
        for _ in 0..TRIES {
            let (entry, next, links) = match self.snapshots.hold(data)? {
                Some((entry, links)) => (entry, entry.saturating_add(1), links),
                // Then the log has the group's first entry.
                None => (0, 0, Links::open(data)?),
            };
            let Some(segment) = self.entries.segment_from(next) else {
                continue;
            };
            keep.starts(segment);
            // It may have gone before it was kept, for a newer snapshot.
            if self.entries.segment_from(next).is_some() {
                return Ok((entry, segment, links));
            }
        }
        Err(BackupError::Io(
            "the log after the member's newest snapshot went".to_owned(),
        ))
    }
}
