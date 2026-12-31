//! The queue node (ADR-011, ADR-013).
//!
//! The data directory holds `log/` and `snapshots/`. Opening the node loads
//! the newest snapshot, replays the log changes it does not hold, then starts
//! one thread per shard, the completion thread, the waiter thread and the
//! snapshot thread. The node implements the queue service by routing each
//! Flow to the shard that owns its partition; claims run in the private
//! `claim` module.

mod access;
mod admission;
mod archive;
mod backup;
mod claim;
mod cleanup;
mod cold;
mod complete_claim;
mod config;
mod credit;
mod directory;
mod error;
mod flow;
mod fork;
mod gather;
mod governance;
mod info;
mod measures;
mod mutate_packed;
mod policy;
mod queue;
mod reads;
mod replay;
pub(crate) mod replica;
mod router;
mod schedule;
pub(crate) mod snapshot;
mod started;
mod upgrade;
mod uuid;

use std::path::Path;
use std::sync::{Arc, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use wf_application::commands::queue::Partition;
use wf_storage::log::{DirectoryStorage, GroupLog, GroupLogError, SegmentStorage};
use wf_storage::snapshot::files::SnapshotFiles;
use wf_storage::snapshot::files::stubs::StubFiles;

use crate::supervision::pressure::Watch;
pub use crate::supervision::pressure::{Guard, KeepFree};
use crate::supervision::shard::level::Active;
use crate::supervision::shard::role::Role;
use crate::supervision::shard::sink::Sink;
use crate::supervision::waiters::Waiters;
use crate::supervision::{self, completer, scheduler, snapshots};
pub use admission::Admission;
pub use archive::ArchiveConfig;
pub use backup::BackupConfig;
pub use config::QueueNodeConfig;
pub use error::NodeError;
pub use measures::{ArchiveStanding, BackupStanding, Measures, ShardMeasures};
use replay::Replay;
pub use replica::Replica;
use router::Router;
use snapshot::{Keep, Snapshots};
use started::Started;

/// How often the snapshot thread checks whether a snapshot is due.
const SNAPSHOT_CHECK: Duration = Duration::from_millis(250);

/// How often the schedule thread looks for temporary logins that ended
/// (ADR-062).
const SWEEP: Duration = Duration::from_secs(10);

/// The running queue node. Dropping it stops the shards, releases their
/// pending replies, fails waiting claims and closes the log.
pub struct QueueNode {
    router: Option<Arc<Router>>,
    /// Credits spent ahead for approximate limits (ADR-014 step 15).
    credit_cache: credit::Cache,
    waiters: Waiters,
    shards: Vec<JoinHandle<()>>,
    completers: Vec<JoinHandle<()>>,
    waiter: Option<JoinHandle<()>>,
    /// `None` for a replicated node (ADR-018 phase 3 adds its snapshots).
    snapshots: Option<Arc<Snapshots>>,
    snapshot_stop: Option<mpsc::Sender<()>>,
    snapshotter: Option<JoinHandle<()>>,
    /// The node's backup of itself, when it has one (ADR-049).
    backup: Option<backup::Running>,
    /// Puts finished Flows in packs, when it has an archive (ADR-068).
    archiver: Option<archive::Running>,
    /// Schedule commands for the schedule thread (ADR-014 step 13).
    schedule_jobs: Option<mpsc::Sender<scheduler::Job>>,
    scheduling: Option<JoinHandle<()>>,
    /// A replicated node's group member and its runtime (ADR-018).
    group: Option<replica::Group>,
    /// What its metrics are read from (ADR-051).
    measured: measures::Measured,
    /// Looks at its memory and disk (ADR-054).
    _watch: Watch,
}

/// What the schedule thread does at each poll; whether a schedule fired.
fn tick(router: &Router, (swept, said): (&mut Instant, &mut archive::Reminder)) -> bool {
    if swept.elapsed() >= SWEEP {
        *swept = Instant::now();
        access::sweep(router);
        archive::remind(router, said);
    }
    schedule::poll(router)
}

/// Starts the schedule thread; dropping the returned sender stops it.
fn start_schedules(
    router: &Arc<Router>,
    poll: Option<Duration>,
) -> Result<(mpsc::Sender<scheduler::Job>, JoinHandle<()>), NodeError> {
    let (jobs_sender, jobs) = mpsc::channel();
    let router = Arc::downgrade(router);
    let thread = supervision::spawn("wf-schedules".into(), move || {
        let mut swept = (Instant::now(), archive::Reminder::default());
        let tick = poll.map(|_| {
            move || {
                router
                    .upgrade()
                    .is_some_and(|router| tick(&router, (&mut swept.0, &mut swept.1)))
            }
        });
        scheduler::run(&jobs, poll.unwrap_or(Duration::from_secs(3_600)), tick);
    })
    .ok_or(NodeError::Thread)?;
    Ok((jobs_sender, thread))
}

/// Starts the snapshot thread; dropping the returned sender stops it.
fn start_snapshots(
    snapshots: &Arc<Snapshots>,
    router: &Arc<Router>,
) -> Result<(mpsc::Sender<()>, JoinHandle<()>), NodeError> {
    let (stop_sender, stop) = mpsc::channel();
    let snapshots = Arc::clone(snapshots);
    let freed = snapshots.takes_any();
    router.pressure.log().freed_by_snapshots(freed);
    let router = Arc::downgrade(router);
    let thread = supervision::spawn("wf-snapshots".into(), move || {
        snapshots::run(&stop, SNAPSHOT_CHECK, || {
            snapshots.check(&router, SNAPSHOT_CHECK);
        });
    })
    .ok_or(NodeError::Thread)?;
    Ok((stop_sender, thread))
}

impl QueueNode {
    /// Opens the node in `directory`: loads the newest snapshot, replays the
    /// log after it and starts the threads.
    ///
    /// # Errors
    /// Refuses an invalid shard count, a log or snapshot that does not open
    /// or decode, a logged change that does not replay, a missing snapshot
    /// marker and a thread that does not start.
    pub fn open(directory: &Path, config: QueueNodeConfig) -> Result<Self, NodeError> {
        config.opens_alone(directory)?;
        Self::opened(directory, config, (None, None))
    }

    /// Opens the node as [`Self::open`] does, with its log kept in `log`.
    ///
    /// # Errors
    /// As [`Self::open`].
    pub fn open_with_log(
        directory: &Path,
        config: QueueNodeConfig,
        log: Arc<dyn SegmentStorage>,
    ) -> Result<Self, NodeError> {
        config.opens_alone(directory)?;
        Self::opened(directory, config, (Some(log), None))
    }

    /// Opens the node as [`Self::open`] does, backing itself up as `backup`
    /// says (ADR-049). A backup that cannot be written does not stop it.
    ///
    /// # Errors
    /// As [`Self::open`], and refuses a backup directory inside `directory`.
    pub fn open_backed_up(
        directory: &Path,
        config: QueueNodeConfig,
        backup: BackupConfig,
    ) -> Result<Self, NodeError> {
        backup.outlives(directory)?;
        config.opens_alone(directory)?;
        Self::opened(directory, config, (None, Some(backup)))
    }

    fn clear_backup_links(directory: &Path) -> Result<(), NodeError> {
        wf_storage::backup::Links::clear(directory).map_err(|error| NodeError::Store {
            store: "backup links",
            why: error.to_string(),
        })
    }

    /// Opens the node in `directory`, which it may use.
    fn opened(
        directory: &Path,
        config: QueueNodeConfig,
        (log, backup): (Option<Arc<dyn SegmentStorage>>, Option<BackupConfig>),
    ) -> Result<Self, NodeError> {
        let opening = std::time::Instant::now();
        let unsynced = config.guard.unsynced();
        let files = SnapshotFiles::open(&directory.join("snapshots"))?.with_unsynced(unsynced);
        let mut stubs = StubFiles::open(&directory.join("stubs"))?.with_unsynced(unsynced);
        let (cold, mut states) = cold::shards(directory, &config)?;
        // Replay from the last snapshot reads the cold files it names.
        cold.keep_for_snapshots();
        for state in &mut states {
            state.list_stubs();
        }
        let room = || cold::has_room(directory);
        let into = (states.as_mut_slice(), &room as snapshot::Room<'_>);
        let mut cut = snapshot::newest(&files, into, config.shards, &mut stubs)?;
        let named = cold::sweep(&cold)?;
        // The snapshot files above created the data directory.
        let storage = match log {
            Some(storage) => storage,
            None => Arc::new(
                DirectoryStorage::open(&directory.join("log"))
                    .map_err(|_| GroupLogError::Unavailable)?,
            ),
        };
        let mut replay = Replay::new(&mut states, config.shards, cut.as_mut());
        let (log, replayed) =
            GroupLog::open_replaying_records(storage, config.log, |record| replay.apply(record))?;
        Self::clear_backup_links(directory)?;
        let newest_marker = replay.finish()?;
        let log = Arc::new(log);
        tracing::info!(
            "opened from snapshot {:?} and {} logged records in {} ms",
            cut.as_ref().map(|cut| cut.id),
            replayed.records,
            opening.elapsed().as_millis()
        );
        cold::tidy(&cold, &mut states, &named)?;
        let (next, base) = match &cut {
            Some(cut) => (cut.id.max(newest_marker), cut.base),
            None => (
                newest_marker,
                replayed.segments.first().copied().unwrap_or(0),
            ),
        };
        // Until the backup says what it needs, all the log there is.
        let oldest = replayed.segments.first().copied().unwrap_or(0);
        let keep = backup.as_ref().map(|_| Arc::new(Keep::from(oldest)));
        let snapshots = Arc::new(Snapshots::new(
            (files, stubs),
            (Arc::clone(&log), cold),
            config.snapshot_segments,
            (next.saturating_add(1), base),
            keep.clone(),
        ));
        if let Some(cut) = &cut {
            snapshots.tidy(cut)?;
        }
        let (completions, completed_seqs, completers) =
            completer::start_local(config.shards, &log).ok_or(NodeError::Thread)?;
        let sink = Sink::Local {
            log: Arc::clone(&log),
            completions,
            completed_seqs,
            max_append_bytes: config.append_bytes(),
        };
        let started = Started::new(
            states,
            (&config, directory),
            (sink, log.gauge()),
            (Role::single(), Active::alone()),
        )?;
        let router = Arc::clone(&started.router);
        let backup = backup
            .zip(keep)
            .map(|(to, keep)| {
                let data = (directory.to_path_buf(), &config);
                let parts = backup::Parts::alone(data, (&log, keep), &snapshots, &router);
                backup::Running::start(to, parts)
            })
            .transpose()?;
        let (snapshot_stop, snapshotter) = start_snapshots(&snapshots, &router)?;
        let (schedule_jobs, scheduling) = start_schedules(&router, config.polls())?;
        Ok(Self {
            credit_cache: Arc::clone(&started.router.running.ahead),
            router: Some(started.router),
            waiters: started.waiters,
            shards: started.shards,
            completers,
            waiter: Some(started.waiter),
            snapshots: Some(snapshots),
            snapshot_stop: Some(snapshot_stop),
            snapshotter: Some(snapshotter),
            backup,
            archiver: None,
            schedule_jobs: Some(schedule_jobs),
            scheduling: Some(scheduling),
            group: None,
            measured: measures::Measured::new(directory, log.gauge()),
            _watch: started.watch,
        })
    }

    /// Takes a snapshot now and removes the log before it; returns its id.
    ///
    /// # Errors
    /// Refuses when the log cannot rotate or remove segments, a shard does
    /// not capture, or snapshot storage fails; the log is then rotated but not
    /// trimmed.
    pub fn snapshot(&self) -> Result<u64, NodeError> {
        let router = self.router.as_ref().ok_or(NodeError::Stopped)?;
        let snapshots = self.snapshots.as_ref().ok_or(NodeError::Group(
            "a replicated node does not take snapshots yet",
        ))?;
        snapshots.take(router)
    }

    fn per_shard<T>(
        router: &Router,
        total: usize,
        items: impl IntoIterator<Item = T>,
        key: impl Fn(&T) -> (&[u8], Option<&[u8]>),
    ) -> queue::RoutedItems<T> {
        Self::per_shard_by(router, total, items, |item| {
            let (id, explicit) = key(item);
            Partition::for_new_flow(id, explicit)
        })
    }

    fn per_shard_by<T>(
        router: &Router,
        total: usize,
        items: impl IntoIterator<Item = T>,
        partition_of: impl Fn(&T) -> Partition,
    ) -> queue::RoutedItems<T> {
        queue::route_items_by(router, total, items, partition_of)
    }
}

impl Drop for QueueNode {
    /// Closes the shards' channels, waits for the shards and the completion
    /// thread, then stops the waiter thread, which fails what still waits.
    fn drop(&mut self) {
        if let Some(backup) = self.backup.as_ref() {
            backup.stopping();
        }
        if let Some(archiver) = self.archiver.take() {
            archiver.finish();
        }
        // A replicated node stops its member first, so nothing applies to
        // shards that are stopping; before it, the backup that asks it what
        // the group committed (ADR-052).
        if let Some(mut group) = self.group.take() {
            if let Some(backup) = self.backup.take() {
                backup.finish();
            }
            group.stop();
        }
        self.schedule_jobs = None;
        if let Some(scheduling) = self.scheduling.take() {
            // A runtime thread only returns; a join error has nothing to report.
            let _joined = scheduling.join();
        }
        self.snapshot_stop = None;
        if let Some(snapshotter) = self.snapshotter.take() {
            // A runtime thread only returns; a join error has nothing to report.
            let _joined = snapshotter.join();
        }
        self.router = None;
        for thread in self.shards.drain(..) {
            // A runtime thread only returns; a join error has nothing to report.
            let _joined = thread.join();
        }
        for completer in self.completers.drain(..) {
            let _joined = completer.join();
        }
        // The shards logged their last change.
        if let Some(backup) = self.backup.take() {
            backup.finish();
        }
        self.waiters.stop();
        if let Some(waiter) = self.waiter.take() {
            let _joined = waiter.join();
        }
    }
}
