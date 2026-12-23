//! A node's backup of itself (ADR-049): on its own thread it copies what the
//! log gained every few seconds, and a base, a snapshot with its files, once
//! a day. The backup directory says where it is; a failure forgets what the
//! thread knew and reads it there again.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use wf_storage::backup::{BackupError, Base, BaseFile, Links, same_disk};
use wf_storage::log::GroupLog;

use crate::supervision::{self, backups};

use super::NodeError;
use super::router::Router;
use super::schedule::wall_ms;
use super::snapshot::{Backoff, Keep, Snapshots};

mod copier;
mod session;

use copier::Copier;
use session::Session;

/// Log segments after a base at which the next is due, whatever its age: a
/// restore replays no more, 8 GiB at the default size.
const LONGEST_LOG: u64 = 64;

/// What a node backs itself up to, and how.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BackupConfig {
    /// The backup directory; it has to be there.
    pub directory: PathBuf,
    /// How often the log is copied: what a lost machine loses.
    pub sync: Duration,
    /// How long after a base the next is taken.
    pub base_every: Duration,
    /// How far back every moment can be restored.
    pub keep: Duration,
}

/// The node's parts a backup reads.
pub(super) struct Parts {
    data: PathBuf,
    shards: u16,
    log: Arc<GroupLog>,
    keep: Arc<Keep>,
    snapshots: Arc<Snapshots>,
    router: Weak<Router>,
}

impl Parts {
    pub(super) fn new(
        (data, shards): (PathBuf, u16),
        (log, keep): (&Arc<GroupLog>, Arc<Keep>),
        snapshots: &Arc<Snapshots>,
        router: &Arc<Router>,
    ) -> Self {
        Self {
            data,
            shards,
            log: Arc::clone(log),
            keep,
            snapshots: Arc::clone(snapshots),
            router: Arc::downgrade(router),
        }
    }
}

/// How a node's backup stands (ADR-051).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BackupStanding {
    /// The newest moment it holds, in milliseconds since 1970; `None` before
    /// the first.
    pub copied: Option<u64>,
    /// When its newest base was taken.
    pub base: Option<u64>,
    /// Whether the last try failed.
    pub failing: bool,
}

/// The backup thread's state.
struct Backup {
    config: BackupConfig,
    parts: Parts,
    stopping: Arc<AtomicBool>,
    session: Option<Session>,
    backoff: Backoff,
    standing: Arc<Mutex<BackupStanding>>,
}

/// The running backup; its owner ends it with [`Self::finish`].
pub(super) struct Running {
    stopping: Arc<AtomicBool>,
    stop: Option<mpsc::Sender<()>>,
    thread: Option<JoinHandle<()>>,
    standing: Arc<Mutex<BackupStanding>>,
}

impl Running {
    pub(super) fn start(config: BackupConfig, parts: Parts) -> Result<Self, NodeError> {
        let stopping = Arc::new(AtomicBool::new(false));
        let (stop, stopped) = mpsc::channel();
        let interval = config.sync;
        let standing = Arc::<Mutex<BackupStanding>>::default();
        if same_disk(&parts.data, &config.directory) {
            tracing::warn!(
                "the backup directory {} is on the data directory's own disk: copy it elsewhere, \
                 or losing the disk loses both",
                config.directory.display()
            );
        }
        let mut backup = Backup {
            config,
            parts,
            stopping: Arc::clone(&stopping),
            session: None,
            backoff: Backoff::default(),
            standing: Arc::clone(&standing),
        };
        let thread = supervision::spawn("wf-backup".into(), move || {
            backups::run(&stopped, interval, || backup.turn());
        })
        .ok_or(NodeError::Thread)?;
        Ok(Self {
            stopping,
            stop: Some(stop),
            thread: Some(thread),
            standing,
        })
    }

    /// How the backup stands.
    pub(super) fn standing(&self) -> BackupStanding {
        *self.standing.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The node is stopping: a base being taken is given up.
    pub(super) fn stopping(&self) {
        self.stopping.store(true, Ordering::Release);
    }

    /// Copies what the log gained since, now that the node writes no more.
    pub(super) fn finish(mut self) {
        self.stop = None;
        if let Some(thread) = self.thread.take() {
            // A runtime thread only returns; a join error has nothing to report.
            let _joined = thread.join();
        }
    }
}

fn refused(error: &NodeError) -> BackupError {
    BackupError::Io(format!("the snapshot for a base: {error}"))
}

impl Backup {
    fn standing(&self) -> MutexGuard<'_, BackupStanding> {
        self.standing.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn stopped(&self) -> bool {
        self.stopping.load(Ordering::Acquire)
    }

    /// One turn of the thread: copies the log, and a base when one is due.
    fn turn(&mut self) {
        let now = Instant::now();
        if !self.backoff.ready(now) && !self.stopped() {
            return;
        }
        // What is durable by now is copied once the turn ends.
        let at = wall_ms();
        match self.work() {
            Ok(()) => {
                let last = self.session.as_ref().and_then(|now| now.last.as_ref());
                let base = last.map(|base| base.taken);
                let mut standing = self.standing();
                if std::mem::take(&mut standing.failing) {
                    tracing::info!("the backup goes on");
                }
                (standing.copied, standing.base) = (Some(at), base);
                drop(standing);
                self.backoff.succeeded();
            }
            Err(BackupError::Stopped) => {}
            Err(error) => {
                self.session = None;
                self.standing().failing = true;
                let wait = self.backoff.failed(Instant::now(), self.config.sync);
                tracing::warn!("{error}; the backup is tried again in {wait:?}");
            }
        }
    }

    fn work(&mut self) -> Result<(), BackupError> {
        let mut session = match self.session.take() {
            Some(session) => session,
            None => Session::resume(&self.config.directory, &self.parts)?,
        };
        session.copier.copy()?;
        if !self.stopped() && self.due(&session) {
            self.base(&mut session)?;
        }
        self.session = Some(session);
        Ok(())
    }

    fn due(&self, session: &Session) -> bool {
        let Some(last) = session.last.as_ref().filter(|_| session.copier.goes_on()) else {
            return true;
        };
        let age = Duration::from_millis(wall_ms().saturating_sub(last.taken));
        let (segment, _) = self.parts.log.durable_end();
        !session.unbroken
            || age >= self.config.base_every
            || segment.saturating_sub(last.segment) >= LONGEST_LOG
    }

    fn prune_cutoff(&self, now: u64) -> u64 {
        let keep = u64::try_from(self.config.keep.as_millis()).unwrap_or(u64::MAX);
        now.saturating_sub(keep)
    }

    fn prune_expired(&self, session: &Session) {
        if session.last.is_some() {
            let _pruned = session.directory.prune(self.prune_cutoff(wall_ms()));
        }
    }

    /// Takes a base: prunes expired bases first so space is freed before
    /// writing, and sweeps orphan files if the attempt fails partway through.
    fn base(&self, session: &mut Session) -> Result<(), BackupError> {
        self.prune_expired(session);
        let result = self.take_base(session);
        if result.is_err() {
            let _swept = session.directory.sweep_orphans();
            self.prune_expired(session);
        }
        result
    }

    /// Takes a base: a snapshot whose files are held while they are copied,
    /// the log going on in between.
    fn take_base(&self, session: &mut Session) -> Result<(), BackupError> {
        let Some(router) = self.parts.router.upgrade() else {
            return Err(BackupError::Stopped);
        };
        let started = Instant::now();
        let mut links = Links::open(&self.parts.data)?;
        let taken = self
            .parts
            .snapshots
            .take_held(&router, &mut links)
            .map_err(|error| refused(&error))?;
        drop(router);
        taken.held?;
        // The snapshot removed the log before it, so its markers are durable.
        let ready = self.parts.log.durable_end();
        let taken_at = wall_ms();
        session.copier.starts(taken.base);
        session.copier.copy()?;
        if !session.copier.holds(taken.base, ready) {
            return Err(BackupError::Io(
                "the log after a base went before it was copied".to_owned(),
            ));
        }
        let files = self.store(session, &links)?;
        session.copier.copy()?;
        if !session.copier.holds(taken.base, ready) {
            return Err(BackupError::Io(
                "the log after a base went before it was copied".to_owned(),
            ));
        }
        let base = Base {
            id: session.id.clone(),
            release: env!("CARGO_PKG_VERSION").to_owned(),
            taken: taken_at,
            shards: self.parts.shards,
            snapshot: taken.id,
            segment: taken.base,
            ready,
            files,
        };
        session.directory.finish(&base)?;
        let bytes = base
            .files
            .iter()
            .fold(0_u64, |total, file| total.saturating_add(file.length));
        tracing::info!(
            "backed up a base: snapshot {}, {} files, {bytes} bytes, in {} ms",
            base.snapshot,
            base.files.len(),
            started.elapsed().as_millis()
        );
        let from = self.prune_cutoff(base.taken);
        session.last = Some(base);
        session.unbroken = true;
        session.directory.prune(from)
    }

    /// Copies the files `links` holds, but for those the last base has.
    fn store(&self, session: &mut Session, links: &Links) -> Result<Vec<BaseFile>, BackupError> {
        let known: HashMap<_, _> = session
            .last
            .iter()
            .flat_map(|base| &base.files)
            .map(|file| {
                (
                    (file.path.as_str(), file.length, file.modified),
                    &file.digest,
                )
            })
            .collect();
        let Session {
            directory,
            copier,
            unbroken,
            ..
        } = session;
        let mut buffer = Vec::new();
        let mut between = || self.between(copier, *unbroken);
        let mut out = Vec::with_capacity(links.files().len());
        for file in links.files() {
            let same = known
                .get(&(file.path.as_str(), file.length, file.modified))
                .filter(|digest| directory.stores(digest));
            let digest = if let Some(digest) = same {
                (*digest).clone()
            } else {
                directory.store_into(&file.held, file.length, &mut buffer, &mut between)?
            };
            out.push(BaseFile {
                digest,
                length: file.length,
                modified: file.modified,
                path: file.path.clone(),
            });
        }
        Ok(out)
    }

    /// Between the pieces of a long copy the log goes on, and a stopping node
    /// gives the base up. The last base holds what is copied meanwhile while
    /// the log is `unbroken` from it.
    fn between(&self, copier: &mut Copier, unbroken: bool) -> Result<(), BackupError> {
        if self.stopped() {
            return Err(BackupError::Stopped);
        }
        if copier.since() >= self.config.sync {
            let at = wall_ms();
            copier.copy()?;
            if !copier.goes_on() {
                return Err(BackupError::Io(
                    "the log after a base went before it was copied".to_owned(),
                ));
            }
            if unbroken {
                self.standing().copied = Some(at);
            }
        }
        Ok(())
    }
}
