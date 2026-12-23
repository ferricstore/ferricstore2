//! A node's backup of itself (ADR-049): on its own thread it copies what the
//! log gained every few seconds, and a base, a snapshot with its files, once
//! a day. The backup directory says where it is; a failure forgets what the
//! thread knew and reads it there again. A group's member backs itself up the
//! same way (ADR-052): the `source` module says what differs.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use wf_storage::backup::{BackupError, contains_path, same_disk};

use crate::supervision::{self, backups};

use super::NodeError;
use super::snapshot::Backoff;

mod base;
mod copier;
mod session;
mod source;

use session::Session;
pub(super) use source::{Member, Parts};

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

impl BackupConfig {
    /// That the backup outlives the data directory `data`.
    pub(super) fn outlives(&self, data: &Path) -> Result<(), NodeError> {
        if contains_path(data, &self.directory) {
            return Err(NodeError::Store {
                store: "backup directory",
                why: "inside the data directory it is to outlive".to_owned(),
            });
        }
        Ok(())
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
        match self.work() {
            Ok(at) => {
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
            Err(error) if self.stopped() => {
                tracing::warn!("{error}; the backup ends before the node's last changes");
            }
            Err(error) => {
                self.standing().failing = true;
                let wait = self.backoff.failed(Instant::now(), self.config.sync);
                tracing::warn!("{error}; the backup is tried again in {wait:?}");
            }
        }
    }

    /// Copies up to now, and takes a base when one is due. A mark that cannot
    /// be had leaves what the thread knows as it is; any later failure forgets
    /// it, and it is read again from the backup. The moment copied up to.
    fn work(&mut self) -> Result<u64, BackupError> {
        let mark = self.parts.mark(&self.stopping)?;
        let mut session = match self.session.take() {
            Some(session) => session,
            None => Session::resume(&self.config.directory, &self.parts)?,
        };
        session.copier.copy(&mark)?;
        if !self.stopped() && self.due(&session)? {
            self.base(&mut session)?;
        }
        self.session = Some(session);
        Ok(mark.time)
    }
}
