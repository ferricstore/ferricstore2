//! The archiver's thread: on the leader it looks at what waits, makes packs of
//! it once there is enough or the first waited long enough, and deletes what is
//! left of packs that were begun and never stored (ADR-068).

use std::collections::BTreeMap;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Weak, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use wf_application::commands::flow::archive::Waiting;

use crate::composition::NodeError;
use crate::composition::router::Router;
use crate::composition::schedule::wall_ms;
use crate::composition::snapshot::Backoff;
use crate::supervision::shard::ArchiveOp;
use crate::supervision::shard::state::PackChange;
use crate::supervision::shard::state::archive::Waiting as OnShard;
use crate::supervision::{self, snapshots};

use super::job::{Ended, Job, PACK_BYTES, PACK_FLOWS};
use super::{Archive, Reminder, Standing, Unread, names, status};

#[cfg(test)]
mod tests;

/// How often it looks at least.
const LOOK: Duration = Duration::from_secs(5);
/// And at most.
const PAUSE: Duration = Duration::from_millis(10);

/// The first wait after a failure.
const RETRY: Duration = Duration::from_secs(1);

/// The running archiver; its owner ends it with [`Self::finish`].
pub(in crate::composition) struct Running {
    archive: Arc<Archive>,
    stop: mpsc::Sender<()>,
    /// Its own, and those that read for clients.
    threads: Vec<JoinHandle<()>>,
}

impl Running {
    /// Starts it beside the `threads` that read for clients.
    pub(super) fn start(
        router: &Arc<Router>,
        archive: Arc<Archive>,
        mut threads: Vec<JoinHandle<()>>,
    ) -> Result<Self, NodeError> {
        let (stop, stopped) = mpsc::channel();
        let interval = archive.config.max_wait.clamp(PAUSE, LOOK);
        let mut archiver = Archiver {
            router: Arc::downgrade(router),
            archive: Arc::clone(&archive),
            stopping: Arc::clone(archive.readers.stopping()),
            retry: RETRY.min(interval),
            backoff: Backoff::default(),
            tried: Vec::new(),
            ended: BTreeMap::new(),
            unknown: Reminder::default(),
        };
        let thread = supervision::spawn("wf-archiver".into(), move || {
            snapshots::run(&stopped, interval, || archiver.turn());
        })
        .ok_or(NodeError::Thread)?;
        threads.push(thread);
        Ok(Self {
            archive,
            stop,
            threads,
        })
    }

    /// Ends them at once, whatever they wait for.
    pub(in crate::composition) fn finish(self) {
        self.archive.readers.close();
        self.archive.config.store.close();
        drop(self.stop);
        for thread in self.threads {
            // A runtime thread only returns; a join error has nothing to report.
            let _joined = thread.join();
        }
    }
}

struct Archiver {
    router: Weak<Router>,
    archive: Arc<Archive>,
    stopping: Arc<AtomicBool>,
    /// The first wait after a failure.
    retry: Duration,
    backoff: Backoff,
    /// The packs it began itself that may not be stored.
    tried: Vec<String>,
    /// When it last had packed all that waited for a class.
    ended: BTreeMap<String, Instant>,
    /// Of Flows that wait for a class the node does not have.
    unknown: Reminder,
}

/// What waits for each class, the one that waits longest first. A class waits
/// from when all of it was last packed, `ended` ago, at the earliest: what is
/// older could not be read then.
fn waiting(
    shards: &[BTreeMap<String, OnShard>],
    now: u64,
    ended: impl Fn(&str) -> Option<Duration>,
) -> Vec<(String, Waiting)> {
    let mut classes: Vec<_> = status::sum(shards).into_iter().collect();
    for (class, waiting) in &mut classes {
        let ended = ended(class).map(|ended| {
            let ago = u64::try_from(ended.as_millis()).unwrap_or(u64::MAX);
            now.saturating_sub(ago)
        });
        let since = waiting.since;
        waiting.since = since.map(|since| since.max(ended.unwrap_or_default()));
    }
    classes.sort_by_key(|(_, waiting)| waiting.since);
    classes
}

/// Whether it is time for a pack of what waits, beside what could not be read:
/// there is enough for one, or it waited for `max_wait`.
fn due((waiting, now): (&Waiting, u64), unread: Unread, max_wait: Duration) -> bool {
    let flows = waiting.flows.saturating_sub(unread.flows);
    let bytes = waiting.bytes.saturating_sub(unread.bytes);
    if flows >= PACK_FLOWS || bytes >= PACK_BYTES {
        return true;
    }
    let waited = waiting.since.map(|since| now.saturating_sub(since));
    waited.is_some_and(|ms| Duration::from_millis(ms) >= max_wait)
}

/// The shards where Flows wait for `class`, those of the first ones first.
fn order(shards: &[BTreeMap<String, OnShard>], class: &str) -> Vec<usize> {
    let waits = shards.iter().enumerate();
    let mut waits: Vec<(u64, usize)> = waits
        .filter_map(|(index, waits)| Some((waits.get(class)?.since, index)))
        .collect();
    waits.sort_unstable();
    waits.into_iter().map(|(_, index)| index).collect()
}

impl Archiver {
    /// One turn of the thread: every pack there is enough for.
    fn turn(&mut self) {
        let Some(router) = self.router.upgrade() else {
            return;
        };
        let idle = !router.packs.wanted() && router.packs.begun().is_empty();
        if router.held || router.serving().is_err() || idle {
            self.rest();
            return;
        }
        if !self.backoff.ready(Instant::now()) {
            return;
        }
        loop {
            match self.step(&router) {
                Ok(true) => self.succeeded(),
                Ok(false) => return self.succeeded(),
                Err(Ended::Stopped) => return self.rest(),
                Err(Ended::Failed(why)) => return self.failed(why),
            }
        }
    }

    fn succeeded(&mut self) {
        if self.archive.standing().failed.take().is_some() {
            tracing::info!("the archive goes on");
        }
        self.backoff.succeeded();
    }

    fn failed(&mut self, why: String) {
        let wait = self.backoff.failed(Instant::now(), self.retry);
        tracing::warn!("the archive: {why}; it is tried again in {wait:?}");
        self.archive.standing().failed = Some((wall_ms(), why));
    }

    /// There is nothing to do here: another member leads, or no type has a
    /// class.
    fn rest(&mut self) {
        self.tried.clear();
        self.ended.clear();
        self.backoff.succeeded();
        let mut standing = self.archive.standing();
        *standing = Standing::default();
    }

    /// Looks at what waits and makes one pack that is due; whether there was
    /// one.
    fn step(&mut self, router: &Router) -> Result<bool, Ended> {
        let archive = Arc::clone(&self.archive);
        let stopping = Arc::clone(&self.stopping);
        let job = Job {
            router,
            archive: &archive,
            stopping: &stopping,
        };
        let mut shards = Vec::with_capacity(router.shards.len());
        for index in 0..router.shards.len() {
            shards.push(job.archive(index, |done| ArchiveOp::Waiting { done })?);
        }
        let ended = |class: &str| self.ended.get(class).map(Instant::elapsed);
        let classes = waiting(&shards, wall_ms(), ended);
        archive.standing().look(&classes);
        // Shard 0 answered after every change of a pack it was asked for, so
        // one that shows as begun now was not stored.
        self.delete_left(&job)?;
        let max_wait = archive.config.max_wait;
        for (class, waiting) in classes {
            if !archive.has(class.as_bytes()) {
                self.remind(&class, &waiting);
                continue;
            }
            let unread = archive.standing().unread.get(&class).copied();
            let now = (&waiting, wall_ms());
            if !due(now, unread.unwrap_or_default(), max_wait) {
                continue;
            }
            let began = Instant::now();
            let (unread, full) = job.run(&class, &order(&shards, &class), &mut self.tried)?;
            self.note(&class, unread, full);
            if full {
                self.ended.remove(&class);
            } else {
                self.ended.insert(class, began);
            }
            return Ok(true);
        }
        Ok(false)
    }

    /// Notes what could not be read of `class`, and says so when it is news. A
    /// `full` pack ended before it saw all there is.
    fn note(&self, class: &str, unread: Unread, full: bool) {
        let mut standing = self.archive.standing();
        let before = standing.unread.get(class).copied().unwrap_or_default();
        if unread == before || (full && unread.flows <= before.flows) {
            return;
        }
        if unread.flows == 0 {
            standing.unread.remove(class);
            return;
        }
        standing.unread.insert(class.to_owned(), unread);
        drop(standing);
        tracing::error!(
            "{} finished Flows of the class {class} cannot be read: they stay, and are in no pack",
            unread.flows
        );
    }

    fn remind(&mut self, class: &str, waiting: &Waiting) {
        if self.unknown.due() {
            tracing::warn!(
                "{} finished Flows wait for the class {class} of the archive, which \
                 FERRICSTORE_ARCHIVE_CLASSES does not name: they stay",
                waiting.flows
            );
        }
    }

    /// Deletes what there is of the packs that were begun and will not be
    /// stored: its own, and those that another member began too long ago. The
    /// log says first that they are given up, so that whoever began one and is
    /// still at it cannot store it any more.
    fn delete_left(&mut self, job: &Job<'_>) -> Result<(), Ended> {
        let config = &self.archive.config;
        for (name, pack) in job.router.packs.begun() {
            let since = wall_ms().saturating_sub(pack.begun_at_ms);
            let old = Duration::from_millis(since) >= config.abandoned_after;
            if !old && !self.tried.contains(&name) {
                continue;
            }
            if !pack.given_up {
                job.change(PackChange::GiveUp { name: name.clone() })?;
            }
            for object in names::of(&config.prefix, &pack.class, &name) {
                job.going()?;
                job.stored(config.store.delete(&object))?;
            }
            job.change(PackChange::Forget { name })?;
        }
        self.tried.clear();
        Ok(())
    }
}
