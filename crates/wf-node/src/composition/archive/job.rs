//! One pack: the Flows that wait are read and packed, the pack is begun in the
//! log, its objects are written, it is stored in the log, and the shards remove
//! those of its Flows that did not change since (ADR-068, decision 7).

mod fill;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::{Duration, Instant};

use wf_application::commands::flow::archive::pack::Stored;
use wf_application::commands::queue::ServiceError;
use wf_archive::pack::{Packed as Objects, Summary};
use wf_ports::archive::StoreError;

use crate::composition::router::Router;
use crate::composition::schedule::wall_ms;
use crate::composition::uuid;
use crate::supervision::shard::state::PackChange;
use crate::supervision::shard::state::archive::Packed;
use crate::supervision::shard::{ArchiveOp, Done, Request};

use super::{Archive, Unread, names};

/// A pack is closed once its Flows take this much or are this many.
pub(super) const PACK_BYTES: u64 = 64 * 1024 * 1024;
pub(super) const PACK_FLOWS: u64 = 100_000;

/// How many Flows a shard removes at once.
const REMOVED: usize = 512;

/// How long a shard has to answer.
const ANSWER: Duration = Duration::from_secs(30);

/// How soon the node's stop ends a wait for an answer.
const LOOK: Duration = Duration::from_millis(50);

/// Why there is no more.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Ended {
    /// The node stops, or does not lead any more.
    Stopped,
    Failed(String),
}

/// What a job is done with.
pub(super) struct Job<'a> {
    pub(super) router: &'a Router,
    pub(super) archive: &'a Archive,
    pub(super) stopping: &'a AtomicBool,
}

/// What the registry says of a stored pack.
pub(super) fn stored(summary: Summary) -> Stored {
    let told = Stored {
        flows: summary.flows,
        raw_bytes: summary.raw_bytes,
        data_bytes: summary.data_bytes,
        index_bytes: summary.index_bytes,
        filter_bytes: summary.filter_bytes,
        finished_ms: summary.finished_ms,
        types: None,
    };
    told.naming(summary.types)
}

impl Job<'_> {
    /// Goes on only while the node leads and does not stop.
    pub(super) fn going(&self) -> Result<(), Ended> {
        if self.stopping.load(Ordering::Acquire) || self.router.serving().is_err() {
            return Err(Ended::Stopped);
        }
        Ok(())
    }

    fn failed(&self, why: String) -> Ended {
        self.going().err().unwrap_or(Ended::Failed(why))
    }

    /// What shard `index` answers; the node's stop ends the wait for it.
    pub(super) fn archive<T: Send + 'static>(
        &self,
        index: usize,
        make: impl FnOnce(Done<T>) -> ArchiveOp,
    ) -> Result<T, Ended> {
        self.going()?;
        let (sender, answers) = mpsc::channel();
        let request = make(Box::new(move |answer: Result<T, ServiceError>| {
            // Nobody waits any more when the node stops.
            let _told = sender.send(answer);
        }));
        self.router.send(index, Request::Archive(request));
        let asked = Instant::now();
        loop {
            match answers.recv_timeout(LOOK) {
                Ok(answer) => return answer.map_err(|error| self.failed(error.to_string())),
                Err(RecvTimeoutError::Timeout) if asked.elapsed() < ANSWER => self.going()?,
                Err(_) => return Err(self.failed(format!("shard {index} did not answer"))),
            }
        }
    }

    /// Changes which packs there are.
    pub(super) fn change(&self, change: PackChange) -> Result<(), Ended> {
        let change = Box::new(change);
        self.archive(0, |done| ArchiveOp::Pack { change, done })
    }

    pub(super) fn stored<T>(&self, answer: Result<T, StoreError>) -> Result<T, Ended> {
        answer.map_err(|error| self.failed(error.to_string()))
    }

    /// Has shard `index` remove those of `packed`, which a stored pack has, that
    /// did not change since they were read.
    fn remove(&self, index: usize, packed: &[Packed]) -> Result<(), Ended> {
        for packed in packed.chunks(REMOVED) {
            self.archive(index, |done| ArchiveOp::Remove {
                packed: packed.to_vec(),
                done,
            })?;
        }
        Ok(())
    }

    /// Begins the pack `name` of `class`, which is added to `tried` before, and
    /// writes its objects; what the registry is to say of it once it is stored.
    pub(super) fn put(
        &self,
        (name, class): (&str, &str),
        objects: Objects,
        tried: &mut Vec<String>,
    ) -> Result<Stored, Ended> {
        tried.push(name.to_owned());
        self.change(PackChange::Begin {
            name: name.to_owned(),
            class: class.to_owned(),
            at: wall_ms(),
        })?;
        let store = &self.archive.config.store;
        let [data, index] = names::of(&self.archive.config.prefix, class, name);
        // One whose Flows a rule of the bucket deleted has an index alone.
        if !objects.data.is_empty() {
            self.going()?;
            self.stored(store.put(&data, objects.data))?;
        }
        self.going()?;
        self.stored(store.put(&index, objects.index))?;
        Ok(stored(objects.summary))
    }

    /// Deletes what there is of the packs that were begun and will not be
    /// stored: those of `tried`, which this node began itself or gave up, those
    /// that are given up by the log, and those that another member began too long
    /// ago. The log says first that they are given up, so that whoever began one
    /// and is still at it cannot store it any more. One is given up once its
    /// objects were written, or long after that, so nobody writes them now. Every
    /// change of a pack that shows must be in the log by now.
    pub(super) fn delete_left(&self, tried: &mut Vec<String>) -> Result<(), Ended> {
        let config = &self.archive.config;
        for (name, pack) in self.router.packs.begun() {
            let since = wall_ms().saturating_sub(pack.begun_at_ms);
            let old = Duration::from_millis(since) >= config.abandoned_after;
            if !old && !pack.given_up && !tried.contains(&name) {
                continue;
            }
            if !pack.given_up {
                self.change(PackChange::GiveUp { name: name.clone() })?;
            }
            for object in names::of(&config.prefix, &pack.class, &name) {
                self.going()?;
                self.stored(config.store.delete(&object))?;
            }
            self.change(PackChange::Forget { name })?;
        }
        tried.clear();
        Ok(())
    }

    /// Makes one pack of what waits for `class` on `shards`, whose name is added
    /// to `tried` before it is begun; what could not be read, and whether the
    /// pack is full, so that more may wait.
    pub(super) fn run(
        &self,
        class: &str,
        shards: &[usize],
        tried: &mut Vec<String>,
    ) -> Result<(Unread, bool), Ended> {
        let started = Instant::now();
        let filled = self.collect(class, shards)?;
        let done = (filled.unread, filled.full());
        if filled.packer.flows() == 0 {
            return Ok(done);
        }
        let full = |error: wf_archive::pack::PackError| Ended::Failed(error.to_string());
        let objects = filled.packer.finish().map_err(full)?;
        // The order of the names is the order of the packs.
        let last = self.router.packs.last();
        let name = uuid::new(uuid::after(wall_ms(), last.as_deref()))
            .ok_or_else(|| Ended::Failed("the system gave no random bytes".to_owned()))?;
        let stored = self.put((&name, class), objects, tried)?;
        let said = format!(
            "{} finished Flows of the class {class} are in a pack, {} bytes of {}",
            stored.flows,
            stored.data_bytes.saturating_add(stored.index_bytes),
            stored.raw_bytes,
        );
        let [data, _] = names::of(&self.archive.config.prefix, class, &name);
        self.change(PackChange::Store { name, stored })?;
        tracing::info!("{said}, {data}, after {} ms", started.elapsed().as_millis());
        for (index, gone) in filled.gone {
            self.remove(index, &gone)?;
        }
        Ok(done)
    }
}
