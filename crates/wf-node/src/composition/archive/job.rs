//! One pack: the Flows that wait are read and packed, the pack is begun in the
//! log, its objects are written, it is stored in the log, and the shards remove
//! those of its Flows that did not change since (ADR-068, decision 7).

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::{Duration, Instant};

use wf_application::commands::flow::archive::pack::Stored;
use wf_application::commands::queue::ServiceError;
use wf_archive::pack::{About, Flow, Packed as Objects, Packer, Summary};
use wf_ports::archive::StoreError;
use wf_storage::cold::ColdReader;

use crate::composition::router::Router;
use crate::composition::schedule::wall_ms;
use crate::composition::uuid;
use crate::supervision::shard::state::PackChange;
use crate::supervision::shard::state::archive::{
    self as aside, Ends, Image, Imaged, Most, Packed, Taken, Value,
};
use crate::supervision::shard::{ArchiveOp, Done, Request};

use super::{Archive, Unread, names};

/// A pack is closed once its Flows take this much or are this many.
pub(super) const PACK_BYTES: u64 = 64 * 1024 * 1024;
pub(super) const PACK_FLOWS: u64 = 100_000;

/// How much a shard is asked for at once.
const PART: Most = Most {
    flows: 512,
    bytes: 4 * 1024 * 1024,
};

/// How many Flows a shard removes at once.
const REMOVED: usize = 512;

/// How long a shard has to answer.
const ANSWER: Duration = Duration::from_secs(30);

/// How soon the node's stop ends a wait for an answer.
const LOOK: Duration = Duration::from_millis(50);

/// The longest body of a Flow; an image is far below it.
const LONGEST: usize = 1 << 30;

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

/// A pack being filled.
struct Filled {
    packer: Packer,
    /// The Flows in it, by shard.
    gone: Vec<(usize, Vec<Packed>)>,
    unread: Unread,
}

impl Filled {
    fn full(&self) -> bool {
        let flows = u64::try_from(self.packer.flows()).unwrap_or(u64::MAX);
        flows >= PACK_FLOWS || self.packer.raw_bytes() >= PACK_BYTES
    }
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

/// What tells the image that was read from every other of its Flow, and what it
/// takes on disk.
const fn imaged(flow: &Taken) -> Option<(Imaged, u64)> {
    let ends = flow.ends;
    match &flow.image {
        Image::Cold(location) => Some((Imaged::Cold(*location), location.length as u64)),
        Image::Here(version, _) => {
            let version = *version;
            Some((Imaged::Here { version, ends }, 0))
        }
        Image::Lost => None,
    }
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
        self.archive(0, |done| ArchiveOp::Pack { change, done })
    }

    pub(super) fn stored<T>(&self, answer: Result<T, StoreError>) -> Result<T, Ended> {
        answer.map_err(|error| self.failed(error.to_string()))
    }

    /// The values `refs` name, each once, those that are not gone; `None` when
    /// one of them cannot be read.
    fn values<'r>(
        &self,
        index: usize,
        refs: impl Iterator<Item = &'r Vec<u8>>,
    ) -> Result<Option<Vec<Value>>, Ended> {
        let mut seen = BTreeSet::new();
        let refs: Vec<_> = refs.filter(|name| seen.insert(*name)).cloned().collect();
        if refs.is_empty() {
            return Ok(Some(Vec::new()));
        }
        let values = self.archive(index, |done| ArchiveOp::Values { refs, done })?;
        Ok(values.ok())
    }

    /// Puts a Flow of shard `index` in the pack; `false` when `image` is not
    /// its own, or not whole, or a value it refers to cannot be read.
    fn pack(
        &self,
        index: usize,
        flow: &Taken,
        image: &[u8],
        filled: &mut Filled,
    ) -> Result<bool, Ended> {
        let Some(about) = aside::about(image).filter(|about| about.key == flow.key) else {
            return Ok(false);
        };
        let refs = about.refs.iter().chain(&flow.held);
        let Some(values) = self.values(index, refs)? else {
            return Ok(false);
        };
        let level = self.router.level.get();
        let body = aside::body(level, image, &values).filter(|body| body.len() <= LONGEST);
        let Some(body) = body else {
            return Ok(false);
        };
        let (partition, id) = &flow.key;
        let packed = filled.packer.add(&Flow {
            partition: partition.name(),
            id,
            about: About {
                flow_type: &about.flow_type,
                state: &about.state,
                created_at_ms: about.created_at_ms,
                finished_at_ms: about.finished_at_ms,
                version: about.version,
            },
            body: &body,
        });
        packed.map_err(|error| Ended::Failed(error.to_string()))?;
        Ok(true)
    }

    /// Whether `flow` still waits as it was taken.
    fn still(&self, index: usize, class: &str, flow: &Taken) -> Result<bool, Ended> {
        let (at, sequence) = flow.ends;
        let before: Option<Ends> = match (at.checked_sub(1), sequence.checked_sub(1)) {
            (_, Some(sequence)) => Some((at, sequence)),
            (Some(at), None) => Some((at, u64::MAX)),
            (None, None) => None,
        };
        let first = self.archive(index, |done| ArchiveOp::Take {
            class: class.to_owned(),
            after: before,
            most: Most { flows: 1, bytes: 1 },
            done,
        })?;
        Ok(first.first() == Some(flow))
    }

    /// Reads the Flows a shard told of and packs them, until the pack is full.
    fn fill(
        &self,
        (index, class): (usize, &str),
        taken: Vec<Taken>,
        filled: &mut Filled,
    ) -> Result<(), Ended> {
        let mut images: Vec<Option<Vec<u8>>> = taken.iter().map(|_| None).collect();
        let mut places = Vec::new();
        let mut of = Vec::new();
        for (position, flow) in taken.iter().enumerate() {
            if let Image::Cold(location) = &flow.image {
                places.push(*location);
                of.push(position);
            }
        }
        let mut reader = ColdReader::new(Arc::clone(&self.router.cold));
        reader.read_batch_best_effort(&places, |place, image| {
            if let Some(slot) = of.get(place).and_then(|at| images.get_mut(*at)) {
                *slot = Some(image.to_vec());
            }
        });
        let mut gone = Vec::with_capacity(taken.len());
        for (flow, read) in taken.into_iter().zip(images) {
            if filled.full() {
                break;
            }
            let image = match &flow.image {
                Image::Here(_, image) => Some(image.as_slice()),
                Image::Cold(_) | Image::Lost => read.as_deref(),
            };
            let packed = match image {
                Some(image) => self.pack(index, &flow, image, filled)?,
                None => false,
            };
            let as_read = imaged(&flow);
            match as_read.filter(|_| packed) {
                Some((image, _)) => gone.push(Packed {
                    key: flow.key,
                    image,
                }),
                None if self.still(index, class, &flow)? => {
                    let bytes = as_read.map_or(0, |(_, bytes)| bytes);
                    filled.unread.flows = filled.unread.flows.saturating_add(1);
                    filled.unread.bytes = filled.unread.bytes.saturating_add(bytes);
                }
                // It changed or went before it was read.
                None => {}
            }
        }
        filled.gone.push((index, gone));
        Ok(())
    }

    /// Reads what waits for `class`, as much as a pack takes, from `shards` in
    /// this order.
    fn collect(&self, class: &str, shards: &[usize]) -> Result<Filled, Ended> {
        let mut filled = Filled {
            packer: Packer::new(),
            gone: Vec::new(),
            unread: Unread::default(),
        };
        for index in shards {
            self.shard((*index, class), &mut filled)?;
        }
        Ok(filled)
    }

    /// Reads what waits on one shard, up to a full pack.
    fn shard(&self, (index, class): (usize, &str), filled: &mut Filled) -> Result<(), Ended> {
        let mut after = None;
        while !filled.full() {
            let taken = self.archive(index, |done| ArchiveOp::Take {
                class: class.to_owned(),
                after,
                most: PART,
                done,
            })?;
            let Some(last) = taken.last() else {
                break;
            };
            after = Some(last.ends);
            self.fill((index, class), taken, filled)?;
        }
        Ok(())
    }

    /// Writes the objects of a pack that was begun.
    fn write(&self, [data, index]: &[String; 2], objects: Objects) -> Result<Summary, Ended> {
        let store = &self.archive.config.store;
        self.going()?;
        self.stored(store.put(data, objects.data))?;
        self.going()?;
        self.stored(store.put(index, objects.index))?;
        Ok(objects.summary)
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
        let at = wall_ms();
        // The order of the names is the order of the packs.
        let last = self.router.packs.last();
        let name = uuid::new(uuid::after(at, last.as_deref()))
            .ok_or_else(|| Ended::Failed("the system gave no random bytes".to_owned()))?;
        tried.push(name.clone());
        self.change(PackChange::Begin {
            name: name.clone(),
            class: class.to_owned(),
            at,
        })?;
        let names = names::of(&self.archive.config.prefix, class, &name);
        let summary = self.write(&names, objects)?;
        let said = format!(
            "{} finished Flows of the class {class} are in a pack, {} bytes of {}",
            summary.flows,
            summary.data_bytes.saturating_add(summary.index_bytes),
            summary.raw_bytes,
        );
        let stored = stored(summary);
        self.change(PackChange::Store { name, stored })?;
        let [data, _] = names;
        tracing::info!("{said}, {data}, after {} ms", started.elapsed().as_millis());
        for (index, gone) in filled.gone {
            for packed in gone.chunks(REMOVED) {
                self.archive(index, |done| ArchiveOp::Remove {
                    packed: packed.to_vec(),
                    done,
                })?;
            }
        }
        Ok(done)
    }
}
