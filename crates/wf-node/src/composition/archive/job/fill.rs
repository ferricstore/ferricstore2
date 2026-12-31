//! What goes into a pack: the Flows that wait, each with the values it refers to
//! (ADR-068, decision 3), but for those that came back from a pack and did not
//! change (decision 15).

use std::collections::BTreeSet;
use std::sync::Arc;

use wf_archive::pack::{About, Flow, Packer};
use wf_storage::cold::ColdReader;

use crate::composition::archive::Unread;
use crate::supervision::shard::ArchiveOp;
use crate::supervision::shard::state::archive::{
    self as aside, Ends, Image, Imaged, Most, Packed, Taken, Value,
};

use super::{Ended, Job, PACK_BYTES, PACK_FLOWS};

/// How much a shard is asked for at once.
const PART: Most = Most {
    flows: 512,
    bytes: 4 * 1024 * 1024,
};

/// The longest body of a Flow; an image is far below it.
const LONGEST: usize = 1 << 30;

/// What became of a Flow that waits.
enum Became {
    Packed,
    /// It came back from a pack and is still what that one has.
    There,
    /// It is not its own, or not whole, or a value it refers to cannot be read.
    Unread,
}

/// A pack being filled.
pub(super) struct Filled {
    pub(super) packer: Packer,
    /// The Flows in it, by shard.
    pub(super) gone: Vec<(usize, Vec<Packed>)>,
    pub(super) unread: Unread,
}

impl Filled {
    pub(super) fn full(&self) -> bool {
        let flows = u64::try_from(self.packer.flows()).unwrap_or(u64::MAX);
        flows >= PACK_FLOWS || self.packer.raw_bytes() >= PACK_BYTES
    }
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

    /// Puts the Flow of `image`, of shard `index`, in the pack, unless one of
    /// `class` has it: a second one would tell it twice, and an old run of an id
    /// as the last.
    fn pack(
        &self,
        (index, class): (usize, &str),
        flow: &Taken,
        image: &[u8],
        filled: &mut Filled,
    ) -> Result<Became, Ended> {
        let Some(about) = aside::about(image).filter(|about| about.key == flow.key) else {
            return Ok(Became::Unread);
        };
        let from = about.from_pack.as_ref();
        if from.is_some_and(|from| {
            // One that was erased is from a pack that is none, and in none again.
            let there = || from.pack.is_empty() || self.router.packs.has(&from.pack, class);
            from.version == about.version && there()
        }) {
            return Ok(Became::There);
        }
        let refs = about.refs.iter().chain(&flow.held);
        let Some(values) = self.values(index, refs)? else {
            return Ok(Became::Unread);
        };
        let level = self.router.level.get();
        let body = aside::body(level, image, &values).filter(|body| body.len() <= LONGEST);
        let Some(body) = body else {
            return Ok(Became::Unread);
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
        Ok(Became::Packed)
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
        let mut there = Vec::new();
        for (flow, read) in taken.into_iter().zip(images) {
            if filled.full() {
                break;
            }
            let image = match &flow.image {
                Image::Here(_, image) => Some(image.as_slice()),
                Image::Cold(_) | Image::Lost => read.as_deref(),
            };
            let became = match image {
                Some(image) => self.pack((index, class), &flow, image, filled)?,
                None => Became::Unread,
            };
            let as_read = imaged(&flow);
            let packed = |(image, _)| Packed {
                key: flow.key.clone(),
                image,
            };
            match became {
                Became::Packed => gone.extend(as_read.map(packed)),
                Became::There => there.extend(as_read.map(packed)),
                Became::Unread if self.still(index, class, &flow)? => {
                    let bytes = as_read.map_or(0, |(_, bytes)| bytes);
                    filled.unread.flows = filled.unread.flows.saturating_add(1);
                    filled.unread.bytes = filled.unread.bytes.saturating_add(bytes);
                }
                // It changed or went before it was read.
                Became::Unread => {}
            }
        }
        filled.gone.push((index, gone));
        // Their pack is stored long since.
        self.remove(index, &there)
    }

    /// Reads what waits for `class`, as much as a pack takes, from `shards` in
    /// this order.
    pub(super) fn collect(&self, class: &str, shards: &[usize]) -> Result<Filled, Ended> {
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
}
