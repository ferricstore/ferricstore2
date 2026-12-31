//! `FLOW.ARCHIVE.STATUS`: the packs from the node's view of them, and what waits
//! from every shard.

use std::collections::BTreeMap;
use std::sync::Arc;

use wf_application::commands::flow::Term;
use wf_application::commands::flow::archive::pack::{Pack, Totals};
use wf_application::commands::flow::archive::{Class, Status, Waiting, told};
use wf_application::commands::queue::Reply;

use crate::composition::gather::ItemGather;
use crate::composition::router::Router;
use crate::supervision::packs::Packs;
use crate::supervision::shard::state::archive::Waiting as OnShard;
use crate::supervision::shard::{ArchiveOp, Request};

use super::{Archive, names, no_archive};

/// How a node's archive stands (ADR-051). What waits and what cannot be read
/// only the leader knows.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ArchiveStanding {
    /// Whether the last try failed, or there can be none: a type's policy names
    /// a class, and the node has no archive.
    pub failing: bool,
    /// The Flows that wait for a pack.
    pub waiting: u64,
    /// Since when the first of them that can be read waits, in milliseconds
    /// since 1970: the end of its retention, or when all there was went into a
    /// pack last. `None` when none waits.
    pub waiting_since: Option<u64>,
    /// How many of them could not be read.
    pub unreadable: u64,
    /// The packs in the store.
    pub packs: u64,
    /// The Flows in them.
    pub flows: u64,
    /// What they take there.
    pub bytes: u64,
}

/// How the archive of `router`'s node stands; `None` when it has none and no
/// type names a class.
pub(in crate::composition) fn measured(router: &Router) -> Option<ArchiveStanding> {
    let archive = router.archive.get();
    if archive.is_none() && !router.packs.wanted() {
        return None;
    }
    let packs = router.packs.totals().into_values();
    let kept = |all: ArchiveStanding, class: Totals| ArchiveStanding {
        packs: all.packs.saturating_add(class.packs),
        flows: all.flows.saturating_add(class.flows),
        bytes: all.bytes.saturating_add(class.bytes),
        ..all
    };
    let kept = packs.fold(ArchiveStanding::default(), kept);
    // The rest is the leader's to tell, whatever its archiver was at before.
    if router.serving().is_err() {
        return Some(kept);
    }
    let Some(archive) = archive else {
        return Some(ArchiveStanding {
            failing: true,
            ..kept
        });
    };
    let standing = archive.standing();
    let unread = standing.unread.values().map(|unread| unread.flows);
    Some(ArchiveStanding {
        failing: standing.failed.is_some(),
        waiting: standing.waiting.flows,
        waiting_since: standing.waiting.since,
        unreadable: unread.fold(0, u64::saturating_add),
        ..kept
    })
}

/// What waits on every shard, by class.
pub(super) fn sum(shards: &[BTreeMap<String, OnShard>]) -> BTreeMap<String, Waiting> {
    let mut all: BTreeMap<String, Waiting> = BTreeMap::new();
    for (class, on_shard) in shards.iter().flatten() {
        let waiting = all.entry(class.clone()).or_default();
        waiting.flows = waiting.flows.saturating_add(on_shard.flows);
        waiting.bytes = waiting.bytes.saturating_add(on_shard.bytes);
        let since = waiting.since.unwrap_or(u64::MAX);
        waiting.since = Some(since.min(on_shard.since));
    }
    all
}

/// Each class of the archive, if there is one, and each that has packs or Flows
/// that wait.
fn of(packs: &Packs, archive: Option<&Archive>, waiting: BTreeMap<String, Waiting>) -> Status {
    let mut classes: BTreeMap<String, Class> = BTreeMap::new();
    let mut failed = None;
    if let Some(archive) = archive {
        for class in &archive.config.classes {
            classes.insert(class.clone(), Class::default());
        }
        let standing = archive.standing();
        failed.clone_from(&standing.failed);
        for (class, unread) in &standing.unread {
            classes.entry(class.clone()).or_default().unreadable = unread.flows;
        }
    }
    for (class, kept) in packs.totals() {
        classes.entry(class).or_default().kept = kept;
    }
    for (class, waits) in waiting {
        classes.entry(class).or_default().waiting = waits;
    }
    Status {
        configured: archive.is_some(),
        classes,
        failed,
        objects: None,
    }
}

/// The names of the objects that `archive` reads, in their order.
fn objects(packs: &Packs, archive: &Archive) -> Vec<String> {
    let packs = packs.stored(|_, _| true);
    let named =
        |(name, pack): &(String, Arc<Pack>)| names::of(&archive.config.prefix, &pack.class, name);
    let mut objects: Vec<String> = packs.iter().flat_map(named).collect();
    objects.sort_unstable();
    objects
}

/// Answers `FLOW.ARCHIVE.STATUS` on the member that leads, with the names of the
/// `objects` it reads.
pub(super) fn status(router: &Arc<Router>, objects: bool, reply: Reply<Term>) {
    if objects && router.archive.get().is_none() {
        return reply(Err(no_archive()));
    }
    let node = Arc::clone(router);
    router.when_readable(Box::new(move |readable| {
        // One that did not lead any more would be current and not know what waits.
        match readable.and_then(|()| node.serving()) {
            Ok(()) => gather(&node, objects, reply),
            Err(error) => reply(Err(error)),
        }
    }));
}

/// Answers once every shard told what waits there.
fn gather(router: &Router, named: bool, reply: Reply<Term>) {
    let shards = router.shards.len();
    let packs = Arc::clone(&router.packs);
    let archive = router.archive.get().cloned();
    let all = Arc::new(ItemGather::new(
        shards,
        shards,
        Box::new(move |waiting| {
            reply(waiting.map(|waiting| {
                let archive = archive.as_deref();
                let mut status = of(&packs, archive, sum(&waiting));
                let archive = archive.filter(|_| named);
                status.objects = archive.map(|archive| objects(&packs, archive));
                told(status)
            }));
        }),
    ));
    for index in 0..shards {
        let part = Arc::clone(&all);
        let done = Box::new(move |waiting: Result<_, _>| {
            part.part(waiting.map(|waiting| vec![(index, waiting)]));
        });
        router.send(index, Request::Archive(ArchiveOp::Waiting { done }));
    }
}
