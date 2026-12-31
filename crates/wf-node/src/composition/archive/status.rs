//! `FLOW.ARCHIVE.STATUS`: the packs from the node's view of them, and what waits
//! from every shard.

use std::collections::BTreeMap;
use std::sync::Arc;

use wf_application::commands::flow::Term;
use wf_application::commands::flow::archive::pack::Totals;
use wf_application::commands::flow::archive::{Class, Status, Waiting, told};
use wf_application::commands::queue::Reply;

use crate::composition::gather::ItemGather;
use crate::composition::router::Router;
use crate::supervision::packs::Packs;
use crate::supervision::shard::state::archive::Waiting as OnShard;
use crate::supervision::shard::{ArchiveOp, Request};

use super::Archive;

/// How a node's archive stands (ADR-051). What waits and what cannot be read
/// only the leader knows.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ArchiveStanding {
    /// Whether the last try failed.
    pub failing: bool,
    /// The Flows that wait for a pack.
    pub waiting: u64,
    /// When the retention of the first of them ended, in milliseconds since
    /// 1970; `None` when none waits.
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

/// How the archive of `router`'s node stands, if it has one.
pub(in crate::composition) fn measured(router: &Router) -> Option<ArchiveStanding> {
    let archive = router.archive.get()?;
    let packs = router.packs.totals().into_values();
    let kept = |total: Totals, class: Totals| Totals {
        packs: total.packs.saturating_add(class.packs),
        flows: total.flows.saturating_add(class.flows),
        bytes: total.bytes.saturating_add(class.bytes),
        ..total
    };
    let kept = packs.fold(Totals::default(), kept);
    let standing = archive.standing();
    let unread = standing.unread.values().map(|unread| unread.flows);
    Some(ArchiveStanding {
        failing: standing.failed.is_some(),
        waiting: standing.waiting.flows,
        waiting_since: standing.waiting.since,
        unreadable: unread.fold(0, u64::saturating_add),
        packs: kept.packs,
        flows: kept.flows,
        bytes: kept.bytes,
    })
}

/// What waits in every class.
pub(super) fn total(classes: &BTreeMap<String, Waiting>) -> Waiting {
    classes
        .values()
        .fold(Waiting::default(), |all, class| Waiting {
            flows: all.flows.saturating_add(class.flows),
            bytes: all.bytes.saturating_add(class.bytes),
            since: all.since.into_iter().chain(class.since).min(),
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
    }
}

/// Answers `FLOW.ARCHIVE.STATUS` once every shard told what waits there.
pub(in crate::composition) fn status(router: &Router, reply: Reply<Term>) {
    let shards = router.shards.len();
    let packs = Arc::clone(&router.packs);
    let archive = router.archive.get().cloned();
    let gather = Arc::new(ItemGather::new(
        shards,
        shards,
        Box::new(move |waiting| {
            reply(waiting.map(|waiting| told(of(&packs, archive.as_deref(), sum(&waiting)))));
        }),
    ));
    for index in 0..shards {
        let part = Arc::clone(&gather);
        let done = Box::new(move |waiting: Result<_, _>| {
            part.part(waiting.map(|waiting| vec![(index, waiting)]));
        });
        router.send(index, Request::Archive(ArchiveOp::Waiting { done }));
    }
}
