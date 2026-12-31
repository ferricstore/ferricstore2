//! `FLOW.ARCHIVE.ERASE` (ADR-068, decision 16): every pack that has the Flow is
//! written again without it, then what it was is deleted. The answer says that it
//! is done, or what is left.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use wf_application::commands::flow::Term;
use wf_application::commands::flow::archive::erase::{Erase, Erased};
use wf_application::commands::queue::{Partition, Reply, ServiceError};
use wf_archive::pack::{Filter, Index, PackError, Rest, index_without, without};
use wf_ports::archive::{Part, StoreError};

use crate::composition::router::Router;
use crate::composition::schedule::wall_ms;
use crate::composition::uuid;
use crate::supervision::shard::ArchiveOp;
use crate::supervision::shard::state::PackChange;

use super::super::job::{Ended, Job};
use super::{Found, LONGEST, Named, Search, ask};

/// How long the archiver may keep it waiting: a pack takes a second or two, and
/// far longer only while the store is slow.
const TURN: Duration = Duration::from_secs(10);

/// How long a whole object may take to come.
const WHOLE: Duration = Duration::from_mins(1);

/// How many filters are read at once.
const AT_ONCE: usize = 64;

/// What could not be done: the first of it in words, and how much more.
#[derive(Default)]
struct Left {
    first: Option<String>,
    more: u64,
}

impl Left {
    fn add(&mut self, why: String) {
        if self.first.is_none() {
            self.first = Some(why);
        } else {
            self.more = self.more.saturating_add(1);
        }
    }

    /// Refuses when there is any.
    fn none(self) -> Result<(), ServiceError> {
        let Some(first) = self.first else {
            return Ok(());
        };
        let more = match self.more {
            0 => String::new(),
            more => format!("; and {more} more"),
        };
        Err(not_all(&format!("{first}{more}")))
    }
}

fn not_all(why: &str) -> ServiceError {
    ServiceError::rejected(format!("ERR not all is erased: {why}"))
}

/// Why it looks into no more packs.
enum Ends {
    /// There is no time for more.
    Late,
    Failed(ServiceError),
}

impl From<ServiceError> for Ends {
    fn from(error: ServiceError) -> Self {
        Self::Failed(error)
    }
}

/// An erase at work.
struct Work<'a> {
    search: &'a Search<'a>,
    job: Job<'a>,
    partition: Partition,
    erase: &'a Erase,
    /// The packs it began or gave up.
    tried: &'a mut Vec<String>,
    /// Those it looked into, and those it stored in place of one.
    seen: BTreeSet<String>,
    erased: Erased,
    left: Left,
}

impl Work<'_> {
    fn stopped(&self, ended: Ended) -> ServiceError {
        match ended {
            Ended::Stopped => {
                let serving = self.job.router.serving();
                serving.err().unwrap_or(ServiceError::Unavailable)
            }
            Ended::Failed(why) => not_all(&why),
        }
    }

    /// Whether this is the Flow, or one of its runs.
    fn is(&self, partition: &[u8], id: &[u8], finished_at_ms: u64) -> bool {
        (partition, id) == (self.partition.name(), self.erase.id.as_slice())
            && self.erase.finished.has(finished_at_ms)
    }

    /// Notes the packs that were begun and not finished: nobody knows what is in
    /// them, and whoever writes one may still be at it.
    fn begun(&mut self) {
        let after = self.job.archive.config.abandoned_after;
        for (name, pack) in self.search.packs.begun() {
            let since = Duration::from_millis(wall_ms().saturating_sub(pack.begun_at_ms));
            let seconds = after.saturating_sub(since).as_secs().saturating_add(1);
            self.left.add(format!(
                "the pack {name} was begun and not finished, and may have it; it is deleted \
                 within {seconds} seconds, ask again then"
            ));
        }
    }

    /// The packs that may have it and were not looked into yet.
    fn unseen(&mut self) -> Vec<Named> {
        let (finished, seen) = (self.erase.finished, &self.seen);
        let packs = self
            .search
            .packs
            .stored(|name, pack| finished.meets(pack.finished_ms) && !seen.contains(name));
        self.seen.extend(packs.iter().map(|(name, _)| name.clone()));
        packs
    }

    /// Looks into every pack there is, and has the node's own Flow not archived.
    fn run(mut self) -> Result<Term, ServiceError> {
        self.leads()?;
        // What is left of a pack is in the bucket as much as one that is stored.
        let left = self.job.delete_left(self.tried);
        left.map_err(|ended| self.stopped(ended))?;
        let packs = self.unseen();
        for some in packs.chunks(AT_ONCE) {
            match self.among(some) {
                Ok(()) => {}
                Err(Ends::Late) => {
                    self.left.add(format!(
                        "there are packs it did not look into in {} seconds; ask again",
                        LONGEST.as_secs()
                    ));
                    break;
                }
                Err(Ends::Failed(error)) => return Err(error),
            }
        }
        // After its packs: one that was brought back from them is there by now.
        let index = self.job.router.route(&self.partition);
        let key = (self.partition.clone(), self.erase.id.clone());
        let erased = Box::new((key, self.erase.finished));
        let node = (self.job).archive(index, |done| ArchiveOp::Erase { erased, done });
        self.erased.node = node.map_err(|ended| self.stopped(ended))?;
        // Another member may have led since, for good or for a while, and packed it.
        self.leads()?;
        self.begun();
        if let Some((name, _)) = self.unseen().first() {
            let why = format!("the pack {name} was stored meanwhile; ask again");
            self.left.add(why);
        }
        self.left.none()?;
        Ok(self.erased.told())
    }

    /// Waits until every change of a pack before this is in the log and shown, and
    /// goes on only if this member led then: the others say so, for one that is cut
    /// off from them does not know what they did. What a change said that is not in
    /// the log may be taken back, and what it gave up must be there then.
    fn leads(&self) -> Result<(), ServiceError> {
        self.search.settle()?;
        self.job.going().map_err(|ended| self.stopped(ended))
    }

    fn in_time(&self) -> Result<(), Ends> {
        if self.search.began.elapsed() < LONGEST {
            Ok(())
        } else {
            Err(Ends::Late)
        }
    }

    /// Takes the Flow out of those of `packs` that have it.
    fn among(&mut self, packs: &[Named]) -> Result<(), Ends> {
        self.in_time()?;
        let mut bare = Vec::new();
        for (pack, filter) in packs.iter().zip(self.search.pieces::<Filter>(packs)) {
            match filter? {
                Found::Here(filter) if !filter.may_have(self.partition.name(), &self.erase.id) => {}
                Found::Here(_) => self.by_index(pack)?,
                Found::Gone => bare.push(pack.clone()),
                Found::Unreadable(why) => self.unread_index(pack, &why),
            }
        }
        self.by_flows(&bare)
    }

    fn unread_index(&mut self, pack: &Named, why: &str) {
        let [_, index] = self.search.objects(pack);
        self.left.add(format!("{index}: {why}"));
    }

    /// Takes the Flow out of `pack`, whose index is there, if that has it.
    fn by_index(&mut self, pack: &Named) -> Result<(), Ends> {
        self.in_time()?;
        let index = self
            .search
            .pieces::<Index>(std::slice::from_ref(pack))
            .pop();
        let index = match index.ok_or(ServiceError::Unavailable)?? {
            Found::Here(index) => index,
            Found::Unreadable(why) => {
                self.unread_index(pack, &why);
                return Ok(());
            }
            // Since a moment ago. Its Flows are looked at in its place.
            Found::Gone => return self.by_flows(std::slice::from_ref(pack)),
        };
        let mut flows = index.of(self.partition.name(), &self.erase.id).iter();
        if !flows.any(|entry| self.erase.finished.has(entry.finished_at_ms)) {
            return Ok(());
        }
        let [object, _] = self.search.objects(pack);
        let rest = match self.whole(&object)? {
            Ok(data) => self.others(pack, &data),
            Err(StoreError::Missing) => index_without((*index).clone(), |entry| {
                self.is(&entry.partition, &entry.id, entry.finished_at_ms)
            }),
            Err(why) => {
                self.left.add(format!("{object}: {why}"));
                return Ok(());
            }
        };
        // Its index has it, so it has.
        let rest = rest.and_then(|rest| match rest.gone {
            0 => Err(PackError::Damaged),
            _ => Ok(rest),
        });
        Ok(self.replace(pack, &object, rest)?)
    }

    /// Takes the Flow out of those of `packs` that have it, whose indexes are
    /// gone: what they have may be there all the same.
    fn by_flows(&mut self, packs: &[Named]) -> Result<(), Ends> {
        let objects = packs.iter().map(|pack| {
            let [object, _] = self.search.objects(pack);
            object
        });
        let objects: Vec<String> = objects.collect();
        let firsts = objects.iter().map(|object| Part {
            name: object.clone(),
            range: Some(0..1),
        });
        let mut firsts = self.search.read(&firsts.collect::<Vec<_>>());
        for (pack, object) in packs.iter().zip(objects) {
            if self.search.heard(firsts.next())? == Err(StoreError::Missing) {
                continue;
            }
            self.in_time()?;
            match self.whole(&object)? {
                Ok(data) => match self.others(pack, &data) {
                    Ok(rest) if rest.gone == 0 => {}
                    rest => self.replace(pack, &object, rest)?,
                },
                Err(StoreError::Missing) => {}
                Err(why) => self.left.add(format!("{object}: {why}")),
            }
        }
        Ok(())
    }

    /// All of `object`.
    fn whole(&self, object: &str) -> Result<Result<Vec<u8>, StoreError>, ServiceError> {
        let part = Part {
            name: object.to_owned(),
            range: None,
        };
        let store = &self.job.archive.config.store;
        let read = store.read(std::slice::from_ref(&part), WHOLE).pop();
        let nothing = || Err(StoreError::Failed("the store did not answer".to_owned()));
        self.search.heard(read.unwrap_or_else(nothing))
    }

    /// What `pack`, whose Flows are in `data`, is without this one.
    fn others(&self, (_, pack): &Named, data: &[u8]) -> Result<Rest, PackError> {
        let flows = pack.stored.as_ref().map_or(0, |stored| stored.flows);
        without(data, flows, |flow| {
            self.is(&flow.partition, &flow.id, flow.finished_at_ms)
        })
    }

    /// Has `rest` in place of `pack`, whose Flows are in `object`, and deletes
    /// what it was.
    fn replace(
        &mut self,
        pack: &Named,
        object: &str,
        rest: Result<Rest, PackError>,
    ) -> Result<(), ServiceError> {
        let rest = match rest {
            Ok(rest) => rest,
            Err(why) => {
                self.left.add(format!("{object}: {why}"));
                return Ok(());
            }
        };
        let gone = rest.gone;
        let replaced = self.replaced(pack, rest);
        replaced.map_err(|ended| self.stopped(ended))?;
        self.erased.flows = self.erased.flows.saturating_add(gone);
        self.erased.packs = self.erased.packs.saturating_add(1);
        tracing::info!("a Flow was erased from {object}, which is deleted");
        Ok(())
    }

    fn replaced(&mut self, (old, pack): &Named, rest: Rest) -> Result<(), Ended> {
        let by = match rest.packed {
            None => None,
            Some(packed) => {
                let name = uuid::before(old);
                let name =
                    name.ok_or_else(|| Ended::Failed(format!("{old} has no name before it")))?;
                let stored = self.job.put((&name, &pack.class), packed, self.tried)?;
                self.seen.insert(name.clone());
                Some((name, stored))
            }
        };
        self.tried.push(old.clone());
        self.job.change(PackChange::Replace {
            old: old.clone(),
            by,
        })?;
        self.search.archive.cache().forget(old);
        self.job.delete_left(self.tried)
    }
}

impl Search<'_> {
    fn erase(&self, router: &Router, erase: &Erase) -> Result<Term, ServiceError> {
        let archive = self.archive;
        let mut turn = archive.turns.erase(TURN).ok_or(ServiceError::Busy)?;
        let work = Work {
            search: self,
            job: Job {
                router,
                archive,
                stopping: archive.readers.stopping(),
            },
            partition: Partition::for_new_flow(&erase.id, erase.partition_key.as_deref()),
            erase,
            tried: &mut turn.tried,
            seen: BTreeSet::new(),
            erased: Erased::default(),
            left: Left::default(),
        };
        work.run()
    }
}

/// Answers `FLOW.ARCHIVE.ERASE`.
pub(in super::super) fn erase(router: &Arc<Router>, erase: Erase, reply: Reply<Term>) {
    ask(router, reply, move |router, search, reply, _| {
        reply(search.erase(router, &erase));
    });
}
