//! `FLOW.ARCHIVE.GET`, `FLOW.ARCHIVE.LIST`, `FLOW.ARCHIVE.RESTORE` and
//! `FLOW.ARCHIVE.ERASE` (ADR-068, decisions 11 to 16): the registry says which
//! packs there are, and a thread of the archive reads of them what it takes.

mod again;
mod erase;
mod get;
mod list;
mod restore;
#[cfg(test)]
mod tests;

use std::cell::Cell;
use std::ops::Range;
use std::sync::{Arc, PoisonError};
use std::time::{Duration, Instant};

use wf_application::commands::flow::Term;
use wf_application::commands::flow::archive::pack::{Pack, Stored};
use wf_application::commands::flow::archive::read::{Get, List};
use wf_application::commands::flow::term::map;
use wf_application::commands::queue::{Reply, ServiceError};
use wf_archive::pack::{Filter, Index, PackError};
use wf_ports::archive::{Part, StoreError};

use crate::composition::router::Router;
use crate::supervision::packs::Packs;
use crate::supervision::shard::{ArchiveOp, Done, Request};

use super::cache::{Cache, Known, Shelf};
use super::{Archive, names, no_archive};

/// How long one read of the store may take, and all of one search. The last
/// read has a moment in any case.
const READ: Duration = Duration::from_secs(10);
const LONGEST: Duration = Duration::from_secs(20);
const MOMENT: Duration = Duration::from_secs(1);

/// A pack and its name.
type Named = (String, Arc<Pack>);

/// Reads packs for one client.
struct Search<'a> {
    archive: &'a Archive,
    packs: &'a Packs,
    /// Tells it when every pack the group stored until then is shown.
    shown: &'a dyn Fn(Done<u64>),
    /// When it was asked for, before it was sure which packs there are.
    asked: Instant,
    began: Instant,
    /// Whether something of a pack was not in the store that may have been when
    /// it was asked for.
    missed: Cell<bool>,
}

/// What there is of a pack.
enum Found<T> {
    Here(Arc<T>),
    /// Its object is not in the store: it was deleted there.
    Gone,
    /// It is there and cannot be read, for this reason.
    Unreadable(String),
}

/// A pack that may have more than was told, and why it is not known.
struct Passed {
    pack: String,
    why: String,
    /// Whether what it had was deleted: what is not there any more is not told
    /// as something that could be read.
    deleted: bool,
}

type Unreadable = Vec<Passed>;

impl<T> Found<T> {
    /// What is there of `pack`; notes one that cannot be read.
    fn or_note(self, pack: &Named, unreadable: &mut Unreadable) -> Option<Arc<T>> {
        match self {
            Self::Here(piece) => Some(piece),
            Self::Gone => None,
            Self::Unreadable(why) => {
                unreadable.push(Passed {
                    pack: pack.0.clone(),
                    why,
                    deleted: false,
                });
                None
            }
        }
    }
}

/// What of a pack is kept once it was read.
trait Piece: Sized {
    fn shelf(cache: &mut Cache) -> &mut Shelf<Self>;
    /// Where it is in the index of `pack`; all of it when that is not said.
    fn range(pack: &Stored) -> Option<Range<u64>>;
    fn read(bytes: &[u8]) -> Result<Self, PackError>;
    fn weight(&self) -> usize;
}

impl Piece for Filter {
    fn shelf(cache: &mut Cache) -> &mut Shelf<Self> {
        &mut cache.filters
    }

    fn range(pack: &Stored) -> Option<Range<u64>> {
        Some(0..pack.filter_bytes)
    }

    fn read(bytes: &[u8]) -> Result<Self, PackError> {
        Self::read(bytes)
    }

    fn weight(&self) -> usize {
        self.weight()
    }
}

impl Piece for Index {
    fn shelf(cache: &mut Cache) -> &mut Shelf<Self> {
        &mut cache.indexes
    }

    fn range(_: &Stored) -> Option<Range<u64>> {
        None
    }

    fn read(bytes: &[u8]) -> Result<Self, PackError> {
        Self::read(bytes)
    }

    fn weight(&self) -> usize {
        self.weight()
    }
}

/// `packs` as an answer tells them.
fn told(packs: Unreadable) -> Term {
    let packs = packs.into_iter().map(|Passed { pack, why, .. }| {
        map(vec![("pack", Term::text(&pack)), ("why", Term::text(&why))])
    });
    Term::List(packs.collect())
}

/// What the store said of each part it was asked for.
struct Answers(std::vec::IntoIter<Result<Vec<u8>, StoreError>>);

impl Answers {
    /// The next; a failure when it said nothing of it.
    fn next(&mut self) -> Result<Vec<u8>, StoreError> {
        let nothing = || Err(StoreError::Failed("the store did not answer".to_owned()));
        self.0.next().unwrap_or_else(nothing)
    }
}

impl Search<'_> {
    /// How long the next read of the store may take.
    fn patience(&self) -> Duration {
        let left = LONGEST.saturating_sub(self.began.elapsed());
        left.clamp(MOMENT, READ)
    }

    /// What the store said, if it did: that it cannot be reached is no answer
    /// about a pack.
    fn heard<T>(&self, read: Result<T, StoreError>) -> Result<Result<T, StoreError>, ServiceError> {
        let Err(StoreError::Failed(why)) = read else {
            return Ok(read);
        };
        if self.archive.readers.stops() {
            return Err(ServiceError::Unavailable);
        }
        let why = format!("ERR the archive cannot be read now: {why}");
        Err(ServiceError::rejected(why))
    }

    /// What the store says of `parts`, and after that that it says no more.
    fn read(&self, parts: &[Part]) -> Answers {
        let read = if parts.is_empty() {
            Vec::new()
        } else {
            self.archive.config.store.read(parts, self.patience())
        };
        Answers(read.into_iter())
    }

    /// It was seen then that something of a pack is not in the store. When that
    /// was before it was asked for no erase deleted it: the pack was stored since.
    fn gone<T>(&self, seen: Instant) -> Found<T> {
        if seen >= self.asked {
            self.missed.set(true);
        }
        Found::Gone
    }

    /// The object with the Flows of a pack, and the one with its index.
    fn objects(&self, (name, pack): &Named) -> [String; 2] {
        names::of(&self.archive.config.prefix, &pack.class, name)
    }

    /// What `bytes` of the index of `pack` are; kept when they can be read.
    fn piece<T: Piece>(
        &self,
        pack: &Named,
        bytes: Result<Vec<u8>, StoreError>,
    ) -> Result<Found<T>, ServiceError> {
        // Not where it is: that names a class the caller may know nothing of.
        let unreadable = |why: &dyn std::fmt::Display| Ok(Found::Unreadable(why.to_string()));
        let bytes = match self.heard(bytes)? {
            Ok(bytes) => bytes,
            Err(StoreError::Missing) => {
                let now = Instant::now();
                self.archive.cache().gone(&pack.0, now);
                return Ok(self.gone(now));
            }
            Err(why) => return unreadable(&why),
        };
        match T::read(&bytes) {
            Ok(piece) => {
                let (weight, piece) = (piece.weight(), Arc::new(piece));
                let mut cache = self.archive.cache();
                T::shelf(&mut cache).put(&pack.0, (&piece, weight), Instant::now());
                Ok(Found::Here(piece))
            }
            Err(why) => unreadable(&why),
        }
    }

    /// The same piece of each of `packs`, in their order; those that are not
    /// kept are read at once.
    fn pieces<T: Piece>(&self, packs: &[Named]) -> Vec<Result<Found<T>, ServiceError>> {
        let now = Instant::now();
        let mut cache = self.archive.cache();
        let known = packs.iter().map(|(name, _)| {
            cache.known(T::shelf, name, now).map(|known| match known {
                Known::Here(piece) => Found::Here(piece),
                Known::Gone(seen) => self.gone(seen),
            })
        });
        let known: Vec<_> = known.collect();
        drop(cache);
        let unknown = packs
            .iter()
            .zip(&known)
            .filter(|(_, known)| known.is_none());
        let parts = unknown.map(|(pack, _)| {
            let [_, name] = self.objects(pack);
            let range = pack.1.stored.as_ref().and_then(T::range);
            Part { name, range }
        });
        let parts: Vec<Part> = parts.collect();
        let mut read = self.read(&parts);
        let found = packs.iter().zip(known).map(|(pack, known)| match known {
            Some(known) => Ok(known),
            None => self.piece(pack, read.next()),
        });
        found.collect()
    }
}

/// Calls `done` once every pack that the group stored before is shown here. A
/// member that does not lead may be behind, and what it misses in the store was
/// replaced by one it does not know yet. One that leads asks the others too: it
/// may be cut off from them, and they have another leader.
fn when_shown(router: &Arc<Router>, done: Done<u64>) {
    let member = Arc::clone(router);
    router.when_readable(Box::new(move |readable| match readable {
        Ok(()) => member.send(0, Request::Archive(ArchiveOp::Ready { done })),
        Err(error) => done(Err(error)),
    }));
}

/// Has a thread of the archive give `reply` its answer once every pack stored
/// before is shown, with what the node's retention is.
fn ask(
    router: &Arc<Router>,
    reply: Reply<Term>,
    answer: impl FnOnce(&Arc<Router>, &Search<'_>, Reply<Term>, u64) + Send + 'static,
) {
    let Some(archive) = router.archive.get().map(Arc::clone) else {
        return reply(Err(no_archive()));
    };
    // The archive is the router's, and what waits for its threads the archive's.
    let node = Arc::downgrade(router);
    // Before it is asked which packs there are: what was seen missing earlier was
    // given up earlier, so it is not among them then.
    let came = Instant::now();
    let done = Box::new(move |ready: Result<u64, ServiceError>| {
        let retention_ms = match ready {
            Ok(retention_ms) => retention_ms,
            Err(error) => return reply(Err(error)),
        };
        let asked = Arc::clone(&archive);
        asked.readers.hand(Box::new(move |may| {
            if let Err(error) = may {
                return reply(Err(error));
            }
            let Some(router) = node.upgrade() else {
                return reply(Err(ServiceError::Unavailable));
            };
            let shown = |done| when_shown(&router, done);
            let search = Search {
                archive: &archive,
                packs: &router.packs,
                shown: &shown,
                asked: came,
                began: Instant::now(),
                missed: Cell::new(false),
            };
            answer(&router, &search, reply, retention_ms);
        }));
    });
    when_shown(router, done);
}

pub(super) use erase::erase;
pub(super) use restore::restore;

/// Answers `FLOW.ARCHIVE.GET`.
pub(super) fn get(router: &Arc<Router>, get: Get, reply: Reply<Term>) {
    ask(router, reply, move |_, search, reply, retention_ms| {
        reply(search.get(&get, retention_ms));
    });
}

/// Answers `FLOW.ARCHIVE.LIST`.
pub(super) fn list(router: &Arc<Router>, list: List, reply: Reply<Term>) {
    ask(router, reply, move |_, search, reply, _| {
        reply(search.list(&list));
    });
}

impl Archive {
    fn cache(&self) -> std::sync::MutexGuard<'_, Cache> {
        self.cache.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
