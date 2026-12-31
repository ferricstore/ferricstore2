//! One Flow of the archive: the filters say which packs can have it, the newest
//! first, an index where it is, and one block is read.

use std::ops::Range;

use wf_application::authorization::Reader;
use wf_application::commands::flow::Term;
use wf_application::commands::flow::archive::read::{Get, Span};
use wf_application::commands::flow::term::map;
use wf_application::commands::queue::{Partition, ServiceError};
use wf_archive::pack::{Entry, Filter, Index, flow_at};
use wf_ports::archive::{Part, StoreError};

use crate::supervision::shard::state::archive::{Ask, shown};

use super::{Found, LONGEST, Named, Passed, Search, Unreadable, told};

/// How many filters are read at once.
const AT_ONCE: usize = 64;

/// Which Flow is looked for.
pub(super) struct Wanted<'a> {
    pub(super) id: &'a [u8],
    /// The name of its partition.
    pub(super) partition: &'a [u8],
    pub(super) finished: Span,
    pub(super) reader: Option<&'a Reader>,
}

/// A Flow that was found.
pub(super) struct Held {
    pub(super) pack: Named,
    /// Where it is in the store.
    object: String,
    /// What the pack has of it.
    pub(super) body: Vec<u8>,
}

type Fields = Vec<(Vec<u8>, Term)>;

/// Refuses a Flow that is there and cannot be read.
fn unread(object: &str, why: impl std::fmt::Display) -> ServiceError {
    ServiceError::rejected(format!(
        "ERR the Flow is in the archive and cannot be read: {object}: {why}"
    ))
}

/// Refuses to look any further.
fn too_long() -> ServiceError {
    ServiceError::rejected(format!(
        "ERR the Flow was not found in {} seconds, and there are more packs: a time it finished \
         after or before makes the search shorter",
        LONGEST.as_secs()
    ))
}

/// The answer that no pack has it, if all that are there could be asked.
pub(super) fn nowhere(unreadable: &Unreadable) -> Result<Term, ServiceError> {
    let mut damaged = unreadable.iter().filter(|pack| !pack.deleted);
    let Some(Passed { pack, why, .. }) = damaged.next() else {
        return Ok(Term::Nil);
    };
    Err(ServiceError::rejected(format!(
        "ERR the Flow is in no pack that can be read, and {} cannot: {pack}: {why}",
        damaged.count().saturating_add(1)
    )))
}

/// The answer that `pack` has it: the Flow's `fields` and where it is.
pub(super) fn whole(mut fields: Fields, (name, pack): &Named, unreadable: Unreadable) -> Term {
    let archive = map(vec![
        ("class", Term::text(&pack.class)),
        ("pack", Term::text(name)),
        ("unreadable", told(unreadable)),
    ]);
    fields.push((b"archive".to_vec(), archive));
    Term::Map(fields)
}

impl Search<'_> {
    pub(super) fn get(&self, get: &Get, retention_ms: u64) -> Result<Term, ServiceError> {
        let partition = Partition::for_new_flow(&get.id, get.partition_key.as_deref());
        let (found, unreadable) = self.find(&Wanted {
            id: &get.id,
            partition: partition.name(),
            finished: get.finished,
            reader: get.reader.as_ref(),
        })?;
        let Some(Held { pack, object, body }) = found else {
            return nowhere(&unreadable);
        };
        let ask = Ask {
            events: get.events,
            max_bytes: get.max_bytes,
            retention_ms,
        };
        let fields = shown(&body, ask).map_err(|why| unread(&object, why))?;
        Ok(whole(fields, &pack, unreadable))
    }

    /// The last Flow that is `wanted`, and the packs that may have a later one.
    pub(super) fn find(
        &self,
        wanted: &Wanted<'_>,
    ) -> Result<(Option<Held>, Unreadable), ServiceError> {
        let packs = || {
            self.packs
                .stored(|_, pack| wanted.finished.meets(pack.finished_ms))
        };
        self.current(packs, |packs| self.find_in(wanted, packs))
    }

    fn find_in(
        &self,
        wanted: &Wanted<'_>,
        packs: &[Named],
    ) -> Result<(Option<Held>, Unreadable), ServiceError> {
        let mut unreadable = Unreadable::new();
        for some in packs.chunks(AT_ONCE) {
            if self.began.elapsed() >= LONGEST {
                return Err(too_long());
            }
            if let Some(held) = self.among(wanted, some, &mut unreadable)? {
                return Ok((Some(held), unreadable));
            }
        }
        Ok((None, unreadable))
    }

    /// The Flow in the first of `packs` that has it.
    fn among(
        &self,
        wanted: &Wanted<'_>,
        packs: &[Named],
        unreadable: &mut Unreadable,
    ) -> Result<Option<Held>, ServiceError> {
        for (pack, filter) in packs.iter().zip(self.pieces::<Filter>(packs)) {
            let held = self.in_pack(wanted, pack, filter?, unreadable)?;
            if held.is_some() {
                return Ok(held);
            }
        }
        Ok(None)
    }

    /// The Flow, if `pack` has it, whose filter is `filter`.
    fn in_pack(
        &self,
        wanted: &Wanted<'_>,
        pack: &Named,
        filter: Found<Filter>,
        unreadable: &mut Unreadable,
    ) -> Result<Option<Held>, ServiceError> {
        let filter = filter.or_note(pack, unreadable);
        if !filter.is_some_and(|filter| filter.may_have(wanted.partition, wanted.id)) {
            return Ok(None);
        }
        // The filters may have taken all the time, and so may each index.
        if self.began.elapsed() >= LONGEST {
            return Err(too_long());
        }
        let index = self.pieces::<Index>(std::slice::from_ref(pack)).pop();
        let index = index.ok_or(ServiceError::Unavailable)??;
        let Some(index) = index.or_note(pack, unreadable) else {
            return Ok(None);
        };
        let mut flows = index.of(wanted.partition, wanted.id).iter().rev();
        let Some(entry) = flows.find(|entry| wanted.finished.has(entry.finished_at_ms)) else {
            return Ok(None);
        };
        if let Some(reader) = wanted.reader {
            reader.check_type(Some(index.flow_type(entry)))?;
        }
        let Some(place) = index.place(entry) else {
            return Ok(None);
        };
        let end = place.from.saturating_add(u64::from(place.length));
        let held = self.flow(pack, entry, place.from..end)?;
        if held.is_none() {
            // One before it may be told, and is not the last there was.
            unreadable.push(Passed {
                pack: pack.0.clone(),
                why: "a later Flow of this id was in it and is deleted".to_owned(),
                deleted: true,
            });
        }
        Ok(held)
    }

    /// The Flow of `entry`, which is in these bytes of the Flows of `pack`;
    /// `None` when they were deleted.
    fn flow(
        &self,
        pack: &Named,
        entry: &Entry,
        bytes: Range<u64>,
    ) -> Result<Option<Held>, ServiceError> {
        let [object, _] = self.objects(pack);
        let part = Part {
            name: object.clone(),
            range: Some(bytes),
        };
        let block = match self.heard(self.read(&[part]).next())? {
            Ok(block) => block,
            Err(StoreError::Missing) => {
                // Most likely its index is gone too.
                self.archive.cache().forget(&pack.0);
                self.missed.set(true);
                return Ok(None);
            }
            Err(why) => return Err(unread(&object, why)),
        };
        let flow = flow_at(&block, entry).map_err(|why| unread(&object, why))?;
        Ok(Some(Held {
            pack: pack.clone(),
            object,
            body: flow.body,
        }))
    }
}
