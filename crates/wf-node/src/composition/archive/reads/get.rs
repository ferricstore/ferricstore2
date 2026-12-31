//! One Flow of the archive: the filters say which packs can have it, the newest
//! first, an index where it is, and one block is read.

use wf_application::commands::flow::Term;
use wf_application::commands::flow::archive::read::Get;
use wf_application::commands::flow::term::map;
use wf_application::commands::queue::{Partition, ServiceError};
use wf_archive::pack::{Entry, Filter, Index, flow_at};
use wf_ports::archive::{Part, StoreError};

use crate::supervision::shard::state::archive::{Ask, Unshown, shown};

use super::{Found, LONGEST, Named, Search, Unreadable, told};

/// How many filters are read at once.
const AT_ONCE: usize = 64;

/// What is asked for, and the name of its partition.
struct Wanted<'a> {
    get: &'a Get,
    partition: &'a [u8],
    retention_ms: u64,
}

type Fields = Vec<(Vec<u8>, Term)>;

/// Refuses a Flow that is there and cannot be read.
fn unread(object: &str, why: impl std::fmt::Display) -> ServiceError {
    ServiceError::rejected(format!(
        "ERR the Flow is in the archive and cannot be read: {object}: {why}"
    ))
}

/// The answer that no pack has it, if all could be asked.
fn nowhere(unreadable: &Unreadable) -> Result<Term, ServiceError> {
    let Some((_, why)) = unreadable.first() else {
        return Ok(Term::Nil);
    };
    Err(ServiceError::rejected(format!(
        "ERR the Flow is in no pack that can be read, and {} cannot: {why}",
        unreadable.len()
    )))
}

/// The answer that `pack` has it.
fn whole(mut fields: Fields, (name, pack): &Named, unreadable: Unreadable) -> Term {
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
        let wanted = Wanted {
            get,
            partition: partition.name(),
            retention_ms,
        };
        let packs = self
            .packs
            .stored(|_, pack| get.finished.meets(pack.finished_ms));
        let mut unreadable = Unreadable::new();
        for some in packs.chunks(AT_ONCE) {
            if self.began.elapsed() >= LONGEST {
                return Err(ServiceError::rejected(format!(
                    "ERR the Flow was not found in {} seconds, and there are more packs: a time \
                     it finished after or before makes the search shorter",
                    LONGEST.as_secs()
                )));
            }
            if let Some((fields, pack)) = self.among(&wanted, some, &mut unreadable)? {
                return Ok(whole(fields, pack, unreadable));
            }
        }
        nowhere(&unreadable)
    }

    /// The Flow in the first of `packs` that has it.
    fn among<'a>(
        &self,
        wanted: &Wanted<'_>,
        packs: &'a [Named],
        unreadable: &mut Unreadable,
    ) -> Result<Option<(Fields, &'a Named)>, ServiceError> {
        for (pack, filter) in packs.iter().zip(self.pieces::<Filter>(packs)) {
            if let Some(fields) = self.in_pack(wanted, pack, filter?, unreadable)? {
                return Ok(Some((fields, pack)));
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
    ) -> Result<Option<Fields>, ServiceError> {
        let filter = filter.or_note(pack, unreadable);
        if !filter.is_some_and(|filter| filter.may_have(wanted.partition, &wanted.get.id)) {
            return Ok(None);
        }
        let index = self.pieces::<Index>(std::slice::from_ref(pack)).pop();
        let index = index.unwrap_or(Ok(Found::Gone))?;
        let Some(index) = index.or_note(pack, unreadable) else {
            return Ok(None);
        };
        let get = wanted.get;
        let mut flows = index.of(wanted.partition, &get.id).iter().rev();
        let Some(entry) = flows.find(|entry| get.finished.has(entry.finished_at_ms)) else {
            return Ok(None);
        };
        if let Some(reader) = &get.reader {
            reader.check_type(Some(index.flow_type(entry)))?;
        }
        let Some(place) = index.place(entry) else {
            return Ok(None);
        };
        let end = place.from.saturating_add(u64::from(place.length));
        self.flow(wanted, pack, (entry, place.from..end))
    }

    /// The Flow of `entry`, which is in these bytes of the Flows of `pack`;
    /// `None` when they were deleted.
    fn flow(
        &self,
        wanted: &Wanted<'_>,
        pack: &Named,
        (entry, bytes): (&Entry, std::ops::Range<u64>),
    ) -> Result<Option<Fields>, ServiceError> {
        let [object, _] = self.objects(pack);
        let part = Part {
            name: object.clone(),
            range: Some(bytes),
        };
        let read = self
            .archive
            .config
            .store
            .read(&[part], self.patience())
            .pop();
        let block = match self.heard(read.unwrap_or(Err(StoreError::Missing)))? {
            Ok(block) => block,
            Err(StoreError::Missing) => return Ok(None),
            Err(why) => return Err(unread(&object, why)),
        };
        let flow = flow_at(&block, entry).map_err(|why| unread(&object, why))?;
        let ask = Ask {
            events: wanted.get.events,
            max_bytes: wanted.get.max_bytes,
            retention_ms: wanted.retention_ms,
        };
        let fields = shown(&flow.body, ask).map_err(|why| {
            let why = match why {
                Unshown::Newer => "a later release wrote the Flow",
                Unshown::Damaged => "the Flow is not what was written",
            };
            unread(&object, why)
        })?;
        Ok(Some(fields))
    }
}
