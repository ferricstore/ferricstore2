//! The Flows of a type in the archive, from the indexes alone: the newest pack
//! first, and in each the Flow first that finished last.

use std::cmp::Reverse;
use std::time::Duration;

use wf_application::commands::flow::Term;
use wf_application::commands::flow::archive::pack::Stored;
use wf_application::commands::flow::archive::read::{Cursor, List};
use wf_application::commands::flow::term::map;
use wf_application::commands::queue::{Partition, ServiceError};
use wf_archive::pack::{Entry, Index};

use super::{Named, Search, Unreadable, told};

/// How many packs one answer looks into, and how long: with a cursor the
/// client goes on, and others get their turn.
const PACKS: usize = 64;
const LONGEST: Duration = Duration::from_secs(5);

/// How much of their indexes is read at once.
const AT_ONCE: u64 = 4 * 1024 * 1024;

/// An answer that is being made.
struct Answer<'a> {
    list: &'a List,
    partition: Option<Partition>,
    flows: Vec<Term>,
    unreadable: Unreadable,
}

impl Answer<'_> {
    /// Where the pack `name` goes on: after those of it that were told before.
    fn begins(&self, name: &str) -> Cursor {
        let after = self.list.after.as_ref();
        let after = after.filter(|after| after.pack == name);
        Cursor {
            pack: name.to_owned(),
            told: after.map_or(0, |after| after.told),
        }
    }

    /// Adds what `index` has of `pack`; where the next answer goes on when
    /// there was no room for all of it.
    fn add(&mut self, pack: &Named, index: &Index) -> Option<Cursor> {
        let flows = of(self.list, self.partition.as_ref(), index);
        let Cursor { pack: name, told } = self.begins(&pack.0);
        let room = self.list.limit.saturating_sub(self.flows.len());
        let now = flows.iter().skip(told).take(room);
        self.flows.extend(now.map(|entry| flow(pack, index, entry)));
        let told = told.saturating_add(room);
        (told < flows.len()).then_some(Cursor { pack: name, told })
    }

    fn until(self, cursor: Option<Cursor>) -> Term {
        let cursor = cursor.map_or(Term::Nil, |cursor| Term::text(&cursor.text()));
        map(vec![
            ("cursor", cursor),
            ("flows", Term::List(self.flows)),
            ("unreadable", told(self.unreadable)),
        ])
    }
}

/// How many of `packs` are read at once: one at least.
fn some(packs: &[Named]) -> usize {
    let mut bytes = 0_u64;
    let within = packs.iter().take(PACKS).take_while(|(_, pack)| {
        let index = pack.stored.as_ref().map_or(0, |pack| pack.index_bytes);
        bytes = bytes.saturating_add(index);
        bytes <= AT_ONCE
    });
    within.count().max(1)
}

/// The Flows of `index` that belong to `list`, the one that finished last
/// first. One that changed while its pack was made may be there twice.
fn of<'a>(list: &List, partition: Option<&Partition>, index: &'a Index) -> Vec<&'a Entry> {
    let entries = index.entries().iter().filter(|entry| {
        partition.is_none_or(|partition| entry.partition == partition.name())
            && list.finished.has(entry.finished_at_ms)
            && index.flow_type(entry) == list.flow_type
            && list
                .state
                .as_ref()
                .is_none_or(|state| index.state(entry) == state)
    });
    let mut entries: Vec<&Entry> = entries.collect();
    entries.dedup_by(|later, first| {
        (&later.partition, &later.id) == (&first.partition, &first.id)
            && (later.finished_at_ms, later.version) == (first.finished_at_ms, first.version)
    });
    entries.sort_by_key(|entry| Reverse(entry.finished_at_ms));
    entries
}

fn flow((name, pack): &Named, index: &Index, entry: &Entry) -> Term {
    map(vec![
        ("class", Term::text(&pack.class)),
        ("created_at_ms", Term::int(entry.created_at_ms)),
        ("finished_at_ms", Term::int(entry.finished_at_ms)),
        ("id", Term::Bin(entry.id.clone())),
        ("pack", Term::text(name)),
        ("partition_key", Term::Bin(entry.partition.clone())),
        ("state", Term::Bin(index.state(entry).to_vec())),
        ("type", Term::Bin(index.flow_type(entry).to_vec())),
        ("version", Term::int(entry.version)),
    ])
}

impl Search<'_> {
    pub(super) fn list(&self, list: &List) -> Result<Term, ServiceError> {
        let after = list.after.as_ref();
        let wanted = |name: &str, pack: &Stored| {
            let types = pack.types.as_ref();
            after.is_none_or(|after| name <= after.pack.as_str())
                && types.is_none_or(|types| types.contains(&list.flow_type))
                && list.finished.meets(pack.finished_ms)
        };
        let packs = || self.packs.stored(wanted);
        self.current(packs, |packs| self.list_of(list, packs))
    }

    fn list_of(&self, list: &List, packs: &[Named]) -> Result<Term, ServiceError> {
        let mut answer = Answer {
            list,
            partition: list.partition_key.as_deref().map(Partition::parse),
            flows: Vec::new(),
            unreadable: Unreadable::new(),
        };
        let mut at = 0_usize;
        while let Some(rest @ [next, ..]) = packs.get(at..) {
            let full = answer.flows.len() >= list.limit;
            let over = full || at >= PACKS || self.began.elapsed() >= LONGEST;
            if at > 0 && over {
                let cursor = answer.begins(&next.0);
                return Ok(answer.until(Some(cursor)));
            }
            let some = rest.get(..some(rest)).unwrap_or(rest);
            at = at.saturating_add(some.len());
            if let Some(cursor) = self.add(&mut answer, some)? {
                return Ok(answer.until(Some(cursor)));
            }
        }
        Ok(answer.until(None))
    }

    /// Adds what `packs` have to `answer`; where the next one goes on when there
    /// was no room for all of it.
    fn add(
        &self,
        answer: &mut Answer<'_>,
        packs: &[Named],
    ) -> Result<Option<Cursor>, ServiceError> {
        for (pack, index) in packs.iter().zip(self.pieces::<Index>(packs)) {
            if answer.flows.len() >= answer.list.limit {
                return Ok(Some(answer.begins(&pack.0)));
            }
            let index = index?.or_note(pack, &mut answer.unreadable);
            let ends = index.and_then(|index| answer.add(pack, &index));
            if ends.is_some() {
                return Ok(ends);
            }
        }
        Ok(None)
    }
}
