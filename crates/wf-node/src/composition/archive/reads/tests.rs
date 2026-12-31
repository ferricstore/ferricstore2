//! Searches over more packs than are read at once.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use wf_application::commands::flow::Term;
use wf_application::commands::flow::archive::Command;
use wf_application::commands::flow::archive::pack::Pack;
use wf_application::commands::flow::archive::read::{Get, List};
use wf_application::commands::flow::{FlowCommand, parse};
use wf_application::commands::queue::ServiceError;
use wf_archive::pack::{About, Flow, Packer};
use wf_ports::archive::{PackStore, Part, StoreError};

use crate::composition::archive::cache::Cache;
use crate::composition::archive::readers::Readers;
use crate::composition::archive::turns::Turns;
use crate::composition::archive::{Archive, ArchiveConfig, job, names};
use crate::supervision::packs::Packs;
use crate::supervision::shard::Done;

use super::Search;

type Checked = Result<(), Box<dyn std::error::Error>>;

/// Objects in memory, and how many were asked for at a time.
#[derive(Default)]
struct Store {
    objects: BTreeMap<String, Vec<u8>>,
    asked: Mutex<Vec<usize>>,
    /// How long each answer takes.
    slow: Duration,
    /// It says nothing about a name that ends so.
    silent: Option<&'static str>,
    /// What has this in its name is not there.
    lost: Option<String>,
}

impl PackStore for Store {
    fn put(&self, _: &str, _: Vec<u8>) -> Result<(), StoreError> {
        Err(StoreError::Failed("it is only read".to_owned()))
    }

    fn read(&self, parts: &[Part], _: Duration) -> Vec<Result<Vec<u8>, StoreError>> {
        let mut asked = self.asked.lock().unwrap_or_else(PoisonError::into_inner);
        asked.push(parts.len());
        std::thread::sleep(self.slow);
        let silent = |part: &&Part| self.silent.is_some_and(|end| part.name.ends_with(end));
        let read = parts.iter().filter(|part| !silent(part)).map(|part| {
            let lost = self.lost.as_ref();
            if lost.is_some_and(|lost| part.name.contains(lost)) {
                return Err(StoreError::Missing);
            }
            let object = self.objects.get(&part.name).ok_or(StoreError::Missing)?;
            let range = part.range.clone().unwrap_or(0..u64::MAX);
            let from = usize::try_from(range.start).unwrap_or(usize::MAX);
            let to = usize::try_from(range.end).unwrap_or(usize::MAX);
            let bytes = object.get(from..to.min(object.len()));
            Ok(bytes.unwrap_or_default().to_vec())
        });
        read.collect()
    }

    fn delete(&self, _: &str) -> Result<(), StoreError> {
        Err(StoreError::Failed("it is only read".to_owned()))
    }
}

/// The name of pack `number`.
fn name(number: u64) -> String {
    format!("00000000-{number:04x}-7000-8000-000000000000")
}

/// An archive of `count` packs, each with Flow `<number>` of type `t`, which
/// finished at its number, twice, and the store it is in.
fn archive(count: u64) -> Result<(Archive, Packs, Arc<Store>), Box<dyn std::error::Error>> {
    archive_in(Store::default(), count)
}

/// The same in `store`.
fn archive_in(
    store: Store,
    count: u64,
) -> Result<(Archive, Packs, Arc<Store>), Box<dyn std::error::Error>> {
    let mut objects = BTreeMap::new();
    let packs = Packs::default();
    for number in 0..count {
        let id = number.to_string();
        let flow = Flow {
            partition: b"p",
            id: id.as_bytes(),
            about: About {
                flow_type: b"t",
                state: b"completed",
                created_at_ms: 0,
                finished_at_ms: number,
                version: 3,
            },
            body: b"\x01no Flow",
        };
        let mut packer = Packer::new();
        packer.add(&flow)?;
        packer.add(&flow)?;
        let made = packer.finish()?;
        let [data, index] = names::of("", "audit", &name(number));
        objects.insert(data, made.data);
        objects.insert(index, made.index);
        let pack = Pack {
            stored: Some(job::stored(made.summary)),
            ..Pack::begin("audit", number)
        };
        packs.show(name(number).as_bytes(), Some(&pack.encode()));
    }
    let store = Arc::new(Store { objects, ..store });
    let (readers, _threads) = Readers::start().ok_or("no thread")?;
    let archive = Archive {
        config: ArchiveConfig {
            store: Arc::clone(&store) as Arc<dyn PackStore>,
            prefix: String::new(),
            classes: vec!["audit".to_owned()],
            max_wait: Duration::ZERO,
            abandoned_after: Duration::ZERO,
        },
        standing: Mutex::default(),
        readers,
        cache: Mutex::new(Cache::default()),
        turns: Turns::default(),
    };
    Ok((archive, packs, store))
}

/// A search in `packs` that is as long at work as `began` says.
fn search<'a>(archive: &'a Archive, packs: &'a Packs, began: Instant) -> Search<'a> {
    Search {
        archive,
        packs,
        shown: &|done| done(Ok(0)),
        asked: began,
        began,
        missed: Cell::new(false),
    }
}

fn options(options: &[(&str, Term)]) -> Term {
    let options = options.iter();
    Term::Map(
        options
            .map(|(name, value)| (name.as_bytes().to_vec(), value.clone()))
            .collect(),
    )
}

fn get(id: &str) -> Result<Get, Box<dyn std::error::Error>> {
    let of = [("id", Term::text(id)), ("partition_key", Term::text("p"))];
    match parse("FLOW.ARCHIVE.GET", &options(&of))? {
        FlowCommand::Archive(Command::Get(get)) => Ok(*get),
        other => Err(format!("{other:?}").into()),
    }
}

fn list(limit: i64, cursor: Term) -> Result<List, Box<dyn std::error::Error>> {
    let of = [
        ("type", Term::text("t")),
        ("limit", Term::Int(limit)),
        ("cursor", cursor),
    ];
    match parse("FLOW.ARCHIVE.LIST", &options(&of))? {
        FlowCommand::Archive(Command::List(list)) => Ok(*list),
        other => Err(format!("{other:?}").into()),
    }
}

/// The times of the Flows of an answer, and its cursor.
fn told(list: &Term) -> (Vec<i64>, Term) {
    let flows = match list.get(b"flows") {
        Some(Term::List(flows)) => flows.as_slice(),
        _ => &[],
    };
    let times = flows
        .iter()
        .filter_map(|flow| match flow.get(b"finished_at_ms") {
            Some(Term::Int(at)) => Some(*at),
            _ => None,
        });
    let cursor = list.get(b"cursor").cloned().unwrap_or(Term::Nil);
    (times.collect(), cursor)
}

#[test]
fn a_flow_is_looked_for_in_every_pack_64_at_a_time() -> Checked {
    let (archive, packs, store) = archive(150)?;
    let search = search(&archive, &packs, Instant::now());
    let found = search.get(&get("3")?, 0);
    let [data, _] = names::of("", "audit", &name(3));
    let said = format!(
        "ERR the Flow is in the archive and cannot be read: {data}: the Flow is not what was \
         written"
    );
    assert_eq!(found.map_err(|error| error.to_string()), Err(said));
    let asked = store
        .asked
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    // Their filters, then an index for each that says yes, then the block.
    let filters: Vec<usize> = asked.iter().copied().filter(|count| *count > 1).collect();
    assert_eq!(filters, [64, 64, 22]);
    assert!(asked.len() < 12, "{asked:?}");
    Ok(())
}

#[test]
fn a_search_that_takes_too_long_says_how_to_make_it_shorter() -> Checked {
    let (archive, packs, store) = archive(3)?;
    let long_ago = Instant::now().checked_sub(Duration::from_secs(20));
    let search = search(&archive, &packs, long_ago.ok_or("the clock began later")?);
    let said = search.get(&get("3")?, 0).map_err(|error| error.to_string());
    let expected = "ERR the Flow was not found in 20 seconds, and there are more packs: a time it \
                    finished after or before makes the search shorter";
    assert_eq!(said, Err(expected.to_owned()));
    let asked = store.asked.lock().unwrap_or_else(PoisonError::into_inner);
    assert!(asked.is_empty());
    Ok(())
}

/// A list that is long is told in parts, so that others get their turn; each
/// Flow once, though its pack has it twice.
#[test]
fn a_list_looks_into_64_packs_and_goes_on_from_there() -> Checked {
    let (archive, packs, _) = archive(150)?;
    let (mut all, mut counts, mut cursor) = (Vec::new(), Vec::new(), Term::Nil);
    loop {
        let search = search(&archive, &packs, Instant::now());
        let (times, next) = told(&search.list(&list(1_000, cursor)?)?);
        counts.push(times.len());
        all.extend(times);
        cursor = next;
        if cursor == Term::Nil {
            break;
        }
    }
    assert_eq!(counts, [64, 64, 22]);
    let expected: Vec<i64> = (0..150).rev().collect();
    assert_eq!(all, expected);
    Ok(())
}

/// Even one that has no time left gets on.
#[test]
fn a_list_that_takes_too_long_tells_what_it_has() -> Checked {
    let (archive, packs, _) = archive(70)?;
    let long_ago = Instant::now().checked_sub(Duration::from_secs(5));
    let search = search(&archive, &packs, long_ago.ok_or("the clock began later")?);
    let (times, cursor) = told(&search.list(&list(1_000, Term::Nil)?)?);
    assert_eq!(times.len(), 64);
    assert_eq!(cursor, Term::text(&format!("{}:0", name(5))));
    Ok(())
}

/// The filters took all the time there was: no index is read after them.
#[test]
fn a_search_ends_in_the_middle_of_64_packs_too() -> Checked {
    let slow = Store {
        slow: Duration::from_millis(600),
        ..Store::default()
    };
    let (archive, packs, store) = archive_in(slow, 3)?;
    let almost = Instant::now().checked_sub(Duration::from_millis(19_500));
    let search = search(&archive, &packs, almost.ok_or("the clock began later")?);
    let said = search.get(&get("0")?, 0).map_err(|error| error.to_string());
    let said = said.err().unwrap_or_default();
    assert!(
        said.starts_with("ERR the Flow was not found in 20 seconds"),
        "{said}"
    );
    let asked = store.asked.lock().unwrap_or_else(PoisonError::into_inner);
    assert!(asked.len() <= 1, "{asked:?}");
    Ok(())
}

/// To say nothing is not to say that it is not there.
#[test]
fn a_store_that_says_nothing_of_a_flow_failed() -> Checked {
    let silent = Store {
        silent: Some(".fpk"),
        ..Store::default()
    };
    let (archive, packs, _) = archive_in(silent, 1)?;
    let search = search(&archive, &packs, Instant::now());
    let said = search.get(&get("0")?, 0).map_err(|error| error.to_string());
    let expected = "ERR the archive cannot be read now: the store did not answer";
    assert_eq!(said, Err(expected.to_owned()));
    Ok(())
}

/// No pack is read for a list that has all it may have.
#[test]
fn a_list_that_is_full_reads_no_more() -> Checked {
    let (archive, packs, store) = archive(3)?;
    // Each is as much as is read at once.
    for (name, pack) in packs.stored(|_, _| true) {
        let mut pack = Pack::clone(&pack);
        let stored = pack.stored.as_mut().ok_or("not stored")?;
        stored.index_bytes = u64::MAX;
        packs.show(name.as_bytes(), Some(&pack.encode()));
    }
    let search = search(&archive, &packs, Instant::now());
    let (times, cursor) = told(&search.list(&list(2, Term::Nil)?)?);
    assert_eq!(times, [2, 1]);
    assert_eq!(cursor, Term::text(&format!("{}:0", name(0))));
    let asked = store.asked.lock().unwrap_or_else(PoisonError::into_inner);
    assert_eq!(*asked, [1, 1]);
    drop(asked);
    // The last page has none after it.
    let (times, cursor) = told(&search.list(&list(3, Term::Nil)?)?);
    assert_eq!((times.len(), cursor), (3, Term::Nil));
    Ok(())
}

/// What is not in the store is looked for again only when its pack was replaced
/// since: a rule of the bucket deletes too.
#[test]
fn a_pack_that_is_not_there_is_looked_for_again_when_it_was_replaced() -> Checked {
    let lost = Store {
        lost: Some(name(1)),
        ..Store::default()
    };
    let (archive, packs, _) = archive_in(lost, 3)?;
    // The newest one takes the place of the one that is not there.
    let later = packs.stored(|_, _| true).into_iter().next();
    let (later, pack) = later.ok_or("no pack")?;
    packs.show(later.as_bytes(), None);
    let (asked, replaced) = (Cell::new(0), Cell::new(false));
    let shown = |done: Done<u64>| {
        asked.set(asked.get() + 1);
        if replaced.get() {
            packs.show(name(1).as_bytes(), None);
            packs.show(later.as_bytes(), Some(&pack.encode()));
        }
        done(Ok(0));
    };
    let times = |began: Instant| -> Result<Vec<i64>, Box<dyn std::error::Error>> {
        let search = Search {
            shown: &shown,
            ..search(&archive, &packs, began)
        };
        Ok(told(&search.list(&list(10, Term::Nil)?)?).0)
    };
    assert_eq!((times(Instant::now())?, asked.get()), (vec![0], 1));
    // It was known before this one was asked for.
    assert_eq!((times(Instant::now())?, asked.get()), (vec![0], 1));
    // This one was asked for before.
    let before = Instant::now().checked_sub(Duration::from_secs(1));
    let before = before.ok_or("the clock began later")?;
    assert_eq!((times(before)?, asked.get()), (vec![0], 2));
    replaced.set(true);
    assert_eq!((times(before)?, asked.get()), (vec![2, 0], 3));
    Ok(())
}

/// Each time it looks another one was replaced: the client is told to come back.
#[test]
fn a_search_does_not_look_again_for_ever() -> Checked {
    let lost = Store {
        lost: Some(name(1)),
        ..Store::default()
    };
    let (archive, packs, _) = archive_in(lost, 2)?;
    let shown = |done: Done<u64>| {
        packs.show(name(1).as_bytes(), None);
        std::thread::sleep(Duration::from_millis(600));
        done(Ok(0));
    };
    let almost = Instant::now().checked_sub(Duration::from_millis(19_500));
    let search = Search {
        shown: &shown,
        ..search(&archive, &packs, almost.ok_or("the clock began later")?)
    };
    let said = search.list(&list(10, Term::Nil)?);
    assert!(matches!(said, Err(ServiceError::Busy)), "{said:?}");
    Ok(())
}
