//! Which old values a Flow keeps: those an event names, those it attached to
//! itself, and those others hold (ADR-069), read here the long way.

use std::collections::BTreeSet;

use wf_application::commands::flow::record::{FlowMeta, RetainedKey};
use wf_application::commands::flow::value::{ValueRef, parse_ref};
use wf_application::commands::flow::{Term, json, keys};
use wf_application::commands::queue::Partition;
use wf_consensus::group::{LISTS, OLD_VALUES, OLDEST};

use super::super::super::super::{Entry, ShardState};
use super::super::pair::{PARTITION, TestResult};
use super::{OWNER, Run};

/// With no more events and values than this a Flow looks at each change.
const AT_ONCE: usize = 8;

/// The version of a value of the Flow `id` that `reference` names.
fn own(id: &[u8], reference: &[u8]) -> Option<RetainedKey> {
    let parsed = parse_ref(reference)?;
    let here = parsed.tag == Partition::parse(PARTITION).tag().into_bytes();
    match parsed.target {
        ValueRef::Flow {
            kind,
            id: of,
            version,
        } => (here && of == id).then_some((kind, Vec::new(), version)),
        ValueRef::Named {
            owner,
            name,
            version,
        } => (here && owner == id).then_some((b'n', name, version)),
        ValueRef::Shared => None,
    }
}

/// Every version the events of `entry` name.
fn named(id: &[u8], entry: &Entry) -> TestResult<BTreeSet<RetainedKey>> {
    let mut named = BTreeSet::new();
    for event in entry.history.events() {
        for (kind, version) in b"pre".iter().copied().zip(event.refs) {
            named.extend(version.map(|version| (kind, Vec::new(), version)));
        }
        let Some(list) = event.extras[0].as_deref() else {
            continue;
        };
        let Some(Term::Map(values)) = json::decode(list) else {
            return Err("a list that is none".into());
        };
        for (name, value) in values {
            match (value.get(b"version"), value.get(b"ref")) {
                (Some(Term::Int(version)), _) => {
                    named.insert((b'n', name, u64::try_from(*version)?));
                }
                (_, Some(Term::Bin(reference))) => named.extend(own(id, reference)),
                other => return Err(format!("{other:?}").into()),
            }
        }
    }
    Ok(named)
}

/// Every version `id` has now.
fn current(entry: &Entry, meta: &FlowMeta) -> BTreeSet<RetainedKey> {
    let record = &entry.record;
    let slots = [
        (b'p', record.payload().map(|_| meta.payload_version)),
        (b'r', record.result().map(|_| meta.result_version)),
        (b'e', record.error().map(|_| meta.error_version)),
    ];
    let slots = slots.into_iter();
    let slots = slots.filter_map(|(kind, version)| Some((kind, Vec::new(), version?)));
    let values = meta.values.iter();
    slots
        .chain(values.map(|(name, value)| (b'n', name.clone(), value.version)))
        .collect()
}

/// Whether another Flow holds the version `key` of the Flow `id`.
fn held(state: &ShardState, id: &[u8], (kind, name, version): &RetainedKey) -> bool {
    let partition = Partition::parse(PARTITION);
    let reference = if *kind == b'n' {
        keys::named_value_ref(&partition, id, name, *version)
    } else {
        keys::value_ref(&partition, char::from(*kind), id, *version)
    };
    state.held.is_held(&reference)
}

impl Run {
    /// Refuses a Flow that has not all its events name, or that keeps more
    /// than it needs once every member reads the record of it, when its history
    /// is full and it has no more values than it looks through at each change.
    pub(super) fn keeps_what_it_needs(&mut self) -> TestResult {
        let state = &self.pair.leader.state;
        for id in [self.flow.as_slice(), OWNER] {
            let entry = self.pair.entry(id).ok_or("no Flow")?;
            let Some(meta) = entry.meta.as_deref() else {
                continue;
            };
            let has: BTreeSet<RetainedKey> = meta.retained.keys().cloned().collect();
            let named = named(id, entry)?;
            let current = current(entry, meta);
            let lost = named
                .iter()
                .find(|key| !has.contains(*key) && !current.contains(*key));
            if let Some(lost) = lost {
                return Err(format!("{lost:?} is named and gone").into());
            }
            let full = u64::from(entry.history.len()) >= meta.history_max_events;
            if !full || meta.values.len() + meta.value_refs.len() > AT_ONCE {
                continue;
            }
            let attached = meta.value_refs.values().chain(&meta.payload_ref);
            let attached: BTreeSet<_> = attached.filter_map(|to| own(id, to)).collect();
            let kept = has.iter().find(|key| {
                !named.contains(*key) && !attached.contains(*key) && !held(state, id, key)
            });
            match kept {
                None => self.exact += 1,
                Some(_) if self.level < OLD_VALUES => self.more += 1,
                Some(kept) => return Err(format!("{kept:?} is kept and nothing names it").into()),
            }
        }
        self.holds_what_it_was_given()
    }

    /// Refuses a Flow without a value it was given a reference of.
    fn holds_what_it_was_given(&mut self) -> TestResult {
        let now = self.pair.now;
        for shard in [&mut self.pair.leader, &mut self.pair.member] {
            let mut given = Vec::new();
            for (key, entry) in shard.state.records.in_memory() {
                let meta = entry.meta.as_deref();
                let refs = meta.map(|meta| meta.value_refs.values().chain(&meta.payload_ref));
                given.extend(
                    refs.into_iter()
                        .flatten()
                        .map(|to| (key.1.clone(), to.clone())),
                );
            }
            given.retain(|(_, reference)| !self.absent.contains(reference));
            given.retain(|(_, reference)| shard.state.value_bytes(now, reference).is_none());
            if let Some((id, reference)) = given.first() {
                let [id, reference] = [&**id, reference].map(String::from_utf8_lossy);
                return Err(format!("{id} was given {reference}, which is gone").into());
            }
        }
        Ok(())
    }
}

#[test]
fn a_flow_keeps_the_old_values_it_needs_and_no_other_whatever_clients_do() -> TestResult {
    for (seed, events) in [(11, 1), (12, 2), (13, 5), (14, 8)] {
        for level in [OLDEST, LISTS, OLD_VALUES] {
            let run = Run::new(level, seed, Some(events))?.all(1_500);
            let run =
                run.map_err(|why| format!("seed {seed}, {events} events, level {level}, {why}"))?;
            // Before the level it has to keep more, from it on just that.
            let (seen, least) = if level < OLD_VALUES {
                (run.more, 10)
            } else {
                (run.exact, 25)
            };
            assert!(seen > least, "seed {seed}, level {level}: {seen} times");
        }
    }
    Ok(())
}
