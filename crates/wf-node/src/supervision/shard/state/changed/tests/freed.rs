//! Who frees the old values of a Flow that nothing names, and who learns of it
//! (ADR-069): the node that decides a change, and the members of its group by
//! what the log says.

use std::collections::BTreeSet;

use wf_application::commands::flow::Term;
use wf_application::commands::flow::keys;
use wf_application::commands::flow::record::{RETAINED_ERROR, Retained};
use wf_application::commands::queue::{Partition, ServiceError};
use wf_consensus::group::{LISTS, OLD_VALUES, OLDEST};

use super::super::super::super::command::Logged;
use super::super::super::super::image::{Kept, encode_one};
use super::super::super::super::level::Active;
use super::super::super::kept::unnamed::due;
use super::super::super::{Entry, flow_key};
use super::pair::{PARTITION, Pair, TestResult, bin, records};

/// The Flow whose payload is replaced, and the one that is given an old one.
pub(super) const FLOW: &[u8] = b"f";
const READER: &[u8] = b"reader";
/// How many events the Flow keeps.
const EVENTS: u64 = 3;

/// The versions of the payload that `entry` keeps of those replaced.
fn old(entry: Option<&Entry>) -> TestResult<Vec<u64>> {
    let meta = entry.and_then(|entry| entry.meta.as_deref());
    let kept = meta.ok_or("no fields")?.retained.keys();
    Ok(kept.map(|(_, _, version)| *version).collect())
}

impl Pair {
    /// The Flow, with a first payload.
    pub(super) fn with_few_events(&mut self) -> TestResult {
        let fields = vec![
            ("type", bin(b"jobs")),
            ("payload", bin(b"payload 1")),
            ("history_max_events", Term::int(EVENTS)),
        ];
        self.run_on(Some(FLOW), "FLOW.CREATE", fields)?;
        Ok(())
    }

    /// The fields of a change of the Flow that gives it another payload.
    fn next(&self) -> TestResult<Vec<(&'static str, Term)>> {
        let record = &self.entry(FLOW).ok_or("no Flow")?.record;
        let to: &[u8] = if record.state() == b"a" { b"b" } else { b"a" };
        let payload = format!("payload {}", record.version() + 1);
        Ok(vec![
            ("from_state", bin(record.state())),
            ("to_state", bin(to)),
            ("fencing_token", Term::int(record.fence().get())),
            ("payload", Term::Bin(payload.into_bytes())),
        ])
    }

    /// Gives the Flow another payload, `times` times.
    pub(super) fn pay(&mut self, times: usize) -> TestResult {
        for _ in 0..times {
            let fields = self.next()?;
            self.run_on(Some(FLOW), "FLOW.TRANSITION", fields)?;
        }
        Ok(())
    }

    /// Another Flow with the payload the first had at `version`.
    fn attach(&mut self, version: u64) -> TestResult {
        let old = keys::value_ref(&Partition::parse(PARTITION), 'p', FLOW, version);
        let fields = vec![("type", bin(b"reader")), ("payload_ref", Term::Bin(old))];
        self.run_on(Some(READER), "FLOW.CREATE", fields)?;
        Ok(())
    }

    fn member_entry(&self, id: &[u8]) -> Option<&Entry> {
        let key = flow_key(Partition::parse(PARTITION), id.to_vec());
        self.member.state.hot(&key)
    }

    /// The old payloads that the leader and the member keep.
    fn old(&self) -> TestResult<[Vec<u64>; 2]> {
        Ok([old(self.entry(FLOW))?, old(self.member_entry(FLOW))?])
    }

    /// The member leads from now on, and the other follows it.
    fn change_places(&mut self) {
        std::mem::swap(&mut self.leader, &mut self.member);
        self.leader.state.go_live();
    }
}

#[test]
fn a_group_frees_nothing_before_every_member_reads_the_record_of_it() -> TestResult {
    let mut pair = Pair::grouped(LISTS)?;
    pair.with_few_events()?;
    pair.pay(9)?;
    let all: Vec<u64> = (1..10).collect();
    assert_eq!(pair.old()?, [all.clone(), all]);
    // An older release gives a Flow a value that no event names any more.
    pair.attach(2)?;
    pair.leader.state.level.active.raise(OLD_VALUES);
    pair.pay(1)?;
    assert_eq!(pair.old()?, [vec![2, 9, 10], vec![2, 9, 10]]);
    pair.same()?;
    // Whoever leads next goes on from the same.
    pair.change_places();
    pair.pay(4)?;
    assert_eq!(pair.old()?, [vec![2, 13, 14], vec![2, 13, 14]]);
    pair.same()
}

#[test]
fn a_node_that_reads_a_log_again_has_each_value_a_later_change_attached() -> TestResult {
    // The log of a release that freed nothing, as a node of its own reads it.
    let mut pair = Pair::grouped(LISTS)?;
    pair.member.state.share_level(Active::alone());
    pair.with_few_events()?;
    pair.pay(9)?;
    pair.attach(2)?;
    pair.pay(3)?;
    pair.same()?;
    // It frees the rest once it has read all of it.
    pair.change_places();
    assert_eq!(old(pair.entry(FLOW))?, [2, 11, 12]);
    pair.pay(1)?;
    assert_eq!(old(pair.entry(FLOW))?, [2, 12, 13]);
    Ok(())
}

#[test]
fn a_node_of_its_own_says_nothing_of_what_it_freed() -> TestResult {
    let mut pair = Pair::new()?;
    pair.with_few_events()?;
    pair.pay(9)?;
    // Who reads its log has them all: an older release for good, and it itself
    // until it is done.
    assert_eq!(pair.old()?, [vec![8, 9], (1..10).collect()]);
    assert_eq!(pair.leader.state.stored_level(), OLDEST);
    pair.member.state.go_live();
    pair.same()?;
    let fields = pair.next()?;
    let (log, refused) = pair.lead(Some(FLOW), "FLOW.TRANSITION", fields)?;
    assert_eq!(refused, None);
    let records = records(log)?;
    let logged = records.first().and_then(|record| Logged::decode(record));
    assert!(records.len() == 1 && matches!(logged, Some(Logged::Put { .. })));
    Ok(())
}

/// The first version from `from` at which a Flow with `events` events looks.
fn next_look(from: u64, events: u64) -> TestResult<u64> {
    let look = (from..).take(1 << 20).find(|version| due(*version, events));
    look.ok_or_else(|| "it never looks".into())
}

#[test]
fn a_retry_that_logs_no_whole_flow_says_that_it_freed() -> TestResult {
    let mut pair = Pair::grouped(OLD_VALUES)?;
    pair.run_on(Some(FLOW), "FLOW.CREATE", vec![("type", bin(b"jobs"))])?;
    for error in [b"error 1", b"error 2"] {
        pair.claim()?;
        let mut fields = pair.leased()?;
        fields.extend([("error", bin(error)), ("run_at_ms", Term::int(1))]);
        pair.run("FLOW.RETRY", fields)?;
    }
    pair.age()?;
    let events = pair.entry(FLOW).map(|entry| entry.history.len());
    assert_eq!(events, Some(100_000));
    pair.claim()?;
    let mut fields = pair.leased()?;
    fields.extend([("error", bin(b"error 3")), ("run_at_ms", Term::int(1))]);
    let (log, refused) = pair.lead(Some(FLOW), "FLOW.RETRY", fields)?;
    assert_eq!(refused, None);
    let mut kinds = BTreeSet::new();
    for record in records(log)? {
        kinds.insert(record[0]);
        let logged = Logged::decode(&record).ok_or("not decoded")?;
        pair.member.state.apply(&logged)?;
    }
    assert_eq!(kinds, [19, 31].into(), "a retry and what it freed");
    assert_eq!(old(pair.entry(FLOW))?, [5], "the error the events have");
    pair.same()
}

impl Pair {
    /// Makes the Flow one with a full history, whose next change but one looks
    /// for old values, and with an error that no event names.
    fn age(&mut self) -> TestResult {
        let key = flow_key(Partition::parse(PARTITION), FLOW.to_vec());
        let entry = self.entry(FLOW).ok_or("no Flow")?;
        let mut meta = entry.meta.as_deref().ok_or("no fields")?.clone();
        let events = meta.history_max_events;
        let kept = Retained::Bytes(b"error 0".to_vec());
        meta.retained.insert((RETAINED_ERROR, Vec::new(), 1), kept);
        let last = entry.history.last().ok_or("no event")?;
        let version = next_look(events + 2, events)? - 2;
        let history = vec![last; usize::try_from(events)?];
        let parts = (&entry.record, Some(&meta), Some(history.as_slice()));
        let form = Kept::All(self.leader.state.cold_store());
        let image = encode_one(&key.0, &key.1, entry.priority, parts, form);
        // Its version is there twice, before its fence each time.
        let image = image.ok_or("no image")?;
        let [was, now] = [entry.record.version(), version].map(|version| {
            [version, entry.record.fence().get()]
                .map(u64::to_be_bytes)
                .concat()
        });
        let mut aged = Vec::with_capacity(image.len());
        let mut rest = image.as_slice();
        while let Some((byte, tail)) = rest.split_first() {
            let found = rest.starts_with(&was);
            aged.extend_from_slice(if found {
                &now
            } else {
                std::slice::from_ref(byte)
            });
            rest = if found { &rest[was.len()..] } else { tail };
        }
        let logged = Logged::Put {
            partition: key.0.clone(),
            image: aged,
        };
        self.leader.state.apply(&logged)?;
        self.member.state.apply(&logged)?;
        // As a round that decided nothing ends: it notes no Flow for the next.
        self.leader.state.free_old_values(None);
        Ok(())
    }
}

#[test]
fn a_record_of_values_gone_from_a_flow_that_is_not_there_is_refused() -> TestResult {
    let mut pair = Pair::grouped(OLD_VALUES)?;
    let freed = Logged::Unnamed {
        partition: Partition::parse(PARTITION),
        id: FLOW.to_vec(),
        versions: vec![(b'p', Vec::new(), 1)],
    };
    assert_eq!(
        pair.member.state.apply(&freed),
        Err(ServiceError::Unavailable)
    );
    Ok(())
}

/// As a leader with room for `room` bytes a change in its log frees many old
/// values: how long each record it writes is. The member has the same after them.
fn frees_many(room: usize) -> TestResult<Vec<usize>> {
    // A Flow that an older release left with many old values: a leader that
    // knows of a holder its members do not know frees one less, and so do they.
    let mut pair = Pair::grouped(LISTS)?;
    pair.with_few_events()?;
    pair.pay(9)?;
    let partition = Partition::parse(PARTITION);
    let reader = flow_key(partition.clone(), READER.to_vec());
    let held = keys::value_ref(&partition, 'p', FLOW, 4);
    pair.leader.state.hold(&reader, [&held]);
    let key = flow_key(partition, FLOW.to_vec());
    for shard in [&mut pair.leader, &mut pair.member] {
        let entry = shard.state.hot_mut(&key).ok_or("no Flow")?;
        let meta = entry.meta.as_deref_mut().ok_or("no fields")?;
        for n in 0..3_000 {
            let name = format!("{n:0>200}").into_bytes();
            let kept = Retained::Bytes(b"old".to_vec());
            meta.retained.insert((b'n', name, 1), kept);
        }
    }
    pair.leader.state.level.active.raise(OLD_VALUES);
    pair.leader.state.keep_within(room);
    let fields = pair.next()?;
    let (log, refused) = pair.lead(Some(FLOW), "FLOW.TRANSITION", fields)?;
    refused.map_or(Ok(()), Err)?;
    let records = records(log)?;
    for record in &records {
        let logged = Logged::decode(record).ok_or("not decoded")?;
        pair.member.state.apply(&logged)?;
    }
    if pair.old()? != [vec![4, 9, 10], vec![4, 9, 10]] {
        return Err(format!("{:?} are left", pair.old()?).into());
    }
    Ok(records.iter().map(Vec::len).collect())
}

#[test]
fn what_a_member_frees_is_what_its_leader_says_and_fits_the_log() -> TestResult {
    for (room, least) in [(usize::MAX, 4), (64 * 1024, 11)] {
        let records = frees_many(room)?;
        let longest = records.iter().max().copied();
        assert!(records.len() >= least, "{records:?}");
        assert!(longest <= Some(room.min(256 * 1024)), "{records:?}");
    }
    Ok(())
}
