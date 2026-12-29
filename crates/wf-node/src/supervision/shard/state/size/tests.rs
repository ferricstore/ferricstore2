//! What a Flow is counted to take is never less than its record takes, and
//! the limit refuses exactly the Flows whose records do not fit (ADR-055).

use std::sync::Arc;
use std::time::Duration;

use wf_application::commands::flow::children::{ChildGroup, Wait};
use wf_application::commands::flow::effect::store::{Effect, Event, Kind};
use wf_application::commands::flow::effect::{Governance, Status};
use wf_application::commands::flow::record::{FlowMeta, NamedValue, Retained};
use wf_application::commands::flow::{Term, meta};
use wf_application::commands::queue::Partition;
use wf_storage::cold::{ColdQueue, ColdStore};

use super::super::super::command::Logged;
use super::super::{Key, ShardState, flow_key};
use super::*;
use directory::Directory;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

#[cfg(test)]
mod directory {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT: AtomicU64 = AtomicU64::new(0);

    /// A directory of one test, removed with it.
    pub(super) struct Directory(pub(super) PathBuf);

    impl Directory {
        pub(super) fn fresh() -> Self {
            let next = NEXT.fetch_add(1, Ordering::Relaxed);
            let name = format!("wf-flow-size-{}-{next}", std::process::id());
            Self(std::env::temp_dir().join(name))
        }
    }

    impl Drop for Directory {
        fn drop(&mut self) {
            let _removed = std::fs::remove_dir_all(&self.0);
        }
    }
}

/// A live shard with one leased Flow, `id` of `partition`.
struct Shard {
    state: ShardState,
    key: Key,
    /// Where its files are, until it is dropped.
    _files: Directory,
}

impl Shard {
    fn new(partition: &[u8], id: &[u8], payload: usize) -> TestResult<Self> {
        let files = Directory::fresh();
        let store = ColdStore::open(&files.0).map_err(|why| format!("{why:?}"))?;
        let queue = Arc::new(ColdQueue::spawn(&store).map_err(|why| format!("{why:?}"))?);
        let mut state = ShardState::new(60_000, (store, queue, (u64::MAX, Duration::MAX)));
        let partition = Partition::Named(partition.to_vec());
        state.apply(&Logged::Create {
            now: 1_000,
            partition: partition.clone(),
            id: id.to_vec(),
            flow_type: b"jobs".to_vec(),
            state: b"queued".to_vec(),
            run_at: None,
            payload: Some(vec![b'p'; payload]),
            priority: 0,
        })?;
        state.apply(&Logged::Claim {
            now: 1_010,
            partition: partition.clone(),
            id: id.to_vec(),
            expected_state: b"queued".to_vec(),
            worker: vec![b'w'; 200],
            token: b"token".to_vec(),
            lease_ms: 30_000,
            reclaim: false,
        })?;
        state.go_live();
        let key = flow_key(partition, id.to_vec());
        Ok(Self {
            state,
            key,
            _files: files,
        })
    }

    /// What the Flow is counted to take with `meta`, and what it takes, with
    /// `events` events.
    fn sizes(&self, meta: &FlowMeta, events: usize) -> TestResult<(usize, usize)> {
        let entry = self.state.hot(&self.key).ok_or("no Flow")?;
        let flow = (&entry.record, 0, Some(meta));
        let event = HistoryEvent::of(&entry.record, 0, meta, (&self.key.0, &self.state.lists));
        let events = vec![event; events];
        let counted = self.state.counted(&self.key, flow, &events);
        let guessed = guess(&self.key, flow, events.len());
        if guessed < counted {
            return Err(format!("{guessed} guessed, {counted} counted").into());
        }
        let taken = self.state.takes(&self.key, flow, &events);
        Ok((counted, taken.ok_or("not encoded")?))
    }
}

/// `length` bytes that are `n` first: one JSON escapes when `n` is low.
fn name(n: usize, length: usize) -> Vec<u8> {
    let mut name = n.to_be_bytes().to_vec();
    name.resize(length.max(name.len()), 1);
    name
}

/// Fields that hold `count` of everything a Flow has many of, each name and
/// value `length` bytes.
fn filled(count: usize, length: usize) -> FlowMeta {
    let mut meta = FlowMeta::default();
    let long = || Some(name(7, length));
    meta.parent_flow_id = long();
    meta.parent_partition_key = long();
    meta.root_flow_id = long();
    meta.correlation_id = long();
    meta.payload_ref = long();
    meta.rewound_to = long();
    let mut group = ChildGroup::new(Wait::All, true, true, b"done".to_vec(), b"failed".to_vec());
    let mut governance = Governance::default();
    for n in 0..count {
        let key = name(n, length);
        meta.values
            .insert(key.clone(), NamedValue::new(3, vec![b'v'; length]));
        meta.signal_keys.insert(key.clone(), vec![b'd'; 64]);
        meta.value_refs.insert(key.clone(), vec![2; length]);
        let kept = (0, key.clone(), 1);
        meta.retained
            .insert(kept.clone(), Retained::Bytes(vec![b'k'; length]));
        meta.retained_unlogged.push(kept);
        group.add_running(&key, vec![b'c'; length]);
        governance.effects.insert(key.clone(), effect(length));
        governance.ledger.push(event(&key, length));
    }
    meta.child_groups.insert(b"group".to_vec(), group);
    meta.governance = Some(Box::new(governance));
    meta
}

fn effect(length: usize) -> Effect {
    let field = || vec![b'f'; length];
    Effect {
        effect_type: field(),
        flow_type: field(),
        state: field(),
        status: Status::Compensated,
        operation_digest: field(),
        idempotency_key: Some(field()),
        policy_hash: field(),
        created_at_ms: u64::MAX,
        updated_at_ms: u64::MAX,
        external_id: Some(field()),
        error: Some(field()),
        reason: Some(field()),
        latency_ms: Some(u64::MAX),
    }
}

fn event(key: &[u8], length: usize) -> Event {
    let field = || vec![b'f'; length];
    Event {
        id: field(),
        kind: Kind::Effect(Status::Compensated),
        at_ms: u64::MAX,
        effect_key: key.to_vec(),
        effect_type: field(),
        policy_hash: field(),
        denial: Some([field(), field(), field()]),
    }
}

/// Labels near the most a Flow takes, in bytes JSON writes as six.
fn labelled() -> TestResult<FlowMeta> {
    let low = |length: usize| Term::Bin(vec![1; length]);
    let named = |n: usize| format!("n{n:02}").into_bytes();
    let attributes = (0..16).map(|n| (named(n), low(120))).collect();
    let mut fields = FlowMeta {
        attributes: meta::attributes(Some(&Term::Map(attributes)))?,
        ..FlowMeta::default()
    };
    for state in 0..60 {
        let entry = Term::Map(vec![(named(0), low(250))]);
        let update = meta::state_meta_update(Some(&entry))?;
        fields.state_meta = meta::merge_state_meta(&fields.state_meta, &named(state), &update)?;
    }
    Ok(fields)
}

#[test]
fn a_flow_is_never_counted_to_take_less_than_its_record_takes() -> TestResult {
    for (owner, payload) in [(8, 0), (250, 1_000), (250, 100_000)] {
        let shard = Shard::new(&vec![b'p'; owner], &name(0, owner), payload)?;
        let items = [0, 1, 40].map(|count| [0, 30, 250, 5_000].map(|length| (count, length)));
        for (count, length) in items.into_iter().flatten() {
            let meta = filled(count, length);
            let one = shard.sizes(&meta, 1)?;
            let nine = shard.sizes(&meta, 9)?;
            assert!(
                one.0 >= one.1 && nine.0 >= nine.1,
                "{count} of {length} bytes: {one:?} with one event, {nine:?} with nine"
            );
        }
    }
    Ok(())
}

#[test]
fn many_small_items_are_counted_for_about_what_they_take() -> TestResult {
    let shard = Shard::new(b"p", b"f", 10)?;
    let mut keys = FlowMeta::default();
    let mut values = FlowMeta::default();
    let mut references = FlowMeta::default();
    for n in 0..10_000 {
        let key = format!("key-{n}").into_bytes();
        keys.signal_keys.insert(key.clone(), vec![b'd'; 32]);
        values
            .values
            .insert(key.clone(), NamedValue::new(1, vec![b'v'; 32]));
        references.value_refs.insert(key, vec![b'r'; 60]);
    }
    for (what, meta) in [
        ("keys", keys),
        ("values", values),
        ("references", references),
    ] {
        let entry = shard.state.hot(&shard.key).ok_or("no Flow")?;
        let flow = (&entry.record, 0, Some(&meta));
        let taken = takes(&shard, &meta)?;
        let counted = shard.state.counted(&shard.key, flow, &[]);
        assert!(counted >= taken, "{what}: {counted} < {taken}");
        assert!(
            counted < taken + taken / 50 + 2_048,
            "{what}: {counted} for {taken}"
        );
    }
    Ok(())
}

#[test]
fn labels_take_no_more_than_they_are_counted_for() -> TestResult {
    let shard = Shard::new(b"p", b"f", 10)?;
    let (counted, taken) = shard.sizes(&labelled()?, 1)?;
    assert!(counted >= taken, "{counted} < {taken}");
    assert!(taken > 100 * 1024, "{taken} bytes do not test the count");
    Ok(())
}

/// What the Flow with `meta` takes, as [`ShardState::fits`] tells it.
fn takes(shard: &Shard, meta: &FlowMeta) -> TestResult<usize> {
    let entry = shard.state.hot(&shard.key).ok_or("no Flow")?;
    let flow = (&entry.record, 0, Some(meta));
    let taken = shard.state.takes(&shard.key, flow, &[]);
    Ok(taken.ok_or("not encoded")?)
}

#[test]
fn a_flow_fits_until_its_record_takes_more_than_the_limit() -> TestResult {
    let mut shard = Shard::new(b"p", b"f", 1_000)?;
    let meta = filled(20, 900);
    let taken = takes(&shard, &meta)?;
    for (largest, fits) in [(taken - 1, false), (taken, true)] {
        shard.state.largest = largest;
        let entry = shard.state.hot(&shard.key).ok_or("no Flow")?;
        let flow = (&entry.record, 0, Some(&meta));
        let answer = shard.state.fits(&shard.key, flow, &[]);
        assert_eq!(answer.is_ok(), fits, "{largest}: {answer:?}");
        assert!(fits || answer.is_err_and(|why| why.to_string().contains("flow is too large")));
    }
    // A change replayed from the log was let in when it was made.
    shard.state.largest = 0;
    shard.state.live = false;
    let entry = shard.state.hot(&shard.key).ok_or("no Flow")?;
    let flow = (&entry.record, 0, Some(&meta));
    assert_eq!(shard.state.fits(&shard.key, flow, &[]), Ok(()));
    Ok(())
}

#[test]
fn a_running_child_is_counted_for_what_its_end_adds() -> TestResult {
    let shard = Shard::new(b"p", b"f", 0)?;
    let mut meta = filled(0, 0);
    let mut group = ChildGroup::new(Wait::All, true, true, b"done".to_vec(), b"failed".to_vec());
    let children: Vec<Vec<u8>> = (0..200).map(|n| name(n, 60)).collect();
    for child in &children {
        group.add_running(child, vec![b'c'; 40]);
    }
    meta.child_groups.insert(b"group".to_vec(), group.clone());
    let running = takes(&shard, &meta)?;
    let partition = Partition::Named(vec![b'c'; 40]);
    for child in &children {
        let result = wf_application::commands::flow::keys::value_ref(&partition, 'r', child, 9);
        group.finish(child, b"completed", (Some(result), None));
    }
    meta.child_groups.insert(b"group".to_vec(), group);
    let ended = takes(&shard, &meta)?;
    assert!(ended <= running, "{ended} bytes ended, {running} running");
    Ok(())
}

#[test]
fn a_finished_flow_is_too_large_for_the_disk_by_the_values_it_replaced() -> TestResult {
    let mut shard = Shard::new(b"p", b"f", 1_000)?;
    let entry = shard.state.hot_mut(&shard.key).ok_or("no Flow")?;
    entry.meta = Some(Box::new(filled(10, 500)));
    // Ten replaced values and the payload.
    assert!(oversized(entry, 5_999));
    assert!(!oversized(entry, 6_000));
    Ok(())
}
