//! The old values of a running Flow go once no event of its history names
//! them (ADR-069): what another Flow points at stays, and so does all that a
//! rewind to an event brings back.

use std::path::Path;

use wf_application::commands::flow::{self, FlowService, Term};
use wf_application::commands::queue::ServiceError;
use wf_node::composition::{QueueNode, QueueNodeConfig};

use super::kept_on_disk::{cold_bytes, wait_for_cold};
use super::{TestResult, call, directory, open, open_with};

const P: &str = "p";
/// The Flow whose values are replaced.
const FLOW: &str = "worker";

fn map(entries: &[(&str, Term)]) -> Term {
    Term::Map(
        entries
            .iter()
            .map(|(key, value)| (key.as_bytes().to_vec(), value.clone()))
            .collect(),
    )
}

fn text(value: &str) -> Term {
    Term::text(value)
}

fn field(term: &Term, key: &str) -> Term {
    term.get(key.as_bytes()).cloned().unwrap_or(Term::Nil)
}

/// A node with the Flows of one test, and the time it says.
struct Bench {
    node: QueueNode,
    now: i64,
}

impl Bench {
    fn open(path: &Path) -> TestResult<Self> {
        Ok(Self {
            node: open(path, 2)?,
            now: 1_000,
        })
    }

    fn new(tag: &str) -> TestResult<Self> {
        Self::open(&directory(tag)?)
    }

    /// One that puts every old value on disk, and takes snapshots when told.
    fn on_disk(path: &Path) -> TestResult<Self> {
        let config = QueueNodeConfig {
            shards: 1,
            snapshot_segments: 0,
            kept_memory_bytes: 0,
            ..QueueNodeConfig::default()
        };
        Ok(Self {
            node: open_with(path, config)?,
            now: 1_000,
        })
    }

    fn try_run(
        &mut self,
        name: &str,
        entries: &[(&str, Term)],
    ) -> TestResult<Result<Term, ServiceError>> {
        self.now += 1;
        let mut all = vec![("partition_key", text(P)), ("now_ms", Term::Int(self.now))];
        all.extend(entries.iter().cloned());
        let command = flow::parse(name, &map(&all))?;
        call(|reply| self.node.execute(command, reply))
    }

    fn run(&mut self, name: &str, entries: &[(&str, Term)]) -> TestResult<Term> {
        Ok(self.try_run(name, entries)??)
    }

    /// The Flow `id`, that keeps `events` events.
    fn create(&mut self, id: &str, events: i64, extra: &[(&str, Term)]) -> TestResult {
        let mut all = vec![
            ("id", text(id)),
            ("type", text("old-values")),
            ("state", text("a")),
            ("history_max_events", Term::Int(events)),
            ("run_at_ms", Term::Int(9_000_000)),
        ];
        all.extend(extra.iter().cloned());
        self.run("FLOW.CREATE", &all)?;
        Ok(())
    }

    fn get(&mut self, id: &str) -> TestResult<Term> {
        let full = ("full", Term::Bool(true));
        let command = flow::parse(
            "FLOW.GET",
            &map(&[("id", text(id)), ("partition_key", text(P)), full]),
        )?;
        Ok(call(|reply| self.node.execute(command, reply))??)
    }

    /// Moves the Flow `id` on, to the state it is not in.
    fn step(&mut self, id: &str, extra: &[(&str, Term)]) -> TestResult {
        let flow = self.get(id)?;
        let from = field(&flow, "state");
        let to = if from == text("a") { "b" } else { "a" };
        let mut all = vec![
            ("id", text(id)),
            ("from_state", from),
            ("to_state", text(to)),
            ("fencing_token", field(&flow, "fencing_token")),
            ("run_at_ms", Term::Int(9_000_000)),
        ];
        all.extend(extra.iter().cloned());
        self.run("FLOW.TRANSITION", &all)?;
        Ok(())
    }

    /// Moves the Flow `id` on with a new payload.
    fn pay(&mut self, id: &str, payload: &str) -> TestResult {
        self.step(id, &[("payload", text(payload))])
    }

    fn payload_ref(&mut self, id: &str) -> TestResult<Term> {
        Ok(field(&self.get(id)?, "payload_ref"))
    }

    /// Puts the named value `doc` of the Flow `id`; its reference.
    fn put(&mut self, id: &str, value: &str) -> TestResult<Term> {
        let fields = [
            ("value", text(value)),
            ("owner_flow_id", text(id)),
            ("name", text("doc")),
            ("override", Term::Bool(true)),
        ];
        Ok(field(&self.run("FLOW.VALUE.PUT", &fields)?, "ref"))
    }

    /// What each of `refs` reads.
    fn read(&self, refs: &[Term]) -> TestResult<Vec<Term>> {
        let command = flow::parse(
            "FLOW.VALUE.MGET",
            &map(&[
                ("refs", Term::List(refs.to_vec())),
                ("max_bytes", Term::Int(4 << 20)),
            ]),
        )?;
        match call(|reply| self.node.execute(command, reply))?? {
            Term::List(values) => Ok(values),
            other => Err(format!("{other:?}").into()),
        }
    }

    /// The events of the Flow `id`, oldest first: each one's id and fields.
    fn events(&self, id: &str) -> TestResult<Vec<(Term, Term)>> {
        let fields = [
            ("id", text(id)),
            ("partition_key", text(P)),
            ("values", Term::Bool(true)),
        ];
        let command = flow::parse("FLOW.HISTORY", &map(&fields))?;
        let Term::List(events) = call(|reply| self.node.execute(command, reply))?? else {
            return Err("history is not a list".into());
        };
        let pair = |event| match event {
            Term::List(mut pair) if pair.len() == 2 => Some((pair.remove(0), pair.remove(0))),
            _ => None,
        };
        Ok(events.into_iter().filter_map(pair).collect())
    }
}

/// `count` texts, `prefix` and a number.
fn numbered(prefix: &str, count: usize) -> Vec<String> {
    (0..count).map(|n| format!("{prefix} {n}")).collect()
}

/// `values` as they read when only the last `kept` are left.
fn last(values: &[String], kept: usize) -> Vec<Term> {
    let gone = values.len().saturating_sub(kept);
    let read = |(at, value): (usize, &String)| if at < gone { Term::Nil } else { text(value) };
    values.iter().enumerate().map(read).collect()
}

#[test]
fn a_replaced_payload_goes_with_the_last_event_that_names_it() -> TestResult {
    let path = directory("old-payloads")?;
    let payloads = numbered("payload", 20);
    let mut refs = Vec::new();
    {
        let mut bench = Bench::open(&path)?;
        bench.create(FLOW, 4, &[("payload", text(&payloads[0]))])?;
        refs.push(bench.payload_ref(FLOW)?);
        for (at, payload) in payloads.iter().enumerate().skip(1) {
            bench.pay(FLOW, payload)?;
            refs.push(bench.payload_ref(FLOW)?);
            assert_eq!(bench.read(&refs)?, last(&payloads[..=at], 4), "change {at}");
        }
        let shown: Vec<Term> = bench
            .events(FLOW)?
            .iter()
            .map(|event| field(&event.1, "payload"))
            .collect();
        assert_eq!(shown, last(&payloads, 4)[16..], "what the history shows");
    }
    // The same from the log, and from a snapshot.
    for start in ["log", "snapshot"] {
        let bench = Bench::open(&path)?;
        assert_eq!(bench.read(&refs)?, last(&payloads, 4), "from the {start}");
        bench.node.snapshot()?;
    }
    std::fs::remove_dir_all(path)?;
    Ok(())
}

#[test]
fn an_old_named_value_goes_and_its_reference_never_gives_another() -> TestResult {
    let mut bench = Bench::new("old-named")?;
    bench.create(FLOW, 3, &[])?;
    let values = numbered("doc", 10);
    let mut refs = Vec::new();
    for (at, value) in values.iter().enumerate() {
        refs.push(bench.put(FLOW, value)?);
        assert_eq!(bench.read(&refs)?, last(&values[..=at], 3), "put {at}");
    }
    // Dropped, it stays until the events that show it are gone.
    bench.step(FLOW, &[("drop_values", Term::List(vec![text("doc")]))])?;
    assert_eq!(bench.read(&refs)?, last(&values, 2));
    for _ in 0..3 {
        bench.pay(FLOW, "another payload")?;
    }
    assert_eq!(bench.read(&refs)?, last(&values, 0));
    // Nothing is left of the name; its next value is not one of the old ones.
    let next = bench.put(FLOW, "a new doc")?;
    assert!(!refs.contains(&next), "{next:?} named a value before");
    assert_eq!(bench.read(&refs)?, last(&values, 0));
    assert_eq!(bench.read(&[next])?, [text("a new doc")]);
    Ok(())
}

#[test]
fn a_value_another_flow_points_at_stays_until_that_flow_is_gone() -> TestResult {
    let mut bench = Bench::new("old-held")?;
    bench.create(FLOW, 2, &[("payload", text("price list"))])?;
    let payload = bench.payload_ref(FLOW)?;
    let named = bench.put(FLOW, "terms")?;
    let own = [
        ("payload_ref", payload.clone()),
        ("value_refs", map(&[("terms", named.clone())])),
        ("retention_ttl_ms", Term::Int(100_000)),
    ];
    bench.create("reader", 100, &own)?;
    let refs = [payload, named];
    let both = [text("price list"), text("terms")];
    for n in 0..10 {
        bench.pay(FLOW, &format!("payload {n}"))?;
        bench.put(FLOW, &format!("terms {n}"))?;
        assert_eq!(bench.read(&refs)?, both, "change {n}");
    }
    assert_eq!(field(&bench.get("reader")?, "payload"), text("price list"));
    // The Flow that pointed at them ends, and its retention removes it.
    bench.now = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis(),
    )?;
    let cancel = [("id", text("reader")), ("fencing_token", Term::Int(0))];
    bench.run("FLOW.CANCEL", &cancel)?;
    let later = Term::Int(bench.now + 200_000);
    let command = flow::parse(
        "FLOW.RETENTION_CLEANUP",
        &map(&[("limit", Term::Int(10)), ("now_ms", later)]),
    )?;
    let cleaned = call(|reply| bench.node.execute(command, reply))??;
    assert_eq!(field(&cleaned, "flows"), Term::Int(1));
    bench.pay(FLOW, "one more")?;
    assert_eq!(bench.read(&refs)?, [Term::Nil, Term::Nil]);
    Ok(())
}

#[test]
fn a_child_is_started_with_the_value_its_parent_forgets_by_it() -> TestResult {
    let mut bench = Bench::new("old-child")?;
    bench.create(FLOW, 2, &[("payload", text("order 1"))])?;
    let first = bench.payload_ref(FLOW)?;
    // The spawn is the event after which no other names the first payload.
    let child = map(&[
        ("id", text("child")),
        ("type", text("old-values")),
        ("partition_key", text(P)),
        ("payload_ref", first.clone()),
    ]);
    bench.pay(FLOW, "order 2")?;
    let state = field(&bench.get(FLOW)?, "state");
    let spawn = [
        ("id", text(FLOW)),
        ("from_state", state),
        ("fencing_token", Term::Int(0)),
        ("group_id", text("g")),
        ("children", Term::List(vec![child])),
        ("wait", text("none")),
        ("success", text("done")),
        ("failure", text("broken")),
    ];
    bench.run("FLOW.SPAWN_CHILDREN", &spawn)?;
    assert_eq!(field(&bench.get("child")?, "payload"), text("order 1"));
    for n in 0..3 {
        bench.pay(FLOW, &format!("later {n}"))?;
        let read = bench.read(std::slice::from_ref(&first))?;
        assert_eq!(read, [text("order 1")], "change {n}");
    }
    Ok(())
}

#[test]
fn an_old_value_goes_whatever_the_changes_after_it_are() -> TestResult {
    let mut bench = Bench::new("old-signals")?;
    bench.create(FLOW, 2, &[("payload", text("large"))])?;
    let large = bench.payload_ref(FLOW)?;
    bench.pay(FLOW, "small")?;
    assert_eq!(bench.read(std::slice::from_ref(&large))?, [text("large")]);
    // A signal that says nothing more logs no whole Flow, but it is an event.
    bench.run(
        "FLOW.SIGNAL",
        &[("id", text(FLOW)), ("signal", text("tick"))],
    )?;
    assert_eq!(bench.read(&[large])?, [Term::Nil]);
    Ok(())
}

#[test]
fn an_old_value_a_flow_attached_to_itself_stays_while_it_shows_it() -> TestResult {
    let mut bench = Bench::new("old-own")?;
    bench.create(FLOW, 3, &[("payload", text("first draft"))])?;
    let first = bench.payload_ref(FLOW)?;
    let attach = map(&[("draft", first.clone())]);
    bench.step(
        FLOW,
        &[("payload", text("second draft")), ("value_refs", attach)],
    )?;
    for n in 0..10 {
        bench.pay(FLOW, &format!("draft {n}"))?;
        assert_eq!(
            bench.read(std::slice::from_ref(&first))?,
            [text("first draft")],
            "change {n}"
        );
    }
    let shown = [
        ("id", text(FLOW)),
        ("values", Term::List(vec![text("draft")])),
    ];
    let shown = field(&bench.run_get(&shown)?, "values");
    assert_eq!(shown, map(&[("draft", text("first draft"))]));
    // No longer attached, the events that show it so keep it.
    bench.step(FLOW, &[("drop_values", Term::List(vec![text("draft")]))])?;
    for left in [true, false] {
        let reads = bench.read(std::slice::from_ref(&first))?;
        assert_eq!(reads == [text("first draft")], left, "{reads:?}");
        bench.pay(FLOW, "later")?;
        bench.pay(FLOW, "later still")?;
    }
    Ok(())
}

impl Bench {
    /// `FLOW.GET` with `entries`.
    fn run_get(&self, entries: &[(&str, Term)]) -> TestResult<Term> {
        let mut all = vec![("partition_key", text(P))];
        all.extend(entries.iter().cloned());
        let command = flow::parse("FLOW.GET", &map(&all))?;
        Ok(call(|reply| self.node.execute(command, reply))??)
    }

    /// A Flow `id` that has gone through `changes` changes of its payload, its
    /// named value or both.
    fn changed(&mut self, id: &str, changes: usize) -> TestResult {
        self.create(id, 5, &[("payload", text("payload 0"))])?;
        for n in 1..=changes {
            match n % 3 {
                0 => self.pay(id, &format!("payload {n}"))?,
                1 => drop(self.put(id, &format!("doc {n}"))?),
                _ => self.step(
                    id,
                    &[
                        ("payload", text(&format!("payload {n}"))),
                        ("values", map(&[("doc", text(&format!("doc {n}")))])),
                        ("override_values", Term::List(vec![text("doc")])),
                    ],
                )?,
            }
        }
        Ok(())
    }

    /// The payload and the named value of the Flow `id`.
    fn values(&self, id: &str) -> TestResult<[Term; 2]> {
        let all = [
            ("id", text(id)),
            ("full", Term::Bool(true)),
            ("values", Term::Bool(true)),
        ];
        let flow = self.run_get(&all)?;
        let doc = field(&field(&flow, "values"), "doc");
        Ok([field(&flow, "payload"), doc])
    }
}

/// What the Flow of [`Bench::changed`] had after change `n`.
fn after(n: usize) -> [Term; 2] {
    let payload = (0..=n).rev().find(|n| n % 3 != 1).unwrap_or(0);
    let doc = (1..=n).rev().find(|n| n % 3 != 0);
    let doc = doc.map_or(Term::Nil, |n| text(&format!("doc {n}")));
    [text(&format!("payload {payload}")), doc]
}

#[test]
fn a_rewind_to_any_event_there_is_brings_its_values_back() -> TestResult {
    let mut bench = Bench::new("old-rewind")?;
    let changes = 17;
    for back in 0..5 {
        let id = format!("back-{back}");
        bench.changed(&id, changes)?;
        let events = bench.events(&id)?;
        assert_eq!(events.len(), 5);
        let (event, _) = events.get(4 - back).ok_or("no such event")?;
        let to = [("id", text(&id)), ("to_event", event.clone())];
        bench.run("FLOW.REWIND", &to)?;
        assert_eq!(bench.values(&id)?, after(changes - back), "{back} back");
        // The events it came back from are still there, and can be gone to.
        let events = bench.events(&id)?;
        let (newest, _) = events.get(3).ok_or("no event before the rewind")?;
        let to = [("id", text(&id)), ("to_event", newest.clone())];
        bench.run("FLOW.REWIND", &to)?;
        assert_eq!(bench.values(&id)?, after(changes), "{back} back and again");
    }
    Ok(())
}

#[test]
fn a_value_put_after_a_rewind_is_not_named_like_a_later_one() -> TestResult {
    let mut bench = Bench::new("old-rewound-names")?;
    bench.create(FLOW, 4, &[])?;
    let mut refs = Vec::new();
    for n in 0..6 {
        refs.push(bench.put(FLOW, &format!("doc {n}"))?);
    }
    let events = bench.events(FLOW)?;
    let (oldest, _) = events.first().ok_or("no event")?;
    bench.run(
        "FLOW.REWIND",
        &[("id", text(FLOW)), ("to_event", oldest.clone())],
    )?;
    // `doc 2` is the Flow's again; `doc 5` goes with its last event.
    for _ in 0..4 {
        bench.pay(FLOW, "moved on")?;
    }
    let read = bench.read(&refs)?;
    let expected: Vec<Term> = (0..6)
        .map(|n| if n == 2 { text("doc 2") } else { Term::Nil })
        .collect();
    assert_eq!(read, expected);
    let next = bench.put(FLOW, "another")?;
    assert!(!refs.contains(&next), "{next:?} named a value before");
    assert_eq!(bench.read(&refs)?, expected);
    Ok(())
}

/// How many of `refs` read.
fn readable(reads: &[Term]) -> usize {
    reads.iter().filter(|value| **value != Term::Nil).count()
}

#[test]
fn a_flow_with_many_events_or_values_keeps_few_old_values_more_than_it_needs() -> TestResult {
    // It looks for them once in a while then: how many events, how many other
    // values it has, and how many old ones there may be that nothing names.
    for (events, others, more) in [(40, 0, 40), (3, 40, 40)] {
        let mut bench = Bench::new("old-many")?;
        let others: Vec<String> = numbered("other", others);
        let others: Vec<(&str, Term)> = others.iter().map(|name| (&**name, text("x"))).collect();
        bench.create(FLOW, events, &[("values", map(&others))])?;
        let events = usize::try_from(events)?;
        let mut refs = Vec::new();
        let mut most = 0;
        for n in 0..400 {
            refs.push(bench.put(FLOW, &format!("doc {n}"))?);
            let reads = bench.read(&refs)?;
            let needed = refs.len().min(events);
            assert_eq!(readable(&reads[refs.len() - needed..]), needed, "put {n}");
            most = most.max(readable(&reads) - needed);
        }
        assert!(most <= more, "{most} old values nothing names");
        assert!(most > 0, "it looked after every change");
    }
    Ok(())
}

#[test]
fn the_disk_gets_the_room_of_old_values_back() -> TestResult {
    let path = directory("old-on-disk")?;
    let mut bench = Bench::on_disk(&path)?;
    bench.create(FLOW, 3, &[])?;
    // A file of values is full at 64 MiB; these take more than one.
    let payload = |n: usize| format!("payload {n:04} ").repeat(80_000);
    let count = 90;
    let mut refs = Vec::new();
    for n in 0..count {
        bench.pay(FLOW, &payload(n))?;
        refs.push(bench.payload_ref(FLOW)?);
    }
    wait_for_cold(&path, 65 << 20)?;
    let written = cold_bytes(&path)?;
    assert!(written > 64 << 20, "{written} bytes were written");
    // A full file goes with the next snapshot, once nothing in it is needed.
    bench.node.snapshot()?;
    bench.pay(FLOW, "small")?;
    bench.node.snapshot()?;
    let left = cold_bytes(&path)?;
    assert!(left < 40 << 20, "{left} of {written} bytes are left");
    let reads = bench.read(&refs)?;
    assert_eq!(readable(&reads), 2);
    assert!(reads[count - 1] == text(&payload(count - 1)), "the newest");
    drop(bench);
    // And so it is after a restart.
    let bench = Bench::on_disk(&path)?;
    let reads = bench.read(&refs)?;
    assert_eq!(readable(&reads), 2);
    assert!(reads[count - 2] == text(&payload(count - 2)), "after it");
    std::fs::remove_dir_all(path)?;
    Ok(())
}
