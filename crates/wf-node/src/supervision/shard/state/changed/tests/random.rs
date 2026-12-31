//! Whatever clients do to a Flow, a member that has only the log has the Flow
//! its leader has, whole after-images or what changed.

use std::collections::{BTreeMap, BTreeSet};

use wf_application::commands::flow::Term;
use wf_consensus::group::{LISTS, OLDEST};

use super::pair::{Pair, TestResult, bin};

type Fields = Vec<(&'static str, Term)>;

/// The Flow whose values others attach.
const OWNER: &[u8] = b"o";
/// The type of the Flows that change.
const TYPE: &[u8] = b"jobs";
const STATES: [&[u8]; 3] = [b"a", b"b", b"c"];

/// What has to be done a few times for a run to count.
const COMMANDS: [&str; 16] = [
    "FLOW.SIGNAL",
    "FLOW.TRANSITION",
    "FLOW.STEP_CONTINUE",
    "FLOW.RETRY",
    "FLOW.EXTEND_LEASE",
    "FLOW.RELEASE",
    "FLOW.COMPLETE",
    "FLOW.FAIL",
    "FLOW.CANCEL",
    "FLOW.EFFECT.RESERVE",
    "FLOW.EFFECT.CONFIRM",
    "FLOW.EFFECT.FAIL",
    "FLOW.EFFECT.COMPENSATE",
    "FLOW.SPAWN_CHILDREN",
    "FLOW.REWIND",
    "FLOW.CREATE",
];

/// A small generator, so that a failure comes back with its seed.
struct Dice(u64);

impl Dice {
    const fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15))
    }

    fn roll(&mut self, sides: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % sides
    }
}

#[cfg(test)]
mod commands;
#[cfg(test)]
mod kept;

struct Run {
    pair: Pair,
    /// How many events each Flow keeps, when it is told.
    events: Option<u64>,
    /// How often a Flow was seen to keep just what it needs, and how often more.
    exact: usize,
    more: usize,
    level: u16,
    /// The references that read nothing when they were last given.
    absent: BTreeSet<Vec<u8>>,
    dice: Dice,
    /// The Flow that changes, and how many did before it.
    flow: Vec<u8>,
    flows: usize,
    /// The children that run, and how many there ever were.
    children: Vec<(Vec<u8>, Fields)>,
    spawned: usize,
    bytes: usize,
    refused: usize,
    /// How often each command was done.
    done: Done,
}

fn named(prefix: &str, n: u64) -> Vec<u8> {
    format!("{prefix}{n}").into_bytes()
}

impl Run {
    fn new(level: u16, seed: u64, events: Option<u64>) -> TestResult<Self> {
        let mut pair = Pair::grouped(level)?;
        let fields = vec![("type", bin(b"owner"))];
        pair.run_on(Some(OWNER), "FLOW.CREATE", fields)?;
        pair.index_attributes(TYPE, &[b"team", b"n1", b"n2"])?;
        let mut run = Self {
            pair,
            events,
            exact: 0,
            more: 0,
            absent: BTreeSet::new(),
            level,
            dice: Dice::new(seed),
            flow: Vec::new(),
            flows: 0,
            children: Vec::new(),
            spawned: 0,
            bytes: 0,
            refused: 0,
            done: Done::new(),
        };
        run.begin()?;
        Ok(run)
    }

    /// Another Flow takes the place of the one that changed until now.
    fn begin(&mut self) -> TestResult {
        self.flow = named("f", u64::try_from(self.flows)?);
        self.flows += 1;
        let payload = Term::Bin(self.bytes(5_000));
        let mut fields = vec![
            ("type", bin(TYPE)),
            ("state", bin(b"a")),
            ("payload", payload),
        ];
        // One without takes the shorter ways, until it gets some.
        if self.dice.roll(3) != 0 {
            let labels = Term::Map(vec![(b"team".to_vec(), bin(b"blue"))]);
            fields.push(("attributes", labels));
        }
        let events = self
            .events
            .map(|events| ("history_max_events", Term::int(events)));
        fields.extend(events);
        self.send("FLOW.CREATE", fields)
    }

    fn leased(&self) -> bool {
        let entry = self.pair.entry(&self.flow);
        entry.is_some_and(|entry| entry.record.lease().is_some())
    }

    /// The Flow's worker takes it when it is free.
    fn claim(&mut self) -> TestResult {
        if !self.leased() {
            self.pair.take_from(&STATES, TYPE, 1)?;
        }
        Ok(())
    }

    fn bytes(&mut self, most: u64) -> Vec<u8> {
        let length = usize::try_from(self.dice.roll(most)).unwrap_or(0);
        let byte = u8::try_from(self.dice.roll(256)).unwrap_or(0);
        vec![byte; length]
    }

    fn state(&mut self) -> Vec<u8> {
        let at = usize::try_from(self.dice.roll(3)).unwrap_or(0);
        STATES.get(at).copied().unwrap_or(b"a").to_vec()
    }

    /// Up to `most` pairs of a name and what `value` makes.
    fn map(&mut self, most: u64, value: impl Fn(&mut Self, &[u8]) -> Term) -> Term {
        let count = self.dice.roll(most) + 1;
        let mut entries: Vec<(Vec<u8>, Term)> = Vec::new();
        for _ in 0..count {
            let name = named("n", self.dice.roll(60));
            if entries.iter().all(|(known, _)| *known != name) {
                let value = value(self, &name);
                entries.push((name, value));
            }
        }
        Term::Map(entries)
    }

    /// The lease of the Flow, or one it does not have.
    fn lease(&self) -> Fields {
        let entry = self.pair.entry(&self.flow);
        let token = entry.and_then(|entry| entry.record.lease());
        let token = token.map_or(b"none".as_slice(), |lease| lease.token.as_bytes());
        let fence = entry.map_or(0, |entry| entry.record.fence().get());
        vec![
            ("lease_token", bin(token)),
            ("fencing_token", Term::int(fence)),
        ]
    }

    /// Runs one command on the Flow.
    fn send(&mut self, name: &'static str, fields: Fields) -> TestResult {
        let id = self.flow.clone();
        self.send_to(&id, name, fields)
    }

    /// Runs one command on the Flow `id`; a refusal is an answer like others.
    fn send_to(&mut self, id: &[u8], name: &'static str, fields: Fields) -> TestResult {
        let (bytes, refused) = self.pair.attempt(Some(id), name, fields)?;
        self.bytes += bytes;
        match refused {
            Some(_) => self.refused += 1,
            None => *self.done.entry(name).or_default() += 1,
        }
        Ok(())
    }

    fn finished(&self) -> bool {
        let state = self
            .pair
            .entry(&self.flow)
            .map(|entry| entry.record.state());
        state.is_none_or(|state| matches!(state, b"completed" | b"failed" | b"cancelled"))
    }

    fn put(&mut self) -> TestResult {
        let owner = if self.dice.roll(3) == 0 {
            OWNER.to_vec()
        } else {
            self.flow.clone()
        };
        let fields = vec![
            ("value", Term::Bin(self.bytes(3_000))),
            ("name", Term::Bin(named("n", self.dice.roll(60)))),
            ("override", Term::Bool(true)),
            ("owner_flow_id", Term::Bin(owner)),
        ];
        let (bytes, _) = self.pair.attempt(None, "FLOW.VALUE.PUT", fields)?;
        self.bytes += bytes;
        Ok(())
    }

    fn step(&mut self) -> TestResult {
        if self.finished() {
            return self.rewind();
        }
        if self.dice.roll(8) != 0 {
            self.claim()?;
        }
        if self.dice.roll(60) == 0 {
            return self.spawn();
        }
        match self.dice.roll(24) {
            0..=6 => self.signal(),
            7..=11 => self.work(),
            12..=18 => self.effect(),
            19..=22 => self.end_child(),
            _ => self.put(),
        }
    }

    fn all(mut self, steps: usize) -> TestResult<Self> {
        for step in 0..steps {
            let context = |why| format!("step {step}: {why}");
            self.step().map_err(context)?;
            if step % 15 == 0 {
                self.keeps_what_it_needs().map_err(context)?;
                self.pair.same().map_err(context)?;
            }
            if self.dice.roll(400) == 0 {
                self.pair.rejoin().map_err(context)?;
            }
        }
        self.pair.same()?;
        Ok(self)
    }
}

/// How often each command was done.
type Done = BTreeMap<&'static str, usize>;

/// Runs the same commands at both levels; the bytes each logged.
fn both(seed: u64, done: &mut Done) -> TestResult<[usize; 2]> {
    let mut bytes = [0; 2];
    for (level, bytes) in [OLDEST, LISTS].into_iter().zip(&mut bytes) {
        let run = Run::new(level, seed, None)?.all(1_500);
        let run = run.map_err(|why| format!("seed {seed}, level {level}, {why}"))?;
        *bytes = run.bytes;
        for (name, times) in run.done {
            *done.entry(name).or_default() += times;
        }
    }
    Ok(bytes)
}

#[test]
fn a_member_has_the_flow_its_leader_has_whatever_clients_do() -> TestResult {
    let mut done = Done::new();
    for seed in 1..5 {
        let [whole, changed] = both(seed, &mut done)?;
        assert!(
            changed < whole / 3,
            "{changed} bytes of changes, {whole} of whole Flows"
        );
    }
    // A command the leader mostly refuses tells nothing.
    for name in COMMANDS {
        let times = done.get(name).copied().unwrap_or(0);
        assert!(times >= 10, "{name} was done {times} times: {done:?}");
    }
    Ok(())
}
