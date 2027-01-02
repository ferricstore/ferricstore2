//! No Flow waits beside a claim that can take it, whatever each waiting
//! claim takes and prefers (ADR-013, ADR-050, ADR-066).

use std::collections::BTreeMap;
use std::sync::mpsc::{self, Receiver, Sender};
use std::time::{Duration, Instant};

use wf_application::commands::flow::{self, FlowService, Term};
use wf_application::commands::queue::{
    Cancellation, ClaimFlows, ClaimedFlow, CreateFlows, NewFlow, PackedClaimedFlows, QueueService,
};
use wf_node::composition::QueueNode;

use super::prefer::{Rng, STATES, map, partitions, policy, preferring, wall_ms};
use super::{TestResult, call, complete, completion, directory, open};

const ROUNDS: u64 = 50;
/// How many times each case runs, side by side: a round is mostly waiting.
const SEEDS: u64 = 4;
/// Far longer than a wake takes, also on a machine whose disk is busy, and
/// shorter than any claim waits.
const PATIENCE: Duration = Duration::from_secs(60);

/// A lease that does not end while the test runs.
const HELD: u64 = 3_600_000;

/// How many Flows may run at once; claims are not governed with none.
type Limit = Option<i64>;

/// What the claims of a case have in common.
#[derive(Clone, Copy, Debug)]
struct Kind {
    limit: Limit,
    /// Whether they may all take the same Flows, whatever they prefer.
    alike: bool,
}

/// The number of a claim and the Flows it took.
type Answer = (usize, Vec<ClaimedFlow>);

/// A Flow no claim of the round has taken.
#[derive(Debug)]
struct Left {
    partition: String,
    state: String,
    priority: u8,
    /// Whether a worker was lost with it: it waits for its lease to end.
    lost: bool,
}

type Flows = BTreeMap<String, Left>;

/// The claims of one round that wait, by number.
struct Waiting<'a> {
    node: &'a QueueNode,
    /// Whether each Flow is completed once taken, to free its place.
    completes: bool,
    claims: BTreeMap<usize, (ClaimFlows, Cancellation)>,
    /// The last claim heard of each Flow: a lost one is claimed again, and that
    /// answer may come first.
    fences: BTreeMap<Vec<u8>, u64>,
    sender: Sender<Answer>,
    answers: Receiver<Answer>,
}

/// A state of a Flow. Only the first has a running limit, so all are of that
/// one when there is a `limit`.
fn state(rng: &mut Rng, limit: Limit) -> TestResult<&'static str> {
    let of = if limit.is_some() { 1 } else { STATES.len() };
    let at = usize::try_from(rng.below(u64::try_from(of)?))?;
    Ok(STATES.get(at).copied().ok_or("no state")?)
}

/// A claim of its own mix of preference, scope, priority and lost work; only
/// its preference is its own when they are `alike`.
fn random_claim(rng: &mut Rng, parts: &[String], kind: Kind) -> TestResult<ClaimFlows> {
    let Kind { limit, alike } = kind;
    let mut names: Vec<&str> = Vec::new();
    for _ in 0..rng.below(3) {
        names.push(rng.pick(parts)?);
    }
    let window = if rng.below(2) == 0 { 1 } else { 60_000 };
    // A claim of one Flow waits for a place; others are refused without one.
    let most = if limit.is_some_and(|limit| limit < 10) {
        1
    } else {
        2
    };
    let mut request = preferring(usize::try_from(1 + rng.below(most))?, &names, window);
    if limit.is_none() {
        request.states = Vec::new();
    }
    request.lease_ms = HELD;
    let mut states: Vec<Vec<u8>> = Vec::new();
    for _ in 0..rng.below(3) {
        states.push(state(rng, limit)?.as_bytes().to_vec());
    }
    match request.prefer.as_mut() {
        Some(prefer) if !(names.is_empty() && states.is_empty()) => prefer.states = states,
        _ => request.prefer = None,
    }
    if limit.is_none() && rng.below(4) == 0 {
        // Its worker is lost with what it takes.
        request.lease_ms = 5 + rng.below(4) * 5;
    }
    if alike {
        request.reclaim = Some(0);
        return Ok(request);
    }
    match rng.below(7) {
        0 => {
            let listed = vec![rng.pick(parts)?.as_bytes().to_vec()];
            (request.any_partition, request.partitions) = (false, Some(listed));
        }
        1 => request.priority = Some(u8::try_from(rng.below(3))?),
        2 if limit.is_none() => request.states = vec![b"running".to_vec()],
        3 => request.states = vec![state(rng, limit)?.as_bytes().to_vec()],
        _ => {}
    }
    request.reclaim = [None, Some(0), Some(100)][usize::try_from(rng.below(3))?];
    Ok(request)
}

/// A Flow in a random partition and priority, due now or in a moment after
/// `now`, and the request that makes it.
fn random_flow(
    rng: &mut Rng,
    parts: &[String],
    (id, limit): (&str, Limit),
    now: Option<u64>,
) -> TestResult<(CreateFlows, Left)> {
    let left = Left {
        partition: rng.pick(parts)?.to_owned(),
        state: state(rng, limit)?.to_owned(),
        priority: u8::try_from(rng.below(3))?,
        lost: false,
    };
    let request = CreateFlows {
        flow_type: b"jobs".to_vec(),
        state: left.state.clone().into_bytes(),
        run_at_ms: now.map(|now| now + 5 + rng.below(4) * 5),
        priority: left.priority,
        flows: vec![NewFlow {
            id: id.as_bytes().to_vec(),
            partition: Some(left.partition.clone().into_bytes()),
            payload: None,
        }],
    };
    Ok((request, left))
}

/// Whether `request` may take `flow`.
fn takes(request: &ClaimFlows, flow: &Left) -> bool {
    let listed = request.partitions.as_ref();
    let kind = if flow.lost {
        request.reclaim.is_some() || request.running_only()
    } else {
        request.states.is_empty()
            || (request.states.iter()).any(|name| name == flow.state.as_bytes())
    };
    kind && listed.is_none_or(|names| names.iter().any(|name| name == flow.partition.as_bytes()))
        && request.priority.is_none_or(|only| only == flow.priority)
}

impl Waiting<'_> {
    fn start(&mut self, number: usize, mut request: ClaimFlows) {
        let stop = Cancellation::new();
        (request.block_ms, request.cancellation) = (Some(0), Some(stop.clone()));
        self.claims.insert(number, (request.clone(), stop));
        let answers = self.sender.clone();
        self.node.claim_due_packed(
            request,
            Box::new(move |result| {
                let taken = result.map(PackedClaimedFlows::into_unpacked);
                let _delivered = answers.send((number, taken.unwrap_or_default()));
            }),
        );
    }

    /// A Flow left beside a claim that waits and can take it.
    fn beside<'a>(&self, flows: &'a Flows) -> Option<(&'a String, &ClaimFlows)> {
        let taker = |flow| {
            let mut waiting = self.claims.values();
            waiting.find(|(request, stop)| !stop.is_cancelled() && takes(request, flow))
        };
        flows
            .iter()
            .find_map(|(id, flow)| Some((id, &taker(flow)?.0)))
    }

    /// A claim took `job` out of `flows`; it is back when its worker is `lost`.
    fn took(&mut self, flows: &mut Flows, job: &ClaimedFlow, lost: bool) {
        let heard = self.fences.entry(job.id.clone()).or_default();
        if job.fence <= *heard {
            return;
        }
        *heard = job.fence;
        let id = String::from_utf8_lossy(&job.id).into_owned();
        flows.remove(&id);
        if lost {
            let left = Left {
                partition: String::from_utf8_lossy(&job.partition).into_owned(),
                state: String::from_utf8_lossy(&job.run_state).into_owned(),
                priority: job.priority,
                lost,
            };
            flows.insert(id, left);
        }
    }

    /// What there is to tell of a round that no answer ends: a Flow left
    /// beside a claim, and how the node has each Flow left now.
    fn stuck(&self, flows: &Flows) -> String {
        let has = flows.iter().map(|(id, left)| {
            let named = [("id", id), ("partition_key", &left.partition)];
            let named = named.map(|(key, value)| (key.into(), Term::text(value)));
            let got = flow::parse("FLOW.GET", &Term::Map(named.into()))
                .map(|get| call(|reply| self.node.execute(get, reply)));
            format!("{got:?}")
        });
        let has: Vec<String> = has.collect();
        format!("{:?} of {flows:?}, which are {has:?}", self.beside(flows))
    }

    /// Hears answers until `done`.
    fn hear(&mut self, flows: &mut Flows, done: impl Fn(&Self, &Flows) -> bool) -> TestResult {
        let until = Instant::now() + PATIENCE;
        while !done(self, flows) {
            let rest = until.saturating_duration_since(Instant::now());
            let (number, taken) = self
                .answers
                .recv_timeout(rest)
                .map_err(|_| self.stuck(flows))?;
            let claim = self.claims.remove(&number);
            let lost = claim.is_some_and(|(request, _)| request.lease_ms < HELD);
            for job in &taken {
                self.took(flows, job, lost);
            }
            if self.completes && !taken.is_empty() {
                complete(self.node, taken.iter().map(completion).collect())?;
            }
        }
        Ok(())
    }
}

/// Flows whose worker is lost: their leases end in a moment.
fn lost(
    node: &QueueNode,
    rng: &mut Rng,
    parts: &[String],
    round: u64,
) -> TestResult<Vec<(String, Left)>> {
    let mut lost = Vec::new();
    for number in 0..rng.below(3) {
        let id = format!("l{round}-{number}");
        let (request, left) = random_flow(rng, parts, (&id, None), None)?;
        call(|reply| node.create(request, reply))??;
        let mut worker = preferring(1, &[], 1);
        (worker.prefer, worker.lease_ms) = (None, 5 + rng.below(4) * 5);
        worker.states = Vec::new();
        let taken = call(|reply| node.claim(worker, reply))??;
        assert_eq!(taken.len(), 1, "{id}");
        lost.push((id, Left { lost: true, ..left }));
    }
    Ok(lost)
}

/// Claims wait, Flows arrive, and each claim answers once: nothing that comes
/// later covers up a lost wake.
fn round(
    waiting: &mut Waiting<'_>,
    rng: &mut Rng,
    parts: &[String],
    (number, kind): (u64, Kind),
) -> TestResult {
    let node = waiting.node;
    let mut flows = Flows::new();
    if kind.limit.is_none() && rng.below(2) == 0 {
        flows.extend(lost(node, rng, parts, number)?);
    }
    let claims = usize::try_from(2 + rng.below(5))?;
    for claim in 0..claims {
        waiting.start(claim, random_claim(rng, parts, kind)?);
    }
    std::thread::sleep(Duration::from_millis(3));
    for flow in 0..=rng.below(4) {
        let later = (rng.below(3) == 0).then(wall_ms).transpose()?;
        let id = format!("f{number}-{flow}");
        let (request, left) = random_flow(rng, parts, (&id, kind.limit), later)?;
        let made = id.clone();
        node.create(
            request,
            Box::new(move |outcome| {
                if !matches!(&outcome, Ok(each) if each.iter().all(Result::is_ok)) {
                    println!("{made} was not created: {outcome:?}");
                }
            }),
        );
        flows.insert(id, left);
    }
    // A worker goes away as its work arrives, or once it was woken for it.
    let gone = usize::try_from(rng.below(10))?;
    std::thread::sleep(Duration::from_millis(rng.below(4) * 2));
    if let Some((_, stop)) = waiting.claims.get(&gone) {
        stop.cancel();
    }
    waiting.hear(&mut flows, |waiting, flows| waiting.beside(flows).is_none())?;
    for (_, stop) in waiting.claims.values() {
        stop.cancel();
    }
    waiting.hear(&mut flows, |waiting, _| waiting.claims.is_empty())?;
    // What nobody could take is not left for the next round.
    while !flows.is_empty() {
        let mut rest = preferring(if kind.limit.is_some() { 1 } else { 100 }, &[], 1);
        (rest.prefer, rest.reclaim, rest.lease_ms) = (None, Some(0), HELD);
        if kind.limit.is_none() {
            rest.states = Vec::new();
        }
        waiting.start(0, rest);
        waiting.hear(&mut flows, |waiting, _| waiting.claims.is_empty())?;
    }
    Ok(())
}

fn no_flow_waits((seed, shards, kind): (u64, u16, Kind)) -> TestResult {
    let node = open(&directory("prefer-soak")?, shards)?;
    if let Some(limit) = kind.limit {
        let running = map("running", map("limit", Term::Int(limit)));
        policy(&node, map("governance", map("limits", running)))?;
    }
    let mut rng = Rng(seed);
    let parts = partitions(5);
    let (sender, answers) = mpsc::channel();
    let mut waiting = Waiting {
        node: &node,
        completes: kind.limit.is_some(),
        claims: BTreeMap::new(),
        fences: BTreeMap::new(),
        sender,
        answers,
    };
    for number in 0..ROUNDS {
        round(&mut waiting, &mut rng, &parts, (number, kind)).map_err(|error| {
            format!("seed {seed}, {shards} shards, {kind:?}, round {number}: {error}")
        })?;
    }
    Ok(())
}

#[test]
fn no_flow_waits_beside_a_claim_that_can_take_it() {
    let limits = [None, Some(1_000_000), Some(2)];
    let kinds = limits
        .into_iter()
        .flat_map(|limit| [false, true].map(|alike| Kind { limit, alike }));
    let cases = kinds
        .flat_map(|kind| [(1, kind), (4, kind)])
        .flat_map(|case| (0..SEEDS).map(move |_| case));
    let cases = (0..).zip(cases);
    let running: Vec<_> = cases
        .map(|(seed, (shards, kind))| {
            std::thread::spawn(move || {
                no_flow_waits((seed, shards, kind)).map_err(|error| error.to_string())
            })
        })
        .collect();
    let failed: Vec<String> = (running.into_iter())
        .filter_map(|case| match case.join() {
            Ok(outcome) => outcome.err(),
            Err(_) => Some("a case panicked".to_owned()),
        })
        .collect();
    assert_eq!(failed, Vec::<String>::new());
}
