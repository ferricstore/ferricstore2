//! No Flow waits beside a claim that can take it, whatever each waiting
//! claim takes and prefers (ADR-013, ADR-050).

use std::collections::BTreeMap;
use std::sync::mpsc::{self, Receiver, Sender};
use std::time::{Duration, Instant};

use wf_application::commands::flow::Term;
use wf_application::commands::queue::{
    Cancellation, ClaimFlows, CreateFlows, NewFlow, QueueService,
};
use wf_node::composition::QueueNode;

use super::prefer::{Rng, ids, map, partitions, policy, preferring};
use super::{TestResult, directory, open};

const ROUNDS: u64 = 200;
/// Far longer than a wake takes, and shorter than any claim waits.
const PATIENCE: Duration = Duration::from_secs(10);

/// The number of a claim and the Flows it took.
type Answer = (usize, Vec<String>);

/// The partition and priority of each Flow no claim has taken.
type Flows = BTreeMap<String, (String, u8)>;

/// The claims of one round that wait, by number.
struct Waiting {
    claims: BTreeMap<usize, ClaimFlows>,
    answers: Receiver<Answer>,
    stop: Cancellation,
}

/// A claim of its own mix of scope, priority and preference.
fn random_claim(rng: &mut Rng, parts: &[String], stop: &Cancellation) -> TestResult<ClaimFlows> {
    let mut names: Vec<&str> = Vec::new();
    for _ in 0..rng.below(3) {
        names.push(rng.pick(parts)?);
    }
    let window = if rng.below(2) == 0 { 1 } else { 60_000 };
    let mut request = preferring(usize::try_from(1 + rng.below(2))?, &names, window);
    if names.is_empty() {
        request.prefer = None;
    }
    match rng.below(5) {
        0 => {
            let listed = vec![rng.pick(parts)?.as_bytes().to_vec()];
            (request.any_partition, request.partitions) = (false, Some(listed));
        }
        1 => request.priority = Some(u8::try_from(rng.below(3))?),
        _ => {}
    }
    (request.block_ms, request.cancellation) = (Some(0), Some(stop.clone()));
    Ok(request)
}

fn start(node: &QueueNode, number: usize, request: ClaimFlows, answers: &Sender<Answer>) {
    let answers = answers.clone();
    node.claim_due_packed(
        request,
        Box::new(move |result| {
            let taken = result.map(|claimed| ids(&claimed)).unwrap_or_default();
            let _delivered = answers.send((number, taken));
        }),
    );
}

/// Makes a few Flows at once, in random partitions and priorities.
fn burst(node: &QueueNode, rng: &mut Rng, parts: &[String], round: u64) -> TestResult<Flows> {
    let mut made = Flows::new();
    for number in 0..=rng.below(4) {
        let (id, partition) = (format!("f{round}-{number}"), rng.pick(parts)?.to_owned());
        let priority = u8::try_from(rng.below(3))?;
        let request = CreateFlows {
            flow_type: b"jobs".to_vec(),
            state: b"queued".to_vec(),
            run_at_ms: None,
            priority,
            flows: vec![NewFlow {
                id: id.clone().into_bytes(),
                partition: Some(partition.clone().into_bytes()),
                payload: None,
            }],
        };
        node.create(request, Box::new(|_| {}));
        made.insert(id, (partition, priority));
    }
    Ok(made)
}

/// Whether `request` may take a Flow of `partition` and `priority`.
fn takes(request: &ClaimFlows, (partition, priority): &(String, u8)) -> bool {
    let listed = request.partitions.as_ref();
    listed.is_none_or(|names| names.iter().any(|name| name == partition.as_bytes()))
        && request.priority.is_none_or(|only| only == *priority)
}

impl Waiting {
    /// A Flow left beside a claim that waits and can take it.
    fn beside<'a>(&self, flows: &'a Flows) -> Option<(&'a String, usize)> {
        let taker = |flow| self.claims.iter().find(|(_, request)| takes(request, flow));
        flows
            .iter()
            .find_map(|(id, flow)| Some((id, *taker(flow)?.0)))
    }

    /// Hears answers until `done`.
    fn hear(
        &mut self,
        flows: &mut Flows,
        done: impl Fn(&Self, &Flows) -> bool,
    ) -> Result<(), String> {
        let until = Instant::now() + PATIENCE;
        while !done(self, flows) {
            let rest = until.saturating_duration_since(Instant::now());
            let (number, taken) = self
                .answers
                .recv_timeout(rest)
                .map_err(|_| format!("{:?} of {flows:?} wait", self.beside(flows)))?;
            self.claims.remove(&number);
            flows.retain(|id, _| !taken.contains(id));
        }
        Ok(())
    }
}

/// Claims wait, Flows arrive, and each claim answers once: nothing that comes
/// later covers up a lost wake.
fn round(node: &QueueNode, rng: &mut Rng, parts: &[String], number: u64) -> TestResult {
    let (sender, answers) = mpsc::channel();
    let stop = Cancellation::new();
    let mut waiting = Waiting {
        claims: BTreeMap::new(),
        answers,
        stop,
    };
    for claim in 0..usize::try_from(2 + rng.below(5))? {
        let request = random_claim(rng, parts, &waiting.stop)?;
        waiting.claims.insert(claim, request.clone());
        start(node, claim, request, &sender);
    }
    std::thread::sleep(Duration::from_millis(3));
    let mut flows = burst(node, rng, parts, number)?;
    waiting.hear(&mut flows, |waiting, flows| waiting.beside(flows).is_none())?;
    waiting.stop.cancel();
    waiting.hear(&mut flows, |waiting, _| waiting.claims.is_empty())?;
    // What nobody could take is not left for the next round.
    let mut rest = preferring(100, &[], 1);
    (rest.prefer, rest.block_ms) = (None, Some(0));
    while !flows.is_empty() {
        waiting.claims.insert(0, rest.clone());
        start(node, 0, rest.clone(), &sender);
        waiting.hear(&mut flows, |waiting, _| waiting.claims.is_empty())?;
    }
    Ok(())
}

fn no_flow_waits((seed, shards, governed): (u64, u16, bool)) -> TestResult {
    let node = open(&directory("prefer-soak")?, shards)?;
    if governed {
        let running = map("running", map("limit", Term::Int(1_000_000)));
        policy(&node, map("governance", map("limits", running)))?;
    }
    let mut rng = Rng(seed);
    let parts = partitions(5);
    for number in 0..ROUNDS {
        round(&node, &mut rng, &parts, number).map_err(|error| {
            format!("seed {seed}, {shards} shards, governed {governed}, round {number}: {error}")
        })?;
    }
    Ok(())
}

#[test]
fn no_flow_waits_beside_a_claim_that_can_take_it() -> TestResult {
    let cases = [(1, 1, false), (2, 4, false), (3, 1, true), (4, 4, true)];
    let running = cases.map(|case| {
        std::thread::spawn(move || no_flow_waits(case).map_err(|error| error.to_string()))
    });
    for case in running {
        case.join().map_err(|_| "a case failed")??;
    }
    Ok(())
}
