//! A claim that prefers partitions and states takes, over every shard, what one
//! queue of all Flows would give it (ADR-050, ADR-066).

use std::cmp::Reverse;
use std::collections::BTreeSet;
use std::sync::mpsc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use wf_application::commands::flow::{self, FlowService, Term};
use wf_application::commands::queue::{
    ClaimFlows, CreateFlows, NewFlow, PackedClaimedFlows, PackedClaimedItem, PackedCompleteFlows,
    Partition, Preference, QueueService,
};
use wf_node::composition::QueueNode;

use super::complete_claim::{pack_completions, run_complete_and_claim};
use super::{TestResult, call, claim_request, directory, open};

const AUTO: &str = "__flow_auto__:";
pub(super) const STATES: [&str; 3] = ["queued", "render", "letter"];

/// A Flow the test made and no claim has taken yet.
struct Waiting {
    id: String,
    partition: String,
    state: &'static str,
    priority: u8,
    due: u64,
}

pub(super) fn wall_ms() -> TestResult<u64> {
    Ok(u64::try_from(
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis(),
    )?)
}

/// Creates `flows` all at once, as each waits for the disk.
fn make(node: &QueueNode, flows: &[Waiting]) -> TestResult {
    let (sender, made) = mpsc::channel();
    for flow in flows {
        let request = CreateFlows {
            flow_type: b"jobs".to_vec(),
            state: flow.state.as_bytes().to_vec(),
            run_at_ms: Some(flow.due),
            priority: flow.priority,
            flows: vec![NewFlow {
                id: flow.id.as_bytes().to_vec(),
                partition: Some(flow.partition.as_bytes().to_vec()),
                payload: None,
            }],
        };
        let sender = sender.clone();
        let reply = move |result| {
            let _delivered = sender.send(result);
        };
        node.create(request, Box::new(reply));
    }
    for _ in flows {
        let made = made.recv_timeout(Duration::from_secs(20))??;
        if !made.iter().all(Result::is_ok) {
            return Err(format!("{made:?}").into());
        }
    }
    Ok(())
}

/// A claim of every partition that prefers `names`.
pub(super) fn preferring(limit: usize, names: &[&str], window_ms: u64) -> ClaimFlows {
    let prefer = Preference {
        partitions: names
            .iter()
            .map(|name| Partition::parse(name.as_bytes()))
            .collect(),
        states: Vec::new(),
        window_ms,
        from_ms: None,
    };
    ClaimFlows {
        any_partition: true,
        prefer: Some(Box::new(prefer)),
        ..claim_request(limit)
    }
}

pub(super) fn ids(claimed: &PackedClaimedFlows) -> Vec<String> {
    let id = |item: &PackedClaimedItem| {
        String::from_utf8_lossy(item.id.slice(&claimed.data)).into_owned()
    };
    claimed.items.iter().map(id).collect()
}

/// What sorting all of `waiting` gives `request`.
fn expected(waiting: &[Waiting], request: &ClaimFlows) -> BTreeSet<String> {
    let prefer = request.prefer.as_deref();
    assert!(request.states.is_empty(), "{request:?}");
    let allowed = |flow: &&Waiting| match &request.partitions {
        Some(listed) => listed.iter().any(|name| name == flow.partition.as_bytes()),
        None => request.any_partition || flow.partition.starts_with(AUTO),
    };
    let mut found: Vec<&Waiting> = waiting.iter().filter(allowed).collect();
    let oldest = |priority| {
        let same = found.iter().filter(|flow| flow.priority == priority);
        same.map(|flow| flow.due).min().unwrap_or(0)
    };
    let key = |flow: &Waiting| {
        let window = prefer.map_or(u64::MAX, |prefer| prefer.window_ms);
        let rank = prefer.map(|prefer| {
            let mut named = prefer.partitions.iter();
            let partition = named.position(|name| name.name() == flow.partition.as_bytes());
            let mut named = prefer.states.iter();
            let state = named.position(|name| name == flow.state.as_bytes());
            [partition, state].map(|place| place.unwrap_or(usize::MAX))
        });
        (
            Reverse(flow.priority),
            (flow.due - oldest(flow.priority)) / window,
            rank,
            flow.due,
        )
    };
    let keys: Vec<_> = found.iter().map(|flow| key(flow)).collect();
    let mut ordered: Vec<_> = keys.into_iter().zip(found.drain(..)).collect();
    ordered.sort_by_key(|(key, _)| *key);
    let first = ordered.into_iter().take(request.limit);
    first.map(|(_, flow)| flow.id.clone()).collect()
}

/// `SplitMix64`: the run replays from its seed.
pub(super) struct Rng(pub(super) u64);

impl Rng {
    pub(super) fn below(&mut self, bound: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        mixed ^= mixed >> 31;
        mixed % bound
    }

    pub(super) fn pick<'a>(&mut self, from: &'a [String]) -> TestResult<&'a str> {
        let at = usize::try_from(self.below(u64::try_from(from.len())?))?;
        Ok(from.get(at).ok_or("nothing to pick")?)
    }
}

/// `count` partitions, some of them auto buckets: enough for every shard.
pub(super) fn partitions(count: usize) -> Vec<String> {
    (0..count)
        .map(|number| match number % 4 {
            0 => format!("{AUTO}{number}"),
            _ => format!("model-{number}"),
        })
        .collect()
}

fn random_claim(rng: &mut Rng, parts: &[String]) -> TestResult<ClaimFlows> {
    let mut names = Vec::new();
    for _ in 0..rng.below(4) {
        let name = rng.pick(parts)?;
        if !names.contains(&name) {
            names.push(name);
        }
    }
    let window = [1, 300, 2_500, 60_000][usize::try_from(rng.below(4))?];
    let mut request = preferring(usize::try_from(1 + rng.below(14))?, &names, window);
    request.states = Vec::new();
    let states: &[&str] = [
        &[][..],
        &["letter"],
        &["render", "queued"],
        &["none has it", "queued", "letter"],
    ][usize::try_from(rng.below(4))?];
    if let Some(prefer) = request.prefer.as_mut() {
        prefer.states = states.iter().map(|name| name.as_bytes().to_vec()).collect();
    }
    match rng.below(5) {
        0 => request.any_partition = false,
        1 => {
            let listed = parts.iter().step_by(3);
            request.partitions = Some(listed.map(|name| name.clone().into_bytes()).collect());
        }
        _ => {}
    }
    Ok(request)
}

/// Completes everything in `done`.
fn completions(done: &PackedClaimedFlows) -> TestResult<PackedCompleteFlows> {
    let item = |item: &PackedClaimedItem| {
        (
            item.id.slice(&done.data),
            Some(done.item_partition(item)),
            item.lease_token.slice(&done.data),
            item.fence,
        )
    };
    let items: Vec<_> = done.items.iter().map(item).collect();
    pack_completions(None, &items)
}

fn takes_what_one_queue_would_give((seed, shards): (u64, u16)) -> TestResult {
    let parts = partitions(12);
    let node = open(&directory("prefer-model")?, shards)?;
    let mut rng = Rng(seed);
    let mut waiting: Vec<Waiting> = Vec::new();
    // Due times are distinct, so the order is too.
    let base = wall_ms()? - 60_000;
    for number in 0..400_u64 {
        waiting.push(Waiting {
            id: format!("f{number}"),
            partition: rng.pick(&parts)?.to_owned(),
            state: STATES[usize::try_from(rng.below(3))?],
            priority: u8::try_from(rng.below(3) * rng.below(2))?,
            due: base + (number * 7_919) % 50_000,
        });
    }
    make(&node, &waiting)?;
    let mut done = PackedClaimedFlows::new();
    while !waiting.is_empty() {
        let mut request = random_claim(&mut rng, &parts)?;
        if waiting.len() < 100 {
            (request.any_partition, request.partitions) = (true, None);
        }
        let wanted = expected(&waiting, &request);
        let asked = format!("seed {seed}, {} left: {request:?}", waiting.len());
        let claimed = match rng.below(3) {
            // The reply of completing what an earlier claim took.
            0 if !done.items.is_empty() => {
                run_complete_and_claim(&node, completions(&done)?, request)?.claimed?
            }
            1 => {
                let flows = call(|reply| node.claim(request, reply))??;
                PackedClaimedFlows::from_unpacked(&flows)
            }
            _ => call(|reply| node.claim_due_packed(request, reply))??,
        };
        let got: BTreeSet<String> = ids(&claimed).into_iter().collect();
        if got != wanted {
            return Err(format!("{asked}: got {got:?}, not {wanted:?}").into());
        }
        waiting.retain(|flow| !got.contains(&flow.id));
        done = claimed;
    }
    Ok(())
}

#[test]
fn claims_over_shards_take_what_one_queue_would_give() {
    let running = [(1, 4), (2, 3), (3, 8), (4, 1)].map(|case| {
        std::thread::spawn(move || {
            takes_what_one_queue_would_give(case).map_err(|error| error.to_string())
        })
    });
    for case in running {
        assert_eq!(case.join().ok(), Some(Ok(())));
    }
}

pub(super) fn policy(node: &QueueNode, queued: Term) -> TestResult {
    let states = Term::Map(vec![(b"queued".to_vec(), queued)]);
    let policy = Term::Map(vec![
        (b"type".to_vec(), Term::text("jobs")),
        (b"states".to_vec(), states),
    ]);
    let command = flow::parse("FLOW.POLICY.SET", &policy)?;
    call(|reply| node.execute(command, reply))??;
    Ok(())
}

pub(super) fn map(key: &str, value: Term) -> Term {
    Term::Map(vec![(key.as_bytes().to_vec(), value)])
}

/// Makes Flows `(id, partition)`, each due after the one before.
fn queued(node: &QueueNode, flows: &[(&str, &str)]) -> TestResult {
    let base = wall_ms()? - 10_000;
    for ((id, partition), number) in flows.iter().zip(0_u64..) {
        let flow = Waiting {
            id: (*id).to_owned(),
            partition: (*partition).to_owned(),
            state: "queued",
            priority: 0,
            due: base + number,
        };
        make(node, &[flow])?;
    }
    Ok(())
}

fn taken(node: &QueueNode, request: ClaimFlows) -> TestResult<Vec<String>> {
    Ok(ids(&call(|reply| node.claim_due_packed(request, reply))??))
}

#[test]
fn a_fifo_lane_gives_its_head_to_the_worker_that_prefers_it() -> TestResult {
    let node = open(&directory("prefer-fifo")?, 4)?;
    policy(&node, map("mode", Term::text("fifo")))?;
    let flows = [
        ("b1", "b"),
        ("c1", "c"),
        ("a1", "a"),
        ("a2", "a"),
        ("b2", "b"),
    ];
    queued(&node, &flows)?;
    // One head of each lane: mine first, and never the Flow behind it.
    let mine = || preferring(1, &["a"], 60_000);
    assert_eq!(taken(&node, mine())?, ["a1"]);
    assert_eq!(taken(&node, mine())?, ["b1"]);
    assert_eq!(taken(&node, mine())?, ["c1"]);
    assert_eq!(taken(&node, mine())?, Vec::<String>::new());
    Ok(())
}

#[test]
fn a_governed_claim_prefers_too() -> TestResult {
    let node = open(&directory("prefer-governed")?, 4)?;
    let running = map("running", map("limit", Term::Int(3)));
    policy(&node, map("governance", map("limits", running)))?;
    let flows = [("b1", "b"), ("c1", "c"), ("a1", "a"), ("a2", "a")];
    queued(&node, &flows)?;
    let first = taken(&node, preferring(1, &["a"], 60_000))?;
    assert_eq!(first, ["a1"]);
    let second = taken(&node, preferring(1, &["c", "a"], 60_000))?;
    assert_eq!(second, ["c1"]);
    Ok(())
}

#[test]
fn expired_leases_go_first_to_the_worker_that_prefers_them() -> TestResult {
    let node = open(&directory("prefer-reclaim")?, 4)?;
    let flows = [("b1", "b"), ("c1", "c"), ("d1", "d"), ("a1", "a")];
    queued(&node, &flows)?;
    for (id, _) in flows {
        let mut lost = preferring(1, &[], 60_000);
        lost.lease_ms = 1;
        assert_eq!(taken(&node, lost)?, [id]);
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    let mut reclaim = preferring(1, &["a", "d"], 60_000);
    reclaim.reclaim = Some(25);
    assert_eq!(taken(&node, reclaim.clone())?, ["a1"]);
    // Three at once: by passes, as any claim that reclaims by a ratio.
    reclaim.limit = 2;
    let both: BTreeSet<String> = taken(&node, reclaim)?.into_iter().collect();
    assert_eq!(both, BTreeSet::from(["d1".to_owned(), "b1".to_owned()]));
    Ok(())
}
