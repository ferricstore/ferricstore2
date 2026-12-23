//! A claim that prefers partitions takes what sorting every Flow of the shard
//! would give it (ADR-050).

use std::cmp::Reverse;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use wf_application::commands::queue::{
    ClaimFlows, ClaimGovernance, PackedClaimedFlows, Partition, Preference,
};
use wf_storage::cold::{ColdQueue, ColdStore};

use super::super::super::super::super::command::{Logged, RoundLog};
use super::super::super::super::ShardState;
use super::super::super::super::cold::names::STATE_RUNNING;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

static NEXT: AtomicU64 = AtomicU64::new(0);

fn shard() -> TestResult<ShardState> {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    let dir = std::env::temp_dir().join(format!(
        "wf-preferring-{}-{nanos}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    let store = ColdStore::open(&dir).map_err(|error| format!("{error:?}"))?;
    let queue = Arc::new(ColdQueue::spawn(&store).map_err(|error| format!("{error:?}"))?);
    let mut shard = ShardState::new(60_000, (store, queue, (16 * 1024, Duration::ZERO)));
    shard.go_live();
    Ok(shard)
}

fn part(name: &str) -> Partition {
    Partition::parse(name.as_bytes())
}

/// Creates Flow `id` in `state`, due at `due`.
fn create(
    shard: &mut ShardState,
    (id, partition): (&str, &str),
    (state, priority, due): (&str, u8, u64),
) -> TestResult {
    let _ = shard.apply(&Logged::Create {
        now: 1,
        partition: part(partition),
        id: id.as_bytes().to_vec(),
        flow_type: b"jobs".to_vec(),
        state: state.as_bytes().to_vec(),
        run_at: Some(due),
        payload: None,
        priority,
    })?;
    Ok(())
}

fn prefer(names: &[&str], window_ms: u64) -> Preference {
    Preference {
        partitions: names.iter().map(|name| part(name)).collect(),
        window_ms,
        from_ms: None,
    }
}

fn request(limit: usize, prefer: Preference) -> ClaimFlows {
    ClaimFlows {
        flow_type: b"jobs".to_vec(),
        states: Vec::new(),
        worker: b"w".to_vec(),
        lease_ms: 1_000,
        limit,
        priority: None,
        partitions: None,
        any_partition: true,
        prefer: Some(Box::new(prefer)),
        reclaim: None,
        block_ms: None,
        cancellation: None,
        now_ms: None,
        records: None,
        governance: ClaimGovernance::default(),
    }
}

/// One Flow of any partition, by no preference.
fn any_one() -> ClaimFlows {
    ClaimFlows {
        prefer: None,
        ..request(1, prefer(&[], 1))
    }
}

fn listed(request: &ClaimFlows) -> Option<Vec<Partition>> {
    let names = request.partitions.as_ref()?;
    Some(names.iter().map(|name| Partition::parse(name)).collect())
}

/// Claims by `request` at `now`: the reply and its ids, in order.
fn claim(
    shard: &mut ShardState,
    now: u64,
    request: &ClaimFlows,
) -> (PackedClaimedFlows, Vec<String>) {
    let mut log = RoundLog::default();
    let partitions = listed(request);
    let limit = (request.limit, None);
    let claimed = shard.claim_packed(now, request, limit, partitions.as_deref(), &mut log);
    let ids = claimed
        .items
        .iter()
        .map(|item| String::from_utf8_lossy(item.id.slice(&claimed.data)).into_owned());
    let ids = ids.collect();
    (claimed, ids)
}

fn ids(shard: &mut ShardState, now: u64, request: &ClaimFlows) -> Vec<String> {
    claim(shard, now, request).1
}

/// The ids `request` takes from `shard` by ADR-050's own words, from every
/// Flow of the shard: due before expired; by priority; by window from the
/// oldest of that priority; by rank; by due time and creation order.
fn expected(shard: &ShardState, now: u64, request: &ClaimFlows) -> Vec<String> {
    let partitions = listed(request);
    let mut found = Vec::new();
    for (key, entry) in shard.records.hot() {
        let Some((queue, (due, sequence))) = ShardState::queue_slot(entry) else {
            continue;
        };
        let expired = queue.state_id == STATE_RUNNING;
        let state = shard.names.name(queue.state_id).cloned();
        let wanted = if expired {
            request.reclaim.is_some() || request.running_only()
        } else {
            request.states.is_empty()
                || request
                    .states
                    .iter()
                    .any(|name| state.as_deref() == Some(name))
        };
        if due <= now
            && wanted
            && shard.names.lookup(&request.flow_type) == Some(queue.type_id)
            && request.priority.is_none_or(|only| only == queue.priority)
            && request.allows(partitions.as_deref(), &key.0)
        {
            let rank = request
                .prefer
                .as_ref()
                .and_then(|prefer| prefer.partitions.iter().position(|named| *named == key.0));
            let group = (expired, Reverse(queue.priority));
            let id = String::from_utf8_lossy(&key.1).into_owned();
            found.push((group, due, rank.unwrap_or(usize::MAX), sequence, id));
        }
    }
    let oldest = |group| {
        let same = found.iter().filter(|flow| flow.0 == group);
        same.map(|flow| flow.1).min().unwrap_or(0)
    };
    let window = request
        .prefer
        .as_ref()
        .map_or(u64::MAX, |prefer| prefer.window_ms);
    let mut ordered: Vec<_> = found
        .iter()
        .map(|(group, due, rank, sequence, id)| {
            let window = (due - oldest(*group)) / window;
            (*group, window, *rank, *due, *sequence, id.clone())
        })
        .collect();
    ordered.sort();
    ordered.truncate(request.limit);
    ordered.into_iter().map(|flow| flow.5).collect()
}

#[test]
fn takes_what_it_prefers_first_and_then_the_rest() -> TestResult {
    let mut shard = shard()?;
    for (id, partition, due) in [
        ("c1", "c", 10),
        ("a1", "a", 20),
        ("b1", "b", 30),
        ("a2", "a", 40),
        ("d1", "d", 50),
        ("later", "a", 5_000),
    ] {
        create(&mut shard, (id, partition), ("queued", 0, due))?;
    }
    let all = request(10, prefer(&["b", "a"], 60_000));
    assert_eq!(ids(&mut shard, 100, &all), ["b1", "a1", "a2", "c1", "d1"]);
    Ok(())
}

/// The other model's job is the oldest; twenty of mine follow it, 100 ms
/// apart.
fn overtaken() -> TestResult<ShardState> {
    let mut shard = shard()?;
    create(&mut shard, ("other", "b"), ("queued", 0, 1_000))?;
    for number in 0..20 {
        let due = 1_100 + number * 100;
        create(
            &mut shard,
            (&format!("mine-{number}"), "a"),
            ("queued", 0, due),
        )?;
    }
    Ok(shard)
}

#[test]
fn a_flow_is_not_passed_over_for_one_due_a_window_later() -> TestResult {
    // Mine due in [1000, 1500) go before it, no others; one claim of them all
    // takes them in the order of claims of one.
    let mut shard = overtaken()?;
    let one = request(1, prefer(&["a"], 500));
    let mut order = Vec::new();
    for _ in 0..21 {
        order.extend(ids(&mut shard, 10_000, &one));
    }
    assert_eq!(order.iter().position(|id| id == "other"), Some(4));
    let all = request(21, prefer(&["a"], 500));
    assert_eq!(ids(&mut overtaken()?, 10_000, &all), order);
    Ok(())
}

#[test]
fn priority_comes_before_preference() -> TestResult {
    let mut shard = shard()?;
    create(&mut shard, ("mine", "a"), ("queued", 0, 10))?;
    create(&mut shard, ("urgent", "b"), ("queued", 2, 90))?;
    create(&mut shard, ("mine-1", "a"), ("queued", 1, 20))?;
    create(&mut shard, ("other-1", "b"), ("retrying", 1, 10))?;
    let all = request(10, prefer(&["a"], 60_000));
    assert_eq!(
        ids(&mut shard, 100, &all),
        ["urgent", "mine-1", "other-1", "mine"]
    );
    Ok(())
}

#[test]
fn a_preferred_partition_outside_the_scope_gives_nothing() -> TestResult {
    let mut shard = shard()?;
    create(&mut shard, ("a1", "a"), ("queued", 0, 10))?;
    create(&mut shard, ("b1", "b"), ("queued", 0, 20))?;
    create(&mut shard, ("auto", "__flow_auto__:3"), ("queued", 0, 30))?;
    // The parser refuses this; the shard does not rely on it.
    let mut only = request(10, prefer(&["a", "b"], 60_000));
    only.partitions = Some(vec![b"b".to_vec()]);
    assert_eq!(ids(&mut shard, 100, &only), ["b1"]);
    let mut auto = request(10, prefer(&["a"], 60_000));
    auto.any_partition = false;
    assert_eq!(ids(&mut shard, 100, &auto), ["auto"]);
    Ok(())
}

#[test]
fn expired_leases_are_reclaimed_by_preference_too() -> TestResult {
    let mut shard = shard()?;
    for (id, partition) in [("b1", "b"), ("a1", "a"), ("b2", "b"), ("a2", "a")] {
        create(&mut shard, (id, partition), ("queued", 0, 10))?;
        // One at a time, so the leases end one after another.
        let next = NEXT.fetch_add(1, Ordering::SeqCst);
        assert_eq!(ids(&mut shard, 100 + next, &any_one()), [id]);
    }
    create(&mut shard, ("due", "b"), ("queued", 0, 10))?;
    let mut both = request(10, prefer(&["a"], 60_000));
    both.reclaim = Some(0);
    assert_eq!(
        ids(&mut shard, 1_000_000, &both),
        ["due", "a1", "a2", "b1", "b2"]
    );
    Ok(())
}

/// `SplitMix64`: the run replays from its seed.
struct Rng(u64);

impl Rng {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        mixed ^= mixed >> 31;
        mixed % bound
    }

    fn pick<T: Copy>(&mut self, from: &[T]) -> TestResult<T> {
        let at = usize::try_from(self.below(u64::try_from(from.len())?))?;
        from.get(at)
            .copied()
            .ok_or_else(|| "nothing to pick".into())
    }
}

const PARTS: [&str; 6] = ["a", "b", "c", "d", "__flow_auto__:1", "__flow_auto__:2"];

fn random_request(rng: &mut Rng) -> TestResult<ClaimFlows> {
    // The parser drops repeats; a program that embeds the node may not.
    let preferred: Vec<&str> = (0..rng.below(4))
        .map(|_| rng.pick(&PARTS))
        .collect::<TestResult<_>>()?;
    let window = rng.pick(&[1, 50, 400, 60_000])?;
    let limit = usize::try_from(1 + rng.below(12))?;
    let mut request = request(limit, prefer(&preferred, window));
    request.reclaim = rng.pick(&[None, Some(0)])?;
    request.priority = rng.pick(&[None, None, Some(0), Some(1)])?;
    match rng.below(4) {
        0 => request.partitions = Some(vec![b"a".to_vec(), b"c".to_vec()]),
        1 => request.any_partition = false,
        _ => {}
    }
    match rng.below(6) {
        0 => request.states = vec![b"running".to_vec()],
        1 => request.states = vec![b"queued".to_vec()],
        _ => {}
    }
    Ok(request)
}

#[test]
fn random_claims_take_what_sorting_everything_would() -> TestResult {
    let mut taken = 0_usize;
    for seed in 0..40 {
        let mut rng = Rng(seed);
        let mut shard = shard()?;
        let (mut now, mut next) = (1_000_u64, 0_u32);
        for _ in 0..60 {
            for _ in 0..rng.below(12) {
                let due = now.saturating_sub(500) + rng.below(900);
                let state = rng.pick(&["queued", "queued", "retrying"])?;
                let priority = rng.pick(&[0, 0, 0, 1, 2])?;
                let id = format!("f{next}");
                next += 1;
                create(&mut shard, (&id, rng.pick(&PARTS)?), (state, priority, due))?;
            }
            now += rng.below(400);
            let request = random_request(&mut rng)?;
            let wanted = expected(&shard, now, &request);
            let (claimed, got) = claim(&mut shard, now, &request);
            assert_eq!(got, wanted, "seed {seed} at {now}: {request:?}");
            taken += got.len();
            // Some finish, and the leases of others run out.
            for item in claimed.items.iter().filter(|_| rng.below(3) > 0) {
                let partition = Partition::parse(claimed.item_partition(item));
                let _ = shard.apply(&Logged::Complete {
                    now,
                    partition,
                    id: item.id.slice(&claimed.data).to_vec(),
                    token: item.lease_token.slice(&claimed.data).to_vec(),
                    fence: item.fence,
                    result: None,
                })?;
            }
            shard.check_preferred_index()?;
        }
    }
    assert!(taken > 5_000, "only {taken} Flows were claimed");
    Ok(())
}

#[test]
fn peek_caps_ranking_per_rank_and_aligns_reclaim_order() -> TestResult {
    let mut shard = shard()?;
    for (idx, state) in ["queued", "retrying", "ready"].into_iter().enumerate() {
        let base = u64::try_from(idx)? * 10;
        for (part, tag, due) in [("a", 0, 10), ("a", 1, 40), ("b", 0, 15), ("b", 1, 45)] {
            let id = format!("{part}{idx}{tag}");
            create(&mut shard, (&id, part), (state, 0, due + base))?;
        }
    }
    create(&mut shard, ("future", "a"), ("queued", 0, 1_250))?;
    let mut req = request(2, prefer(&["a"], 60_000));
    let peeked = shard.peek(1_000, &req, 2, None);
    assert_eq!(
        (peeked.available, peeked.top, peeked.wait_ms),
        (2, Some((0, 2)), Some(250))
    );
    let ranking = peeked.ranking.ok_or("missing ranking")?;
    let mut flows = ranking.flows;
    flows.sort_unstable();
    assert_eq!((ranking.expired, ranking.priority), (false, 0));
    assert_eq!(flows, [(10, 0), (15, u8::MAX), (20, 0), (25, u8::MAX)]);
    assert_eq!(ids(&mut shard, 100, &any_one()), ["a00"]);
    req.reclaim = Some(50);
    let batch = shard.peek(2_000, &req, 2, None).ranking.ok_or("missing")?;
    assert!(batch.expired);
    req.reclaim = Some(0);
    let zero = shard.peek(2_000, &req, 2, None).ranking.ok_or("missing")?;
    assert!(!zero.expired);
    Ok(())
}
