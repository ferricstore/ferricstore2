//! The in-memory deciders keep a shard's cached [`Owner`] equal to its
//! stored form: a decision that reports no change leaves the owner as it
//! was, and one that changed it reports the change so it is stored.

use std::collections::{BTreeMap, BTreeSet};

use super::super::super::MAX_EXACT;
use super::{
    Command, Configuration, Fields, Lease, Op, Owner, decide_in_memory, decide_spend_fast,
    release_many_in_memory,
};

type TestResult = Result<(), Box<dyn std::error::Error>>;

const SCOPE: &[u8] = b"flow-running:exhausted";
const EXHAUSTED: &str = "ERR flow limit lease generation is exhausted";

fn lease(shard_id: u64, (in_use, recorded): (u64, u64), active: &[&[u8]]) -> Lease {
    Lease {
        shard_id,
        epoch: MAX_EXACT,
        expires_at_ms: 10_000,
        available: 4,
        in_use,
        pending_reclaim: 0,
        last_spend_at_ms: None,
        active: active.iter().map(|id| id.to_vec()).collect::<BTreeSet<_>>(),
        recorded,
    }
}

/// An owner whose lease generations are used up: retiring a lease that has
/// recorded reservations and none in use is refused.
fn exhausted(leases: Vec<Lease>) -> Owner {
    let allocated = leases.iter().fold(0_u64, |sum, held| {
        sum.saturating_add(held.available)
            .saturating_add(held.in_use)
    });
    Owner {
        scope: SCOPE.to_vec(),
        limit: 20,
        free: 20_u64.saturating_sub(allocated),
        config_version: 1,
        epoch: MAX_EXACT,
        policy_version: None,
        leases: leases
            .into_iter()
            .map(|held| (held.shard_id, held))
            .collect::<BTreeMap<_, _>>(),
        batches: 0,
    }
}

fn command(op: Op, shard_id: u64, fields: Fields, late: Configuration) -> Command {
    Command::internal(op, SCOPE.to_vec(), shard_id, fields, late)
}

fn refusal<T>(reply: Result<T, super::super::super::FlowError>) -> Option<String> {
    reply.err().map(|error| error.to_string())
}

#[test]
fn a_spend_refused_for_an_exhausted_generation_leaves_the_owner_as_it_was() -> TestResult {
    let spend = command(
        Op::Spend,
        1,
        Fields {
            amount: 1,
            now_ms: Some(1_000),
            ..Fields::default()
        },
        Configuration {
            limit: Some(30),
            config_version: Some(2),
            policy_version: None,
        },
    );
    let before = Some(exhausted(vec![lease(1, (0, 1), &[])]));
    let mut fast = before.clone();
    let (reply, changed) = decide_spend_fast(&mut fast, &spend, 1_000);
    if refusal(reply).as_deref() != Some(EXHAUSTED) || changed || fast != before {
        return Err("the fast spend kept a refused reconfiguration".into());
    }
    let mut slot = before.clone();
    let (reply, changed) = decide_in_memory(&mut slot, &spend, 1_000);
    if refusal(reply).as_deref() != Some(EXHAUSTED) || changed || slot != before {
        return Err("the spend kept a refused reconfiguration".into());
    }
    Ok(())
}

#[test]
fn a_release_refused_for_an_exhausted_generation_reports_what_it_released() -> TestResult {
    let release = command(
        Op::Release,
        1,
        Fields {
            ids: vec![b"r1".to_vec()],
            now_ms: Some(1_000),
            ..Fields::default()
        },
        Configuration::default(),
    );
    let mut slot = Some(exhausted(vec![lease(1, (1, 1), &[b"r1"])]));
    let (reply, changed) = decide_in_memory(&mut slot, &release, 1_000);
    let released = slot
        .as_ref()
        .and_then(|owner| owner.leases.get(&1))
        .is_some_and(|held| held.in_use == 0 && held.active.is_empty());
    if refusal(reply).as_deref() != Some(EXHAUSTED) || !released || !changed {
        return Err("a release that changed the owner reported no change".into());
    }
    Ok(())
}

#[test]
fn a_batched_release_releases_every_shard_when_one_is_refused() -> TestResult {
    let mut slot = Some(exhausted(vec![
        lease(1, (1, 1), &[b"r1"]),
        lease(2, (2, 2), &[b"r2", b"r3"]),
    ]));
    let batches = [(1, vec![b"r1".to_vec()]), (2, vec![b"r2".to_vec()])];
    let (reply, changed) = release_many_in_memory(&mut slot, &batches);
    let second = slot.as_ref().and_then(|owner| owner.leases.get(&2));
    let released = second.is_some_and(|held| held.in_use == 1 && !held.active.contains(&b"r2"[..]));
    if refusal(reply).as_deref() != Some(EXHAUSTED) || !released || !changed {
        return Err("a refused shard stopped the other shards' releases".into());
    }
    Ok(())
}

#[test]
fn a_limit_that_is_never_idle_keeps_giving_credits() -> TestResult {
    // One Flow runs on while others come and go: the lease never empties, so
    // the reservations it recorded never retire on their own.
    let mut slot = Some(Owner::new(SCOPE, 3, 1, None));
    let amount = |amount: u64| Fields {
        amount,
        ttl_ms: Some(30_000),
        now_ms: Some(1_000),
        ..Fields::default()
    };
    let lease = command(Op::Lease, 0, amount(3), Configuration::default());
    decide_in_memory(&mut slot, &lease, 1_000).0?;
    let spend = command(Op::Spend, 0, amount(1), Configuration::default());
    let kept = decide_spend_fast(&mut slot, &spend, 1_000).0?.ids;
    let pair = command(Op::Spend, 0, amount(2), Configuration::default());
    let mut last = BTreeSet::new();
    for turn in 0..40_000 {
        let taken = decide_spend_fast(&mut slot, &pair, 1_000).0;
        let ids = taken.map_err(|error| format!("spend {turn}: {error}"))?.ids;
        assert!(
            ids.iter()
                .all(|id| !kept.contains(id) && !last.contains(id))
        );
        release_many_in_memory(&mut slot, &[(0, ids.clone())]).0?;
        last = ids.into_iter().collect();
    }
    let held = slot.as_ref().and_then(|owner| owner.leases.get(&0));
    let counts = held.map(|held| (held.in_use, held.available, held.active.len()));
    assert_eq!(counts, Some((1, 2, 1)));
    // The Flow that ran all along still gives its credit back.
    release_many_in_memory(&mut slot, &[(0, kept)]).0?;
    let held = slot.as_ref().and_then(|owner| owner.leases.get(&0));
    assert_eq!(held.map(|held| (held.in_use, held.available)), Some((0, 3)));
    Ok(())
}

/// A Flow extended after its lease ended may have had its place given back: it
/// takes one again under the same reservation, while there is one.
#[test]
fn renewing_a_reservation_given_back_takes_a_place_again() {
    let mut held = lease(0, (1, 1), &[b"here"]);
    held.available = 1;
    let mut owner = exhausted(vec![held]);
    (owner.limit, owner.free) = (2, 0);
    let mut slot = Some(owner);
    let renew = |ids: &[&[u8]]| {
        let fields = Fields {
            ttl_ms: Some(1_000),
            ids: ids.iter().map(|id| id.to_vec()).collect(),
            ..Fields::default()
        };
        command(Op::Renew, 0, fields, Configuration::default())
    };
    let places = |slot: &Option<Owner>| {
        let held = slot.as_ref().and_then(|owner| owner.leases.get(&0));
        held.map(|held| (held.available, held.in_use, held.recorded))
    };

    // Still in use: nothing moves, and the lease lasts until 10,000 already.
    let (reply, changed) = decide_in_memory(&mut slot, &renew(&[b"here"]), 100);
    assert!(reply.is_ok() && !changed);
    assert_eq!(places(&slot), Some((1, 1, 1)));

    let (reply, changed) = decide_in_memory(&mut slot, &renew(&[b"back"]), 100);
    assert!(reply.is_ok() && changed);
    assert_eq!(places(&slot), Some((0, 2, 2)));

    // No place is left for a third.
    let before = slot.clone();
    let (reply, changed) = decide_in_memory(&mut slot, &renew(&[b"late"]), 100);
    let expired = Some("ERR flow limit lease expired".to_owned());
    assert_eq!((refusal(reply), changed), (expired, false));
    assert_eq!(slot, before);

    // It is released like any other.
    let released = [(0, vec![b"back".to_vec()])];
    let (reply, changed) = release_many_in_memory(&mut slot, &released);
    assert!(reply.is_ok() && changed);
    assert_eq!(places(&slot), Some((1, 1, 2)));
}

/// A place that no lease has serves a late worker, too.
#[test]
fn renewing_a_reservation_given_back_takes_a_free_place() {
    let mut held = lease(0, (1, 1), &[b"here"]);
    held.available = 0;
    let mut owner = exhausted(vec![held]);
    (owner.limit, owner.free) = (2, 1);
    let mut slot = Some(owner);
    let fields = |id: &[u8]| Fields {
        ttl_ms: Some(1_000),
        ids: vec![id.to_vec()],
        ..Fields::default()
    };
    let renew = |id: &[u8]| command(Op::Renew, 0, fields(id), Configuration::default());
    let (reply, changed) = decide_in_memory(&mut slot, &renew(b"back"), 100);
    assert!(reply.is_ok() && changed);
    let held = slot.as_ref().map(|owner| {
        let lease = owner.leases.get(&0);
        (owner.free, lease.map(|held| (held.available, held.in_use)))
    });
    assert_eq!(held, Some((0, Some((0, 2)))));
    assert!(decide_in_memory(&mut slot, &renew(b"late"), 100).0.is_err());
}
