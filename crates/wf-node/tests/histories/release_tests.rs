//! The checker's rules for a release (ADR-048), which lets a Flow go at a
//! fence of its own: one above the lease's, that no claim gives.

use crate::checker::{CURRENT, FENCES, KEPT, REFUSED, STALE};
use crate::checker_tests::{
    agreed, at, at_fence, broken, change, claim, claimed_a, complete, completed, create, done,
    lease, read, refused, running, unknown,
};
use crate::history::{Change, Op, Outcome, Phase, Span};

fn release(flow: &str, fence: u64, span: Span, outcome: Outcome<()>) -> Op {
    change(Change::Release, flow, fence, span, outcome)
}

/// `a`, claimed with fence 1 and then changed by `ops`.
fn claimed_then(ops: impl IntoIterator<Item = Op>) -> Vec<Op> {
    claimed_a().into_iter().chain(ops).collect()
}

#[test]
fn a_history_with_releases_that_keeps_every_rule_breaks_none() {
    let ops = claimed_then([
        release("a", 1, at(40, 50), done(())),
        // Sent again, it answers OK and changes nothing.
        release("a", 1, at(51, 55), done(())),
        read("a", at(60, 65), at_fence(Phase::Waiting, 2, 3)),
        // What the old holder still sends is refused.
        complete("a", 1, at(66, 70), refused()),
        claim(at(80, 90), done(vec![lease("a", 3)])),
        release("a", 3, at(95, 99), unknown()),
        read("a", at(100, 110), at_fence(Phase::Waiting, 4, 5)),
        // A cancel at the fence a release gave needs no lease.
        change(Change::Cancel, "a", 4, at(120, 130), done(())),
    ]);
    let last = agreed(&[("a", at_fence(Phase::Cancelled, 4, 6))]);
    assert_eq!(broken(ops, last), Vec::<&str>::new());
}

#[test]
fn a_release_of_unknown_outcome_may_or_may_not_have_run() {
    for fence in [2, 3] {
        let ops = claimed_then([
            release("a", 1, at(40, 50), unknown()),
            claim(at(60, 70), done(vec![lease("a", fence)])),
        ]);
        let last = agreed(&[("a", running(fence, 4))]);
        assert_eq!(broken(ops, last), Vec::<&str>::new(), "{fence}");
    }
}

#[test]
fn a_release_done_that_reads_are_behind_breaks_kept_and_current() {
    // Waiting at the lease's own fence is what a retry makes, not a release.
    for seen in [running(1, 2), at_fence(Phase::Waiting, 1, 3)] {
        let ops = claimed_then([
            release("a", 1, at(40, 50), done(())),
            read("a", at(60, 70), seen),
        ]);
        let rules = broken(ops, agreed(&[("a", seen)]));
        assert!(rules.contains(&KEPT), "{seen:?}");
        assert!(rules.contains(&CURRENT), "{seen:?}");
    }
}

#[test]
fn a_fence_only_a_refused_release_could_give_breaks_refused() {
    let last = agreed(&[("a", at_fence(Phase::Waiting, 2, 3))]);
    let ops = claimed_then([release("a", 1, at(40, 50), refused())]);
    assert!(broken(ops, last).contains(&REFUSED));
}

#[test]
fn a_flow_that_runs_at_the_fence_a_release_gave_breaks_refused_and_current() {
    let ops = claimed_then([
        release("a", 1, at(40, 50), done(())),
        read("a", at(60, 70), running(2, 4)),
    ]);
    let rules = broken(ops, agreed(&[("a", running(2, 4))]));
    assert!(rules.contains(&REFUSED));
    assert!(rules.contains(&CURRENT));
}

#[test]
fn a_read_ahead_of_a_release_breaks_current() {
    let ops = claimed_then([
        read("a", at(35, 38), at_fence(Phase::Waiting, 2, 3)),
        release("a", 1, at(40, 50), done(())),
    ]);
    let last = agreed(&[("a", at_fence(Phase::Waiting, 2, 3))]);
    assert!(broken(ops, last).contains(&CURRENT));
}

#[test]
fn a_claim_that_gives_the_fence_a_release_gave_breaks_fences() {
    let ops = claimed_then([
        release("a", 1, at(40, 50), done(())),
        claim(at(60, 70), done(vec![lease("a", 2)])),
    ]);
    assert!(broken(ops, agreed(&[("a", running(2, 4))])).contains(&FENCES));
}

#[test]
fn a_lease_that_changes_a_flow_after_its_release_breaks_stale() {
    let ops = claimed_then([
        release("a", 1, at(40, 50), done(())),
        complete("a", 1, at(60, 70), done(())),
    ]);
    assert!(broken(ops, agreed(&[("a", completed(1, 3))])).contains(&STALE));
    let ops = vec![
        create("a", at(0, 10), done(())),
        claim(at(20, 30), done(vec![lease("a", 1)])),
        release("a", 1, at(40, 50), done(())),
        claim(at(60, 70), done(vec![lease("a", 3)])),
        release("a", 1, at(80, 90), done(())),
    ];
    assert!(broken(ops, agreed(&[("a", running(3, 4))])).contains(&STALE));
}
