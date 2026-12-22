//! The checker's rules, each held to a history that breaks it and to one
//! that keeps every rule (ADR-045).

use std::collections::BTreeMap;
use std::time::Duration;

use crate::checker::{AGREE, CURRENT, FENCES, FINAL, KEPT, REFUSED, STALE, check};
use crate::history::{Act, Change, History, Lease, Op, Outcome, Phase, Seen, Span};

pub(crate) fn at(start: u64, end: u64) -> Span {
    Span {
        start: Duration::from_millis(start),
        end: Duration::from_millis(end),
    }
}

fn op(span: Span, act: Act) -> Op {
    Op {
        client: 0,
        span,
        act,
    }
}

pub(crate) fn done<T>(value: T) -> Outcome<T> {
    Outcome::Done(value)
}

pub(crate) fn refused<T>() -> Outcome<T> {
    Outcome::Refused("REROUTE".to_owned())
}

pub(crate) fn unknown<T>() -> Outcome<T> {
    Outcome::Unknown("no answer".to_owned())
}

pub(crate) fn create(flow: &str, span: Span, outcome: Outcome<()>) -> Op {
    op(
        span,
        Act::Create {
            flow: flow.to_owned(),
            outcome,
        },
    )
}

pub(crate) fn lease(flow: &str, fence: u64) -> Lease {
    Lease {
        flow: flow.to_owned(),
        fence,
        token: format!("w:{fence}"),
    }
}

/// A claim from partition `a`, which holds Flow `a` alone: a Flow's id
/// names its partition, and the checker reads only an unknown claim's.
pub(crate) fn claim(span: Span, outcome: Outcome<Vec<Lease>>) -> Op {
    claim_from("a", span, outcome)
}

fn claim_from(partition: &str, span: Span, outcome: Outcome<Vec<Lease>>) -> Op {
    claim_over(&[partition], span, outcome)
}

fn claim_over(partitions: &[&str], span: Span, outcome: Outcome<Vec<Lease>>) -> Op {
    op(
        span,
        Act::Claim {
            partitions: partitions.iter().map(|name| (*name).to_owned()).collect(),
            outcome,
        },
    )
}

pub(crate) fn change(
    change: Change,
    flow: &str,
    fence: u64,
    span: Span,
    outcome: Outcome<()>,
) -> Op {
    op(
        span,
        Act::Change {
            change,
            flow: flow.to_owned(),
            fence,
            outcome,
        },
    )
}

pub(crate) fn complete(flow: &str, fence: u64, span: Span, outcome: Outcome<()>) -> Op {
    change(Change::Complete, flow, fence, span, outcome)
}

fn extend(flow: &str, fence: u64, span: Span, outcome: Outcome<()>) -> Op {
    change(Change::Extend, flow, fence, span, outcome)
}

pub(crate) fn read(flow: &str, span: Span, seen: Seen) -> Op {
    op(
        span,
        Act::Read {
            flow: flow.to_owned(),
            member: 1,
            outcome: Outcome::Done(seen),
        },
    )
}

const fn queued(version: u64) -> Seen {
    Seen::Present {
        phase: Phase::Waiting,
        fence: 0,
        version,
    }
}

fn fail(flow: &str, fence: u64, span: Span, outcome: Outcome<()>) -> Op {
    change(Change::Fail, flow, fence, span, outcome)
}

fn retry(flow: &str, fence: u64, span: Span, outcome: Outcome<()>) -> Op {
    change(Change::Retry, flow, fence, span, outcome)
}

fn transition(flow: &str, fence: u64, span: Span, outcome: Outcome<()>) -> Op {
    change(Change::Transition, flow, fence, span, outcome)
}

fn cancel(flow: &str, fence: u64, span: Span, outcome: Outcome<()>) -> Op {
    change(Change::Cancel, flow, fence, span, outcome)
}

/// A Flow at `fence` in `phase`, at `version`.
pub(crate) const fn at_fence(phase: Phase, fence: u64, version: u64) -> Seen {
    Seen::Present {
        phase,
        fence,
        version,
    }
}

pub(crate) const fn running(fence: u64, version: u64) -> Seen {
    Seen::Present {
        phase: Phase::Running,
        fence,
        version,
    }
}

pub(crate) const fn completed(fence: u64, version: u64) -> Seen {
    Seen::Present {
        phase: Phase::Completed,
        fence,
        version,
    }
}

/// Three members whose last reads are `flows`.
pub(crate) fn agreed(flows: &[(&str, Seen)]) -> Vec<BTreeMap<String, Seen>> {
    let read: BTreeMap<String, Seen> = flows
        .iter()
        .map(|(flow, seen)| ((*flow).to_owned(), *seen))
        .collect();
    vec![read.clone(), read.clone(), read]
}

/// The rules `ops` and `last` break, each once.
pub(crate) fn broken(ops: Vec<Op>, last: Vec<BTreeMap<String, Seen>>) -> Vec<&'static str> {
    let mut rules: Vec<&'static str> = check(&History { ops, last })
        .iter()
        .map(|broken| broken.rule)
        .collect();
    rules.sort_unstable();
    rules.dedup();
    rules
}

/// One Flow, `a`, created and claimed with fence 1.
pub(crate) fn claimed_a() -> Vec<Op> {
    vec![
        create("a", at(0, 10), done(())),
        claim(at(20, 30), done(vec![lease("a", 1)])),
    ]
}

#[test]
fn a_history_that_keeps_every_rule_breaks_none() {
    let ops = vec![
        create("a", at(0, 10), done(())),
        create("b", at(0, 12), done(())),
        create("c", at(0, 14), unknown()),
        create("d", at(0, 16), refused()),
        read("a", at(15, 18), queued(1)),
        claim(at(20, 30), done(vec![lease("a", 1), lease("b", 1)])),
        extend("a", 1, at(35, 40), done(())),
        complete("a", 1, at(40, 50), done(())),
        complete("a", 1, at(52, 55), done(())),
        read("a", at(60, 70), completed(1, 4)),
        // b's lease runs out, another claim takes it, and the late
        // complete of the first lease is refused.
        claim(at(80, 90), done(vec![lease("b", 2)])),
        complete("b", 1, at(95, 99), refused()),
        // A read overlapping the claim may show either side of it.
        read("b", at(85, 100), running(1, 2)),
        complete("b", 2, at(100, 110), unknown()),
        claim(at(120, 130), unknown()),
    ];
    let last = agreed(&[
        ("a", completed(1, 4)),
        ("b", completed(2, 4)),
        ("c", Seen::Absent),
        ("d", Seen::Absent),
    ]);
    assert_eq!(broken(ops, last), Vec::<&str>::new());
}

#[test]
fn a_create_done_that_a_member_does_not_hold_breaks_kept() {
    let ops = vec![create("a", at(0, 10), done(()))];
    let mut last = agreed(&[("a", queued(1))]);
    if let Some(member) = last.get_mut(2) {
        member.insert("a".to_owned(), Seen::Absent);
    }
    assert!(broken(ops, last).contains(&KEPT));
}

#[test]
fn a_complete_done_that_the_last_reads_do_not_show_breaks_kept() {
    let mut ops = claimed_a();
    ops.push(complete("a", 1, at(40, 50), done(())));
    let last = agreed(&[("a", running(1, 2))]);
    assert!(broken(ops, last).contains(&KEPT));
}

#[test]
fn a_flow_whose_every_create_was_refused_breaks_refused_if_it_exists() {
    let ops = vec![create("a", at(0, 10), refused())];
    assert!(broken(ops, agreed(&[("a", queued(1))])).contains(&REFUSED));
    let claimed = vec![
        create("a", at(0, 10), refused()),
        claim(at(20, 30), done(vec![lease("a", 1)])),
    ];
    assert!(broken(claimed, agreed(&[("a", Seen::Absent)])).contains(&REFUSED));
}

#[test]
fn a_fence_only_a_refused_claim_could_give_breaks_refused() {
    let ops = vec![
        create("a", at(0, 10), done(())),
        claim(at(20, 30), refused()),
    ];
    assert!(broken(ops, agreed(&[("a", running(1, 2))])).contains(&REFUSED));
    let unknown_claim = vec![
        create("a", at(0, 10), done(())),
        claim(at(20, 30), unknown()),
    ];
    assert_eq!(
        broken(unknown_claim, agreed(&[("a", running(1, 2))])),
        Vec::<&str>::new()
    );
}

#[test]
fn a_fence_only_an_unknown_claim_of_another_partition_could_give_breaks_refused() {
    let elsewhere = vec![
        create("a", at(0, 10), done(())),
        claim_from("b", at(20, 30), unknown()),
        read("a", at(40, 50), running(1, 2)),
    ];
    let rules = broken(elsewhere, agreed(&[("a", running(1, 2))]));
    assert!(rules.contains(&REFUSED), "{rules:?}");
    assert!(rules.contains(&CURRENT), "{rules:?}");
    let here = vec![
        create("a", at(0, 10), done(())),
        claim_from("a", at(20, 30), unknown()),
        read("a", at(40, 50), running(1, 2)),
    ];
    assert_eq!(
        broken(here, agreed(&[("a", running(1, 2))])),
        Vec::<&str>::new()
    );
}

#[test]
fn an_unknown_claim_of_two_partitions_may_have_given_a_fence_in_either() {
    for partitions in [["a", "b"], ["b", "a"]] {
        let either = vec![
            create("a", at(0, 10), done(())),
            claim_over(&partitions, at(20, 30), unknown()),
            read("a", at(40, 50), running(1, 2)),
        ];
        assert_eq!(
            broken(either, agreed(&[("a", running(1, 2))])),
            Vec::<&str>::new(),
            "{partitions:?}"
        );
    }
    let neither = vec![
        create("a", at(0, 10), done(())),
        claim_over(&["b", "c"], at(20, 30), unknown()),
        read("a", at(40, 50), running(1, 2)),
    ];
    let rules = broken(neither, agreed(&[("a", running(1, 2))]));
    assert!(rules.contains(&REFUSED), "{rules:?}");
    assert!(rules.contains(&CURRENT), "{rules:?}");
}

#[test]
fn a_completion_only_a_refused_complete_could_make_breaks_refused() {
    let mut ops = claimed_a();
    ops.push(complete("a", 1, at(40, 50), refused()));
    assert!(broken(ops, agreed(&[("a", completed(1, 3))])).contains(&REFUSED));
}

#[test]
fn two_claims_giving_one_fence_break_fences() {
    let mut ops = claimed_a();
    ops.push(claim(at(40, 50), done(vec![lease("a", 1)])));
    assert!(broken(ops, agreed(&[("a", running(1, 2))])).contains(&FENCES));
}

#[test]
fn a_later_claim_with_a_lower_fence_breaks_fences() {
    let ops = vec![
        create("a", at(0, 10), done(())),
        claim(at(20, 30), done(vec![lease("a", 2)])),
        claim(at(40, 50), done(vec![lease("a", 1)])),
    ];
    assert!(broken(ops, agreed(&[("a", running(2, 3))])).contains(&FENCES));
}

#[test]
fn a_stale_lease_that_completes_or_extends_breaks_stale() {
    for stale in [
        complete("a", 1, at(60, 70), done(())),
        extend("a", 1, at(60, 70), done(())),
    ] {
        let mut ops = claimed_a();
        ops.push(claim(at(40, 50), done(vec![lease("a", 2)])));
        ops.push(stale);
        assert!(broken(ops, agreed(&[("a", running(2, 3))])).contains(&STALE));
    }
    // A complete that started before the newer claim ended is not stale.
    let mut overlapping = claimed_a();
    overlapping.push(claim(at(40, 50), done(vec![lease("a", 2)])));
    overlapping.push(complete("a", 1, at(45, 55), done(())));
    assert!(!broken(overlapping, agreed(&[("a", completed(1, 3))])).contains(&STALE));
}

#[test]
fn a_claim_after_a_complete_or_two_completing_fences_break_final() {
    let mut reclaimed = claimed_a();
    reclaimed.push(complete("a", 1, at(40, 50), done(())));
    reclaimed.push(claim(at(60, 70), done(vec![lease("a", 2)])));
    assert!(broken(reclaimed, agreed(&[("a", completed(1, 3))])).contains(&FINAL));
    let mut twice = claimed_a();
    twice.push(claim(at(40, 50), done(vec![lease("a", 2)])));
    twice.push(complete("a", 1, at(45, 55), done(())));
    twice.push(complete("a", 2, at(56, 60), done(())));
    assert!(broken(twice, agreed(&[("a", completed(2, 4))])).contains(&FINAL));
}

#[test]
fn a_read_behind_a_change_done_before_it_breaks_current() {
    let behind_create = vec![
        create("a", at(0, 10), done(())),
        read("a", at(20, 30), Seen::Absent),
    ];
    assert!(broken(behind_create, agreed(&[("a", queued(1))])).contains(&CURRENT));
    let mut behind_claim = claimed_a();
    behind_claim.push(read("a", at(40, 50), queued(1)));
    assert!(broken(behind_claim, agreed(&[("a", running(1, 2))])).contains(&CURRENT));
    let mut behind_complete = claimed_a();
    behind_complete.push(complete("a", 1, at(40, 50), done(())));
    behind_complete.push(read("a", at(60, 70), running(1, 2)));
    assert!(broken(behind_complete, agreed(&[("a", completed(1, 3))])).contains(&CURRENT));
}

#[test]
fn a_read_ahead_of_the_changes_started_before_it_ended_breaks_current() {
    let early_create = vec![
        read("a", at(0, 5), queued(1)),
        create("a", at(10, 20), done(())),
    ];
    assert!(broken(early_create, agreed(&[("a", queued(1))])).contains(&CURRENT));
    let mut early_complete = claimed_a();
    early_complete.push(read("a", at(35, 38), completed(1, 3)));
    early_complete.push(complete("a", 1, at(40, 50), done(())));
    assert!(broken(early_complete, agreed(&[("a", completed(1, 3))])).contains(&CURRENT));
    let early_fence = vec![
        create("a", at(0, 10), done(())),
        read("a", at(12, 15), running(1, 2)),
        claim(at(20, 30), done(vec![lease("a", 1)])),
    ];
    assert!(broken(early_fence, agreed(&[("a", running(1, 2))])).contains(&CURRENT));
}

#[test]
fn a_read_behind_an_earlier_read_breaks_current() {
    let mut back = claimed_a();
    back.push(extend("a", 1, at(40, 50), done(())));
    back.push(read("a", at(55, 60), running(1, 3)));
    back.push(read("a", at(65, 70), running(1, 2)));
    assert!(broken(back, agreed(&[("a", running(1, 3))])).contains(&CURRENT));
}

#[test]
fn members_whose_last_reads_differ_break_agree() {
    let ops = claimed_a();
    let mut last = agreed(&[("a", running(1, 2))]);
    if let Some(member) = last.get_mut(1) {
        member.insert("a".to_owned(), running(1, 3));
    }
    assert!(broken(ops, last).contains(&AGREE));
}

#[test]
fn a_history_with_every_change_that_keeps_every_rule_breaks_none() {
    let ops = vec![
        create("a", at(0, 10), done(())),
        create("b", at(0, 12), done(())),
        create("c", at(0, 14), done(())),
        create("d", at(0, 16), done(())),
        create("e", at(0, 18), done(())),
        claim(
            at(20, 30),
            done(vec![
                lease("a", 1),
                lease("b", 1),
                lease("c", 1),
                lease("d", 1),
            ]),
        ),
        // A cancel of a Flow that waits needs no lease.
        cancel("e", 0, at(22, 25), done(())),
        read("e", at(26, 28), at_fence(Phase::Cancelled, 0, 2)),
        fail("a", 1, at(35, 40), done(())),
        // A second fail of the same lease answers OK and changes nothing.
        fail("a", 1, at(41, 45), done(())),
        retry("b", 1, at(35, 40), done(())),
        read("b", at(42, 45), at_fence(Phase::Waiting, 1, 3)),
        transition("c", 1, at(35, 40), done(())),
        read("c", at(41, 44), at_fence(Phase::Waiting, 1, 3)),
        cancel("d", 1, at(35, 40), done(())),
        read("d", at(41, 44), at_fence(Phase::Cancelled, 1, 3)),
        // b and c come due again; b's retries run out at its next.
        claim(at(50, 60), done(vec![lease("b", 2), lease("c", 2)])),
        retry("b", 2, at(61, 65), done(())),
        complete("c", 2, at(62, 66), done(())),
    ];
    let last = agreed(&[
        ("a", at_fence(Phase::Failed, 1, 3)),
        ("b", at_fence(Phase::Failed, 2, 5)),
        ("c", completed(2, 5)),
        ("d", at_fence(Phase::Cancelled, 1, 3)),
        ("e", at_fence(Phase::Cancelled, 0, 2)),
    ]);
    assert_eq!(broken(ops, last), Vec::<&str>::new());
}

#[test]
fn an_ending_done_that_the_last_reads_do_not_show_breaks_kept() {
    for ending in [
        fail("a", 1, at(40, 50), done(())),
        cancel("a", 1, at(40, 50), done(())),
    ] {
        let mut ops = claimed_a();
        ops.push(ending);
        assert!(broken(ops, agreed(&[("a", running(1, 2))])).contains(&KEPT));
    }
}

#[test]
fn a_release_done_that_the_last_reads_are_behind_breaks_kept() {
    for release in [
        retry("a", 1, at(40, 50), done(())),
        transition("a", 1, at(40, 50), done(())),
    ] {
        let mut ops = claimed_a();
        ops.push(release);
        assert!(broken(ops, agreed(&[("a", running(1, 2))])).contains(&KEPT));
    }
}

#[test]
fn an_ending_or_release_only_a_refused_change_could_make_breaks_refused() {
    let mut failed = claimed_a();
    failed.push(fail("a", 1, at(40, 50), refused()));
    let last = agreed(&[("a", at_fence(Phase::Failed, 1, 3))]);
    assert!(broken(failed, last).contains(&REFUSED));
    let mut released = claimed_a();
    released.push(retry("a", 1, at(40, 50), refused()));
    let last = agreed(&[("a", at_fence(Phase::Waiting, 1, 3))]);
    assert!(broken(released, last).contains(&REFUSED));
    let cancelled = vec![
        create("a", at(0, 10), done(())),
        cancel("a", 0, at(20, 30), refused()),
    ];
    let last = agreed(&[("a", at_fence(Phase::Cancelled, 0, 2))]);
    assert!(broken(cancelled, last).contains(&REFUSED));
    // A retry whose retries ran out fails its Flow, and a transition whose
    // outcome is unknown may have let it go.
    let mut retried = claimed_a();
    retried.push(retry("a", 1, at(40, 50), done(())));
    let last = agreed(&[("a", at_fence(Phase::Failed, 1, 3))]);
    assert!(!broken(retried, last).contains(&REFUSED));
    let mut moved = claimed_a();
    moved.push(transition("a", 1, at(40, 50), unknown()));
    let last = agreed(&[("a", at_fence(Phase::Waiting, 1, 3))]);
    assert!(!broken(moved, last).contains(&REFUSED));
}

#[test]
fn a_stale_lease_that_ends_or_lets_go_breaks_stale() {
    for kind in [
        Change::Fail,
        Change::Retry,
        Change::Transition,
        Change::Cancel,
    ] {
        let mut ops = claimed_a();
        ops.push(claim(at(40, 50), done(vec![lease("a", 2)])));
        ops.push(change(kind, "a", 1, at(60, 70), done(())));
        assert!(
            broken(ops, agreed(&[("a", running(2, 3))])).contains(&STALE),
            "{kind:?}"
        );
    }
}

#[test]
fn a_claim_after_an_ending_or_two_endings_break_final() {
    let reclaimed = vec![
        create("a", at(0, 10), done(())),
        cancel("a", 0, at(20, 30), done(())),
        claim(at(40, 50), done(vec![lease("a", 1)])),
    ];
    let last = agreed(&[("a", at_fence(Phase::Cancelled, 0, 2))]);
    assert!(broken(reclaimed, last).contains(&FINAL));
    let mut two = claimed_a();
    two.push(complete("a", 1, at(40, 50), done(())));
    two.push(fail("a", 1, at(55, 60), done(())));
    assert!(broken(two, agreed(&[("a", completed(1, 3))])).contains(&FINAL));
    // A retry's answer does not say whether it failed the Flow; a read does.
    let mut seen_failed = claimed_a();
    seen_failed.push(retry("a", 1, at(32, 38), done(())));
    seen_failed.push(read("a", at(40, 45), at_fence(Phase::Failed, 1, 3)));
    seen_failed.push(claim(at(50, 60), done(vec![lease("a", 2)])));
    let last = agreed(&[("a", at_fence(Phase::Failed, 1, 3))]);
    assert!(broken(seen_failed, last).contains(&FINAL));
    let mut read_again = claimed_a();
    read_again.push(fail("a", 1, at(32, 38), done(())));
    read_again.push(read("a", at(40, 45), at_fence(Phase::Failed, 1, 3)));
    read_again.push(read("a", at(50, 55), at_fence(Phase::Failed, 1, 4)));
    let last = agreed(&[("a", at_fence(Phase::Failed, 1, 3))]);
    assert!(broken(read_again, last).contains(&FINAL));
}

#[test]
fn a_read_behind_a_release_or_ending_done_before_it_breaks_current() {
    for change_done in [
        retry("a", 1, at(40, 50), done(())),
        transition("a", 1, at(40, 50), done(())),
        cancel("a", 1, at(40, 50), done(())),
    ] {
        let mut ops = claimed_a();
        ops.push(change_done);
        ops.push(read("a", at(60, 70), running(1, 2)));
        let last = agreed(&[("a", at_fence(Phase::Cancelled, 1, 3))]);
        assert!(broken(ops, last).contains(&CURRENT));
    }
}

#[test]
fn a_read_ahead_of_a_release_or_ending_breaks_current() {
    let mut early_release = claimed_a();
    early_release.push(read("a", at(35, 38), at_fence(Phase::Waiting, 1, 3)));
    early_release.push(retry("a", 1, at(40, 50), done(())));
    let last = agreed(&[("a", at_fence(Phase::Waiting, 1, 3))]);
    assert!(broken(early_release, last).contains(&CURRENT));
    let mut early_fail = claimed_a();
    early_fail.push(read("a", at(35, 38), at_fence(Phase::Failed, 1, 3)));
    early_fail.push(fail("a", 1, at(40, 50), done(())));
    let last = agreed(&[("a", at_fence(Phase::Failed, 1, 3))]);
    assert!(broken(early_fail, last).contains(&CURRENT));
    let early_cancel = vec![
        create("a", at(0, 10), done(())),
        read("a", at(12, 15), at_fence(Phase::Cancelled, 0, 2)),
        cancel("a", 0, at(20, 30), done(())),
    ];
    let last = agreed(&[("a", at_fence(Phase::Cancelled, 0, 2))]);
    assert!(broken(early_cancel, last).contains(&CURRENT));
}
