//! The checker's rules, each held to a history that breaks it and to one
//! that keeps every rule (ADR-045).

use std::collections::BTreeMap;
use std::time::Duration;

use crate::checker::{AGREE, CURRENT, FENCES, FINAL, KEPT, REFUSED, STALE, check};
use crate::history::{Act, History, Lease, Op, Outcome, Phase, Seen, Span};

fn at(start: u64, end: u64) -> Span {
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

fn done<T>(value: T) -> Outcome<T> {
    Outcome::Done(value)
}

fn refused<T>() -> Outcome<T> {
    Outcome::Refused("REROUTE".to_owned())
}

fn unknown<T>() -> Outcome<T> {
    Outcome::Unknown("no answer".to_owned())
}

fn create(flow: &str, span: Span, outcome: Outcome<()>) -> Op {
    op(
        span,
        Act::Create {
            flow: flow.to_owned(),
            outcome,
        },
    )
}

fn lease(flow: &str, fence: u64) -> Lease {
    Lease {
        flow: flow.to_owned(),
        fence,
        token: format!("w:{fence}"),
    }
}

fn claim(span: Span, outcome: Outcome<Vec<Lease>>) -> Op {
    op(span, Act::Claim { outcome })
}

fn complete(flow: &str, fence: u64, span: Span, outcome: Outcome<()>) -> Op {
    op(
        span,
        Act::Complete {
            flow: flow.to_owned(),
            fence,
            outcome,
        },
    )
}

fn extend(flow: &str, fence: u64, span: Span, outcome: Outcome<()>) -> Op {
    op(
        span,
        Act::Extend {
            flow: flow.to_owned(),
            fence,
            outcome,
        },
    )
}

fn read(flow: &str, span: Span, seen: Seen) -> Op {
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
        phase: Phase::Queued,
        fence: 0,
        version,
    }
}

const fn running(fence: u64, version: u64) -> Seen {
    Seen::Present {
        phase: Phase::Running,
        fence,
        version,
    }
}

const fn completed(fence: u64, version: u64) -> Seen {
    Seen::Present {
        phase: Phase::Completed,
        fence,
        version,
    }
}

/// Three members whose last reads are `flows`.
fn agreed(flows: &[(&str, Seen)]) -> Vec<BTreeMap<String, Seen>> {
    let read: BTreeMap<String, Seen> = flows
        .iter()
        .map(|(flow, seen)| ((*flow).to_owned(), *seen))
        .collect();
    vec![read.clone(), read.clone(), read]
}

/// The rules `ops` and `last` break, each once.
fn broken(ops: Vec<Op>, last: Vec<BTreeMap<String, Seen>>) -> Vec<&'static str> {
    let mut rules: Vec<&'static str> = check(&History { ops, last })
        .iter()
        .map(|broken| broken.rule)
        .collect();
    rules.sort_unstable();
    rules.dedup();
    rules
}

/// One Flow, `a`, created and claimed with fence 1.
fn claimed_a() -> Vec<Op> {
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
