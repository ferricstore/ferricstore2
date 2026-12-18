//! A deadline's edges, on a fixed clock.

use std::cell::Cell;

use crate::commands::flow::Term;

use super::{Late, admit, check};

const NOW: i64 = 1_800_000_000_000;

fn args(deadline: Term) -> Term {
    Term::Map(vec![
        (b"id".to_vec(), Term::text("f1")),
        (b"deadline_ms".to_vec(), deadline),
    ])
}

fn check_at(args: &Term, now: i64) -> Result<(), Late> {
    check(args, || now)
}

#[test]
fn a_deadline_passes_only_once_the_clock_is_beyond_it() {
    assert_eq!(check_at(&args(Term::Int(NOW + 1)), NOW), Ok(()));
    assert_eq!(
        check_at(&args(Term::Int(NOW)), NOW),
        Ok(()),
        "not yet passed"
    );
    assert_eq!(
        check_at(&args(Term::Int(NOW - 1)), NOW),
        Err(Late::Exceeded)
    );
    assert_eq!(check_at(&args(Term::Int(1)), NOW), Err(Late::Exceeded));
}

#[test]
fn zero_is_no_deadline_and_a_negative_or_other_value_is_invalid() {
    assert_eq!(check_at(&args(Term::Int(0)), NOW), Ok(()));
    assert_eq!(check_at(&args(Term::Int(-1)), NOW), Err(Late::Invalid));
    assert_eq!(check_at(&args(Term::text("soon")), NOW), Err(Late::Invalid));
    assert_eq!(check_at(&args(Term::Nil), NOW), Err(Late::Invalid));
    assert_eq!(check_at(&Term::Map(Vec::new()), NOW), Ok(()));
}

#[test]
fn an_admitted_request_loses_only_its_deadline() {
    let bare = Term::Map(vec![(b"id".to_vec(), Term::text("f1"))]);
    assert_eq!(admit(args(Term::Int(0)), || NOW), Ok(bare.clone()));
    assert_eq!(admit(args(Term::Int(NOW)), || NOW), Ok(bare.clone()));
    assert_eq!(admit(bare.clone(), || NOW), Ok(bare));
    assert_eq!(admit(args(Term::Int(NOW - 1)), || NOW), Err(Late::Exceeded));
    assert_eq!(admit(args(Term::Nil), || NOW), Err(Late::Invalid));
}

#[test]
fn the_clock_is_read_only_for_a_positive_deadline() {
    let reads = Cell::new(0_u32);
    let clock = || {
        reads.set(reads.get() + 1);
        NOW
    };
    assert_eq!(check(&args(Term::Int(0)), clock), Ok(()));
    assert_eq!(check(&Term::Map(Vec::new()), clock), Ok(()));
    assert_eq!(check(&Term::Nil, clock), Ok(()));
    assert_eq!(check(&args(Term::text("soon")), clock), Err(Late::Invalid));
    assert_eq!(reads.get(), 0, "no deadline to compare with the clock");
    assert_eq!(check(&args(Term::Int(NOW - 1)), clock), Err(Late::Exceeded));
    assert_eq!(reads.get(), 1);
}

#[test]
fn a_refusal_keeps_elixirs_words_and_codes() {
    assert_eq!(Late::Exceeded.code(), "deadline_exceeded");
    assert_eq!(Late::Invalid.code(), "invalid_deadline");
    assert_eq!(
        Late::Exceeded.error().to_string(),
        "ERR native request deadline exceeded"
    );
    assert_eq!(
        Late::Invalid.error().to_string(),
        "ERR native request deadline must be a non-negative integer"
    );
}
