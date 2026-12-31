//! The log takes what a change changed, and a member that applies it has
//! the Flow its leader has (ADR-059).

use wf_application::commands::flow::Term;
use wf_consensus::group::{LISTS, OLDEST, RELEASES};

use super::super::super::command::{Logged, RoundLog};
use super::super::super::image::decode_one_with;
use pair::{Pair, TestResult, bin, list, records};

#[cfg(test)]
mod freed;
mod freed_on_disk;
#[cfg(test)]
mod pair;
#[cfg(test)]
mod random;

/// What the next small change of a large Flow may take in the log.
const SMALL: usize = 1_024;

/// Ten values of 10 KiB, set by signals.
fn ten_values(pair: &mut Pair) -> TestResult {
    for n in 0..10 {
        let values = Term::Map(vec![(format!("v{n}").into_bytes(), bin(&[b'x'; 10_240]))]);
        pair.run(
            "FLOW.SIGNAL",
            vec![("signal", bin(b"set")), ("values", values)],
        )?;
    }
    Ok(())
}

#[test]
fn a_signal_to_a_flow_with_large_values_logs_the_signal() -> TestResult {
    let mut pair = Pair::with_flow()?;
    ten_values(&mut pair)?;
    let key = ("idempotency_key", bin(b"evt-1"));
    let taken = pair.run("FLOW.SIGNAL", vec![("signal", bin(b"tick")), key])?;
    assert!(taken < SMALL, "{taken} bytes for one more signal key");
    pair.same()
}

#[test]
fn a_value_set_again_logs_that_value() -> TestResult {
    let mut pair = Pair::with_flow()?;
    ten_values(&mut pair)?;
    for round in 0..3 {
        let values = Term::Map(vec![(b"small".to_vec(), bin(&[b'a' + round; 20]))]);
        let fields = vec![
            ("signal", bin(b"tick")),
            ("values", values),
            ("override_values", list(&[b"small"])),
        ];
        let taken = pair.run("FLOW.SIGNAL", fields)?;
        assert!(taken < SMALL, "{taken} bytes for a value of twenty");
    }
    let put = vec![
        ("value", bin(b"put")),
        ("owner_flow_id", bin(b"f")),
        ("name", bin(b"small")),
        ("override", Term::Bool(true)),
    ];
    let taken = pair.run_on(None, "FLOW.VALUE.PUT", put)?;
    assert!(taken < SMALL, "{taken} bytes for a value of three");
    pair.same()
}

#[test]
fn a_move_of_a_flow_with_a_large_payload_logs_the_move() -> TestResult {
    let mut pair = Pair::with_payload(40_000)?;
    let fields = vec![
        ("signal", bin(b"go")),
        ("if_state", bin(b"queued")),
        ("transition_to", bin(b"next")),
    ];
    let taken = pair.run("FLOW.SIGNAL", fields)?;
    assert!(taken < SMALL, "{taken} bytes for a move");
    pair.same()
}

#[test]
fn an_effect_logs_itself_and_not_those_before() -> TestResult {
    let mut pair = Pair::with_flow()?;
    pair.claim()?;
    let mut most = 0;
    for n in 0..200 {
        let key = format!("k{n}").into_bytes();
        most = most.max(pair.reserve(&key)?);
        most = most.max(pair.confirm(&key)?);
    }
    assert!(most < 2 * SMALL, "{most} bytes for one effect");
    pair.same()
}

#[test]
fn a_child_that_ends_logs_itself_in_its_parent() -> TestResult {
    let mut pair = Pair::with_flow()?;
    pair.claim()?;
    pair.spawn(400)?;
    let mut most = 0;
    for n in 0..400 {
        most = most.max(pair.end_child(n)?);
    }
    assert!(most < SMALL, "{most} bytes for one child's end");
    pair.same()
}

/// One more signal with a key of its own.
fn tick(key: &[u8]) -> Vec<(&'static str, Term)> {
    vec![("signal", bin(b"tick")), ("idempotency_key", bin(key))]
}

/// The images of the Flows a log puts.
fn images(log: RoundLog) -> TestResult<Vec<Vec<u8>>> {
    let mut images = Vec::new();
    for record in records(log)? {
        if let Some(Logged::Put { image, .. }) = Logged::decode(&record) {
            images.push(image);
        }
    }
    Ok(images)
}

#[test]
fn a_member_that_has_another_flow_refuses_a_change_and_keeps_its_own() -> TestResult {
    let mut pair = Pair::with_flow()?;
    ten_values(&mut pair)?;
    let before = pair.member.flows()?;
    // The first of two never comes.
    let _lost = pair.lead(Some(b"f"), "FLOW.SIGNAL", tick(b"one"))?;
    let (second, _) = pair.lead(Some(b"f"), "FLOW.SIGNAL", tick(b"two"))?;
    let refused = pair.follow(second);
    assert!(refused.is_err(), "a change was put on another Flow");
    assert!(pair.member.flows()? == before, "the member's Flow changed");
    Ok(())
}

#[test]
fn a_group_below_the_level_logs_the_flow_whole() -> TestResult {
    for (level, small) in [(OLDEST, false), (RELEASES, false), (LISTS, true)] {
        let mut pair = Pair::grouped(level)?;
        pair.run("FLOW.CREATE", vec![("type", bin(b"jobs"))])?;
        ten_values(&mut pair)?;
        let taken = pair.run("FLOW.SIGNAL", tick(b"one"))?;
        assert_eq!(taken < SMALL, small, "level {level}: {taken} bytes");
        assert!(small || taken > 100_000, "level {level}: {taken} bytes");
        pair.same()?;
    }
    Ok(())
}

#[test]
fn a_node_alone_says_the_level_before_it_leaves_the_older_form() -> TestResult {
    let mut pair = Pair::with_flow()?;
    let small = Term::Map(vec![(b"v".to_vec(), bin(&[b'x'; 200]))]);
    pair.run(
        "FLOW.SIGNAL",
        vec![("signal", bin(b"set")), ("values", small)],
    )?;
    for n in 0..8 {
        pair.run("FLOW.SIGNAL", tick(format!("small-{n}").as_bytes()))?;
        // As long as Flows are small, the release before can take over.
        assert_eq!(pair.leader.state.take_level_note(), None, "signal {n}");
        assert_eq!(pair.leader.state.stored_level(), OLDEST, "signal {n}");
    }
    ten_values(&mut pair)?;
    pair.run("FLOW.SIGNAL", tick(b"large"))?;
    assert_eq!(pair.leader.state.stored_level(), LISTS);
    let note = pair.leader.state.take_level_note();
    assert_eq!(note, Some(Logged::Level(LISTS)));
    // It is said once; from then on every change is told.
    pair.run("FLOW.SIGNAL", tick(b"larger"))?;
    assert_eq!(pair.leader.state.take_level_note(), None);
    pair.same()
}

#[test]
fn a_change_cut_short_or_broken_is_no_flow() -> TestResult {
    let mut pair = Pair::with_flow()?;
    ten_values(&mut pair)?;
    pair.claim()?;
    for key in [b"one", b"two"] {
        pair.reserve(key)?;
    }
    let mut fields = pair.leased()?;
    fields.push(("effect_key", bin(b"one")));
    let (log, _) = pair.lead(Some(b"f"), "FLOW.EFFECT.CONFIRM", fields)?;
    let images = images(log)?;
    let image = images.first().ok_or("no image")?;
    assert!(image.len() < 2 * SMALL, "{} bytes", image.len());
    let member = &pair.member.state;
    let decode = |image: &[u8]| member.read_change(image);
    assert!(decode(image).is_some());
    assert!(decode_one_with(image, None).is_none(), "without the Flow");
    for length in 0..image.len() {
        let cut = image.get(..length).unwrap_or_default();
        assert!(decode(cut).is_none(), "{length} of {} bytes", image.len());
    }
    // Whatever one byte says, it is an answer and not a panic.
    for at in 0..image.len() {
        for bit in [0x01, 0x80] {
            let mut broken = image.clone();
            if let Some(byte) = broken.get_mut(at) {
                *byte ^= bit;
            }
            let _answer = decode(&broken);
        }
    }
    Ok(())
}
