//! A replicated round that holds a `Put` is encoded from its changes; the fast-path records
//! already in it (`Logged::Raw`) go into the proposal as they are, not as a clone of each.

use std::sync::atomic::AtomicBool;
use std::sync::{Arc, OnceLock};

use wf_application::commands::queue::Partition;

use super::super::command::{Logged, RoundLog, shared::raw_clones};
use super::{Pending, Sink, proposal};

fn partition() -> Partition {
    Partition::parse(b"tenant")
}

fn group_sink() -> Sink {
    Sink::Group {
        proposer: Arc::new(OnceLock::new()),
        poisoned: Arc::new(AtomicBool::new(false)),
        completions: Arc::from(Vec::new()),
        committed_seqs: Arc::from(Vec::new()),
    }
}

/// Fast-path creates, one `Put` (an after-image from a slow-path command), fast-path completes:
/// the shape of a round that mixes both paths. The records after the `Put` are `Logged::Raw`.
fn mixed_round() -> RoundLog {
    let mut round = RoundLog::default();
    let shape = (b"jobs".as_slice(), b"ready".as_slice(), Some(5), 2);
    for index in 0..3_u8 {
        let id = [b'f', index];
        round.push_create_raw(1, &partition(), &id, shape, Some(b"payload"));
    }
    round.push(Logged::Put {
        partition: partition(),
        image: vec![9_u8; 64],
    });
    for index in 0..2_u8 {
        let id = [b'f', index];
        round.push_complete_raw(3, &partition(), &id, b"token-1", 4, Some(b"result"));
    }
    round
}

#[test]
fn a_put_bearing_round_moves_its_raw_records_into_the_proposal() -> Result<(), String> {
    let round = mixed_round();
    if round.other.len() != 6 || !round.other.iter().any(|c| matches!(c, Logged::Put { .. })) {
        return Err(format!(
            "the round is not mixed: {} changes",
            round.other.len()
        ));
    }
    let expected = proposal(&round.other).ok_or("no proposal")?;
    let cloned_by_expected = raw_clones::take();
    if cloned_by_expected == 0 {
        return Err("the borrowed encoding is the clone this test must see".into());
    }
    let Some(Pending::Proposed(body)) = group_sink().take_round(round, 1) else {
        return Err("a group round without a proposer is proposed as bytes".into());
    };
    if body != expected {
        return Err("the proposal differs from the changes' records".into());
    }
    let cloned = raw_clones::take();
    if cloned != 0 {
        return Err(format!(
            "{cloned} raw records were cloned into the proposal"
        ));
    }
    Ok(())
}
