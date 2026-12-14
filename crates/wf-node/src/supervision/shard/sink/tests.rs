//! A replicated round that holds a `Put` is encoded from its changes; the fast-path records
//! already in it (`Logged::Raw`) go into the proposal as they are, not as a clone of each.

use std::sync::atomic::AtomicBool;
use std::sync::{Arc, OnceLock};

use wf_application::commands::queue::Partition;

use super::super::command::{Logged, RoundLog, shared::raw_clones};
use super::codec::{proposal_with_prefix, proposal_with_prefix_owned};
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

/// Rounds of every shape the sink sees: empty, only fast-path records after a marker (no `Put`),
/// a `Put` at the head, in the middle and alone.
fn rounds() -> Vec<Vec<Logged>> {
    let put = || Logged::Put {
        partition: partition(),
        image: vec![9_u8; 40],
    };
    let mixed = mixed_round().other;
    let mut head = vec![put()];
    head.extend(
        mixed
            .iter()
            .filter(|c| matches!(c, Logged::Raw(_)))
            .cloned(),
    );
    let markered: Vec<Logged> = std::iter::once(Logged::Marker {
        snapshot: 7,
        shard: 1,
    })
    .chain(
        mixed
            .iter()
            .filter(|c| matches!(c, Logged::Raw(_)))
            .cloned(),
    )
    .collect();
    vec![Vec::new(), markered, head, mixed, vec![put()]]
}

#[test]
fn the_owned_proposal_is_the_borrowed_one_byte_for_byte() -> Result<(), String> {
    for prefix in [&[][..], &[1_u8, 0, 0, 0, 0, 0, 0, 0, 2][..]] {
        for (kind, round) in rounds().into_iter().enumerate() {
            let borrowed = proposal_with_prefix(prefix, &round);
            let owned = proposal_with_prefix_owned(prefix, round);
            if owned != borrowed || owned.is_none() {
                return Err(format!(
                    "round {kind} with a {}-byte prefix: {owned:?} != {borrowed:?}",
                    prefix.len()
                ));
            }
        }
    }
    Ok(())
}
