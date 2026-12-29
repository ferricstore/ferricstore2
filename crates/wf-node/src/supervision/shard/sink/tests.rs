//! A replicated round that holds a `Put` is encoded from its changes; the fast-path records
//! already in it (`Logged::Raw`) go into the proposal as they are, not as a clone of each.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use wf_application::commands::queue::Partition;
use wf_domain::workflow::{DirectCreate, create_direct};
use wf_types::identity::RecordId;
use wf_types::version::TimestampMillis;

use super::super::command::{Logged, RoundLog, shared::raw_clones};
use super::super::image::{self, Kept};
use super::codec::{proposal_with_prefix, proposal_with_prefix_owned};
use super::{Backlog, Pending, Sink, proposal};

fn partition() -> Partition {
    Partition::parse(b"tenant")
}

fn group_sink() -> Sink {
    Sink::Group {
        proposer: Arc::new(OnceLock::new()),
        poisoned: Arc::new(AtomicBool::new(false)),
        completions: Arc::from(Vec::new()),
        committed_seqs: Arc::from(Vec::new()),
        max_entry_bytes: usize::MAX,
        backlog: Backlog::new(usize::MAX),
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

/// Two real after-images sharing a payload so `RUN`-coalescing fires in
/// `take_records`.
fn shared_payload_puts() -> Option<Vec<Logged>> {
    let payload = vec![0xAB_u8; 64];
    let mut puts = Vec::with_capacity(2);
    for id in [b"shared-1".as_slice(), b"shared-2".as_slice()] {
        let record = create_direct(
            None,
            DirectCreate {
                id: RecordId::new(id.to_vec()).ok()?,
                now: TimestampMillis::new(10),
                workflow_type: b"jobs",
                state: b"queued",
                run_at: None,
                payload: Some(payload.clone()),
            },
        )
        .ok()?;
        let image = image::encode_one(&partition(), id, 0, (&record, None, None), Kept::Resident)?;
        puts.push(Logged::Put {
            partition: partition(),
            image,
        });
    }
    Some(puts)
}

/// Rounds of every shape the sink sees: empty, only fast-path records after a marker (no `Put`),
/// a `Put` at the head, in the middle, alone, and consecutive `Put`s sharing a payload (`RUN`).
fn rounds() -> Result<Vec<Vec<Logged>>, String> {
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
    let mut coalesced = shared_payload_puts().ok_or("shared_payload_puts failed")?;
    if coalesced.len() != 2 {
        return Err("expected two shared-payload Puts".into());
    }
    coalesced.extend(
        mixed
            .iter()
            .filter(|c| matches!(c, Logged::Raw(_)))
            .cloned(),
    );
    Ok(vec![
        Vec::new(),
        markered,
        head,
        mixed,
        vec![put()],
        coalesced,
    ])
}

#[test]
fn the_owned_proposal_is_the_borrowed_one_byte_for_byte() -> Result<(), String> {
    for prefix in [&[][..], &[1_u8, 0, 0, 0, 0, 0, 0, 0, 2][..]] {
        for (kind, round) in rounds()?.into_iter().enumerate() {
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

#[test]
fn what_the_group_has_not_committed_waits_for_the_disk() {
    let sink = group_sink();
    // What another member sent waits in the log.
    let sent = Arc::new(AtomicU64::new(0));
    let queued = Arc::clone(&sent);
    let waiting = sink.waiting(move || queued.load(Ordering::Relaxed));
    assert_eq!(waiting(), 0);
    let Sink::Group { backlog, .. } = &sink else {
        return;
    };
    let proposed = backlog.add(60);
    let more = backlog.add(40);
    assert_eq!(waiting(), 100);
    drop(proposed);
    assert_eq!(waiting(), 40);
    // Most of it is in both, on its way from one to the other.
    sent.store(30, Ordering::Relaxed);
    assert_eq!(waiting(), 40);
    drop(more);
    assert_eq!(waiting(), 30);
    sent.store(0, Ordering::Relaxed);
    assert_eq!(waiting(), 0);
}
