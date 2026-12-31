//! A retention `Expire` is encoded into the round's flat slab like a fast-path
//! record, so the round keeps its zero-copy wrap and logs the bytes a mixed
//! round does.

use wf_application::commands::queue::Partition;
use wf_consensus::group::Proposal;

use super::super::{Logged, RoundLog, take_records};
use crate::supervision::shard::sink;

/// A replicated group's `[NORMAL, epoch_be]` proposal header (epoch 7).
const GROUP_PREFIX: [u8; 9] = [1, 0, 0, 0, 0, 0, 0, 0, 7];

#[test]
fn a_round_that_starts_with_an_expire_wraps_zero_copy_with_the_group_prefix() -> Result<(), String>
{
    let partition = Partition::parse(b"tenant");
    let expire = Logged::Expire {
        now: 9,
        keys: vec![(partition.clone(), b"flow-0".to_vec())],
    };
    let create = Logged::Create {
        now: 1,
        partition: partition.clone(),
        id: b"flow-1".to_vec(),
        flow_type: b"jobs".to_vec(),
        state: b"ready".to_vec(),
        run_at: Some(5),
        payload: Some(b"p".to_vec()),
        priority: 2,
    };
    let mut round = RoundLog::default();
    round.set_group_prefix(Some(GROUP_PREFIX));
    round.push(expire.clone());
    let shape = (b"jobs".as_slice(), b"ready".as_slice(), Some(5), 2);
    round.push_create_raw(1, &partition, b"flow-1", shape, Some(b"p"));
    if round.raw_prefix != 9 || !round.other.is_empty() || round.raw_count != 2 {
        return Err("the Expire keeps the reserved prefix and the flat slab".into());
    }
    if round.raw_bytes.get(..9) != Some(GROUP_PREFIX.as_slice()) {
        return Err("the flat slab starts with the group prefix".into());
    }
    let legacy = [expire, Logged::Raw(create.encode().ok_or("create")?)];
    let body = sink::proposal(&legacy).ok_or("proposal")?;
    if round.raw_bytes.get(9..) != Some(body.as_slice()) {
        return Err("the flat slab's records differ from the mixed round's proposal".into());
    }
    let wrapped = Proposal::from_prefixed_vec(round.raw_bytes.clone()).ok_or("not a proposal")?;
    if Some(wrapped.bytes()) != round.raw_bytes.get(1..) {
        return Err("the proposal holds the slab's bytes".into());
    }
    Ok(())
}

#[test]
fn a_round_with_delta_records_stays_flat_and_matches_mixed_proposal() -> Result<(), String> {
    let partition = Partition::parse(b"tenant");
    let delta = Logged::Delta(super::super::delta::DeltaLogged::ExtendLease {
        now: 123,
        partition: partition.clone(),
        id: b"flow-9".to_vec(),
        token: b"tok".to_vec(),
        fence: 1,
        lease_ms: 5_000,
    });
    let mut round = RoundLog::default();
    round.set_group_prefix(Some(GROUP_PREFIX));
    round.push(delta.clone());
    if !round.other.is_empty() || round.raw_count != 1 || round.raw_prefix != 9 {
        return Err("Logged::Delta must stay in the flat raw_bytes slab".into());
    }
    let expected = sink::proposal(&[delta]).ok_or("proposal")?;
    if round.raw_bytes.get(9..) != Some(expected.as_slice()) {
        return Err("flat Delta encoding differs from mixed proposal".into());
    }
    Ok(())
}

#[test]
fn empty_expire_refuses_to_encode() {
    let empty = Logged::Expire {
        now: 1,
        keys: Vec::new(),
    };
    assert_eq!(empty.encode(), None);
}

/// Xorshift; deterministic so a failure replays.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: usize) -> usize {
        let bound = u64::try_from(bound.max(1)).unwrap_or(u64::MAX);
        usize::try_from(self.next() % bound).unwrap_or(0)
    }

    fn bytes(&mut self, fill: u8, most: usize) -> Vec<u8> {
        vec![fill; self.below(most.saturating_add(1))]
    }
}

fn random_expire(rng: &mut Rng) -> Logged {
    let keys = (0..=rng.below(64))
        .map(|_| {
            let partition = if rng.below(2) == 0 {
                Partition::Auto(u8::try_from(rng.below(8)).unwrap_or(0))
            } else {
                Partition::Named(rng.bytes(b't', 24))
            };
            let mut id = rng.bytes(b'i', 255);
            id.push(b'!');
            (partition, id)
        })
        .collect();
    Logged::Expire {
        now: rng.next(),
        keys,
    }
}

/// A fast-path record, as the shard pushes it already encoded.
fn random_fast(rng: &mut Rng) -> Logged {
    let partition = Partition::Named(rng.bytes(b'p', 16));
    let id = rng.bytes(b'f', 40);
    let change = match rng.below(3) {
        0 => Logged::Create {
            now: rng.next(),
            partition,
            id,
            flow_type: b"jobs".to_vec(),
            state: b"ready".to_vec(),
            run_at: (rng.below(2) == 0).then(|| rng.next()),
            payload: (rng.below(2) == 0).then(|| rng.bytes(7, 300)),
            priority: 2,
        },
        1 => Logged::Claim {
            now: rng.next(),
            partition,
            id,
            expected_state: b"ready".to_vec(),
            worker: rng.bytes(b'w', 12),
            token: rng.bytes(b'k', 20),
            lease_ms: rng.next(),
            reclaim: rng.below(2) == 0,
        },
        _ => Logged::Complete {
            now: rng.next(),
            partition,
            id,
            token: rng.bytes(b'k', 20),
            fence: rng.next(),
            result: (rng.below(2) == 0).then(|| rng.bytes(9, 300)),
        },
    };
    Logged::Raw(change.encode().unwrap_or_default())
}

/// Up to 40 pushes of fast records and Expires; a third of the sequences
/// also hold a Marker or a Put, which force a flush to the mixed form.
fn random_sequence(rng: &mut Rng) -> Vec<Logged> {
    let forcing = rng.below(3) == 0;
    (0..rng.below(41))
        .map(|_| match rng.below(9) {
            0 if forcing => random_unflat(rng),
            1..=4 => random_expire(rng),
            5 => Logged::Unnamed {
                partition: Partition::Named(rng.bytes(b'p', 16)),
                id: rng.bytes(b'i', 24),
                versions: vec![(b'n', rng.bytes(b'n', 9), rng.next())],
            },
            _ => random_fast(rng),
        })
        .collect()
}

/// A record with no flat form: it ends the flat slab and takes `other`.
fn random_unflat(rng: &mut Rng) -> Logged {
    if rng.below(2) == 0 {
        Logged::Marker {
            snapshot: rng.next(),
            shard: 1,
        }
    } else {
        Logged::Put {
            partition: Partition::Named(rng.bytes(b'p', 16)),
            image: rng.bytes(b'm', 120),
        }
    }
}

/// Pushes `sequence` through `RoundLog::push` and holds its records, bytes and
/// flatness against a legacy log whose `other` is the sequence itself.
fn check_sequence(sequence: &[Logged], prefix: Option<[u8; 9]>) -> Result<(), String> {
    let mut round = RoundLog::default();
    round.set_group_prefix(prefix);
    for change in sequence {
        round.push(change.clone());
    }
    let legacy = RoundLog {
        other: sequence.to_vec(),
        ..RoundLog::default()
    };
    let expected = take_records(sequence.to_vec(), usize::MAX).ok_or("legacy records")?;
    let flat = !sequence
        .iter()
        .any(|change| matches!(change, Logged::Marker { .. } | Logged::Put { .. }));
    if round.other.is_empty() != flat || round.has_create() != legacy.has_create() {
        return Err(format!("flat {flat}: {} others", round.other.len()));
    }
    let records = if flat {
        round.raw_slices().map(<[u8]>::to_vec).collect()
    } else if round.raw_count == 0 && round.raw_bytes.is_empty() {
        take_records(round.other.clone(), usize::MAX).ok_or("mixed records")?
    } else {
        return Err("a mixed round holds no packed records".into());
    };
    if records != expected {
        return Err("the pushed round's records differ from the legacy round's".into());
    }
    if flat {
        check_flat_bytes(&round, sequence, prefix)?;
    }
    Ok(())
}

fn check_flat_bytes(
    round: &RoundLog,
    sequence: &[Logged],
    prefix: Option<[u8; 9]>,
) -> Result<(), String> {
    let lead = prefix
        .filter(|_| !sequence.is_empty())
        .map_or(0, |p| p.len());
    let body = sink::proposal(sequence).ok_or("proposal")?;
    if round.raw_prefix != lead || round.raw_count != sequence.len() {
        return Err(format!(
            "prefix {} count {}",
            round.raw_prefix, round.raw_count
        ));
    }
    if round.raw_bytes.get(lead..) != Some(body.as_slice()) {
        return Err("the flat slab differs from the legacy proposal".into());
    }
    if lead > 0 && round.raw_bytes.get(..lead) != prefix.as_ref().map(<[u8; 9]>::as_slice) {
        return Err("the flat slab lost its group prefix".into());
    }
    Ok(())
}

#[test]
fn flat_and_mixed_rounds_log_identical_bytes_for_random_sequences() -> Result<(), String> {
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    for case in 0..400 {
        let sequence = random_sequence(&mut rng);
        for prefix in [None, Some(GROUP_PREFIX)] {
            check_sequence(&sequence, prefix)
                .map_err(|why| format!("case {case}, prefix {prefix:?}: {why}"))?;
        }
    }
    Ok(())
}

#[test]
fn reserve_raw_tops_up_exactly_after_a_flat_expire() -> Result<(), String> {
    let partition = Partition::parse(b"tenant");
    // A sweep's Expire is much bigger than the record the estimate still has to fit,
    // so doubling would overshoot the exact top-up.
    let expire = Logged::Expire {
        now: 9,
        keys: (0..8)
            .map(|n| (partition.clone(), format!("flow-{n}").into_bytes()))
            .collect(),
    };
    let shape = (b"jobs".as_slice(), b"ready".as_slice(), Some(5), 2);
    let create = |round: &mut RoundLog| {
        round.push_create_raw(1, &partition, b"flow-9", shape, Some(b"p"));
    };
    // What the create adds to the slab, measured on a scratch log.
    let mut scratch = RoundLog::default();
    scratch.push(expire.clone());
    let flat_len = scratch.raw_bytes.len();
    create(&mut scratch);
    let need = scratch.raw_bytes.len().saturating_sub(flat_len);

    // The sweep's Expire is written first, then the estimate tops the slab up once.
    let mut round = RoundLog::default();
    round.push(expire);
    let len = round.raw_bytes.len();
    if need >= len {
        return Err("the Expire must be bigger than the create".into());
    }
    round.reserve_raw(need);
    if round.raw_bytes.capacity() != len.saturating_add(need) {
        return Err(format!(
            "capacity {} for {len} held and {need} to come",
            round.raw_bytes.capacity()
        ));
    }
    let before = round.raw_bytes.as_ptr();
    create(&mut round);
    if round.raw_bytes.as_ptr() != before || round.raw_bytes.len() != len.saturating_add(need) {
        return Err("the topped-up slab was moved by the record it was sized for".into());
    }

    // A fresh grouped round still reserves its 9-byte prefix with the records.
    let mut grouped = RoundLog::default();
    grouped.set_group_prefix(Some(GROUP_PREFIX));
    grouped.reserve_raw(need);
    if grouped.raw_bytes.capacity() < need.saturating_add(GROUP_PREFIX.len()) {
        return Err("a grouped round reserves its prefix and its records".into());
    }

    // A mixed round keeps no slab.
    let mut mixed = RoundLog::default();
    mixed.push(Logged::Marker {
        snapshot: 7,
        shard: 1,
    });
    mixed.reserve_raw(need);
    if mixed.raw_bytes.capacity() != 0 {
        return Err("a mixed round reserves no slab".into());
    }
    Ok(())
}
