use wf_application::commands::flow::governance::limit::Configuration;
use wf_application::commands::queue::Partition;

use super::super::borrowed::{BorrowedRecord, decode_borrowed};
use super::super::peek::{PeekOwner, peek_owner};
use super::super::{DeltaLogged, Logged, RoundLog};
use super::{BorrowedLimit, LimitDelta, visit_borrowed_release_batches};

fn sample_limit_deltas() -> Vec<LimitDelta> {
    let scope = b"flow-running:jobs".to_vec();
    let partition = Partition::parse(&scope);
    vec![
        LimitDelta::Lease {
            now: 1_000,
            partition: partition.clone(),
            scope: scope.clone(),
            shard_id: 3,
            amount: 32,
            ttl_ms: 30_000,
            config: Configuration {
                limit: Some(512),
                config_version: Some(7),
                policy_version: Some([0xAB; 32]),
            },
        },
        LimitDelta::Spend {
            now: 1_250,
            partition: partition.clone(),
            scope: scope.clone(),
            shard_id: 3,
            amount: 4,
            ttl_ms: Some(30_000),
            config: Configuration {
                limit: Some(512),
                config_version: Some(7),
                policy_version: None,
            },
        },
        LimitDelta::Release {
            partition,
            scope,
            batches: vec![
                (3, vec![b"flr1:1:abc:1".to_vec(), b"flr1:1:abc:2".to_vec()]),
                (7, vec![b"flr1:2:def:1".to_vec()]),
            ],
        },
    ]
}

fn check_borrowed_matches(delta: &LimitDelta, borrowed: BorrowedRecord<'_>) -> Result<(), String> {
    match (delta, borrowed) {
        (
            LimitDelta::Spend {
                now,
                scope,
                shard_id,
                amount,
                ttl_ms,
                config,
                ..
            },
            BorrowedRecord::Limit(BorrowedLimit::Spend {
                now: bn,
                scope: bs,
                shard_id: bsh,
                amount: ba,
                ttl_ms: bt,
                config: bc,
            }),
        ) if (*now, scope.as_slice(), *shard_id, *amount, *ttl_ms, config)
            == (bn, bs, bsh, ba, bt, &bc) =>
        {
            Ok(())
        }
        (
            LimitDelta::Lease {
                now,
                scope,
                shard_id,
                amount,
                ttl_ms,
                config,
                ..
            },
            BorrowedRecord::Limit(BorrowedLimit::Lease {
                now: bn,
                scope: bs,
                shard_id: bsh,
                amount: ba,
                ttl_ms: bt,
                config: bc,
            }),
        ) if (*now, scope.as_slice(), *shard_id, *amount, *ttl_ms, config)
            == (bn, bs, bsh, ba, bt, &bc) =>
        {
            Ok(())
        }
        (
            LimitDelta::Release { scope, batches, .. },
            BorrowedRecord::Limit(BorrowedLimit::Release {
                scope: bs,
                batches_bytes,
            }),
        ) if scope.as_slice() == bs => {
            let mut collected = Vec::new();
            let mut scratch = Vec::new();
            visit_borrowed_release_batches(batches_bytes, &mut scratch, |sh, ids| {
                collected.push((sh, ids.iter().map(|id| id.to_vec()).collect::<Vec<_>>()));
            })
            .map_err(|_| "visit failed")?;
            if batches == &collected {
                Ok(())
            } else {
                Err("release batches mismatch".to_owned())
            }
        }
        _ => Err("mismatched borrowed variant".to_owned()),
    }
}

#[test]
fn limit_deltas_round_trip_raw_decode_borrowed_and_peek() -> Result<(), String> {
    let deltas = sample_limit_deltas();
    let mut round = RoundLog::default();
    for delta in &deltas {
        match delta {
            LimitDelta::Spend {
                now,
                scope,
                shard_id,
                amount,
                ttl_ms,
                config,
                ..
            } => round.push_limit_spend_raw(*now, scope, (*shard_id, *amount, *ttl_ms), config),
            LimitDelta::Lease {
                now,
                scope,
                shard_id,
                amount,
                ttl_ms,
                config,
                ..
            } => round.push_limit_lease_raw(*now, scope, (*shard_id, *amount, *ttl_ms), config),
            LimitDelta::Release { scope, batches, .. } => {
                round.push_limit_release_raw(scope, batches);
            }
        }
    }
    assert_eq!(round.other.len(), 0, "limit deltas must stay pure-raw");
    let raw_items: Vec<&[u8]> = round.raw_slices().collect();
    assert_eq!(raw_items.len(), deltas.len());

    let route = |p: &[u8]| usize::from(Partition::slot_of_bytes(p)) % 16;
    for (delta, raw) in deltas.iter().zip(raw_items) {
        let logged = Logged::Delta(DeltaLogged::Limit(Box::new(delta.clone())));
        let encoded = logged.encode().ok_or("encode failed")?;
        assert_eq!(raw, encoded.as_slice());
        assert_eq!(Logged::decode(raw), Some(logged));
        assert_eq!(
            peek_owner(raw, &route),
            PeekOwner::Shard(route(delta.partition().name()))
        );
        let borrowed = decode_borrowed(raw)
            .map_err(|_| "decode_borrowed failed")?
            .ok_or("expected Some(BorrowedRecord)")?;
        check_borrowed_matches(delta, borrowed)?;
    }
    Ok(())
}
