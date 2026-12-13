//! Compact delta WAL records (tags `16..=28`) for workflow lifecycle fast
//! paths (`EXTEND_LEASE`, `TRANSITION`, `FAIL`, `RETRY`, `CANCEL`,
//! `STEP_CONTINUE`, `SIGNAL`, credited claims, limit ops, and
//! `START_AND_CLAIM`): each shares `[tag][now: u64][partition][id]...` so
//! follower shard peeking works with zero allocation.

use wf_application::commands::queue::Partition;

use super::limit_delta::LimitDelta;
use super::{
    CANCEL, CLAIM_CREDITED, EXTEND_LEASE, FAIL, Malformed, Out, RECLAIM_CREDITED, RETRY, Reader,
    SIGNAL, START_AND_CLAIM, STEP_CONTINUE, TRANSITION, bin, head, optional_bin, optional_u64,
};

/// One compact delta lifecycle change logged without the Flow's payload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum DeltaLogged {
    ExtendLease {
        now: u64,
        partition: Partition,
        id: Vec<u8>,
        token: Vec<u8>,
        fence: u64,
        lease_ms: u64,
    },
    Transition {
        now: u64,
        partition: Partition,
        id: Vec<u8>,
        from: Vec<u8>,
        to: Vec<u8>,
        fence: u64,
        token: Option<Vec<u8>>,
        run_at: Option<u64>,
    },
    Fail {
        now: u64,
        partition: Partition,
        id: Vec<u8>,
        token: Vec<u8>,
        fence: u64,
        error: Option<Vec<u8>>,
    },
    Retry {
        now: u64,
        partition: Partition,
        id: Vec<u8>,
        token: Vec<u8>,
        fence: u64,
        run_at: u64,
        error: Option<Vec<u8>>,
    },
    Cancel {
        now: u64,
        partition: Partition,
        id: Vec<u8>,
        fence: u64,
        token: Option<Vec<u8>>,
        reason: Option<Vec<u8>>,
    },
    StepContinue {
        now: u64,
        partition: Partition,
        id: Vec<u8>,
        from: Vec<u8>,
        to: Vec<u8>,
        token: Vec<u8>,
        fence: u64,
        lease_ms: u64,
        worker: Option<Vec<u8>>,
    },
    Signal {
        now: u64,
        partition: Partition,
        id: Vec<u8>,
        signal: Vec<u8>,
        transition_to: Option<Vec<u8>>,
        run_at: Option<u64>,
    },
    ClaimCredited {
        now: u64,
        partition: Partition,
        id: Vec<u8>,
        expected_state: Vec<u8>,
        worker: Vec<u8>,
        token: Vec<u8>,
        lease_ms: u64,
        reclaim: bool,
        scope: Vec<u8>,
        shard_id: u64,
        reservation_id: Vec<u8>,
    },
    StartAndClaim {
        now: u64,
        partition: Partition,
        id: Vec<u8>,
        flow_type: Vec<u8>,
        state: Vec<u8>,
        worker: Vec<u8>,
        lease_ms: u64,
        payload: Option<Vec<u8>>,
        priority: u8,
    },
    Limit(Box<LimitDelta>),
}

impl DeltaLogged {
    pub(crate) const fn partition(&self) -> &Partition {
        match self {
            Self::ExtendLease { partition, .. }
            | Self::Transition { partition, .. }
            | Self::Fail { partition, .. }
            | Self::Retry { partition, .. }
            | Self::Cancel { partition, .. }
            | Self::StepContinue { partition, .. }
            | Self::Signal { partition, .. }
            | Self::ClaimCredited { partition, .. }
            | Self::StartAndClaim { partition, .. } => partition,
            Self::Limit(limit) => limit.partition(),
        }
    }

    pub(super) fn write(&self, out: &mut impl Out) -> Option<()> {
        match self {
            Self::ExtendLease {
                now,
                partition,
                id,
                token,
                fence,
                lease_ms,
            } => {
                out.byte(EXTEND_LEASE);
                head(out, *now, partition, id)?;
                bin(out, token)?;
                out.put(&fence.to_be_bytes());
                out.put(&lease_ms.to_be_bytes());
            }
            Self::Transition {
                now,
                partition,
                id,
                from,
                to,
                fence,
                token,
                run_at,
            } => {
                out.byte(TRANSITION);
                head(out, *now, partition, id)?;
                bin(out, from)?;
                bin(out, to)?;
                out.put(&fence.to_be_bytes());
                optional_bin(out, token.as_deref())?;
                optional_u64(out, *run_at);
            }
            Self::Fail {
                now,
                partition,
                id,
                token,
                fence,
                error,
            } => {
                out.byte(FAIL);
                head(out, *now, partition, id)?;
                bin(out, token)?;
                out.put(&fence.to_be_bytes());
                optional_bin(out, error.as_deref())?;
            }
            Self::Retry {
                now,
                partition,
                id,
                token,
                fence,
                run_at,
                error,
            } => {
                out.byte(RETRY);
                head(out, *now, partition, id)?;
                bin(out, token)?;
                out.put(&fence.to_be_bytes());
                out.put(&run_at.to_be_bytes());
                optional_bin(out, error.as_deref())?;
            }
            Self::Cancel {
                now,
                partition,
                id,
                fence,
                token,
                reason,
            } => {
                out.byte(CANCEL);
                head(out, *now, partition, id)?;
                out.put(&fence.to_be_bytes());
                optional_bin(out, token.as_deref())?;
                optional_bin(out, reason.as_deref())?;
            }
            Self::StepContinue { .. }
            | Self::Signal { .. }
            | Self::ClaimCredited { .. }
            | Self::StartAndClaim { .. } => {
                self.write_step_or_signal(out)?;
            }
            Self::Limit(limit) => limit.write(out)?,
        }
        Some(())
    }

    fn write_step_or_signal(&self, out: &mut impl Out) -> Option<()> {
        match self {
            Self::StepContinue {
                now,
                partition,
                id,
                from,
                to,
                token,
                fence,
                lease_ms,
                worker,
            } => {
                out.byte(STEP_CONTINUE);
                head(out, *now, partition, id)?;
                bin(out, from)?;
                bin(out, to)?;
                bin(out, token)?;
                out.put(&fence.to_be_bytes());
                out.put(&lease_ms.to_be_bytes());
                optional_bin(out, worker.as_deref())?;
            }
            Self::Signal {
                now,
                partition,
                id,
                signal,
                transition_to,
                run_at,
            } => {
                out.byte(SIGNAL);
                head(out, *now, partition, id)?;
                bin(out, signal)?;
                optional_bin(out, transition_to.as_deref())?;
                optional_u64(out, *run_at);
            }
            Self::ClaimCredited {
                now,
                partition,
                id,
                expected_state,
                worker,
                token,
                lease_ms,
                reclaim,
                scope,
                shard_id,
                reservation_id,
            } => {
                out.byte(if *reclaim {
                    RECLAIM_CREDITED
                } else {
                    CLAIM_CREDITED
                });
                head(out, *now, partition, id)?;
                bin(out, expected_state)?;
                bin(out, worker)?;
                bin(out, token)?;
                out.put(&lease_ms.to_be_bytes());
                bin(out, scope)?;
                out.put(&shard_id.to_be_bytes());
                bin(out, reservation_id)?;
            }
            Self::StartAndClaim {
                now,
                partition,
                id,
                flow_type,
                state,
                worker,
                lease_ms,
                payload,
                priority,
            } => {
                out.byte(START_AND_CLAIM);
                head(out, *now, partition, id)?;
                bin(out, flow_type)?;
                bin(out, state)?;
                bin(out, worker)?;
                out.put(&lease_ms.to_be_bytes());
                optional_bin(out, payload.as_deref())?;
                out.byte(*priority);
            }
            _ => {}
        }
        Some(())
    }
}

pub(super) fn decode_delta(
    tag: u8,
    now: u64,
    partition: Partition,
    id: Vec<u8>,
    reader: &mut Reader<'_>,
) -> Result<Option<DeltaLogged>, Malformed> {
    let delta = match tag {
        EXTEND_LEASE => DeltaLogged::ExtendLease {
            now,
            partition,
            id,
            token: reader.bin()?.to_vec(),
            fence: reader.u64()?,
            lease_ms: reader.u64()?,
        },
        TRANSITION => DeltaLogged::Transition {
            now,
            partition,
            id,
            from: reader.bin()?.to_vec(),
            to: reader.bin()?.to_vec(),
            fence: reader.u64()?,
            token: reader.optional_bin()?,
            run_at: reader.optional_u64()?,
        },
        FAIL => DeltaLogged::Fail {
            now,
            partition,
            id,
            token: reader.bin()?.to_vec(),
            fence: reader.u64()?,
            error: reader.optional_bin()?,
        },
        RETRY => DeltaLogged::Retry {
            now,
            partition,
            id,
            token: reader.bin()?.to_vec(),
            fence: reader.u64()?,
            run_at: reader.u64()?,
            error: reader.optional_bin()?,
        },
        CANCEL => DeltaLogged::Cancel {
            now,
            partition,
            id,
            fence: reader.u64()?,
            token: reader.optional_bin()?,
            reason: reader.optional_bin()?,
        },
        STEP_CONTINUE => DeltaLogged::StepContinue {
            now,
            partition,
            id,
            from: reader.bin()?.to_vec(),
            to: reader.bin()?.to_vec(),
            token: reader.bin()?.to_vec(),
            fence: reader.u64()?,
            lease_ms: reader.u64()?,
            worker: reader.optional_bin()?,
        },
        SIGNAL => DeltaLogged::Signal {
            now,
            partition,
            id,
            signal: reader.bin()?.to_vec(),
            transition_to: reader.optional_bin()?,
            run_at: reader.optional_u64()?,
        },
        CLAIM_CREDITED | RECLAIM_CREDITED => DeltaLogged::ClaimCredited {
            now,
            partition,
            id,
            expected_state: reader.bin()?.to_vec(),
            worker: reader.bin()?.to_vec(),
            token: reader.bin()?.to_vec(),
            lease_ms: reader.u64()?,
            reclaim: tag == RECLAIM_CREDITED,
            scope: reader.bin()?.to_vec(),
            shard_id: reader.u64()?,
            reservation_id: reader.bin()?.to_vec(),
        },
        START_AND_CLAIM => DeltaLogged::StartAndClaim {
            now,
            partition,
            id,
            flow_type: reader.bin()?.to_vec(),
            state: reader.bin()?.to_vec(),
            worker: reader.bin()?.to_vec(),
            lease_ms: reader.u64()?,
            payload: reader.optional_bin()?,
            priority: reader.u8()?,
        },
        _ => return Ok(None),
    };
    Ok(Some(delta))
}
