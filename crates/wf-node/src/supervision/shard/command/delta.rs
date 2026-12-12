//! Compact delta WAL records (tags `16..=21`) for workflow lifecycle fast
//! paths (`EXTEND_LEASE`, `TRANSITION`, `FAIL`, `RETRY`, `CANCEL`,
//! `STEP_CONTINUE`): each shares the `[tag][now: u64][partition][id]...`
//! header so follower shard peeking works with zero allocation.

use wf_application::commands::queue::Partition;

use super::{
    CANCEL, EXTEND_LEASE, FAIL, Malformed, Out, RETRY, Reader, STEP_CONTINUE, TRANSITION, bin,
    head, optional_bin, optional_u64,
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
}

impl DeltaLogged {
    pub(crate) const fn partition(&self) -> &Partition {
        match self {
            Self::ExtendLease { partition, .. }
            | Self::Transition { partition, .. }
            | Self::Fail { partition, .. }
            | Self::Retry { partition, .. }
            | Self::Cancel { partition, .. }
            | Self::StepContinue { partition, .. } => partition,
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
        _ => return Ok(None),
    };
    Ok(Some(delta))
}
