//! Zero-allocation borrowed decoder for hot-path WAL records (`CREATE`,
//! `CLAIM`, `RECLAIM`, `COMPLETE`, and compact lifecycle deltas `16..=21`) so
//! replicated followers replay committed records without allocating temporary
//! `Vec<u8>` fields per record.

use wf_application::commands::queue::Partition;

use super::limit_delta::{BorrowedLimit, decode_borrowed_limit};
use super::{
    CANCEL, CLAIM, CLAIM_CREDITED, COMPLETE, CREATE, EXTEND_LEASE, FAIL, LIMIT_LEASE,
    LIMIT_RELEASE, LIMIT_SPEND, Malformed, RECLAIM, RECLAIM_CREDITED, RETRY, Reader, SIGNAL,
    START_AND_CLAIM, STEP_CONTINUE, TRANSITION,
};

/// A decoded hot-path WAL record borrowing its byte slices directly from the
/// raw proposal buffer.
pub(crate) enum BorrowedRecord<'a> {
    Create {
        now: u64,
        partition: Partition,
        id: &'a [u8],
        flow_type: &'a [u8],
        state: &'a [u8],
        run_at: Option<u64>,
        payload: Option<&'a [u8]>,
        priority: u8,
    },
    Claim {
        now: u64,
        partition: Partition,
        id: &'a [u8],
        expected_state: &'a [u8],
        worker: &'a [u8],
        token: &'a [u8],
        lease_ms: u64,
        reclaim: bool,
    },
    Complete {
        now: u64,
        partition: Partition,
        id: &'a [u8],
        token: &'a [u8],
        fence: u64,
        result: Option<&'a [u8]>,
    },
    ExtendLease {
        now: u64,
        partition: Partition,
        id: &'a [u8],
        token: &'a [u8],
        fence: u64,
        lease_ms: u64,
    },
    Transition {
        now: u64,
        partition: Partition,
        id: &'a [u8],
        from: &'a [u8],
        to: &'a [u8],
        fence: u64,
        token: Option<&'a [u8]>,
        run_at: Option<u64>,
    },
    Fail {
        now: u64,
        partition: Partition,
        id: &'a [u8],
        token: &'a [u8],
        fence: u64,
        error: Option<&'a [u8]>,
    },
    Retry {
        now: u64,
        partition: Partition,
        id: &'a [u8],
        token: &'a [u8],
        fence: u64,
        run_at: u64,
        error: Option<&'a [u8]>,
    },
    Cancel {
        now: u64,
        partition: Partition,
        id: &'a [u8],
        fence: u64,
        token: Option<&'a [u8]>,
        reason: Option<&'a [u8]>,
    },
    StepContinue {
        now: u64,
        partition: Partition,
        id: &'a [u8],
        from: &'a [u8],
        to: &'a [u8],
        token: &'a [u8],
        fence: u64,
        lease_ms: u64,
        worker: Option<&'a [u8]>,
    },
    Signal {
        now: u64,
        partition: Partition,
        id: &'a [u8],
        signal: &'a [u8],
        transition_to: Option<&'a [u8]>,
        run_at: Option<u64>,
    },
    ClaimCredited {
        now: u64,
        partition: Partition,
        id: &'a [u8],
        expected_state: &'a [u8],
        worker: &'a [u8],
        token: &'a [u8],
        lease_ms: u64,
        reclaim: bool,
        scope: &'a [u8],
        shard_id: u64,
        reservation_id: &'a [u8],
    },
    StartAndClaim {
        now: u64,
        partition: Partition,
        id: &'a [u8],
        flow_type: &'a [u8],
        state: &'a [u8],
        worker: &'a [u8],
        lease_ms: u64,
        payload: Option<&'a [u8]>,
        priority: u8,
    },
    Limit(BorrowedLimit<'a>),
}

/// Decodes a hot-path WAL record into borrowed slices.
///
/// Returns:
/// - `Ok(Some(record))` for a valid hot-path record (tags `1..=4`, `16..=21`)
/// - `Ok(None)` for cold/stored tags (`5..=12`) so the caller falls back to
///   `Logged::decode`
/// - `Err(Malformed)` when a hot-path record is truncated, has bad option tags,
///   or has trailing bytes.
pub(in crate::supervision::shard) fn decode_borrowed(
    bytes: &[u8],
) -> Result<Option<BorrowedRecord<'_>>, Malformed> {
    let mut reader = Reader(bytes);
    let tag = reader.u8()?;
    if !matches!(
        tag,
        CREATE
            | CLAIM
            | COMPLETE
            | RECLAIM
            | EXTEND_LEASE
            | TRANSITION
            | FAIL
            | RETRY
            | CANCEL
            | STEP_CONTINUE
            | SIGNAL
            | CLAIM_CREDITED
            | RECLAIM_CREDITED
            | LIMIT_SPEND
            | LIMIT_LEASE
            | LIMIT_RELEASE
            | START_AND_CLAIM
    ) {
        return Ok(None);
    }
    let now = reader.u64()?;
    if matches!(tag, LIMIT_SPEND | LIMIT_LEASE | LIMIT_RELEASE) {
        let limit = decode_borrowed_limit(tag, now, &mut reader)?;
        return if reader.0.is_empty() {
            Ok(Some(BorrowedRecord::Limit(limit)))
        } else {
            Err(Malformed)
        };
    }
    let partition = Partition::parse(reader.bin()?);
    let id = reader.bin()?;
    let decoded = match tag {
        CREATE => BorrowedRecord::Create {
            now,
            partition,
            id,
            flow_type: reader.bin()?,
            state: reader.bin()?,
            run_at: reader.optional_u64()?,
            payload: reader.optional_bin_slice()?,
            priority: reader.u8()?,
        },
        CLAIM | RECLAIM => BorrowedRecord::Claim {
            now,
            partition,
            id,
            expected_state: reader.bin()?,
            worker: reader.bin()?,
            token: reader.bin()?,
            lease_ms: reader.u64()?,
            reclaim: tag == RECLAIM,
        },
        COMPLETE => BorrowedRecord::Complete {
            now,
            partition,
            id,
            token: reader.bin()?,
            fence: reader.u64()?,
            result: reader.optional_bin_slice()?,
        },
        _ => decode_borrowed_delta(tag, (now, partition, id), &mut reader)?,
    };
    if reader.0.is_empty() {
        Ok(Some(decoded))
    } else {
        Err(Malformed)
    }
}

fn decode_borrowed_delta<'a>(
    tag: u8,
    (now, partition, id): (u64, Partition, &'a [u8]),
    reader: &mut Reader<'a>,
) -> Result<BorrowedRecord<'a>, Malformed> {
    Ok(match tag {
        EXTEND_LEASE => BorrowedRecord::ExtendLease {
            now,
            partition,
            id,
            token: reader.bin()?,
            fence: reader.u64()?,
            lease_ms: reader.u64()?,
        },
        TRANSITION => BorrowedRecord::Transition {
            now,
            partition,
            id,
            from: reader.bin()?,
            to: reader.bin()?,
            fence: reader.u64()?,
            token: reader.optional_bin_slice()?,
            run_at: reader.optional_u64()?,
        },
        FAIL => BorrowedRecord::Fail {
            now,
            partition,
            id,
            token: reader.bin()?,
            fence: reader.u64()?,
            error: reader.optional_bin_slice()?,
        },
        RETRY => BorrowedRecord::Retry {
            now,
            partition,
            id,
            token: reader.bin()?,
            fence: reader.u64()?,
            run_at: reader.u64()?,
            error: reader.optional_bin_slice()?,
        },
        CANCEL => BorrowedRecord::Cancel {
            now,
            partition,
            id,
            fence: reader.u64()?,
            token: reader.optional_bin_slice()?,
            reason: reader.optional_bin_slice()?,
        },
        STEP_CONTINUE => BorrowedRecord::StepContinue {
            now,
            partition,
            id,
            from: reader.bin()?,
            to: reader.bin()?,
            token: reader.bin()?,
            fence: reader.u64()?,
            lease_ms: reader.u64()?,
            worker: reader.optional_bin_slice()?,
        },
        SIGNAL => BorrowedRecord::Signal {
            now,
            partition,
            id,
            signal: reader.bin()?,
            transition_to: reader.optional_bin_slice()?,
            run_at: reader.optional_u64()?,
        },
        CLAIM_CREDITED | RECLAIM_CREDITED => BorrowedRecord::ClaimCredited {
            now,
            partition,
            id,
            expected_state: reader.bin()?,
            worker: reader.bin()?,
            token: reader.bin()?,
            lease_ms: reader.u64()?,
            reclaim: tag == RECLAIM_CREDITED,
            scope: reader.bin()?,
            shard_id: reader.u64()?,
            reservation_id: reader.bin()?,
        },
        START_AND_CLAIM => BorrowedRecord::StartAndClaim {
            now,
            partition,
            id,
            flow_type: reader.bin()?,
            state: reader.bin()?,
            worker: reader.bin()?,
            lease_ms: reader.u64()?,
            payload: reader.optional_bin_slice()?,
            priority: reader.u8()?,
        },
        _ => return Err(Malformed),
    })
}
