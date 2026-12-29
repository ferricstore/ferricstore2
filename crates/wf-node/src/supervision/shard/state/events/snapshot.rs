//! Zero-allocation streaming encoding of [`History`] into the snapshot history
//! format (`image::history::encode`), avoiding intermediate `Vec<HistoryEvent>`
//! allocations during snapshot capture and group snapshot export.

use super::super::super::command::{bin, optional_bin, optional_u64};
use super::inline::encode_fast_snapshot;
use super::{History, Repr, kind_code, kind_of};

enum TranscodeError {
    Truncated,
    Overflow,
}

struct SnapCursor<'a>(&'a [u8]);

impl<'a> SnapCursor<'a> {
    fn u8(&mut self) -> Result<u8, TranscodeError> {
        let (&byte, rest) = self.0.split_first().ok_or(TranscodeError::Truncated)?;
        self.0 = rest;
        Ok(byte)
    }

    fn varint(&mut self) -> Result<u64, TranscodeError> {
        let mut value = 0_u64;
        for shift in (0..64).step_by(7) {
            let byte = self.u8()?;
            let part = u64::from(byte & 0x7F)
                .checked_shl(shift)
                .ok_or(TranscodeError::Truncated)?;
            value |= part;
            if byte & 0x80 == 0 {
                return Ok(value);
            }
        }
        Err(TranscodeError::Truncated)
    }

    fn bytes(&mut self) -> Result<&'a [u8], TranscodeError> {
        let length = usize::try_from(self.varint()?).map_err(|_| TranscodeError::Truncated)?;
        let (head, rest) = self
            .0
            .split_at_checked(length)
            .ok_or(TranscodeError::Truncated)?;
        self.0 = rest;
        Ok(head)
    }

    fn optional(&mut self) -> Result<Option<u64>, TranscodeError> {
        Ok(self.varint()?.checked_sub(1))
    }
}

fn write_bin(out: &mut Vec<u8>, bytes: &[u8]) -> Result<(), TranscodeError> {
    bin(out, bytes).ok_or(TranscodeError::Overflow)
}

fn transcode_retry(cursor: &mut SnapCursor<'_>, out: &mut Vec<u8>) -> Result<(), TranscodeError> {
    let decision = cursor.u8()?;
    if decision > 1 {
        return Err(TranscodeError::Truncated);
    }
    let run_state = cursor.bytes()?;
    let next_run_at = cursor.optional()?;
    let max_retries = u16::try_from(cursor.varint()?).map_err(|_| TranscodeError::Truncated)?;
    let backoff_kind = cursor.u8()?;
    if backoff_kind >= 4 {
        return Err(TranscodeError::Truncated);
    }
    let base_ms = cursor.varint()?;
    let max_ms = cursor.varint()?;
    let jitter_pct = cursor.u8()?;
    let exhausted_to = cursor.bytes()?;

    out.push(decision);
    write_bin(out, run_state)?;
    optional_u64(out, next_run_at);
    out.extend_from_slice(&max_retries.to_be_bytes());
    out.push(backoff_kind);
    out.extend_from_slice(&base_ms.to_be_bytes());
    out.extend_from_slice(&max_ms.to_be_bytes());
    out.push(jitter_pct);
    write_bin(out, exhausted_to)
}

fn transcode_event(cursor: &mut SnapCursor<'_>, out: &mut Vec<u8>) -> Result<(), TranscodeError> {
    let kind_byte = cursor.u8()?;
    let kind = kind_of(kind_byte).ok_or(TranscodeError::Truncated)?;
    let at = cursor.varint()?;
    let version = cursor.varint()?;
    let fence = cursor.varint()?;
    let attempts = cursor.varint()?;
    let state = cursor.bytes()?;

    out.push(kind_code(kind));
    out.extend_from_slice(&at.to_be_bytes());
    out.extend_from_slice(&version.to_be_bytes());
    write_bin(out, state)?;
    out.extend_from_slice(&fence.to_be_bytes());
    out.extend_from_slice(&attempts.to_be_bytes());

    match cursor.u8()? {
        0 => out.push(0),
        1 => {
            let owner = cursor.bytes()?;
            let deadline = cursor.varint()?;
            out.push(1);
            write_bin(out, owner)?;
            out.extend_from_slice(&deadline.to_be_bytes());
        }
        _ => return Err(TranscodeError::Truncated),
    }

    let next_run_at = cursor.optional()?;
    optional_u64(out, next_run_at);
    out.push(cursor.u8()?);

    for _ in 0..3 {
        let version = cursor.optional()?.map(|value| value.saturating_add(1));
        optional_u64(out, version);
    }

    match cursor.u8()? {
        0 => out.push(0),
        1 => {
            out.push(1);
            transcode_retry(cursor, out)?;
        }
        _ => return Err(TranscodeError::Truncated),
    }

    let present = cursor.u8()?;
    for bit in 0_u32..7 {
        if present & (1_u8 << bit) != 0 {
            let extra = cursor.bytes()?;
            optional_bin(out, Some(extra)).ok_or(TranscodeError::Overflow)?;
        } else {
            out.push(0);
        }
    }
    Ok(())
}

fn encode_inline_snapshot(
    out: &mut Vec<u8>,
    base_at: u64,
    events: &[super::inline::FastEvent],
    priority: u8,
    state_buf: &[u8; super::inline::INLINE_STATE_BUF],
    worker: Option<&[u8]>,
) -> Option<()> {
    out.extend_from_slice(&u32::try_from(events.len()).ok()?.to_be_bytes());
    for event in events {
        encode_fast_snapshot(out, base_at, priority, state_buf, worker, event)?;
    }
    Some(())
}

fn encode_encoded_snapshot(bytes: &[u8], out: &mut Vec<u8>) -> Option<()> {
    let count_slot = out.len();
    out.extend_from_slice(&[0_u8; 4]);
    let mut cursor = SnapCursor(bytes);
    let mut written = 0_u32;
    while !cursor.0.is_empty() {
        let event_start = out.len();
        match transcode_event(&mut cursor, out) {
            Ok(()) => written = written.checked_add(1)?,
            Err(TranscodeError::Truncated) => {
                out.truncate(event_start);
                break;
            }
            Err(TranscodeError::Overflow) => {
                out.truncate(count_slot);
                return None;
            }
        }
    }
    let slot = out.get_mut(count_slot..count_slot.checked_add(4)?)?;
    slot.copy_from_slice(&written.to_be_bytes());
    Some(())
}

impl History {
    /// Streams this history directly into `out` in the exact byte format of
    /// `image::history::encode`, without allocating a `Vec<HistoryEvent>`.
    pub(crate) fn encode_snapshot_into(&self, out: &mut Vec<u8>) -> Option<()> {
        match &self.0 {
            Repr::Inline {
                base_at,
                events,
                worker,
                len,
                priority,
                state_buf,
                ..
            } => encode_inline_snapshot(
                out,
                *base_at,
                events.get(..usize::from(*len))?,
                *priority,
                state_buf,
                worker.as_deref(),
            ),
            Repr::Encoded(encoded) => encode_encoded_snapshot(&encoded.plain().bytes, out),
        }
    }
}

#[cfg(test)]
mod tests {
    use wf_application::commands::flow::history::{HistoryEvent, HistoryKind, LastLists};
    use wf_application::commands::queue::Partition;
    use wf_domain::history::{EventKind, RetryHistory};
    use wf_domain::lease::{Lease, LeaseToken};
    use wf_domain::policy::{Backoff, BackoffKind, RetryPolicy};
    use wf_domain::retry::RetryDecision;
    use wf_domain::workflow::admission::{AdmissionLimits, MAX_INLINE_BYTES};
    use wf_domain::workflow::restoration::{WorkflowRecordData, restore_record};
    use wf_domain::workflow::{FlowValue, WorkflowRecord};
    use wf_types::identity::RecordId;
    use wf_types::version::{Fence, TimestampMillis};

    use super::super::super::super::image::{self, Kept};
    use super::super::super::tally::Tally;
    use super::History;

    fn sample_record(
        state: &[u8],
        version: u64,
        lease: Option<(&[u8], u64)>,
        kind: EventKind,
    ) -> Result<WorkflowRecord, String> {
        let limits =
            AdmissionLimits::new(MAX_INLINE_BYTES, usize::MAX, 1).map_err(|e| format!("{e:?}"))?;
        let lease = lease
            .map(|(w, d)| -> Result<Lease, String> {
                Ok(Lease {
                    worker: w.into(),
                    token: LeaseToken::from_slice(b"tok").map_err(|e| format!("{e:?}"))?,
                    deadline: TimestampMillis::new(d),
                })
            })
            .transpose()?;
        let has_lease = lease.is_some();
        restore_record(
            WorkflowRecordData {
                id: RecordId::new(b"f1".to_vec()).map_err(|e| format!("{e:?}"))?,
                workflow_type: b"job".to_vec(),
                state: state.to_vec(),
                version,
                fence: Fence::new(u64::from(has_lease)),
                attempts: 0,
                created_at: TimestampMillis::new(1_000),
                updated_at: TimestampMillis::new(1_000 + version * 10),
                next_run_at: lease
                    .as_ref()
                    .map(|l| l.deadline)
                    .or_else(|| (state == b"queued").then(|| TimestampMillis::new(1_010))),
                run_state: lease.as_ref().map(|_| b"queued".to_vec()),
                lease,
                payload: Some(FlowValue::Bytes(b"p".to_vec())),
                result: (state == b"completed").then(|| FlowValue::Bytes(b"r".to_vec())),
                error: None,
                latest_kind: kind,
                latest_version: version,
                latest_fence: Fence::new(u64::from(has_lease)),
            },
            limits,
        )
        .map_err(|e| format!("{e:?}"))
    }

    fn assert_snapshot_parity(history: &History, record: &WorkflowRecord) -> Result<(), String> {
        let part = Partition::Auto(2);
        let events = history.events();
        let mut expected = Vec::new();
        image::encode_record(
            &mut expected,
            &part,
            b"f1",
            1,
            (record, None, Some(events.as_slice())),
            Kept::Resident,
        )
        .ok_or("expected encode_record")?;

        let mut actual = Vec::new();
        image::encode_record(
            &mut actual,
            &part,
            b"f1",
            1,
            (record, None, None),
            Kept::Resident,
        )
        .ok_or("actual encode_record")?;
        if let Some(flag) = actual.last_mut() {
            *flag = 1;
        }
        history
            .encode_snapshot_into(&mut actual)
            .ok_or("encode_snapshot_into")?;

        assert_eq!(actual, expected);
        let decoded = image::decode_one(&actual).ok_or("decode_one")?;
        assert_eq!(decoded.history.map(image::Carried::events), Some(events));
        Ok(())
    }

    #[test]
    fn inline_and_encoded_histories_stream_identically_to_image_history_encode()
    -> Result<(), String> {
        let part = Partition::Auto(2);
        let created = sample_record(b"queued", 1, None, EventKind::Created)?;
        let claimed = sample_record(
            b"running",
            2,
            Some((b"worker-abc", 9_000)),
            EventKind::Claimed,
        )?;
        let done = sample_record(b"completed", 3, None, EventKind::Completed)?;

        let mut inline = History::default();
        assert_snapshot_parity(&inline, &created)?;
        inline.push_record(
            &created,
            1,
            None,
            (&part, &LastLists::default()),
            Tally::default().recording(100),
        );
        assert_snapshot_parity(&inline, &created)?;
        inline.push_record(
            &claimed,
            1,
            None,
            (&part, &LastLists::default()),
            Tally::default().recording(100),
        );
        assert_snapshot_parity(&inline, &claimed)?;
        inline.push_record(
            &done,
            1,
            None,
            (&part, &LastLists::default()),
            Tally::default().recording(100),
        );
        assert_snapshot_parity(&inline, &done)?;

        // Spilled EncodedHistory with retry audit, custom kinds, refs, and extras.
        let mut spilled = inline;
        spilled.push(
            &HistoryEvent {
                kind: HistoryKind::Released,
                at: 5_000,
                version: 4,
                state: b"queued".to_vec(),
                fence: 2,
                attempts: 3,
                lease: Some((b"w-2".to_vec(), 25_000)),
                next_run_at: Some(25_000),
                priority: 2,
                refs: [Some(7), None, Some(2)],
                retry: Some(RetryHistory {
                    decision: RetryDecision::Exhausted,
                    run_state: b"queued".to_vec(),
                    next_run_at: Some(TimestampMillis::new(30_000)),
                    policy: RetryPolicy {
                        max_retries: 4,
                        backoff: Backoff {
                            kind: BackoffKind::Exponential,
                            base_ms: 100,
                            max_ms: 10_000,
                            jitter_pct: 15,
                        },
                        exhausted_to: b"failed".to_vec(),
                    },
                }),
                extras: [
                    Some(b"{}".to_vec().into()),
                    None,
                    Some(b"{\"a\":1}".to_vec().into()),
                    None,
                    Some(b"reason".to_vec().into()),
                    None,
                    Some(b"1000-1".to_vec().into()),
                ],
            },
            Tally::default().recording(100),
        );
        assert_snapshot_parity(&spilled, &done)?;
        Ok(())
    }
}
