//! Zero-`Term` fast-path typed-map decoders for single-Flow lifecycle
//! mutations (`FLOW.COMPLETE`, `FLOW.TRANSITION`, `FLOW.RETRY`, `FLOW.RELEASE`,
//! `FLOW.FAIL`, `FLOW.CANCEL`) and `FLOW.VALUE.PUT`: reads standard FSNP
//! typed-map frames directly without building intermediate `Term::Map` /
//! `Opts` trees, returning `None` on any uncommon, deadline, metadata, or
//! malformed input so callers fall back to the exact generic parser.

use std::collections::BTreeMap;

use wf_application::commands::flow::meta::Attributes;
use wf_application::commands::flow::mutate::{Change, Mutation};
use wf_application::commands::flow::{FlowCommand, MAX_EXACT, schedule, value_codec};
use wf_domain::policy::RetryOverride;

use crate::codec::Reader;

use super::typed_fast::{read_opt_bin, read_opt_u64};

#[cfg(test)]
mod diff_tests;
#[cfg(test)]
mod tests;
mod value;

pub(super) use value::fast_value_put;

const MAX_FAST_ENTRIES: usize = 16;
const MAX_STATE_BYTES: usize = 64;
const MAX_REASON_BYTES: usize = 64;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum MutateKind {
    Complete,
    Transition,
    Retry,
    Release,
    Fail,
    Cancel,
}

pub(super) fn read_bin_strict<'a>(reader: &mut Reader<'a>) -> Option<&'a [u8]> {
    (reader.u8()? == 4).then(|| reader.bin()).flatten()
}

pub(super) fn read_u64_exact(reader: &mut Reader<'_>) -> Option<u64> {
    let value = match reader.u8()? {
        3 => u64::try_from(reader.i64()?).ok()?,
        8 => reader.u64()?,
        _ => return None,
    };
    (value <= MAX_EXACT).then_some(value)
}

pub(super) fn read_pos_u64_exact(reader: &mut Reader<'_>) -> Option<u64> {
    read_u64_exact(reader).filter(|value| *value > 0)
}

pub(super) fn read_priority_strict(reader: &mut Reader<'_>) -> Option<u8> {
    let value = read_u64_exact(reader)?;
    (value <= 2).then(|| u8::try_from(value).ok()).flatten()
}

pub(super) fn read_bool_strict(reader: &mut Reader<'_>) -> Option<bool> {
    match reader.u8()? {
        1 => Some(true),
        2 => Some(false),
        _ => None,
    }
}

pub(super) fn read_now_ms(reader: &mut Reader<'_>, client_clock: bool) -> Result<Option<u64>, ()> {
    if client_clock {
        read_u64_exact(reader).map(Some).ok_or(())
    } else {
        let _ = read_opt_u64(reader)?;
        Ok(None)
    }
}

pub(super) fn read_opt_priority(reader: &mut Reader<'_>) -> Result<Option<u8>, ()> {
    match reader.u8().ok_or(())? {
        0 => Ok(None),
        3 => u8::try_from(reader.i64().ok_or(())?)
            .ok()
            .filter(|v| *v <= 2)
            .map(Some)
            .ok_or(()),
        8 => u8::try_from(reader.u64().ok_or(())?)
            .ok()
            .filter(|v| *v <= 2)
            .map(Some)
            .ok_or(()),
        _ => Err(()),
    }
}

fn escape_opt(bytes: Option<&[u8]>) -> Option<Vec<u8>> {
    bytes.map(|b| value_codec::escape(b.to_vec()))
}

#[derive(Default)]
struct MutateFields<'a> {
    id: Option<&'a [u8]>,
    partition_key: Option<&'a [u8]>,
    lease_token: Option<&'a [u8]>,
    fence: Option<u64>,
    now_ms: Option<u64>,
    from_state: Option<&'a [u8]>,
    to_state: Option<&'a [u8]>,
    run_at_ms: Option<u64>,
    priority: Option<u8>,
    payload: Option<&'a [u8]>,
    result: Option<&'a [u8]>,
    error: Option<&'a [u8]>,
    reason: Option<&'a [u8]>,
    ttl_ms: Option<u64>,
    expected_version: Option<u64>,
    expect_state: Option<&'a [u8]>,
    seen: u16,
}

impl<'a> MutateFields<'a> {
    fn read_entry(
        &mut self,
        kind: MutateKind,
        client_clock: bool,
        reader: &mut Reader<'a>,
    ) -> Option<()> {
        let key = reader.bin()?;
        let bit = self
            .read_common(key, client_clock, reader)
            .or_else(|| self.read_kind_field(kind, key, reader))?;
        if self.seen & bit != 0 {
            return None;
        }
        self.seen |= bit;
        Some(())
    }

    fn read_common(
        &mut self,
        key: &[u8],
        client_clock: bool,
        reader: &mut Reader<'a>,
    ) -> Option<u16> {
        Some(match key {
            b"id" => {
                self.id = read_opt_bin(reader).ok()?;
                1 << 0
            }
            b"partition_key" => {
                self.partition_key = read_opt_bin(reader).ok()?;
                1 << 1
            }
            b"lease_token" => {
                self.lease_token = read_opt_bin(reader).ok()?;
                1 << 2
            }
            b"fencing_token" => {
                self.fence = Some(read_u64_exact(reader)?);
                1 << 3
            }
            b"now_ms" => {
                self.now_ms = read_now_ms(reader, client_clock).ok()?;
                1 << 4
            }
            _ => return None,
        })
    }

    fn read_kind_field(
        &mut self,
        kind: MutateKind,
        key: &[u8],
        reader: &mut Reader<'a>,
    ) -> Option<u16> {
        Some(match (kind, key) {
            (MutateKind::Transition, b"from_state") => {
                self.from_state = read_opt_bin(reader).ok()?;
                1 << 5
            }
            (MutateKind::Transition, b"to_state") => {
                self.to_state = read_opt_bin(reader).ok()?;
                1 << 6
            }
            (MutateKind::Transition | MutateKind::Retry | MutateKind::Release, b"run_at_ms") => {
                self.run_at_ms = Some(read_u64_exact(reader)?);
                1 << 7
            }
            (MutateKind::Transition, b"priority") => {
                self.priority = read_opt_priority(reader).ok()?;
                1 << 8
            }
            (
                MutateKind::Complete
                | MutateKind::Transition
                | MutateKind::Retry
                | MutateKind::Fail,
                b"payload",
            ) => {
                self.payload = read_opt_bin(reader).ok()?;
                1 << 9
            }
            (MutateKind::Complete, b"result") => {
                self.result = read_opt_bin(reader).ok()?;
                1 << 10
            }
            (MutateKind::Retry | MutateKind::Fail, b"error") => {
                self.error = read_opt_bin(reader).ok()?;
                1 << 11
            }
            (MutateKind::Cancel | MutateKind::Release, b"reason") => {
                self.reason = read_opt_bin(reader).ok()?;
                1 << 12
            }
            (MutateKind::Complete | MutateKind::Fail | MutateKind::Cancel, b"ttl_ms") => {
                self.ttl_ms = Some(read_pos_u64_exact(reader)?);
                1 << 13
            }
            (MutateKind::Cancel, b"expected_version") => {
                self.expected_version = Some(read_u64_exact(reader)?);
                1 << 14
            }
            (MutateKind::Cancel, b"expect_state") => {
                self.expect_state = read_opt_bin(reader).ok()?;
                1 << 15
            }
            _ => return None,
        })
    }

    fn build_change(&self, kind: MutateKind) -> Option<Change> {
        Some(match kind {
            MutateKind::Complete => Change::Complete {
                payload: escape_opt(self.payload),
                result: escape_opt(self.result),
                ttl_ms: self.ttl_ms,
            },
            MutateKind::Transition => {
                let from = self.from_state.filter(|bytes| !bytes.is_empty())?;
                let to = self.to_state.filter(|bytes| {
                    !bytes.is_empty() && *bytes != b"running" && bytes.len() <= MAX_STATE_BYTES
                })?;
                Change::Transition {
                    from: from.to_vec(),
                    to: to.to_vec(),
                    run_at_ms: self.run_at_ms,
                    priority: self.priority,
                    payload: escape_opt(self.payload),
                }
            }
            MutateKind::Retry => Change::Retry {
                run_at_ms: self.run_at_ms,
                payload: escape_opt(self.payload),
                error: escape_opt(self.error),
                policy: RetryOverride::default(),
            },
            MutateKind::Release => {
                if self
                    .reason
                    .is_some_and(|bytes| bytes.is_empty() || bytes.len() > MAX_REASON_BYTES)
                {
                    return None;
                }
                Change::Release {
                    run_at_ms: self.run_at_ms,
                    reason: self.reason.map(<[u8]>::to_vec),
                }
            }
            MutateKind::Fail => Change::Fail {
                payload: escape_opt(self.payload),
                error: escape_opt(self.error),
                ttl_ms: self.ttl_ms,
            },
            MutateKind::Cancel => Change::Cancel {
                expected_version: self.expected_version,
                expect_state: self.expect_state.map(<[u8]>::to_vec),
                reason: escape_opt(self.reason),
                ttl_ms: self.ttl_ms,
            },
        })
    }
}

/// Decodes a standard typed-map single-Flow mutation (`FLOW.COMPLETE`,
/// `FLOW.TRANSITION`, `FLOW.RETRY`, `FLOW.FAIL`, or `FLOW.CANCEL`) directly
/// into a [`FlowCommand::Mutate`] without constructing `Term::Map` or `Opts`.
pub(super) fn fast_mutate(
    kind: MutateKind,
    body: &[u8],
    client_clock: bool,
) -> Option<FlowCommand> {
    let mut reader = Reader::new(body);
    if reader.u8()? != 6 {
        return None;
    }
    let count = reader.count(5)?;
    if count > MAX_FAST_ENTRIES {
        return None;
    }
    let mut fields = MutateFields::default();
    for _ in 0..count {
        fields.read_entry(kind, client_clock, &mut reader)?;
    }
    if !reader.is_empty() {
        return None;
    }
    let id = fields.id.filter(|bytes| !bytes.is_empty())?;
    if kind == MutateKind::Release && id.starts_with(schedule::FLOW_ID_PREFIX.as_bytes()) {
        return None;
    }
    if fields.partition_key.is_some_and(<[u8]>::is_empty) {
        return None;
    }
    let lease_required = !matches!(kind, MutateKind::Transition | MutateKind::Cancel);
    let lease_token = match fields.lease_token {
        Some(token) if !token.is_empty() => Some(token.to_vec()),
        None if !lease_required => None,
        _ => return None,
    };
    let fence = fields.fence?;
    let change = fields.build_change(kind)?;
    Some(FlowCommand::Mutate(Box::new(Mutation {
        id: id.to_vec(),
        partition_key: fields.partition_key.map(<[u8]>::to_vec),
        now_ms: fields.now_ms,
        fence,
        lease_token,
        attributes_merge: Attributes::new(),
        attributes_delete: Vec::new(),
        state_meta: BTreeMap::new(),
        values: BTreeMap::new(),
        value_refs: BTreeMap::new(),
        drop_values: Vec::new(),
        override_values: Vec::new(),
        payload_ref: None,
        change,
        reader: None,
    })))
}
