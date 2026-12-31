//! Logged shard changes (ADR-011).
//!
//! Each accepted change is logged as one record with committed time and inputs
//! so replay decides identically; complex commands log after-images (`Put`).
//! Layout: tag byte, big-endian integers, `u32`-length binaries, `0`/`1` options.

use wf_application::commands::flow::record::RetainedKey;
use wf_application::commands::queue::Partition;

mod kind;

use kind::{
    CANCEL, CLAIM, CLAIM_CREDITED, COMPLETE, CREATE, EXPIRE, EXTEND_LEASE, FAIL, GOVERNANCE, GROUP,
    LEVEL, LIMIT_LEASE, LIMIT_RELEASE, LIMIT_SPEND, MARKER, POLICY, PUT, RECLAIM, RECLAIM_CREDITED,
    RESTORED, RETRY, RUN, SHARED, SIGNAL, START_AND_CLAIM, STEP_CONTINUE, TRANSITION, UNNAMED,
};

pub(crate) mod borrowed;
mod delta;
mod delta_raw;
#[cfg(test)]
mod delta_tests;
pub(crate) mod limit_delta;
mod out;
mod parts;
pub(crate) mod peek;
mod raw;
mod restored;
mod round;
pub(super) mod shared;
mod stored;
#[cfg(test)]
mod tests;

pub(crate) use delta::DeltaLogged;
pub(crate) use delta_raw::encode_claim_credited_raw;
pub(crate) use parts::{framed_parts, part_ends};
pub(crate) use raw::{encode_claim_raw, raw_create_arrival};
pub(crate) use restored::Restored;
pub(crate) use round::RoundLog;
pub(crate) use shared::take_records;

pub(super) use out::{Count, Out, bin, optional_bin, optional_u64};
use stored::decode_stored;

/// One logged change to one Flow.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Logged {
    Create {
        now: u64,
        partition: Partition,
        id: Vec<u8>,
        flow_type: Vec<u8>,
        state: Vec<u8>,
        run_at: Option<u64>,
        payload: Option<Vec<u8>>,
        priority: u8,
    },
    Claim {
        now: u64,
        partition: Partition,
        id: Vec<u8>,
        expected_state: Vec<u8>,
        worker: Vec<u8>,
        token: Vec<u8>,
        lease_ms: u64,
        /// Taken from an expired lease; logged with its own tag.
        reclaim: bool,
    },
    Complete {
        now: u64,
        partition: Partition,
        id: Vec<u8>,
        token: Vec<u8>,
        fence: u64,
        result: Option<Vec<u8>>,
    },
    /// Completed Flows removed after their retention.
    Expire {
        now: u64,
        keys: Vec<(Partition, Vec<u8>)>,
    },
    /// Where a shard captured its state for a snapshot: its records logged
    /// before this are in the snapshot, those after it are not.
    Marker { snapshot: u64, shard: u16 },
    /// A Flow's state after a command, as a shard image record.
    Put {
        partition: Partition,
        image: Vec<u8>,
    },
    /// Changes logged as one record so they are all or nothing (a spawn:
    /// the parent and its children; ADR-014 step 8).
    Group(Vec<Logged>),
    /// A Flow type's policy as set on shard 0 (ADR-014 step 9): its
    /// generation and its normalized form as an encoded term.
    Policy {
        flow_type: Vec<u8>,
        generation: u64,
        policy: Vec<u8>,
    },
    /// A shared value stored under its reference (ADR-014 step 5).
    Shared {
        partition: Partition,
        reference: Vec<u8>,
        bytes: Vec<u8>,
        expires_at: Option<u64>,
    },
    /// A governance record stored, or removed when `value` is `None`
    /// (ADR-014 step 15): the partition its name routes as, its kind's
    /// tag, its name and its stored form.
    Governance {
        partition: Partition,
        kind: u8,
        name: Vec<u8>,
        value: Option<Vec<u8>>,
    },
    /// The group's format level, raised to this one (ADR-047).
    Level(u16),
    /// A finished Flow brought back from a pack of the archive (ADR-068).
    Restored(Box<Restored>),
    /// Old values of a Flow that nothing named any more: they are gone
    /// (ADR-069).
    Unnamed {
        partition: Partition,
        id: Vec<u8>,
        versions: Vec<RetainedKey>,
    },
    /// Already-encoded log record bytes from fast-path Create/Claim/Complete,
    /// avoiding per-item `Logged` field clones and drop churn.
    Raw(Vec<u8>),
    /// Compact delta lifecycle change logged without the Flow's payload.
    Delta(DeltaLogged),
}

impl Logged {
    /// The partition of a single-Flow change; `None` for a sweep.
    pub(crate) fn partition(&self) -> Option<&Partition> {
        match self {
            Self::Create { partition, .. }
            | Self::Claim { partition, .. }
            | Self::Complete { partition, .. }
            | Self::Put { partition, .. }
            | Self::Shared { partition, .. }
            | Self::Unnamed { partition, .. }
            | Self::Governance { partition, .. } => Some(partition),
            Self::Restored(restored) => Some(&restored.partition),
            Self::Group(changes) => changes.first().and_then(Self::partition),
            Self::Delta(delta) => Some(delta.partition()),
            Self::Expire { .. }
            | Self::Marker { .. }
            | Self::Policy { .. }
            | Self::Level(_)
            | Self::Raw(_) => None,
        }
    }

    /// Encodes the change into a buffer of its exact size, so a big value
    /// waiting to be written takes its own bytes and no more (ADR-032);
    /// `None` when a field is longer than `u32::MAX`.
    pub(crate) fn encode(&self) -> Option<Vec<u8>> {
        if let Self::Raw(bytes) = self {
            return Some(bytes.clone());
        }
        let mut out = Vec::with_capacity(self.encoded_len()?);
        self.write(&mut out)?;
        Some(out)
    }

    /// The length of the change's record.
    pub(super) fn encoded_len(&self) -> Option<usize> {
        if let Self::Raw(bytes) = self {
            return Some(bytes.len());
        }
        let mut count = Count(0);
        self.write(&mut count)?;
        Some(count.0)
    }

    /// Writes the change's record to `out`.
    pub(super) fn write(&self, out: &mut impl Out) -> Option<()> {
        match self {
            Self::Create {
                now,
                partition,
                id,
                flow_type,
                state,
                run_at,
                payload,
                priority,
            } => {
                out.byte(CREATE);
                head(out, *now, partition, id)?;
                bin(out, flow_type)?;
                bin(out, state)?;
                optional_u64(out, *run_at);
                optional_bin(out, payload.as_deref())?;
                out.byte(*priority);
            }
            Self::Claim {
                now,
                partition,
                id,
                expected_state,
                worker,
                token,
                lease_ms,
                reclaim,
            } => {
                out.byte(if *reclaim { RECLAIM } else { CLAIM });
                head(out, *now, partition, id)?;
                bin(out, expected_state)?;
                bin(out, worker)?;
                bin(out, token)?;
                out.put(&lease_ms.to_be_bytes());
            }
            Self::Complete {
                now,
                partition,
                id,
                token,
                fence,
                result,
            } => {
                out.byte(COMPLETE);
                head(out, *now, partition, id)?;
                bin(out, token)?;
                out.put(&fence.to_be_bytes());
                optional_bin(out, result.as_deref())?;
            }
            Self::Put { .. }
            | Self::Group(_)
            | Self::Shared { .. }
            | Self::Policy { .. }
            | Self::Level(_)
            | Self::Restored(_)
            | Self::Unnamed { .. }
            | Self::Governance { .. } => {
                stored::encode(self, out)?;
            }
            Self::Marker { snapshot, shard } => {
                out.byte(MARKER);
                out.put(&snapshot.to_be_bytes());
                out.put(&shard.to_be_bytes());
            }
            Self::Expire { now, keys } => {
                (!keys.is_empty()).then_some(())?;
                out.byte(EXPIRE);
                out.put(&now.to_be_bytes());
                out.put(&u32::try_from(keys.len()).ok()?.to_be_bytes());
                for (partition, id) in keys {
                    bin(out, partition.name())?;
                    bin(out, id)?;
                }
            }
            Self::Raw(bytes) => out.put(bytes),
            Self::Delta(delta) => delta.write(out)?,
        }
        Some(())
    }

    /// Decodes one record; `None` when it is not exactly one valid change.
    pub(crate) fn decode(bytes: &[u8]) -> Option<Self> {
        decode(bytes).ok()
    }
}

/// A record that is not exactly one valid change.
pub(super) struct Malformed;

fn decode(bytes: &[u8]) -> Result<Logged, Malformed> {
    let mut reader = Reader(bytes);
    let tag = reader.u8()?;
    if let Some(logged) = decode_stored(tag, &mut reader)? {
        return Ok(logged);
    }
    let now = reader.u64()?;
    if tag == MARKER {
        let shard = u16::from_be_bytes(reader.array()?);
        return reader
            .0
            .is_empty()
            .then_some(Logged::Marker {
                snapshot: now,
                shard,
            })
            .ok_or(Malformed);
    }
    if tag == EXPIRE {
        let count = u32::from_be_bytes(reader.array()?);
        let mut keys = Vec::new();
        for _ in 0..count {
            let partition = Partition::parse(reader.bin()?);
            keys.push((partition, reader.bin()?.to_vec()));
        }
        return (reader.0.is_empty() && !keys.is_empty())
            .then_some(Logged::Expire { now, keys })
            .ok_or(Malformed);
    }
    if let Some(delta) = limit_delta::decode_limit_delta(tag, now, &mut reader)? {
        return reader
            .0
            .is_empty()
            .then_some(Logged::Delta(delta))
            .ok_or(Malformed);
    }
    let partition = Partition::parse(reader.bin()?);
    let id = reader.bin()?.to_vec();
    let logged = match tag {
        CREATE => Logged::Create {
            now,
            partition,
            id,
            flow_type: reader.bin()?.to_vec(),
            state: reader.bin()?.to_vec(),
            run_at: reader.optional_u64()?,
            payload: reader.optional_bin()?,
            priority: reader.u8()?,
        },
        CLAIM | RECLAIM => Logged::Claim {
            now,
            partition,
            id,
            expected_state: reader.bin()?.to_vec(),
            worker: reader.bin()?.to_vec(),
            token: reader.bin()?.to_vec(),
            lease_ms: reader.u64()?,
            reclaim: tag == RECLAIM,
        },
        COMPLETE => Logged::Complete {
            now,
            partition,
            id,
            token: reader.bin()?.to_vec(),
            fence: reader.u64()?,
            result: reader.optional_bin()?,
        },
        _ => match delta::decode_delta(tag, now, partition, id, &mut reader)? {
            Some(delta) => Logged::Delta(delta),
            None => return Err(Malformed),
        },
    };
    reader.0.is_empty().then_some(logged).ok_or(Malformed)
}

#[inline]
pub(super) fn head(out: &mut impl Out, now: u64, partition: &Partition, id: &[u8]) -> Option<()> {
    out.put(&now.to_be_bytes());
    bin(out, partition.name())?;
    bin(out, id)
}

pub(super) struct Reader<'a>(pub(super) &'a [u8]);

impl<'a> Reader<'a> {
    pub(super) fn take(&mut self, length: usize) -> Result<&'a [u8], Malformed> {
        let (head, rest) = self.0.split_at_checked(length).ok_or(Malformed)?;
        self.0 = rest;
        Ok(head)
    }

    pub(super) fn array<const N: usize>(&mut self) -> Result<[u8; N], Malformed> {
        self.take(N)?.try_into().map_err(|_| Malformed)
    }

    pub(super) fn u8(&mut self) -> Result<u8, Malformed> {
        let [byte] = self.array()?;
        Ok(byte)
    }

    pub(super) fn u64(&mut self) -> Result<u64, Malformed> {
        self.array().map(u64::from_be_bytes)
    }

    pub(super) fn bin(&mut self) -> Result<&'a [u8], Malformed> {
        let length = u32::from_be_bytes(self.array()?);
        self.take(usize::try_from(length).map_err(|_| Malformed)?)
    }

    pub(super) fn optional_bin(&mut self) -> Result<Option<Vec<u8>>, Malformed> {
        self.optional_bin_slice()
            .map(|slice| slice.map(<[u8]>::to_vec))
    }

    pub(super) fn optional_bin_slice(&mut self) -> Result<Option<&'a [u8]>, Malformed> {
        match self.u8()? {
            0 => Ok(None),
            1 => Ok(Some(self.bin()?)),
            _ => Err(Malformed),
        }
    }

    pub(super) fn optional_u64(&mut self) -> Result<Option<u64>, Malformed> {
        match self.u8()? {
            0 => Ok(None),
            1 => self.u64().map(Some),
            _ => Err(Malformed),
        }
    }
}
