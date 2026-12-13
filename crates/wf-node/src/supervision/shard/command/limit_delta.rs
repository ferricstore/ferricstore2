//! Compact delta WAL records for governance limit operations (`LIMIT_SPEND = 25`,
//! `LIMIT_LEASE = 26`, `LIMIT_RELEASE = 27`).
//!
//! Each record starts with `[tag: u8][now: u64][scope: bin]` so follower shard
//! peeking (`Partition::parse(scope)`) works with zero allocation while avoiding
//! per-op `Owner::encode()` serialization of all active reservations.

use wf_application::commands::flow::governance::limit::Configuration;
use wf_application::commands::queue::Partition;

use super::{
    DeltaLogged, LIMIT_LEASE, LIMIT_RELEASE, LIMIT_SPEND, Malformed, Out, Reader, bin, optional_u64,
};

mod raw;
#[cfg(test)]
mod tests;

/// One compact delta change to a [`wf_application::commands::flow::governance::limit::Owner`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum LimitDelta {
    Spend {
        now: u64,
        partition: Partition,
        scope: Vec<u8>,
        shard_id: u64,
        amount: u64,
        ttl_ms: Option<u64>,
        config: Configuration,
    },
    Lease {
        now: u64,
        partition: Partition,
        scope: Vec<u8>,
        shard_id: u64,
        amount: u64,
        ttl_ms: u64,
        config: Configuration,
    },
    Release {
        partition: Partition,
        scope: Vec<u8>,
        batches: Vec<(u64, Vec<Vec<u8>>)>,
    },
}

/// Zero-allocation borrowed view of a limit delta WAL record.
pub(crate) enum BorrowedLimit<'a> {
    Spend {
        now: u64,
        scope: &'a [u8],
        shard_id: u64,
        amount: u64,
        ttl_ms: Option<u64>,
        config: Configuration,
    },
    Lease {
        now: u64,
        scope: &'a [u8],
        shard_id: u64,
        amount: u64,
        ttl_ms: u64,
        config: Configuration,
    },
    Release {
        scope: &'a [u8],
        /// Validated raw `[batch_count: u32]([shard_id: u64][id_count: u32][id: bin]*)*`.
        batches_bytes: &'a [u8],
    },
}

fn write_config(out: &mut impl Out, config: &Configuration) {
    optional_u64(out, config.limit);
    optional_u64(out, config.config_version);
    match &config.policy_version {
        None => out.byte(0),
        Some(digest) => {
            out.byte(1);
            out.put(digest);
        }
    }
}

fn read_config(reader: &mut Reader<'_>) -> Result<Configuration, Malformed> {
    let limit = reader.optional_u64()?;
    let config_version = reader.optional_u64()?;
    let policy_version = match reader.u8()? {
        0 => None,
        1 => Some(reader.array::<32>()?),
        _ => return Err(Malformed),
    };
    Ok(Configuration {
        limit,
        config_version,
        policy_version,
    })
}

fn write_release_batches(
    out: &mut impl Out,
    scope: &[u8],
    batches: &[(u64, Vec<Vec<u8>>)],
) -> Option<()> {
    out.byte(LIMIT_RELEASE);
    out.put(&0_u64.to_be_bytes());
    bin(out, scope)?;
    out.put(&u32::try_from(batches.len()).ok()?.to_be_bytes());
    for (shard_id, ids) in batches {
        out.put(&shard_id.to_be_bytes());
        out.put(&u32::try_from(ids.len()).ok()?.to_be_bytes());
        for id in ids {
            bin(out, id)?;
        }
    }
    Some(())
}

impl LimitDelta {
    pub(crate) const fn partition(&self) -> &Partition {
        match self {
            Self::Spend { partition, .. }
            | Self::Lease { partition, .. }
            | Self::Release { partition, .. } => partition,
        }
    }

    pub(super) fn write(&self, out: &mut impl Out) -> Option<()> {
        match self {
            Self::Spend {
                now,
                scope,
                shard_id,
                amount,
                ttl_ms,
                config,
                ..
            } => {
                out.byte(LIMIT_SPEND);
                out.put(&now.to_be_bytes());
                bin(out, scope)?;
                out.put(&shard_id.to_be_bytes());
                out.put(&amount.to_be_bytes());
                optional_u64(out, *ttl_ms);
                write_config(out, config);
            }
            Self::Lease {
                now,
                scope,
                shard_id,
                amount,
                ttl_ms,
                config,
                ..
            } => {
                out.byte(LIMIT_LEASE);
                out.put(&now.to_be_bytes());
                bin(out, scope)?;
                out.put(&shard_id.to_be_bytes());
                out.put(&amount.to_be_bytes());
                out.put(&ttl_ms.to_be_bytes());
                write_config(out, config);
            }
            Self::Release { scope, batches, .. } => write_release_batches(out, scope, batches)?,
        }
        Some(())
    }
}

pub(super) fn decode_limit_delta(
    tag: u8,
    now: u64,
    reader: &mut Reader<'_>,
) -> Result<Option<DeltaLogged>, Malformed> {
    let delta = match tag {
        LIMIT_SPEND => {
            let scope = reader.bin()?.to_vec();
            let partition = Partition::parse(&scope);
            let shard_id = reader.u64()?;
            let amount = reader.u64()?;
            let ttl_ms = reader.optional_u64()?;
            let config = read_config(reader)?;
            LimitDelta::Spend {
                now,
                partition,
                scope,
                shard_id,
                amount,
                ttl_ms,
                config,
            }
        }
        LIMIT_LEASE => {
            let scope = reader.bin()?.to_vec();
            let partition = Partition::parse(&scope);
            let shard_id = reader.u64()?;
            let amount = reader.u64()?;
            let ttl_ms = reader.u64()?;
            let config = read_config(reader)?;
            LimitDelta::Lease {
                now,
                partition,
                scope,
                shard_id,
                amount,
                ttl_ms,
                config,
            }
        }
        LIMIT_RELEASE => {
            let scope = reader.bin()?.to_vec();
            let partition = Partition::parse(&scope);
            let batch_count = u32::from_be_bytes(reader.array()?);
            let mut batches = Vec::with_capacity(usize::try_from(batch_count).unwrap_or(0).min(64));
            for _ in 0..batch_count {
                let shard_id = reader.u64()?;
                let id_count = u32::from_be_bytes(reader.array()?);
                let mut ids = Vec::with_capacity(usize::try_from(id_count).unwrap_or(0).min(256));
                for _ in 0..id_count {
                    ids.push(reader.bin()?.to_vec());
                }
                batches.push((shard_id, ids));
            }
            LimitDelta::Release {
                partition,
                scope,
                batches,
            }
        }
        _ => return Ok(None),
    };
    Ok(Some(DeltaLogged::Limit(Box::new(delta))))
}

pub(super) fn decode_borrowed_limit<'a>(
    tag: u8,
    now: u64,
    reader: &mut Reader<'a>,
) -> Result<BorrowedLimit<'a>, Malformed> {
    match tag {
        LIMIT_SPEND => Ok(BorrowedLimit::Spend {
            now,
            scope: reader.bin()?,
            shard_id: reader.u64()?,
            amount: reader.u64()?,
            ttl_ms: reader.optional_u64()?,
            config: read_config(reader)?,
        }),
        LIMIT_LEASE => Ok(BorrowedLimit::Lease {
            now,
            scope: reader.bin()?,
            shard_id: reader.u64()?,
            amount: reader.u64()?,
            ttl_ms: reader.u64()?,
            config: read_config(reader)?,
        }),
        LIMIT_RELEASE => {
            let scope = reader.bin()?;
            let batches_bytes = reader.0;
            let batch_count = u32::from_be_bytes(reader.array()?);
            for _ in 0..batch_count {
                let _shard_id = reader.u64()?;
                let id_count = u32::from_be_bytes(reader.array()?);
                for _ in 0..id_count {
                    let _id = reader.bin()?;
                }
            }
            Ok(BorrowedLimit::Release {
                scope,
                batches_bytes,
            })
        }
        _ => Err(Malformed),
    }
}

/// Visits every `(shard_id, ids)` batch inside a validated `LIMIT_RELEASE`
/// payload slice, reusing `ids_scratch` across batches with zero per-id allocs.
pub(in crate::supervision::shard) fn visit_borrowed_release_batches<'a>(
    batches_bytes: &'a [u8],
    ids_scratch: &mut Vec<&'a [u8]>,
    mut visit: impl FnMut(u64, &[&'a [u8]]),
) -> Result<(), Malformed> {
    let mut reader = Reader(batches_bytes);
    let batch_count = u32::from_be_bytes(reader.array()?);
    for _ in 0..batch_count {
        let shard_id = reader.u64()?;
        let id_count = u32::from_be_bytes(reader.array()?);
        ids_scratch.clear();
        for _ in 0..id_count {
            ids_scratch.push(reader.bin()?);
        }
        visit(shard_id, ids_scratch);
    }
    if reader.0.is_empty() {
        Ok(())
    } else {
        Err(Malformed)
    }
}
