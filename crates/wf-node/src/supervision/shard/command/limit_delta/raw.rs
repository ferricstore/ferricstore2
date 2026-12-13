//! Direct exact-size framed encoders appending limit delta WAL records
//! (`LIMIT_SPEND = 25`, `LIMIT_LEASE = 26`, `LIMIT_RELEASE = 27`) straight
//! into [`RoundLog`]'s flat slab.

use wf_application::commands::flow::governance::limit::Configuration;

use super::super::raw::write_len_bytes;
use super::super::{LIMIT_LEASE, LIMIT_RELEASE, LIMIT_SPEND, RoundLog};

const fn opt_u64_len(value: Option<u64>) -> usize {
    if value.is_some() { 9 } else { 1 }
}

const fn config_len(config: &Configuration) -> usize {
    let policy_len = if config.policy_version.is_some() {
        33
    } else {
        1
    };
    opt_u64_len(config.limit)
        .saturating_add(opt_u64_len(config.config_version))
        .saturating_add(policy_len)
}

#[inline]
fn write_opt_u64_raw(out: &mut Vec<u8>, value: Option<u64>) {
    match value {
        None => out.push(0),
        Some(number) => {
            let [b0, b1, b2, b3, b4, b5, b6, b7] = number.to_be_bytes();
            out.extend_from_slice(&[1, b0, b1, b2, b3, b4, b5, b6, b7]);
        }
    }
}

fn write_config_raw(out: &mut Vec<u8>, config: &Configuration) {
    write_opt_u64_raw(out, config.limit);
    write_opt_u64_raw(out, config.config_version);
    match &config.policy_version {
        None => out.push(0),
        Some(digest) => {
            out.push(1);
            out.extend_from_slice(digest);
        }
    }
}

fn write_limit_head(
    out: &mut Vec<u8>,
    (framed, size): (bool, usize),
    (tag, now): (u8, u64),
    scope: &[u8],
) -> Option<()> {
    let scope_len = u32::try_from(scope.len()).ok()?;
    let total = if framed { size.checked_add(4)? } else { size };
    out.reserve(total);
    if framed {
        out.extend_from_slice(&u32::try_from(size).ok()?.to_be_bytes());
    }
    out.push(tag);
    out.extend_from_slice(&now.to_be_bytes());
    write_len_bytes(out, scope_len, scope);
    Some(())
}

fn write_limit_spend_raw(
    (out, framed): (&mut Vec<u8>, bool),
    (now, scope): (u64, &[u8]),
    (shard_id, amount, ttl_ms): (u64, u64, Option<u64>),
    config: &Configuration,
) -> Option<()> {
    let size = 29_usize
        .checked_add(scope.len())?
        .checked_add(opt_u64_len(ttl_ms))?
        .checked_add(config_len(config))?;
    write_limit_head(out, (framed, size), (LIMIT_SPEND, now), scope)?;
    out.extend_from_slice(&shard_id.to_be_bytes());
    out.extend_from_slice(&amount.to_be_bytes());
    write_opt_u64_raw(out, ttl_ms);
    write_config_raw(out, config);
    Some(())
}

fn write_limit_lease_raw(
    (out, framed): (&mut Vec<u8>, bool),
    (now, scope): (u64, &[u8]),
    (shard_id, amount, ttl_ms): (u64, u64, u64),
    config: &Configuration,
) -> Option<()> {
    let size = 37_usize
        .checked_add(scope.len())?
        .checked_add(config_len(config))?;
    write_limit_head(out, (framed, size), (LIMIT_LEASE, now), scope)?;
    out.extend_from_slice(&shard_id.to_be_bytes());
    out.extend_from_slice(&amount.to_be_bytes());
    out.extend_from_slice(&ttl_ms.to_be_bytes());
    write_config_raw(out, config);
    Some(())
}

fn write_limit_release_raw(
    (out, framed): (&mut Vec<u8>, bool),
    scope: &[u8],
    batches: &[(u64, Vec<Vec<u8>>)],
) -> Option<()> {
    let batch_count = u32::try_from(batches.len()).ok()?;
    let mut size = 17_usize.checked_add(scope.len())?;
    for (_, ids) in batches {
        let _ = u32::try_from(ids.len()).ok()?;
        size = size.checked_add(12)?;
        for id in ids {
            let _ = u32::try_from(id.len()).ok()?;
            size = size.checked_add(4)?.checked_add(id.len())?;
        }
    }
    write_limit_head(out, (framed, size), (LIMIT_RELEASE, 0), scope)?;
    out.extend_from_slice(&batch_count.to_be_bytes());
    for (shard_id, ids) in batches {
        let id_count = u32::try_from(ids.len()).ok()?;
        out.extend_from_slice(&shard_id.to_be_bytes());
        out.extend_from_slice(&id_count.to_be_bytes());
        for id in ids {
            let id_len = u32::try_from(id.len()).ok()?;
            write_len_bytes(out, id_len, id);
        }
    }
    Some(())
}

impl RoundLog {
    /// Encodes a compact `LIMIT_SPEND` delta straight into this round's raw slab.
    pub(crate) fn push_limit_spend_raw(
        &mut self,
        now: u64,
        scope: &[u8],
        (shard_id, amount, ttl_ms): (u64, u64, Option<u64>),
        config: &Configuration,
    ) {
        self.push_raw(false, |out, framed| {
            write_limit_spend_raw(
                (out, framed),
                (now, scope),
                (shard_id, amount, ttl_ms),
                config,
            )
        });
    }

    /// Encodes a compact `LIMIT_LEASE` delta straight into this round's raw slab.
    pub(crate) fn push_limit_lease_raw(
        &mut self,
        now: u64,
        scope: &[u8],
        (shard_id, amount, ttl_ms): (u64, u64, u64),
        config: &Configuration,
    ) {
        self.push_raw(false, |out, framed| {
            write_limit_lease_raw(
                (out, framed),
                (now, scope),
                (shard_id, amount, ttl_ms),
                config,
            )
        });
    }

    /// Encodes a compact `LIMIT_RELEASE` delta straight into this round's raw slab.
    pub(crate) fn push_limit_release_raw(&mut self, scope: &[u8], batches: &[(u64, Vec<Vec<u8>>)]) {
        self.push_raw(false, |out, framed| {
            write_limit_release_raw((out, framed), scope, batches)
        });
    }
}
