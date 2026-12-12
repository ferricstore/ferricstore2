//! A limit's stored form: its reply map with the policy version's
//! fingerprint, the spend count, and each lease's reservation ids in use
//! and recorded count.

use std::collections::{BTreeMap, BTreeSet};

use super::super::super::term::{Term, map};
use super::{Lease, Owner};

fn int(term: &Term, key: &str) -> Option<u64> {
    match term.get(key.as_bytes()) {
        Some(Term::Int(value)) => u64::try_from(*value).ok(),
        _ => None,
    }
}

fn put_key(out: &mut Vec<u8>, key: &[u8]) -> Option<()> {
    let len = u32::try_from(key.len()).ok()?;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(key);
    Some(())
}

fn put_int_field(out: &mut Vec<u8>, key: &[u8], value: u64) -> Option<()> {
    put_key(out, key)?;
    out.push(3);
    let signed = i64::try_from(value).unwrap_or(i64::MAX);
    out.extend_from_slice(&signed.to_be_bytes());
    Some(())
}

fn put_bin_field(out: &mut Vec<u8>, key: &[u8], value: &[u8]) -> Option<()> {
    put_key(out, key)?;
    out.push(4);
    let len = u32::try_from(value.len()).ok()?;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(value);
    Some(())
}

fn encode_lease(lease: &Lease, out: &mut Vec<u8>) -> Option<()> {
    out.push(6);
    out.extend_from_slice(&10_u32.to_be_bytes());
    put_int_field(out, b"shard_id", lease.shard_id)?;
    put_int_field(out, b"epoch", lease.epoch)?;
    put_int_field(out, b"expires_at_ms", lease.expires_at_ms)?;
    put_int_field(out, b"available", lease.available)?;
    put_int_field(out, b"in_use", lease.in_use)?;
    put_int_field(out, b"pending_reclaim", lease.pending_reclaim)?;
    put_key(out, b"drain_rate")?;
    out.push(7);
    out.extend_from_slice(&0.0_f64.to_bits().to_be_bytes());
    if let Some(ts) = lease.last_spend_at_ms {
        put_int_field(out, b"last_spend_at_ms", ts)?;
    } else {
        put_key(out, b"last_spend_at_ms")?;
        out.push(0);
    }
    put_key(out, b"active")?;
    out.push(5);
    let active_len = u32::try_from(lease.active.len()).ok()?;
    out.extend_from_slice(&active_len.to_be_bytes());
    for id in &lease.active {
        out.push(4);
        let id_len = u32::try_from(id.len()).ok()?;
        out.extend_from_slice(&id_len.to_be_bytes());
        out.extend_from_slice(id);
    }
    put_int_field(out, b"recorded", lease.recorded)
}

fn lease(term: &Term) -> Option<Lease> {
    let active = match term.get(b"active") {
        Some(Term::List(items)) => items
            .iter()
            .map(|item| match item {
                Term::Bin(id) => Some(id.clone()),
                _ => None,
            })
            .collect::<Option<BTreeSet<_>>>()?,
        _ => return None,
    };
    let last_spend_at_ms = match term.get(b"last_spend_at_ms") {
        None | Some(Term::Nil) => None,
        Some(Term::Int(at)) => Some(u64::try_from(*at).ok()?),
        Some(_) => return None,
    };
    Some(Lease {
        shard_id: int(term, "shard_id")?,
        epoch: int(term, "epoch")?,
        expires_at_ms: int(term, "expires_at_ms")?,
        available: int(term, "available")?,
        in_use: int(term, "in_use")?,
        pending_reclaim: int(term, "pending_reclaim")?,
        last_spend_at_ms,
        active,
        recorded: int(term, "recorded")?,
    })
}

impl Owner {
    /// The stored form, streamed directly into one `Vec<u8>` without
    /// intermediate `Term` trees or per-reservation `Vec<u8>` clones.
    #[must_use]
    pub fn encode(&self) -> Option<Vec<u8>> {
        let active_bytes = self.leases.values().fold(0_usize, |sum, lease| {
            sum.saturating_add(220)
                .saturating_add(lease.active.len().saturating_mul(44))
        });
        let mut out = Vec::with_capacity(
            192_usize
                .saturating_add(self.scope.len())
                .saturating_add(active_bytes),
        );
        out.push(6);
        out.extend_from_slice(&8_u32.to_be_bytes());
        put_bin_field(&mut out, b"scope", &self.scope)?;
        put_int_field(&mut out, b"limit", self.limit)?;
        put_int_field(&mut out, b"free", self.free)?;
        put_int_field(&mut out, b"config_version", self.config_version)?;
        put_int_field(&mut out, b"epoch", self.epoch)?;
        if let Some(digest) = &self.policy_version {
            put_bin_field(&mut out, b"policy_version", digest)?;
        } else {
            put_key(&mut out, b"policy_version")?;
            out.push(0);
        }
        put_key(&mut out, b"leases")?;
        out.push(5);
        let lease_len = u32::try_from(self.leases.len()).ok()?;
        out.extend_from_slice(&lease_len.to_be_bytes());
        for lease in self.leases.values() {
            encode_lease(lease, &mut out)?;
        }
        put_int_field(&mut out, b"batches", self.batches)?;
        Some(out)
    }

    /// Reads the stored form; `None` when it is not a limit.
    #[must_use]
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let Some((term, [])) = Term::decode(bytes) else {
            return None;
        };
        let policy_version = match term.get(b"policy_version") {
            None | Some(Term::Nil) => None,
            Some(Term::Bin(digest)) => Some(<[u8; 32]>::try_from(digest.as_slice()).ok()?),
            Some(_) => return None,
        };
        let leases = match term.get(b"leases") {
            Some(Term::List(items)) => items
                .iter()
                .map(|item| lease(item).map(|lease| (lease.shard_id, lease)))
                .collect::<Option<BTreeMap<_, _>>>()?,
            _ => return None,
        };
        let scope = match term.get(b"scope") {
            Some(Term::Bin(scope)) => scope.clone(),
            _ => return None,
        };
        Some(Self {
            scope,
            limit: int(&term, "limit")?,
            free: int(&term, "free")?,
            config_version: int(&term, "config_version")?,
            epoch: int(&term, "epoch")?,
            policy_version,
            leases,
            batches: int(&term, "batches")?,
        })
    }

    /// The owner as Elixir replies with it.
    #[must_use]
    pub fn view(&self) -> Term {
        let hash = self
            .policy_version
            .map(|digest| Term::Bin(crate::routing::base64url_nopad(&digest).into_bytes()));
        map(vec![
            ("scope", Term::Bin(self.scope.clone())),
            ("limit", Term::int(self.limit)),
            ("free", Term::int(self.free)),
            ("config_version", Term::int(self.config_version)),
            ("epoch", Term::int(self.epoch)),
            (
                "leases",
                Term::Map(
                    self.leases
                        .iter()
                        .map(|(shard, lease)| (shard.to_string().into_bytes(), lease.view()))
                        .collect(),
                ),
            ),
            ("policy_version_hash", hash.unwrap_or(Term::Nil)),
        ])
    }
}

impl Lease {
    /// The lease as Elixir replies with it.
    #[must_use]
    pub fn view(&self) -> Term {
        map(vec![
            ("shard_id", Term::int(self.shard_id)),
            ("epoch", Term::int(self.epoch)),
            ("expires_at_ms", Term::int(self.expires_at_ms)),
            ("available", Term::int(self.available)),
            ("in_use", Term::int(self.in_use)),
            ("pending_reclaim", Term::int(self.pending_reclaim)),
            ("drain_rate", Term::Float(0.0)),
            (
                "last_spend_at_ms",
                Term::optional_int(self.last_spend_at_ms),
            ),
        ])
    }
}

/// `policy_version_fingerprint/1`: SHA-256 of the version's Erlang
/// external term (a binary, or an integer), as Elixir hashes it.
#[must_use]
pub fn fingerprint(version: &Term) -> Option<[u8; 32]> {
    use sha2::{Digest, Sha256};
    let mut term = vec![131_u8];
    match version {
        Term::Bin(bytes) => {
            term.push(109);
            term.extend_from_slice(&u32::try_from(bytes.len()).ok()?.to_be_bytes());
            term.extend_from_slice(bytes);
        }
        Term::Int(number) if (0..=255).contains(number) => {
            term.push(97);
            term.push(u8::try_from(*number).ok()?);
        }
        Term::Int(number) if i32::try_from(*number).is_ok() => {
            term.push(98);
            term.extend_from_slice(&i32::try_from(*number).ok()?.to_be_bytes());
        }
        Term::Int(number) => {
            let magnitude = number.unsigned_abs().to_le_bytes();
            let length = magnitude
                .iter()
                .rposition(|byte| *byte != 0)?
                .saturating_add(1);
            term.push(110);
            term.push(u8::try_from(length).ok()?);
            term.push(u8::from(*number < 0));
            term.extend_from_slice(magnitude.get(..length)?);
        }
        _ => return None,
    }
    Some(Sha256::digest(&term).into())
}
