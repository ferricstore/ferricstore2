//! `FLOW.WORKER_HEARTBEAT`, `FLOW.WORKER_LEAVE` and `FLOW.WORKERS` (ADR-067):
//! the workers of a pool say that they live, and learn which partitions each
//! would best prefer (ADR-050). Which worker a partition goes to is in
//! [`rank`]; who lives is what a node keeps in memory.
//!
//! ```
//! use wf_application::commands::flow::{FlowCommand, Term, parse, workers};
//!
//! let asked = Term::Map(vec![
//!     (b"pool".to_vec(), Term::text("render")),
//!     (b"worker".to_vec(), Term::text("w1")),
//!     (b"ttl_ms".to_vec(), Term::Int(30_000)),
//!     (b"partition_keys".to_vec(), Term::List(vec![Term::text("model-a")])),
//! ]);
//! let Ok(FlowCommand::Workers(command)) = parse("FLOW.WORKER_HEARTBEAT", &asked) else {
//!     panic!("a heartbeat");
//! };
//! assert!(matches!(*command, workers::Command::Heartbeat(_)));
//! ```

pub mod rank;

#[cfg(test)]
mod tests;

use std::collections::HashSet;

use super::FlowError;
use super::opts::Opts;
use super::term::{Term, map};

/// Most partitions a worker names.
pub const MAX_PARTITIONS: usize = 1_024;
/// How long a heartbeat holds when it does not say.
pub const DEFAULT_TTL_MS: u64 = 30_000;
/// The shortest and the longest time a heartbeat holds.
pub const TTL_MS: std::ops::RangeInclusive<u64> = 1_000..=600_000;
/// How many workers a list has when it does not say, and at most.
pub const LISTED: (usize, usize) = (100, 1_000);
/// Longest name of a pool, a worker or a partition.
const MAX_NAME_BYTES: usize = 256;
const PARTITIONS: &str = "partition_keys";

/// One command of the workers of a pool.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Command {
    /// `FLOW.WORKER_HEARTBEAT`.
    Heartbeat(Heartbeat),
    /// `FLOW.WORKER_LEAVE`.
    Leave(Leave),
    /// `FLOW.WORKERS`.
    List(List),
}

impl Command {
    /// The pool it names.
    #[must_use]
    pub fn pool(&self) -> &[u8] {
        match self {
            Self::Heartbeat(beat) => &beat.pool,
            Self::Leave(leave) => &leave.pool,
            Self::List(list) => &list.pool,
        }
    }

    /// Whether it tells who lives, and changes nothing.
    #[must_use]
    pub const fn lists(&self) -> bool {
        matches!(self, Self::List(_))
    }

    /// The partitions it names.
    #[must_use]
    pub fn partitions(&self) -> &[Vec<u8>] {
        match self {
            Self::Heartbeat(beat) => &beat.partitions,
            Self::Leave(_) | Self::List(_) => &[],
        }
    }
}

/// A worker lives, and could take from these partitions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Heartbeat {
    /// The pool it is one of.
    pub pool: Vec<u8>,
    /// Its name, one of its own in the pool.
    pub worker: Vec<u8>,
    /// How long it counts as living without another heartbeat.
    pub ttl_ms: u64,
    /// The partitions it could take from, none twice.
    pub partitions: Vec<Vec<u8>>,
}

/// A worker stops.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Leave {
    /// The pool it was one of.
    pub pool: Vec<u8>,
    /// Its name.
    pub worker: Vec<u8>,
}

/// Who lives in a pool.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct List {
    /// The pool.
    pub pool: Vec<u8>,
    /// Most workers told.
    pub limit: usize,
}

/// The state of a pool, as each answer tells it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Told {
    /// Grows with each change of who lives or what they name.
    pub epoch: u64,
    /// How many live.
    pub workers: usize,
    /// Whether some may live that the node has not heard of yet.
    pub settling: bool,
}

/// One worker of a list.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Live {
    /// Its name.
    pub worker: Vec<u8>,
    /// How long it still counts as living.
    pub expires_in_ms: u64,
    /// How many partitions are its own.
    pub assigned: u64,
}

/// Whether `name` is one of these commands.
#[must_use]
pub fn is_workers(name: &str) -> bool {
    matches!(
        name,
        "FLOW.WORKER_HEARTBEAT" | "FLOW.WORKER_LEAVE" | "FLOW.WORKERS"
    )
}

/// Reads one of these commands.
///
/// # Errors
/// A pool, worker or partition that is missing, empty or too long, more than
/// [`MAX_PARTITIONS`], a time outside [`TTL_MS`] and a limit past [`LISTED`].
pub fn parse(name: &str, args: &Term) -> Result<Command, FlowError> {
    let own: &[&str] = match name {
        "FLOW.WORKER_HEARTBEAT" => &["pool", "worker", "ttl_ms", PARTITIONS],
        "FLOW.WORKER_LEAVE" => &["pool", "worker"],
        _ => &["pool", "limit"],
    };
    let opts = Opts::new(name, args, own)?;
    let pool = named(&opts, "pool")?;
    Ok(match name {
        "FLOW.WORKER_HEARTBEAT" => Command::Heartbeat(Heartbeat {
            pool,
            worker: named(&opts, "worker")?,
            ttl_ms: ttl(&opts)?,
            partitions: partitions(&opts)?,
        }),
        "FLOW.WORKER_LEAVE" => Command::Leave(Leave {
            pool,
            worker: named(&opts, "worker")?,
        }),
        _ => Command::List(List {
            pool,
            limit: limit(&opts)?,
        }),
    })
}

/// The name under `key`.
fn named(opts: &Opts<'_>, key: &str) -> Result<Vec<u8>, FlowError> {
    let name = opts.required_binary(key)?;
    if name.len() > MAX_NAME_BYTES {
        let long = format!("is longer than {MAX_NAME_BYTES} bytes");
        return Err(FlowError::flow(key, &long));
    }
    Ok(name)
}

fn ttl(opts: &Opts<'_>) -> Result<u64, FlowError> {
    let ttl_ms = opts.positive_integer("ttl_ms")?.unwrap_or(DEFAULT_TTL_MS);
    if TTL_MS.contains(&ttl_ms) {
        return Ok(ttl_ms);
    }
    let outside = format!("must be from {} to {}", TTL_MS.start(), TTL_MS.end());
    Err(FlowError::flow("ttl_ms", &outside))
}

fn limit(opts: &Opts<'_>) -> Result<usize, FlowError> {
    let (default, most) = LISTED;
    match opts.positive_integer("limit")? {
        None => Ok(default),
        Some(limit) => usize::try_from(limit)
            .ok()
            .filter(|limit| *limit <= most)
            .ok_or_else(|| FlowError::flow("limit", &format!("exceeds maximum {most}"))),
    }
}

/// The partitions, each the first time it is named.
fn partitions(opts: &Opts<'_>) -> Result<Vec<Vec<u8>>, FlowError> {
    let items = match opts.get(PARTITIONS) {
        Some(Term::List(items)) if !items.is_empty() => items,
        _ => return Err(FlowError::flow(PARTITIONS, "must be a non-empty list")),
    };
    if items.len() > MAX_PARTITIONS {
        let many = format!("exceeds maximum {MAX_PARTITIONS}");
        return Err(FlowError::flow(PARTITIONS, &many));
    }
    let mut seen = HashSet::with_capacity(items.len());
    let mut kept = Vec::with_capacity(items.len());
    for item in items {
        let name = match item {
            Term::Bin(name) if !name.is_empty() => name,
            _ => {
                return Err(FlowError::flow(
                    PARTITIONS,
                    "must contain non-empty strings",
                ));
            }
        };
        if name.len() > MAX_NAME_BYTES {
            let long = format!("must contain names of at most {MAX_NAME_BYTES} bytes");
            return Err(FlowError::flow(PARTITIONS, &long));
        }
        if seen.insert(name.as_slice()) {
            kept.push(name.clone());
        }
    }
    Ok(kept)
}

/// The answer to a heartbeat: the worker's own partitions and the pool.
#[must_use]
pub fn assigned(told: Told, partitions: Vec<Vec<u8>>) -> Term {
    let own = partitions.into_iter().map(Term::Bin).collect();
    map(vec![
        ("assigned_partitions", Term::List(own)),
        ("epoch", Term::int(told.epoch)),
        ("settling", Term::Bool(told.settling)),
        ("workers", count(told.workers)),
    ])
}

/// The answer to a list.
#[must_use]
pub fn listed(told: Told, workers: Vec<Live>) -> Term {
    let each = workers.into_iter().map(|live| {
        map(vec![
            ("assigned", Term::int(live.assigned)),
            ("expires_in_ms", Term::int(live.expires_in_ms)),
            ("worker", Term::Bin(live.worker)),
        ])
    });
    map(vec![
        ("count", count(told.workers)),
        ("epoch", Term::int(told.epoch)),
        ("settling", Term::Bool(told.settling)),
        ("workers", Term::List(each.collect())),
    ])
}

fn count(workers: usize) -> Term {
    Term::int(u64::try_from(workers).unwrap_or(u64::MAX))
}
