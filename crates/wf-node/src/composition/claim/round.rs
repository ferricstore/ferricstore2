//! Shared multi-shard gather state for claim rounds.

use std::sync::{Arc, Mutex, PoisonError};

/// A shard index, the share it was asked for, and its answer.
pub(super) type Part<T> = (usize, usize, T);

/// Parts of one round; the last part continues the claim.
pub(super) struct Round<R, T> {
    remaining: usize,
    parts: Vec<Part<T>>,
    run: Option<Box<R>>,
}

pub(super) type Gather<R, T> = Arc<Mutex<Round<R, T>>>;

pub(super) fn gather<R, T>(run: Box<R>, parts: usize) -> Gather<R, T> {
    Arc::new(Mutex::new(Round {
        remaining: parts,
        parts: Vec::with_capacity(parts),
        run: Some(run),
    }))
}

/// Records one part; returns the run and every part once all have arrived.
pub(super) fn arrive<R, T>(round: &Gather<R, T>, part: Part<T>) -> Option<(Box<R>, Vec<Part<T>>)> {
    let mut round = round.lock().unwrap_or_else(PoisonError::into_inner);
    round.parts.push(part);
    round.remaining = round.remaining.saturating_sub(1);
    if round.remaining > 0 {
        return None;
    }
    let run = round.run.take()?;
    Some((run, std::mem::take(&mut round.parts)))
}
