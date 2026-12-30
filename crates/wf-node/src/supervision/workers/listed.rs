//! Every pool of a node, how many partitions its workers name together, and
//! whose time is up next.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use wf_application::commands::flow::workers::{DEFAULT_TTL_MS, Heartbeat, Leave, List, Live, Told};
use wf_application::commands::queue::ServiceError;

use super::Moment;
use super::pool::{Name, Pool};

#[cfg(test)]
mod tests;

/// Most workers a node keeps, all pools together.
const MAX_WORKERS: usize = 16_384;
/// Most partitions they name, each counted once for each worker.
const MAX_NAMED: usize = 262_144;

/// Every pool that has a worker.
pub(super) struct Listed {
    pools: HashMap<Name, Pool>,
    /// Since when the node leads.
    since_ms: u64,
    /// Every worker by when its time is up, with its pool.
    ends: BTreeSet<(u64, Name, Name)>,
    /// All partitions they name.
    named: usize,
    /// The number of the last change in any pool.
    epoch: u64,
}

impl Listed {
    /// Nobody, for a node that leads since `since_ms`.
    pub(super) fn since(since_ms: u64) -> Self {
        Self {
            pools: HashMap::new(),
            since_ms,
            ends: BTreeSet::new(),
            named: 0,
            epoch: 0,
        }
    }

    /// A worker lives: the pool, and which partitions are its own.
    ///
    /// # Errors
    /// One more than [`MAX_WORKERS`], or partitions past [`MAX_NAMED`].
    pub(super) fn beat(
        &mut self,
        beat: &Heartbeat,
        at: Moment,
    ) -> Result<(Told, Vec<Vec<u8>>), ServiceError> {
        self.expire(at);
        let until_ms = at.steady_ms.saturating_add(beat.ttl_ms);
        if !self.extend(beat, until_ms) {
            self.room(beat)?;
            self.remove(&beat.pool, &beat.worker);
            self.join(beat, (until_ms, at));
        }
        let own = self.pools.get_mut(beat.pool.as_slice()).map(|pool| {
            pool.longest_ms = pool.longest_ms.max(beat.ttl_ms);
            pool.own(&beat.worker)
        });
        Ok((self.told(&beat.pool, at), own.unwrap_or_default()))
    }

    /// A worker stops.
    pub(super) fn leave(&mut self, leave: &Leave, at: Moment) {
        self.expire(at);
        self.take_out(&leave.pool, &leave.worker, at);
    }

    /// Who lives in a pool.
    pub(super) fn list(&mut self, list: &List, at: Moment) -> (Told, Vec<Live>) {
        self.expire(at);
        let pool = self.pools.get(list.pool.as_slice());
        let workers = pool.map(|pool| pool.list(list.limit, at.steady_ms));
        (self.told(&list.pool, at), workers.unwrap_or_default())
    }

    fn told(&self, pool: &[u8], at: Moment) -> Told {
        let pool = self.pools.get(pool);
        let longest_ms = pool.map_or(DEFAULT_TTL_MS, |pool| pool.longest_ms);
        Told {
            epoch: pool.map_or(0, |pool| pool.epoch),
            workers: pool.map_or(0, Pool::len),
            // One of before may still be about to say that it lives.
            settling: at.steady_ms.saturating_sub(self.since_ms) < longest_ms,
        }
    }

    /// Whether one more fits, or one that lives with what it names now.
    fn room(&self, beat: &Heartbeat) -> Result<(), ServiceError> {
        let pool = self.pools.get(beat.pool.as_slice());
        let known = pool.and_then(|pool| pool.named(&beat.worker));
        if known.is_none() && self.ends.len() >= MAX_WORKERS {
            return Err(ServiceError::rejected(format!(
                "ERR there are {MAX_WORKERS} workers, as many as are kept"
            )));
        }
        let others = self.named.saturating_sub(known.unwrap_or(0));
        if others.saturating_add(beat.partitions.len()) > MAX_NAMED {
            return Err(ServiceError::rejected(format!(
                "ERR the workers name {MAX_NAMED} partitions, as many as are kept"
            )));
        }
        Ok(())
    }

    /// Lets a worker live on that names what it named. Returns whether it does.
    fn extend(&mut self, beat: &Heartbeat, until_ms: u64) -> bool {
        let pool = self.pools.get_mut(beat.pool.as_slice());
        let before = pool.and_then(|pool| pool.extend(&beat.worker, until_ms, &beat.partitions));
        let Some(before) = before else {
            return false;
        };
        let end = (
            before,
            Name::from(beat.pool.as_slice()),
            Name::from(beat.worker.as_slice()),
        );
        if before != until_ms
            && let Some((_, pool, worker)) = self.ends.take(&end)
        {
            self.ends.insert((until_ms, pool, worker));
        }
        true
    }

    /// A worker comes that is not there.
    fn join(&mut self, beat: &Heartbeat, (until_ms, at): (u64, Moment)) {
        let epoch = self.changed(at);
        let known = self.pools.get_key_value(beat.pool.as_slice());
        let name = known.map_or_else(
            || Name::from(beat.pool.as_slice()),
            |(known, _)| Arc::clone(known),
        );
        let worker = Name::from(beat.worker.as_slice());
        let pool = self.pools.entry(Arc::clone(&name)).or_default();
        pool.join(&worker, until_ms, &beat.partitions);
        pool.epoch = epoch;
        self.named = self.named.saturating_add(beat.partitions.len());
        self.ends.insert((until_ms, name, worker));
    }

    /// Takes `worker` out of `pool`. Returns whether it was there.
    fn remove(&mut self, pool: &[u8], worker: &[u8]) -> bool {
        let known = self.pools.get_mut(pool);
        let Some(gone) = known.and_then(|pool| pool.remove(worker)) else {
            return false;
        };
        self.named = self.named.saturating_sub(gone.named);
        self.ends
            .remove(&(gone.until_ms, Name::from(pool), Name::from(worker)));
        true
    }

    /// Takes `worker` out of `pool`, and the pool away with its last.
    fn take_out(&mut self, pool: &[u8], worker: &[u8], at: Moment) {
        if !self.remove(pool, worker) {
            return;
        }
        let epoch = self.changed(at);
        match self.pools.get_mut(pool) {
            Some(pool) if pool.len() > 0 => pool.epoch = epoch,
            _ => {
                self.pools.remove(pool);
            }
        }
    }

    /// The number of a change now: larger than any before, on this node and,
    /// as far as their walls agree, on those that led before it.
    fn changed(&mut self, at: Moment) -> u64 {
        self.epoch = self.epoch.saturating_add(1).max(at.wall_ms);
        self.epoch
    }

    /// Takes out all whose time is up, and looks at no other.
    fn expire(&mut self, at: Moment) {
        while self
            .ends
            .first()
            .is_some_and(|(until_ms, _, _)| *until_ms <= at.steady_ms)
            && let Some((_, pool, worker)) = self.ends.pop_first()
        {
            self.take_out(&pool, &worker, at);
        }
    }

    /// Workers and named partitions kept.
    #[cfg(test)]
    fn kept(&self) -> (usize, usize) {
        (self.pools.values().map(Pool::len).sum(), self.named)
    }

    /// How many workers have an end.
    #[cfg(test)]
    fn ending(&self) -> usize {
        self.ends.len()
    }
}
