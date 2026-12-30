//! Every pool of a node, how many workers and partitions they name together,
//! and when the next worker's time is up.

use std::collections::HashMap;

use wf_application::commands::flow::workers::{DEFAULT_TTL_MS, Heartbeat, Leave, List, Live, Told};
use wf_application::commands::queue::ServiceError;

use super::Moment;
use super::pool::Pool;

#[cfg(test)]
mod tests;

/// Most workers a node keeps, all pools together.
const MAX_WORKERS: usize = 16_384;
/// Most partitions they name, each counted once for each worker.
const MAX_NAMED: usize = 262_144;

/// Every pool that has a worker.
pub(super) struct Listed {
    pools: HashMap<Vec<u8>, Pool>,
    /// Since when the node leads.
    since_ms: u64,
    /// All workers, and all partitions they name.
    workers: usize,
    named: usize,
    /// No worker's time is up before this.
    next_ms: u64,
    /// The number of the last change in any pool.
    epoch: u64,
}

impl Listed {
    /// Nobody, for a node that leads since `since_ms`.
    pub(super) fn since(since_ms: u64) -> Self {
        Self {
            pools: HashMap::new(),
            since_ms,
            workers: 0,
            named: 0,
            next_ms: u64::MAX,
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
        let known = self.pools.get_mut(&beat.pool);
        let same = known.is_some_and(|pool| pool.extend(&beat.worker, until_ms, &beat.partitions));
        if !same {
            self.room(beat)?;
            self.remove(&beat.pool, &beat.worker);
            self.workers = self.workers.saturating_add(1);
            self.named = self.named.saturating_add(beat.partitions.len());
            let epoch = self.changed(at);
            let pool = self.pools.entry(beat.pool.clone()).or_default();
            pool.join(&beat.worker, until_ms, &beat.partitions);
            pool.epoch = epoch;
        }
        self.next_ms = self.next_ms.min(until_ms);
        let own = self.pools.get_mut(&beat.pool).map(|pool| {
            pool.longest_ms = pool.longest_ms.max(beat.ttl_ms);
            pool.own(&beat.worker)
        });
        Ok((self.told(&beat.pool, at), own.unwrap_or_default()))
    }

    /// A worker stops.
    pub(super) fn leave(&mut self, leave: &Leave, at: Moment) {
        self.expire(at);
        if self.remove(&leave.pool, &leave.worker) {
            let epoch = self.changed(at);
            match self.pools.get_mut(&leave.pool) {
                Some(pool) if pool.len() > 0 => pool.epoch = epoch,
                _ => {
                    self.pools.remove(&leave.pool);
                }
            }
        }
    }

    /// Who lives in a pool.
    pub(super) fn list(&mut self, list: &List, at: Moment) -> (Told, Vec<Live>) {
        self.expire(at);
        let pool = self.pools.get(&list.pool);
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
        let pool = self.pools.get(&beat.pool);
        let known = pool.and_then(|pool| pool.named(&beat.worker));
        if known.is_none() && self.workers >= MAX_WORKERS {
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

    /// Takes `worker` out of `pool`. Returns whether it was there.
    fn remove(&mut self, pool: &[u8], worker: &[u8]) -> bool {
        let known = self.pools.get_mut(pool);
        let Some(named) = known.and_then(|pool| pool.remove(worker)) else {
            return false;
        };
        self.workers = self.workers.saturating_sub(1);
        self.named = self.named.saturating_sub(named);
        true
    }

    /// The number of a change now: larger than any before, on this node and,
    /// as far as their walls agree, on those that led before it.
    fn changed(&mut self, at: Moment) -> u64 {
        self.epoch = self.epoch.saturating_add(1).max(at.wall_ms);
        self.epoch
    }

    /// Takes out all whose time is up.
    fn expire(&mut self, at: Moment) {
        if at.steady_ms < self.next_ms {
            return;
        }
        let pools = self.pools.iter();
        let over: Vec<_> = pools
            .map(|(name, pool)| (name.clone(), pool.over(at.steady_ms)))
            .filter(|(_, over)| !over.is_empty())
            .collect();
        for (name, over) in over {
            for worker in over {
                self.remove(&name, &worker);
            }
            let epoch = self.changed(at);
            if let Some(pool) = self.pools.get_mut(&name) {
                pool.epoch = epoch;
            }
        }
        self.pools.retain(|_, pool| pool.len() > 0);
        let next = self.pools.values().filter_map(Pool::next_ms).min();
        self.next_ms = next.unwrap_or(u64::MAX);
    }

    /// Workers and named partitions kept.
    #[cfg(test)]
    fn kept(&self) -> (usize, usize) {
        (self.workers, self.named)
    }
}
