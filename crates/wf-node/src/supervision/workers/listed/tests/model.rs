//! Random workers against a search through all of them.

use std::collections::BTreeMap;

use wf_application::commands::flow::workers::rank::{name, rank};

use super::*;

/// A small xorshift: the same seeds make the same runs everywhere.
struct Draws(u64);

impl Draws {
    fn below(&mut self, limit: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0.checked_rem(limit).unwrap_or(0)
    }
}

/// Until when each live worker lives, and what it named.
type Alive = BTreeMap<String, (u64, Vec<Vec<u8>>)>;

/// Whose each partition is: of those that named it, the one that ranks
/// highest.
fn owners(alive: &Alive) -> BTreeMap<Vec<u8>, String> {
    let mut best: BTreeMap<Vec<u8>, (u64, &String)> = BTreeMap::new();
    for (worker, (_, named)) in alive {
        for partition in named {
            let ranks = (rank(name(worker.as_bytes()), name(partition)), worker);
            let first = best.entry(partition.clone()).or_insert(ranks);
            *first = ranks.max(*first);
        }
    }
    let each = best.into_iter();
    each.map(|(partition, (_, worker))| (partition, worker.clone()))
        .collect()
}

#[cfg(test)]
mod runs {
    use super::*;

    /// One worker leaves or says that it lives. Returns which one.
    fn step(
        draws: &mut Draws,
        now: u64,
        (listed, alive): (&mut Listed, &mut Alive),
    ) -> Result<String, Box<dyn std::error::Error>> {
        let worker = format!("w{}", draws.below(8));
        if draws.below(5) == 0 {
            alive.remove(&worker);
            listed.leave(&leave(&worker), at(now));
            return Ok(worker);
        }
        let some = draws.below(3);
        let mut partitions = numbered(30);
        partitions.retain(|_| some == 0 || draws.below(4) > 0);
        let ttl_ms = 1_000 + draws.below(9_000);
        let (told, own) = listed.beat(&beat(&worker, ttl_ms, &partitions), at(now))?;
        alive.insert(worker.clone(), (now + ttl_ms, partitions.clone()));
        let owners = owners(alive);
        partitions.retain(|partition| owners.get(partition) == Some(&worker));
        assert_eq!(own, partitions, "{worker} at {now}");
        assert_eq!(told.workers, alive.len(), "at {now}");
        Ok(worker)
    }

    fn run(seed: u64) -> TestResult {
        let mut draws = Draws(seed);
        let (mut listed, mut alive, mut now) = (settled(), Alive::new(), LATER);
        for _ in 0..400 {
            now += draws.below(1_500);
            alive.retain(|_, (until, _)| now < *until);
            let before = owners(&alive);
            let worker = step(&mut draws, now, (&mut listed, &mut alive))?;
            let after = owners(&alive);
            // What one worker did moves nothing between two others.
            let mut moved = after.iter().filter_map(|(partition, owner)| {
                let had = before.get(partition)?;
                (had != owner).then_some((had, owner))
            });
            assert!(
                moved.all(|(had, owner)| *had == worker || *owner == worker),
                "seed {seed} at {now}"
            );
            let named = alive.values().map(|(_, named)| named.len()).sum();
            let (told, workers) = listed.list(&list(100), at(now));
            assert_eq!(told.workers, alive.len(), "seed {seed} at {now}");
            assert_eq!(listed.kept(), (alive.len(), named), "seed {seed} at {now}");
            assert_eq!(listed.ending(), alive.len(), "seed {seed} at {now}");
            for live in workers {
                let own = after
                    .values()
                    .filter(|owner| owner.as_bytes() == live.worker);
                assert_eq!(live.assigned, u64::try_from(own.count())?);
            }
        }
        Ok(())
    }

    #[test]
    fn random_workers_have_what_a_search_through_all_gives() -> TestResult {
        (1..=40).try_for_each(run)
    }
}
