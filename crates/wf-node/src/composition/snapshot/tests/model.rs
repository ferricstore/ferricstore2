//! The random runs of the snapshot tests: a node under random Flows,
//! expiries, snapshots (some failing) and restarts must restore exactly the
//! stubs its snapshot captured.

#[cfg(test)]
mod random {
    use super::super::suite::{HOUR, Node, RETENTION, TestResult};

    /// A small xorshift: the same seeds make the same runs everywhere.
    struct Rng(u64);

    impl Rng {
        fn below(&mut self, bound: u64) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0 % bound
        }
    }

    fn text(ids: &[Vec<u8>]) -> Vec<String> {
        ids.iter()
            .map(|id| String::from_utf8_lossy(id).into_owned())
            .collect()
    }

    /// A snapshot written, and the ids of the stubs the shard held when it
    /// captured them.
    struct Written {
        id: u64,
        body: Vec<u8>,
        held: Vec<Vec<u8>>,
    }

    /// A node and its clock under random steps.
    struct Run {
        node: Node,
        rng: Rng,
        clock: u64,
        made: u64,
        removals: Vec<u64>,
        last: Option<Written>,
        restarts: bool,
    }

    impl Run {
        /// One random step: a Flow that finishes (removed before or after
        /// the clock, or hours away), an expiry, a snapshot (some failing
        /// after their stubs were staged) or a restart, after which the
        /// shard holds exactly the stubs it held when the snapshot was
        /// captured.
        fn step(&mut self) -> TestResult {
            match self.rng.below(10) {
                0..=3 => {
                    let removal = self.removal()?;
                    let id = format!("f{:04}", self.made);
                    self.made = self.made.saturating_add(1);
                    self.node.finish(&id, removal.max(RETENTION))
                }
                4 | 5 => {
                    self.clock = self.clock.saturating_add(self.rng.below(HOUR / 2));
                    drop(self.node.state.sweep(self.clock, 10_000));
                    Ok(())
                }
                6 | 7 => {
                    let held = self.node.ids();
                    let (id, body) = self.node.snapshot(self.clock)?;
                    self.last = Some(Written { id, body, held });
                    Ok(())
                }
                8 => self.node.failed_snapshot(self.clock),
                _ if self.restarts => self.restart(),
                _ => Ok(()),
            }
        }

        /// A removal on a grid of ten minutes, and often one used before, so
        /// that removals repeat.
        fn removal(&mut self) -> TestResult<u64> {
            let ahead = self.rng.below(5 * HOUR / 600_000) * 600_000;
            let fresh = self.clock.saturating_add(ahead).saturating_sub(2 * HOUR);
            let before = u64::try_from(self.removals.len())?;
            let removal = if before > 0 && self.rng.below(3) == 0 {
                let index = usize::try_from(self.rng.below(before))?;
                self.removals.get(index).copied().unwrap_or(fresh)
            } else {
                fresh
            };
            self.removals.push(removal);
            Ok(removal)
        }

        fn restart(&mut self) -> TestResult {
            let Some(written) = &self.last else {
                return Ok(());
            };
            self.node = self.node.restart((written.id, &written.body))?;
            let (restored, held) = (self.node.ids(), &written.held);
            if restored != *held {
                return Err(format!(
                    "a restart restored {:?}, the snapshot captured {:?}",
                    text(&restored),
                    text(held)
                )
                .into());
            }
            // A clock that went back with the restart.
            self.clock = self.clock.saturating_sub(self.rng.below(2 * HOUR));
            Ok(())
        }
    }

    /// A run of `calm` random steps without a restart, then `steps` with them.
    fn run(seed: u64, (calm, steps): (u32, u32)) -> TestResult {
        let mut run = Run {
            node: Node::start()?,
            rng: Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1),
            clock: 10 * HOUR,
            made: 0,
            removals: Vec::new(),
            last: None,
            restarts: false,
        };
        for step in 0..calm.saturating_add(steps) {
            run.restarts = step >= calm;
            run.step()
                .map_err(|error| format!("seed {seed} step {step}: {error}"))?;
        }
        Ok(())
    }

    #[test]
    fn restarts_restore_what_their_snapshot_captured_over_random_runs() -> TestResult {
        let seeds: u64 = std::env::var("WF_STUB_SEEDS")
            .ok()
            .and_then(|seeds| seeds.parse().ok())
            .unwrap_or(12);
        for seed in 0..seeds {
            run(seed, (0, 40))?;
        }
        Ok(())
    }

    /// A stub has the mark of the capture that handed it over, one of 254.
    #[test]
    fn a_node_that_took_hundreds_of_snapshots_restores_what_the_last_captured() -> TestResult {
        run(100, (1_000, 60))
    }
}
