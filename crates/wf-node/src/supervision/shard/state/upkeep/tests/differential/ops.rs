//! The steps the differential's generator takes on both shards at once.

use wf_application::commands::flow::term::{Term, map};
use wf_application::commands::flow::{FlowCommand, create};
use wf_application::commands::queue::{ClaimFlows, Partition, Preference};
use wf_domain::workflow::Outcome;

use super::super::claim_request;
use super::{Pair, Run, TYPES, TestResult, same};
use crate::supervision::shard::command::{DeltaLogged, Logged, RoundLog};

fn create_command(
    (id, flow_type, priority): (&str, &str, u8),
    partition: &Partition,
    run_at: Option<u64>,
) -> TestResult<FlowCommand> {
    let mut args = vec![
        ("id", Term::text(id)),
        ("type", Term::text(flow_type)),
        ("priority", Term::Int(i64::from(priority))),
        ("payload", Term::Bin(b"p".to_vec())),
    ];
    if let Partition::Named(name) = partition {
        args.push(("partition_key", Term::Bin(name.clone())));
    }
    if let Some(at) = run_at {
        args.push(("run_at_ms", Term::Int(i64::try_from(at)?)));
    }
    let command = create::parse(&map(args)).map_err(|error| format!("{error:?}"))?;
    Ok(FlowCommand::Create(Box::new(command)))
}

/// The WAL bytes and records of two rounds: equal.
fn same_logs(subject: RoundLog, reference: RoundLog) -> TestResult {
    if subject.raw_bytes != reference.raw_bytes {
        let at = (subject.raw_bytes.iter())
            .zip(&reference.raw_bytes)
            .position(|(left, right)| left != right);
        return Err(format!(
            "log bytes differ at {at:?}: subject {} bytes, reference {} bytes",
            subject.raw_bytes.len(),
            reference.raw_bytes.len()
        )
        .into());
    }
    same("log records", subject.other, reference.other)?;
    Ok(())
}

impl Pair {
    /// `change` on both shards: equal outcomes; whether it changed anything.
    pub(super) fn apply(&mut self, change: &Logged) -> TestResult<bool> {
        let subject = self.subject.apply(change);
        let reference = self.reference.apply(change);
        Ok(same("apply", subject, reference)? == Ok(Outcome::Changed))
    }

    /// A burst of creates through the leader path; `spread` gives each Flow
    /// a partition of its own, so the burst also fills the catalog.
    pub(super) fn create_burst(&mut self, count: u32, spread: bool) -> TestResult {
        for _ in 0..count {
            let number = self.next_id;
            self.next_id += 1;
            let partition = match (spread, self.rng.below(4)) {
                (true, _) => Partition::parse(format!("u{number}").as_bytes()),
                (false, 0) => Partition::Auto(0),
                (false, which) => Partition::parse(format!("p{which}").as_bytes()),
            };
            let id = format!("f{number}");
            let flow_type = TYPES[self.rng.index(2)];
            let priority = u8::try_from(self.rng.below(3))?;
            let run_at = (self.rng.below(6) == 0).then_some(self.now + 20_000);
            let mut outcome = Vec::new();
            for shard in [&mut self.subject, &mut self.reference] {
                let mut log = RoundLog::default();
                let command = create_command((&id, flow_type, priority), &partition, run_at)?;
                let reply = shard.execute_into(self.now, command, partition.clone(), &mut log);
                outcome.push((reply, log));
            }
            let (reference, reference_log) = outcome.remove(1);
            let (subject, subject_log) = outcome.remove(0);
            same("create reply", &subject, &reference)?;
            same_logs(subject_log, reference_log)?;
            self.parts.insert(id.into_bytes(), partition);
            self.done.created += 1;
        }
        Ok(())
    }

    /// A claim of `request` on both shards: equal replies and WAL bytes.
    pub(super) fn claim(&mut self, request: &ClaimFlows) -> TestResult {
        let mut outcome = Vec::new();
        for shard in [&mut self.subject, &mut self.reference] {
            let mut log = RoundLog::default();
            let limit = request.limit;
            let claimed = shard.claim_packed(self.now, request, (limit, None), None, &mut log);
            outcome.push((claimed, log));
        }
        let (reference, reference_log) = outcome.remove(1);
        let (subject, subject_log) = outcome.remove(0);
        same_logs(subject_log, reference_log)?;
        let claimed = same("claim reply", subject, reference)?;
        self.done.claimed += claimed.items.len();
        for item in &claimed.items {
            let id = item.id.slice(&claimed.data).to_vec();
            let token = item.lease_token.slice(&claimed.data).to_vec();
            // A Flow still believed running was reclaimed from its worker.
            let before = self.running.len();
            self.running.retain(|run| run.id != id);
            self.done.reclaimed += usize::from(self.running.len() < before);
            let partition = self.parts.get(&id).cloned().ok_or("an unknown Flow")?;
            let fence = item.fence;
            self.running.push(Run {
                partition,
                id,
                token,
                fence,
            });
        }
        Ok(())
    }

    pub(super) fn random_request(&mut self) -> ClaimFlows {
        let mut request = claim_request(1 + self.rng.index(60));
        request.flow_type = TYPES[self.rng.index(2)].into();
        request.lease_ms = [2_000, 8_000, 40_000][self.rng.index(3)];
        request.any_partition = self.rng.below(4) != 0;
        request.priority =
            (self.rng.below(3) == 0).then(|| u8::try_from(self.rng.below(3)).unwrap_or(0));
        request.reclaim = [None, Some(0), Some(50)][self.rng.index(3)];
        if self.rng.below(5) == 0 {
            request.states = vec![b"running".to_vec()];
        }
        if self.rng.below(2) == 0 {
            let names = [&b"p2"[..], b"p1", b"u7"];
            let from = self.rng.index(names.len());
            request.prefer = Some(Box::new(Preference {
                partitions: (names.iter().skip(from))
                    .map(|name| Partition::parse(name))
                    .collect(),
                states: Vec::new(),
                window_ms: [1, 700, 60_000][self.rng.index(3)],
                from_ms: None,
            }));
            self.done.preferred += 1;
        }
        request
    }

    /// The change of kind `kind` (0 to 19) to a claimed Flow.
    fn change(&mut self, kind: u32, run: &Run) -> Logged {
        self.now += 1;
        let now = self.now;
        let Run {
            partition,
            id,
            token,
            fence,
        } = run.clone();
        match kind {
            0..=11 => Logged::Complete {
                now,
                partition,
                id,
                token,
                fence,
                result: None,
            },
            12..=14 => Logged::Delta(DeltaLogged::ExtendLease {
                now,
                partition,
                id,
                token,
                fence,
                lease_ms: 5_000 + u64::from(self.rng.below(30_000)),
            }),
            15..=16 => Logged::Delta(DeltaLogged::Retry {
                now,
                partition,
                id,
                token,
                fence,
                run_at: now + 1 + u64::from(self.rng.below(9_000)),
                error: None,
            }),
            17..=18 => Logged::Delta(DeltaLogged::Fail {
                now,
                partition,
                id,
                token,
                fence,
                error: None,
            }),
            _ => Logged::Delta(DeltaLogged::Cancel {
                now,
                partition,
                id,
                fence,
                token: Some(token),
                reason: None,
            }),
        }
    }

    /// Lets claimed Flows finish, extend, retry, fail or be cancelled.
    pub(super) fn work(&mut self, steps: usize) -> TestResult {
        for _ in 0..steps {
            if self.running.is_empty() {
                return Ok(());
            }
            let at = self.rng.index(self.running.len());
            let run = self.running.swap_remove(at);
            let kind = self.rng.below(20);
            let change = self.change(kind, &run);
            if !self.apply(&change)? {
                continue;
            }
            match kind {
                0..=11 => self.done.completed += 1,
                12..=14 => {
                    self.done.extended += 1;
                    self.running.push(run);
                }
                15..=16 => self.done.retried += 1,
                _ => {}
            }
        }
        Ok(())
    }

    /// Claims everything due, over and over, and finishes nearly all of it.
    pub(super) fn drain(&mut self) -> TestResult {
        for _ in 0..4 {
            for flow_type in TYPES {
                let mut request = claim_request(500);
                request.flow_type = flow_type.into();
                request.reclaim = Some(50);
                request.lease_ms = 2_000;
                self.claim(&request)?;
            }
            self.work(self.running.len() * 7 / 10)?;
            self.now += 4_000;
        }
        Ok(())
    }

    pub(super) fn sweep(&mut self) -> TestResult {
        loop {
            let subject = self.subject.sweep(self.now, 4_096);
            let reference = self.reference.sweep(self.now, 4_096);
            let Some(expired) = same("sweep", subject, reference)? else {
                return Ok(());
            };
            if let Logged::Expire { keys, .. } = expired {
                self.done.expired += keys.len();
            }
        }
    }
}
