//! The replies of the fork commands, keyed as Elixir's small maps are:
//! in key order.

use std::collections::BTreeMap;

use super::super::term::{Term, map};
use super::{Cancel, Create, Group, lane};

/// One run of a fork group, as `FLOW.FORK.GET` lists it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Run {
    /// Its id.
    pub id: Vec<u8>,
    /// Its fork type.
    pub flow_type: Vec<u8>,
    /// Its state.
    pub state: Vec<u8>,
    /// Its version.
    pub version: u64,
    /// Its attempts.
    pub attempts: u64,
    /// When it last changed.
    pub updated_at_ms: u64,
}

fn bins(items: impl IntoIterator<Item = Vec<u8>>) -> Term {
    Term::List(items.into_iter().map(Term::Bin).collect())
}

impl Create {
    /// The `FLOW.FORK` reply: the group, arm, type, partition, source,
    /// event and every run's id.
    #[must_use]
    pub fn reply(&self) -> Term {
        map(vec![
            ("arm", Term::Bin(self.arm.clone())),
            ("event_id", Term::Bin(self.event_id.clone())),
            ("group", Term::Bin(self.group.name.clone())),
            ("ids", bins(self.ids.iter().cloned())),
            ("partition_key", Term::Bin(self.group.partition.clone())),
            ("source_id", Term::Bin(self.source_id.clone())),
            ("type", Term::Bin(self.run.flow_type.clone())),
        ])
    }
}

impl Group {
    /// Whether runs of `flow_type` belong to this group.
    #[must_use]
    pub fn holds(&self, flow_type: &[u8]) -> bool {
        lane(flow_type).is_some_and(|(_, group, _)| group == self.name.as_slice())
    }

    /// The `FLOW.FORK.GET` reply: each arm's type, counts by state and
    /// runs by id.
    #[must_use]
    pub fn summary(&self, runs: Vec<Run>) -> Term {
        let mut arms: BTreeMap<Vec<u8>, Vec<Run>> = BTreeMap::new();
        for run in runs {
            if let Some((_, group, arm)) = lane(&run.flow_type)
                && group == self.name.as_slice()
            {
                arms.entry(arm.to_vec()).or_default().push(run);
            }
        }
        let arms = arms
            .into_iter()
            .map(|(arm, mut runs)| {
                runs.sort_by(|left, right| left.id.cmp(&right.id));
                let mut counts: BTreeMap<Vec<u8>, u64> = BTreeMap::new();
                for run in &runs {
                    let count = counts.entry(run.state.clone()).or_default();
                    *count = count.saturating_add(1);
                }
                let flow_type = runs
                    .first()
                    .map_or(Term::Nil, |run| Term::Bin(run.flow_type.clone()));
                let counts = counts
                    .into_iter()
                    .map(|(state, count)| (state, Term::int(count)))
                    .collect();
                let runs = runs
                    .into_iter()
                    .map(|run| {
                        map(vec![
                            ("attempts", Term::int(run.attempts)),
                            ("id", Term::Bin(run.id)),
                            ("state", Term::Bin(run.state)),
                            ("updated_at_ms", Term::int(run.updated_at_ms)),
                            ("version", Term::int(run.version)),
                        ])
                    })
                    .collect();
                let summary = map(vec![
                    ("counts", Term::Map(counts)),
                    ("runs", Term::List(runs)),
                    ("type", flow_type),
                ]);
                (arm, summary)
            })
            .collect();
        map(vec![
            ("arms", Term::Map(arms)),
            ("group", Term::Bin(self.name.clone())),
            ("partition_key", Term::Bin(self.partition.clone())),
        ])
    }
}

impl Cancel {
    /// The `FLOW.FORK.CANCEL` reply: the runs cancelled, how many were
    /// terminal already and each refusal.
    #[must_use]
    pub fn reply(
        &self,
        cancelled: Vec<Vec<u8>>,
        terminal: u64,
        failed: Vec<(Vec<u8>, String)>,
    ) -> Term {
        map(vec![
            ("already_terminal", Term::int(terminal)),
            ("cancelled", bins(cancelled)),
            (
                "failed",
                Term::List(
                    failed
                        .into_iter()
                        .map(|(id, error)| {
                            Term::List(vec![Term::Bin(id), Term::Bin(error.into_bytes())])
                        })
                        .collect(),
                ),
            ),
            ("group", Term::Bin(self.group.name.clone())),
        ])
    }
}
