//! The rules a run's history must keep (ADR-045): a small model of a Flow,
//! absent, queued, leased with a fence and completed with its fence, held
//! against what each client saw and what each member read last. A rule
//! compares two operations in time only where one ended before the other
//! started, and an unknown outcome breaks no rule by itself.

use std::collections::{BTreeMap, BTreeSet};

use crate::history::{Act, History, Outcome, Phase, Seen, Span};

/// A change done leaves the Flow in every member's last read.
pub(crate) const KEPT: &str = "kept";
/// What an answer said did not run did not run.
pub(crate) const REFUSED: &str = "refused means not run";
/// Claims of a Flow give it different fences, rising as they ran.
pub(crate) const FENCES: &str = "fences rise";
/// A lease that a newer claim replaced changes nothing.
pub(crate) const STALE: &str = "stale leases refused";
/// A completed Flow is never claimed again or completed with another fence.
pub(crate) const FINAL: &str = "done is final";
/// A read shows every change done before it, and none from its future.
pub(crate) const CURRENT: &str = "reads are current";
/// Every member's last read of a Flow is the same.
pub(crate) const AGREE: &str = "members agree";

/// A rule a history broke, for one Flow.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Broken {
    pub(crate) rule: &'static str,
    pub(crate) flow: String,
    pub(crate) detail: String,
}

/// A change to a Flow with a fence: a complete or an extension.
type Fenced<'h> = (Span, u64, &'h Outcome<()>);

/// What a history holds of one Flow.
#[derive(Default)]
struct Flow<'h> {
    creates: Vec<(Span, &'h Outcome<()>)>,
    /// Claims done that returned it, with the fence each gave.
    claims: Vec<(Span, u64)>,
    completes: Vec<Fenced<'h>>,
    extends: Vec<Fenced<'h>>,
    /// Reads done.
    reads: Vec<(Span, Seen)>,
}

/// Every rule `history` breaks.
pub(crate) fn check(history: &History) -> Vec<Broken> {
    let (flows, unknown) = gather(history);
    let mut out = Vec::new();
    for (name, flow) in &flows {
        let mut judge = Judge {
            name,
            flow,
            unknown: &unknown,
            last: &history.last,
            out: &mut out,
        };
        judge.kept();
        judge.refused();
        judge.fences();
        judge.stale();
        judge.done_is_final();
        judge.current();
        judge.agree();
    }
    out
}

/// Each Flow's operations, and when claims of unknown outcome ran.
fn gather(history: &History) -> (BTreeMap<&str, Flow<'_>>, Vec<Span>) {
    let mut flows: BTreeMap<&str, Flow<'_>> = BTreeMap::new();
    let mut unknown = Vec::new();
    for op in &history.ops {
        match &op.act {
            Act::Create { flow, outcome } => {
                flows
                    .entry(flow)
                    .or_default()
                    .creates
                    .push((op.span, outcome));
            }
            Act::Claim { outcome } => match outcome {
                Outcome::Done(leases) => {
                    for lease in leases {
                        let claims = &mut flows.entry(&lease.flow).or_default().claims;
                        claims.push((op.span, lease.fence));
                    }
                }
                Outcome::Unknown(_) => unknown.push(op.span),
                Outcome::Refused(_) => {}
            },
            Act::Complete {
                flow,
                fence,
                outcome,
            } => {
                let completes = &mut flows.entry(flow).or_default().completes;
                completes.push((op.span, *fence, outcome));
            }
            Act::Extend {
                flow,
                fence,
                outcome,
            } => {
                let extends = &mut flows.entry(flow).or_default().extends;
                extends.push((op.span, *fence, outcome));
            }
            Act::Read { flow, outcome, .. } => {
                let reads = &mut flows.entry(flow).or_default().reads;
                if let Outcome::Done(seen) = outcome {
                    reads.push((op.span, *seen));
                }
            }
        }
    }
    for member in &history.last {
        for name in member.keys() {
            flows.entry(name).or_default();
        }
    }
    (flows, unknown)
}

/// The rules, for one Flow.
struct Judge<'a, 'h> {
    name: &'a str,
    flow: &'a Flow<'h>,
    unknown: &'a [Span],
    last: &'a [BTreeMap<String, Seen>],
    out: &'a mut Vec<Broken>,
}

impl Judge<'_, '_> {
    fn broke(&mut self, rule: &'static str, detail: String) {
        self.out.push(Broken {
            rule,
            flow: self.name.to_owned(),
            detail,
        });
    }

    /// Each member's last read of the Flow, where the member read it, by
    /// the member's number from 1, as the members are named (`m1`).
    fn last_reads(&self) -> Vec<(usize, Seen)> {
        self.last
            .iter()
            .enumerate()
            .filter_map(|(index, reads)| {
                reads
                    .get(self.name)
                    .map(|seen| (index.saturating_add(1), *seen))
            })
            .collect()
    }

    /// The fence of a complete done, if one was.
    fn completed_with(&self) -> Option<u64> {
        self.flow
            .completes
            .iter()
            .find_map(|(_, fence, outcome)| outcome.done().map(|()| *fence))
    }

    fn kept(&mut self) {
        let created = self
            .flow
            .creates
            .iter()
            .any(|(_, outcome)| outcome.done().is_some());
        let completed = self.completed_with();
        for (member, seen) in self.last_reads() {
            if created && seen == Seen::Absent {
                self.broke(
                    KEPT,
                    format!("a create was done; m{member} has no such Flow"),
                );
            }
            if let Some(fence) = completed
                && seen.rank() != Some((fence, Phase::Completed))
            {
                self.broke(
                    KEPT,
                    format!("a complete with fence {fence} was done; m{member} read {seen:?}"),
                );
            }
        }
    }

    fn refused(&mut self) {
        let mut shown: Vec<Seen> = self
            .last_reads()
            .into_iter()
            .map(|(_, seen)| seen)
            .collect();
        shown.extend(self.flow.reads.iter().map(|(_, seen)| *seen));
        let never_created = self
            .flow
            .creates
            .iter()
            .all(|(_, outcome)| !outcome.may_have_run());
        let present = shown.iter().any(|seen| *seen != Seen::Absent);
        if never_created && (present || !self.flow.claims.is_empty()) {
            self.broke(
                REFUSED,
                "every create was refused, yet the Flow was read or claimed".to_owned(),
            );
        }
        let fences: BTreeSet<u64> = shown
            .iter()
            .filter_map(|seen| seen.rank())
            .map(|(fence, _)| fence)
            .collect();
        for fence in fences.into_iter().filter(|fence| *fence > 0) {
            let given = self.flow.claims.iter().any(|(_, given)| *given == fence);
            if !given && self.unknown.is_empty() {
                self.broke(
                    REFUSED,
                    format!("fence {fence} was read; no claim done or unknown gave it"),
                );
            }
        }
        let completions: BTreeSet<u64> = shown
            .iter()
            .filter_map(|seen| seen.rank())
            .filter(|(_, phase)| *phase == Phase::Completed)
            .map(|(fence, _)| fence)
            .collect();
        for fence in completions {
            let made = self
                .flow
                .completes
                .iter()
                .any(|(_, made, outcome)| *made == fence && outcome.may_have_run());
            if !made {
                self.broke(
                    REFUSED,
                    format!("completed with fence {fence}; no complete done or unknown had it"),
                );
            }
        }
    }

    fn fences(&mut self) {
        let claims = &self.flow.claims;
        let broken: Vec<String> = claims
            .iter()
            .enumerate()
            .flat_map(|(index, first)| {
                claims
                    .iter()
                    .skip(index.saturating_add(1))
                    .map(move |second| (first, second))
            })
            .filter(|((first, first_fence), (second, second_fence))| {
                let fell = (first.before(*second) && first_fence >= second_fence)
                    || (second.before(*first) && second_fence >= first_fence);
                first_fence == second_fence || fell
            })
            .map(|((first, first_fence), (second, second_fence))| {
                format!(
                    "claims gave fences {first_fence} at {first:?} and {second_fence} at {second:?}"
                )
            })
            .collect();
        for detail in broken {
            self.broke(FENCES, detail);
        }
    }

    fn stale(&mut self) {
        let claims = &self.flow.claims;
        let broken: Vec<String> = [
            ("complete", &self.flow.completes),
            ("extension", &self.flow.extends),
        ]
        .into_iter()
        .flat_map(|(kind, changes)| changes.iter().map(move |change| (kind, change)))
        .filter(|(_, (_, _, outcome))| outcome.done().is_some())
        .filter_map(|(kind, (span, fence, _))| {
            let newer = claims
                .iter()
                .find(|(claim, given)| given > fence && claim.before(*span));
            newer.map(|(_, given)| {
                format!("a {kind} with fence {fence} was done after a claim gave fence {given}")
            })
        })
        .collect();
        for detail in broken {
            self.broke(STALE, detail);
        }
    }

    fn done_is_final(&mut self) {
        let done: Vec<(Span, u64)> = self
            .flow
            .completes
            .iter()
            .filter(|(_, _, outcome)| outcome.done().is_some())
            .map(|(span, fence, _)| (*span, *fence))
            .collect();
        for (span, fence) in &done {
            let after = self
                .flow
                .claims
                .iter()
                .find(|(claim, _)| span.before(*claim));
            if let Some((_, given)) = after {
                self.broke(
                    FINAL,
                    format!(
                        "claimed with fence {given} after a complete with fence {fence} was done"
                    ),
                );
            }
        }
        let fences: BTreeSet<u64> = done.iter().map(|(_, fence)| *fence).collect();
        if fences.len() > 1 {
            self.broke(FINAL, format!("completes were done with fences {fences:?}"));
        }
    }

    fn current(&mut self) {
        for (span, seen) in self.flow.reads.clone() {
            self.behind(span, seen);
            self.ahead(span, seen);
        }
        let reads = &self.flow.reads;
        let back: Vec<String> = reads
            .iter()
            .flat_map(|first| reads.iter().map(move |second| (first, second)))
            .filter(|((first, first_seen), (second, second_seen))| {
                let went_back = second_seen.rank() < first_seen.rank()
                    || second_seen.version() < first_seen.version();
                first.before(*second) && went_back
            })
            .map(|((first, first_seen), (second, second_seen))| {
                format!("read {second_seen:?} at {second:?} after {first_seen:?} at {first:?}")
            })
            .collect();
        for detail in back {
            self.broke(CURRENT, detail);
        }
    }

    /// The read shows every change done before it started.
    fn behind(&mut self, read: Span, seen: Seen) {
        let rank = seen.rank();
        let created = self
            .flow
            .creates
            .iter()
            .any(|(span, outcome)| outcome.done().is_some() && span.before(read));
        if created && seen == Seen::Absent {
            self.broke(
                CURRENT,
                format!("read absent at {read:?} after a create was done"),
            );
        }
        let claimed = self
            .flow
            .claims
            .iter()
            .filter(|(claim, _)| claim.before(read))
            .map(|(_, fence)| *fence)
            .max();
        if let Some(fence) = claimed
            && rank < Some((fence, Phase::Running))
        {
            self.broke(
                CURRENT,
                format!("read {seen:?} at {read:?} after a claim gave fence {fence}"),
            );
        }
        let completed = self
            .flow
            .completes
            .iter()
            .find(|(span, _, outcome)| outcome.done().is_some() && span.before(read));
        if let Some((_, fence, _)) = completed
            && rank != Some((*fence, Phase::Completed))
        {
            self.broke(
                CURRENT,
                format!("read {seen:?} at {read:?} after a complete with fence {fence} was done"),
            );
        }
    }

    /// The read shows nothing the changes started before it ended could not
    /// have made.
    fn ahead(&mut self, read: Span, seen: Seen) {
        let Seen::Present { phase, fence, .. } = seen else {
            return;
        };
        let started = |span: &Span| !read.before(*span);
        let created = self
            .flow
            .creates
            .iter()
            .any(|(span, outcome)| outcome.may_have_run() && started(span));
        if !created {
            self.broke(
                CURRENT,
                format!("read {seen:?} at {read:?} before any create started"),
            );
        }
        let given = self
            .flow
            .claims
            .iter()
            .any(|(span, given)| *given == fence && started(span))
            || self.unknown.iter().any(started);
        if fence > 0 && !given {
            self.broke(
                CURRENT,
                format!("read fence {fence} at {read:?} before a claim that gave it started"),
            );
        }
        let made =
            self.flow.completes.iter().any(|(span, made, outcome)| {
                *made == fence && outcome.may_have_run() && started(span)
            });
        if phase == Phase::Completed && !made {
            self.broke(
                CURRENT,
                format!("read {seen:?} at {read:?} before a complete with its fence started"),
            );
        }
    }

    fn agree(&mut self) {
        let reads = self.last_reads();
        if let Some((_, first)) = reads.first()
            && reads.iter().any(|(_, seen)| seen != first)
        {
            let shown: Vec<String> = reads
                .iter()
                .map(|(member, seen)| format!("m{member} {seen:?}"))
                .collect();
            self.broke(AGREE, format!("last reads: {}", shown.join(", ")));
        }
    }
}
