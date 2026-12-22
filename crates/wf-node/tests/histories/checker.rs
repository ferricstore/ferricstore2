//! The rules a run's history must keep (ADR-045): a small model of a Flow,
//! absent, waiting for a claim, running under a lease with a fence, or ended
//! (completed, failed or cancelled) at a fence, held against what each
//! client saw and what each member read last. A rule compares two
//! operations in time only where one ended before the other started, and an
//! unknown outcome breaks no rule by itself: a claim of unknown outcome may
//! have given a fence to any Flow of the partitions it named, which a
//! Flow's id names.

use std::collections::{BTreeMap, BTreeSet};

use crate::commands::partition;
use crate::history::{Act, Change, History, Outcome, Phase, Seen, Span, rank};

/// A change done leaves the Flow in every member's last read.
pub(crate) const KEPT: &str = "kept";
/// What an answer said did not run did not run.
pub(crate) const REFUSED: &str = "refused means not run";
/// Claims of a Flow give it different fences, rising as they ran, above any
/// a release done before gave.
pub(crate) const FENCES: &str = "fences rise";
/// A lease that a newer claim replaced, or a release ended, changes nothing.
pub(crate) const STALE: &str = "stale leases refused";
/// An ended Flow is never claimed again, ended otherwise or read otherwise.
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

/// A change sent under a Flow's fence, when it ran and what it answered.
#[derive(Clone, Copy)]
struct Fenced<'h> {
    change: Change,
    span: Span,
    fence: u64,
    outcome: &'h Outcome<()>,
}

impl Fenced<'_> {
    fn done(&self) -> bool {
        self.outcome.done().is_some()
    }

    /// The fence it leaves its Flow at.
    fn leaves(&self) -> u64 {
        self.change.leaves(self.fence)
    }

    /// The least far on it leaves its Flow when done: none for an
    /// extension.
    fn floor(&self) -> Option<(u64, u8)> {
        let ranks = self.change.makes().iter();
        ranks.map(|phase| rank(self.leaves(), *phase)).min()
    }

    /// The phase it surely ends its Flow in when done: a complete, a fail
    /// or a cancel. A retry may fail its Flow or let it go.
    fn ending(&self) -> Option<Phase> {
        match self.change.makes() {
            [phase] if phase.ended() => Some(*phase),
            _ => None,
        }
    }
}

/// What a history holds of one Flow.
#[derive(Default)]
struct Flow<'h> {
    creates: Vec<(Span, &'h Outcome<()>)>,
    /// Claims done that returned it, with the fence each gave.
    claims: Vec<(Span, u64)>,
    changes: Vec<Fenced<'h>>,
    /// Reads done.
    reads: Vec<(Span, Seen)>,
}

impl Flow<'_> {
    /// The releases done, each with the fence it gave.
    fn releases(&self) -> impl Iterator<Item = (Span, u64)> {
        let done = self.changes.iter().filter(|change| change.done());
        done.filter(|change| change.leaves() > change.fence)
            .map(|change| (change.span, change.leaves()))
    }

    /// The changes done that ended it, each with the phase it ended in.
    fn endings(&self) -> Vec<(Span, u64, Phase)> {
        self.changes
            .iter()
            .filter(|change| change.done())
            .filter_map(|change| Some((change.span, change.fence, change.ending()?)))
            .collect()
    }

    /// Whether a change that may have run and started as `started` tells
    /// could leave it in `phase` at `fence`.
    fn could_make(&self, phase: Phase, fence: u64, started: impl Fn(&Span) -> bool) -> bool {
        self.changes.iter().any(|change| {
            change.leaves() == fence
                && change.change.makes().contains(&phase)
                && change.outcome.may_have_run()
                && started(&change.span)
        })
    }

    /// Whether an operation known to have given fences, started as
    /// `started` tells, gave `fence` to the Flow, seen in `phase`: a claim
    /// done, or, unless the Flow runs, a release that may have run.
    fn given(&self, phase: Phase, fence: u64, started: impl Fn(&Span) -> bool) -> bool {
        let claimed = self
            .claims
            .iter()
            .any(|(span, given)| *given == fence && started(span));
        let released = self.changes.iter().any(|change| {
            change.fence < fence
                && change.leaves() == fence
                && change.outcome.may_have_run()
                && started(&change.span)
        });
        claimed || (released && phase != Phase::Running)
    }

    /// The first claim done that started after `span` ended, with its fence.
    fn claim_after(&self, span: Span) -> Option<u64> {
        let after = self.claims.iter().find(|(claim, _)| span.before(*claim));
        after.map(|(_, fence)| *fence)
    }
}

/// Whether a Flow seen at `fence` in `phase` got there by a change: an
/// ending, or a release of the lease at that fence. One waiting at fence 0
/// was only created.
fn changed(phase: Phase, fence: u64) -> bool {
    phase.ended() || (phase == Phase::Waiting && fence > 0)
}

/// Every rule `history` breaks.
pub(crate) fn check(history: &History) -> Vec<Broken> {
    let (flows, unknown) = gather(history);
    let mut out = Vec::new();
    for (name, flow) in &flows {
        let mut judge = Judge {
            name,
            flow,
            unknown: unknown.get(partition(name)).map_or(&[], Vec::as_slice),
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

/// Each Flow's operations, and when claims of unknown outcome ran, by each
/// partition they claimed from.
fn gather(history: &History) -> (BTreeMap<&str, Flow<'_>>, BTreeMap<&str, Vec<Span>>) {
    let mut flows: BTreeMap<&str, Flow<'_>> = BTreeMap::new();
    let mut unknown: BTreeMap<&str, Vec<Span>> = BTreeMap::new();
    for op in &history.ops {
        match &op.act {
            Act::Create { flow, outcome } => {
                flows
                    .entry(flow)
                    .or_default()
                    .creates
                    .push((op.span, outcome));
            }
            Act::Claim {
                partitions,
                outcome,
            } => match outcome {
                Outcome::Done(leases) => {
                    for lease in leases {
                        let claims = &mut flows.entry(&lease.flow).or_default().claims;
                        claims.push((op.span, lease.fence));
                    }
                }
                Outcome::Unknown(_) => {
                    for partition in partitions {
                        unknown.entry(partition.as_str()).or_default().push(op.span);
                    }
                }
                Outcome::Refused(_) => {}
            },
            Act::Change {
                change,
                flow,
                fence,
                outcome,
            } => flows.entry(flow).or_default().changes.push(Fenced {
                change: *change,
                span: op.span,
                fence: *fence,
                outcome,
            }),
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
    /// When claims of unknown outcome from the Flow's partition ran.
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

    /// A change done before, as `done_before` tells, that the Flow seen as
    /// `seen` does not show: one that ended it otherwise, or left it further
    /// on.
    fn behind_changes(&self, seen: Seen, done_before: impl Fn(&Span) -> bool) -> Option<String> {
        let changes = self.flow.changes.iter().filter(|change| change.done());
        for change in changes.filter(|change| done_before(&change.span)) {
            let name = change.change.name();
            let fence = change.fence;
            if let Some(phase) = change.ending()
                && seen.state() != Some((fence, phase))
            {
                return Some(format!("a {name} with fence {fence} ended it"));
            }
            if change
                .floor()
                .is_some_and(|floor| seen.rank() < Some(floor))
            {
                return Some(format!("a {name} with fence {fence} was done"));
            }
        }
        None
    }

    fn kept(&mut self) {
        let created = self
            .flow
            .creates
            .iter()
            .any(|(_, outcome)| outcome.done().is_some());
        for (member, seen) in self.last_reads() {
            if created && seen == Seen::Absent {
                self.broke(
                    KEPT,
                    format!("a create was done; m{member} has no such Flow"),
                );
            }
            if let Some(why) = self.behind_changes(seen, |_| true) {
                self.broke(KEPT, format!("{why}; m{member} read {seen:?}"));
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
        let states: BTreeSet<(u64, Phase)> = shown.iter().filter_map(|seen| seen.state()).collect();
        for (fence, phase) in states {
            let given = self.flow.given(phase, fence, |_| true) || !self.unknown.is_empty();
            if fence > 0 && !given {
                self.broke(
                    REFUSED,
                    format!(
                        "{phase:?} at fence {fence} was read; no claim done, or unknown from its \
                         partition, and no release gave it"
                    ),
                );
            }
            if changed(phase, fence) && !self.flow.could_make(phase, fence, |_| true) {
                self.broke(
                    REFUSED,
                    format!(
                        "{phase:?} at fence {fence} was read; no change done or unknown made it"
                    ),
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
        let released: Vec<String> = self
            .flow
            .releases()
            .filter_map(|(span, gave)| {
                let mut after = claims.iter().filter(|(claim, _)| span.before(*claim));
                let (_, given) = after.find(|(_, given)| *given <= gave)?;
                Some(format!(
                    "a claim gave fence {given} after a release gave {gave}"
                ))
            })
            .collect();
        for detail in released {
            self.broke(FENCES, detail);
        }
    }

    fn stale(&mut self) {
        let claims = &self.flow.claims;
        let broken: Vec<String> = self
            .flow
            .changes
            .iter()
            .filter(|change| change.done())
            .filter_map(|change| {
                let newer = claims
                    .iter()
                    .find(|(claim, given)| *given > change.fence && claim.before(change.span));
                newer.map(|(_, given)| {
                    format!(
                        "a {} with fence {} was done after a claim gave fence {given}",
                        change.change.name(),
                        change.fence
                    )
                })
            })
            .collect();
        for detail in broken {
            self.broke(STALE, detail);
        }
        let released: Vec<String> = self
            .flow
            .releases()
            .filter_map(|(span, gave)| {
                let late = self.flow.changes.iter().find(|change| {
                    change.done() && change.leaves() < gave && span.before(change.span)
                })?;
                Some(format!(
                    "a {} with fence {} was done after a release gave fence {gave}",
                    late.change.name(),
                    late.fence
                ))
            })
            .collect();
        for detail in released {
            self.broke(STALE, detail);
        }
    }

    fn done_is_final(&mut self) {
        let endings = self.flow.endings();
        for (span, fence, phase) in &endings {
            if let Some(given) = self.flow.claim_after(*span) {
                self.broke(
                    FINAL,
                    format!("claimed with fence {given} after it ended {phase:?} at fence {fence}"),
                );
            }
        }
        let ended: BTreeSet<(u64, Phase)> = endings
            .iter()
            .map(|(_, fence, phase)| (*fence, *phase))
            .collect();
        if ended.len() > 1 {
            self.broke(FINAL, format!("endings were done as {ended:?}"));
        }
        let reads = &self.flow.reads;
        let ended_reads = reads
            .iter()
            .filter(|(_, seen)| seen.state().is_some_and(|(_, phase)| phase.ended()));
        let mut broken = Vec::new();
        for (read, seen) in ended_reads {
            if let Some(given) = self.flow.claim_after(*read) {
                broken.push(format!(
                    "claimed with fence {given} after a read showed {seen:?} at {read:?}"
                ));
            }
            let later = reads
                .iter()
                .find(|(other, other_seen)| read.before(*other) && other_seen != seen);
            if let Some((other, other_seen)) = later {
                broken.push(format!(
                    "read {other_seen:?} at {other:?} after {seen:?} at {read:?}"
                ));
            }
        }
        for detail in broken {
            self.broke(FINAL, detail);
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
            && seen.rank() < Some(rank(fence, Phase::Running))
        {
            self.broke(
                CURRENT,
                format!("read {seen:?} at {read:?} after a claim gave fence {fence}"),
            );
        }
        if let Some(why) = self.behind_changes(seen, |span| span.before(read)) {
            self.broke(CURRENT, format!("read {seen:?} at {read:?} after {why}"));
        }
    }

    /// The read shows nothing the operations started before it ended could
    /// not have made.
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
        let given = self.flow.given(phase, fence, started) || self.unknown.iter().any(started);
        if fence > 0 && !given {
            self.broke(
                CURRENT,
                format!("read {seen:?} at {read:?} before what gave its fence started"),
            );
        }
        if changed(phase, fence) && !self.flow.could_make(phase, fence, started) {
            self.broke(
                CURRENT,
                format!("read {seen:?} at {read:?} before a change that made it started"),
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
