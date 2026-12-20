//! The proven twin of `wf-consensus`'s `group::ballot` (ADR-019, ADR-042):
//! whether a member may vote and stand for election, and which leaders'
//! entries it takes.
//!
//! A member whose log lacks the mark that it votes may have lost its log.
//! It votes once the join task found the group new, or once it applied a
//! commit point that a leader at least as new as every other member's vote
//! set in its own term. Until it votes it takes entries from no leader
//! before every other member answered, and then only from leaders at least
//! as new as the newest vote they hold. A leader is its term and member,
//! compared by term and then by member (`OpenRaft`'s `leader_id_adv`). Each
//! method of `Ballot` changes its standing and point as `after` says.
//! `Model` follows the same changes and also notes why the member votes
//! once it does; `a_fresh_member_votes_only_for_a_reason` proves the rule
//! above holds after every run of calls.

use vstd::prelude::*;

verus! {

/// Whether leader `a` is at least as new as leader `b`: a later term, or
/// the same term and the same or a higher member.
pub open spec fn at_least(a: (u64, u64), b: (u64, u64)) -> bool {
    a.0 > b.0 || (a.0 == b.0 && a.1 >= b.1)
}

/// Whether leader `a` is newer than leader `b`.
pub open spec fn newer(a: (u64, u64), b: (u64, u64)) -> bool {
    a.0 > b.0 || (a.0 == b.0 && a.1 > b.1)
}

/// A member's standing, as in `wf-consensus`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Standing {
    /// It votes.
    Votes,
    /// It started without the mark and has not heard from every other
    /// member.
    Asking,
    /// The group exists and this member lost its log: it takes entries from
    /// leaders at least as new as `newest` and waits to apply a commit point
    /// one of them set.
    CatchingUp {
        /// The newest vote the other members hold: its term and member.
        newest: (u64, u64),
    },
}

/// A call on a ballot, as `Ballot`'s methods take it (proofs only).
pub enum Call {
    /// `open`.
    Open,
    /// `catch_up(newest)`.
    CatchUp((u64, u64)),
    /// `take(leader, own)`.
    Take((u64, u64), Option<u64>),
    /// `applied(applied)`.
    Applied(Option<u64>),
}

/// Why a member votes: the reasons ADR-019 accepts (proofs only).
pub enum Why {
    /// Its log has the mark that it votes.
    Marked,
    /// No other member holds a log: the group is new.
    Opened,
    /// Asked to catch up to the vote `asked`, it applied up to `applied`,
    /// at or past `point`, a commit point `leader` set in its own term.
    CaughtUp {
        /// The newest vote the other members held.
        asked: (u64, u64),
        /// The leader that set the point.
        leader: (u64, u64),
        /// The commit point's index.
        point: u64,
        /// The index this member had applied.
        applied: u64,
    },
}

/// Whether a member at `standing` takes entries from `leader`.
pub open spec fn admitted(standing: Standing, leader: (u64, u64)) -> bool {
    match standing {
        Standing::Votes => true,
        Standing::Asking => false,
        Standing::CatchingUp { newest } => at_least(leader, newest),
    }
}

/// The point kept after taking entries from `leader`, whose own commit
/// point is `own`: a newer leader's replaces an earlier one's, and under
/// one leader the first stays.
pub open spec fn heard(point: Option<((u64, u64), u64)>, leader: (u64, u64), own: Option<u64>) -> Option<((u64, u64), u64)> {
    match own {
        None => point,
        Some(index) => match point {
            None => Some((leader, index)),
            Some(earlier) => if newer(leader, earlier.0) {
                Some((leader, index))
            } else {
                point
            },
        },
    }
}

/// Whether a member at `standing` with `point`, having applied up to
/// `applied`, has caught up: it waits for a leader at least as new as the
/// newest vote, and it applied that leader's point.
pub open spec fn caught_up(standing: Standing, point: Option<((u64, u64), u64)>, applied: Option<u64>) -> bool {
    match (standing, point, applied) {
        (Standing::CatchingUp { newest }, Some((leader, index)), Some(applied)) =>
            at_least(leader, newest) && applied >= index,
        _ => false,
    }
}

/// The standing and point after `call`, as `Ballot`'s methods make them.
pub open spec fn after(standing: Standing, point: Option<((u64, u64), u64)>, call: Call) -> (Standing, Option<((u64, u64), u64)>) {
    match call {
        Call::Open => (Standing::Votes, point),
        Call::CatchUp(newest) => (Standing::CatchingUp { newest }, point),
        Call::Take(leader, own) => (standing, if standing == Standing::Votes || !admitted(standing, leader) {
            point
        } else {
            heard(point, leader, own)
        }),
        Call::Applied(applied) => (if caught_up(standing, point, applied) {
            Standing::Votes
        } else {
            standing
        }, point),
    }
}

/// What the proofs follow of a ballot: its standing and point, whether it
/// started without the mark, and why it votes while it does (proofs only).
pub struct Model {
    /// Its standing.
    pub standing: Standing,
    /// Its point.
    pub point: Option<((u64, u64), u64)>,
    /// Whether it started without the mark.
    pub fresh: bool,
    /// Why it votes, while it does.
    pub why: Option<Why>,
}

/// A new ballot's model.
pub open spec fn start(fresh: bool) -> Model {
    Model {
        standing: if fresh { Standing::Asking } else { Standing::Votes },
        point: None,
        fresh,
        why: if fresh { None } else { Some(Why::Marked) },
    }
}

/// Why a ballot that did not vote starts to on `call`.
pub open spec fn reason(model: Model, call: Call) -> Option<Why> {
    match call {
        Call::Open => Some(Why::Opened),
        Call::Applied(applied) => match (model.standing, model.point, applied) {
            (Standing::CatchingUp { newest }, Some((leader, index)), Some(applied)) =>
                Some(Why::CaughtUp { asked: newest, leader, point: index, applied }),
            _ => None,
        },
        _ => None,
    }
}

/// The model after `call`: the standing and point `after` gives, and the
/// reason the ballot votes, kept while it does.
pub open spec fn step(model: Model, call: Call) -> Model {
    let (standing, point) = after(model.standing, model.point, call);
    Model {
        standing,
        point,
        fresh: model.fresh,
        why: if standing != Standing::Votes {
            None
        } else if model.standing == Standing::Votes {
            model.why
        } else {
            reason(model, call)
        },
    }
}

/// The model after `calls`, one after another.
pub open spec fn run(model: Model, calls: Seq<Call>) -> Model
    decreases calls.len(),
{
    if calls.len() == 0 {
        model
    } else {
        run(step(model, calls[0]), calls.drop_first())
    }
}

/// ADR-019's rule: a member votes exactly when it has a reason; one that
/// started without the mark never has the mark as its reason; and one
/// that caught up applied a point a leader at least as new as the asked
/// vote set.
pub open spec fn justified(model: Model) -> bool {
    &&& (model.standing == Standing::Votes) == model.why.is_some()
    &&& model.fresh ==> !(model.why == Some(Why::Marked))
    &&& match model.why {
        Some(Why::CaughtUp { asked, leader, point, applied }) => at_least(leader, asked) && applied >= point,
        _ => true,
    }
}

/// A new ballot keeps the rule, and so does every call.
pub proof fn each_call_keeps_the_rule(fresh: bool, model: Model, call: Call)
    ensures
        justified(start(fresh)),
        justified(model) ==> justified(step(model, call)),
{
}

/// Every run of calls keeps the rule, and whether the member started
/// without the mark.
pub proof fn every_run_keeps_the_rule(model: Model, calls: Seq<Call>)
    requires
        justified(model),
    ensures
        justified(run(model, calls)),
        run(model, calls).fresh == model.fresh,
    decreases calls.len(),
{
    if calls.len() > 0 {
        each_call_keeps_the_rule(model.fresh, model, calls[0]);
        every_run_keeps_the_rule(step(model, calls[0]), calls.drop_first());
    }
}

/// So a member that started without the mark votes, after any run of
/// calls, only if the join task found the group new, or it applied a commit
/// point that a leader at least as new as the asked vote set in its own
/// term.
pub proof fn a_fresh_member_votes_only_for_a_reason(calls: Seq<Call>)
    ensures
        run(start(true), calls).standing == Standing::Votes ==> match run(start(true), calls).why {
            Some(Why::Opened) => true,
            Some(Why::CaughtUp { asked, leader, point, applied }) => at_least(leader, asked) && applied >= point,
            _ => false,
        },
{
    each_call_keeps_the_rule(true, start(true), Call::Open);
    every_run_keeps_the_rule(start(true), calls);
}

/// And a member that does not vote takes entries from no leader while it
/// asks, and only from one at least as new as the asked vote while it
/// catches up; a taking that is refused changes nothing (ADR-042).
pub proof fn a_member_that_does_not_vote_takes_only_a_leader_as_new_as_every_vote(model: Model, leader: (u64, u64), own: Option<u64>)
    ensures
        model.standing == Standing::Asking ==> !admitted(model.standing, leader),
        (match model.standing {
            Standing::CatchingUp { newest } => admitted(model.standing, leader) == at_least(leader, newest),
            _ => true,
        }),
        !admitted(model.standing, leader) ==> step(model, Call::Take(leader, own)).standing == model.standing
            && step(model, Call::Take(leader, own)).point == model.point,
{
}

/// A member's standing and the commit point it waits for, as in
/// `wf-consensus`.
pub struct Ballot {
    /// Whether it votes, and what it waits for if not.
    pub standing: Standing,
    /// The first commit point taken from the newest leader that committed
    /// an entry of its own term: (that leader, the point's index).
    pub point: Option<((u64, u64), u64)>,
}

impl Ballot {
    /// A member whose log has the mark votes; one without (`fresh`) asks
    /// first.
    #[must_use]
    pub fn new(fresh: bool) -> (ballot: Self)
        ensures
            ballot.standing == start(fresh).standing,
            ballot.point == start(fresh).point,
    {
        Self { standing: if fresh { Standing::Asking } else { Standing::Votes }, point: None }
    }

    /// Whether this member may vote now.
    #[must_use]
    pub fn votes(&self) -> (votes: bool)
        ensures
            votes == (self.standing == Standing::Votes),
    {
        matches!(self.standing, Standing::Votes)
    }

    /// No other member holds a log: the group is new.
    pub fn open(&mut self)
        ensures
            (final(self).standing, final(self).point) == after(old(self).standing, old(self).point, Call::Open),
    {
        self.standing = Standing::Votes;
    }

    /// Another member holds a log, so this member lost its own; `newest` is
    /// the newest vote the other members hold.
    pub fn catch_up(&mut self, newest: (u64, u64))
        ensures
            (final(self).standing, final(self).point) == after(old(self).standing, old(self).point, Call::CatchUp(newest)),
    {
        self.standing = Standing::CatchingUp { newest };
    }

    /// Whether this member takes entries from `leader`.
    #[must_use]
    pub fn admits(&self, leader: (u64, u64)) -> (admits: bool)
        ensures
            admits == admitted(self.standing, leader),
    {
        match self.standing {
            Standing::Votes => true,
            Standing::Asking => false,
            Standing::CatchingUp { newest } => leader.0 > newest.0 || (leader.0 == newest.0 && leader.1 >= newest.1),
        }
    }

    /// Whether this member takes a heartbeat from `leader`, whose commit
    /// point is `own` if the leader set it in its own term (`None` if it
    /// set none, or one of an earlier term); if it does, keeps the point. A
    /// member that votes keeps no point.
    pub fn take(&mut self, leader: (u64, u64), own: Option<u64>) -> (taken: bool)
        ensures
            (final(self).standing, final(self).point) == after(old(self).standing, old(self).point, Call::Take(leader, own)),
            taken == admitted(old(self).standing, leader),
    {
        if !self.admits(leader) {
            return false;
        }
        if matches!(self.standing, Standing::Votes) {
            return true;
        }
        if let Some(index) = own {
            let replaces = match self.point {
                None => true,
                Some((earlier, _)) => leader.0 > earlier.0 || (leader.0 == earlier.0 && leader.1 > earlier.1),
            };
            if replaces {
                self.point = Some((leader, index));
            }
        }
        true
    }

    /// Whether this member votes, now that it applied up to `applied`.
    pub fn applied(&mut self, applied: Option<u64>) -> (votes: bool)
        ensures
            (final(self).standing, final(self).point) == after(old(self).standing, old(self).point, Call::Applied(applied)),
            votes == (final(self).standing == Standing::Votes),
    {
        // Verus takes no `let` chains, which the real rule uses: a `match`
        // states the same test.
        let caught_up = match (self.standing, self.point, applied) {
            (Standing::CatchingUp { newest }, Some((leader, point)), Some(applied)) => {
                (leader.0 > newest.0 || (leader.0 == newest.0 && leader.1 >= newest.1)) && applied >= point
            },
            _ => false,
        };
        if caught_up {
            self.standing = Standing::Votes;
        }
        matches!(self.standing, Standing::Votes)
    }
}

} // verus!
