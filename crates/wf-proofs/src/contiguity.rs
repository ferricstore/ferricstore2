//! The proven twin of `wf-consensus`'s `group::machine::contiguity`
//! (ADR-018): committed entries reach the bridge one index after another,
//! the first one after the applied position.

use vstd::prelude::*;

verus! {

/// Whether entry `index` may follow `last`, the last index taken: any
/// index when none was, else exactly the next one. In whole numbers, so
/// nothing follows the top of `u64`.
pub open spec fn follows(last: Option<u64>, index: u64) -> bool {
    match last {
        None => true,
        Some(last) => index as int == last as int + 1,
    }
}

/// Whether takes from `last` take every one of `indexes` in turn: each
/// follows the one before it, the first `last`.
pub open spec fn chain(last: Option<u64>, indexes: Seq<u64>) -> bool
    decreases indexes.len(),
{
    if indexes.len() == 0 {
        true
    } else {
        follows(last, indexes[0]) && chain(Some(indexes[0]), indexes.drop_first())
    }
}

/// The index of the last entry taken, as in `wf-consensus`.
pub struct Contiguity {
    /// The last index taken or applied, if any.
    pub last: Option<u64>,
}

impl Contiguity {
    /// Takes entry `index` if it follows the last one taken; true if it
    /// did. A refused entry leaves the last index as it was.
    pub fn take(&mut self, index: u64) -> (taken: bool)
        ensures
            taken == follows(old(self).last, index),
            final(self).last == (if taken { Some(index) } else { old(self).last }),
    {
        // Verus takes no `let` chains, which the real rule uses: a `match`
        // states the same test.
        let follows = match self.last {
            None => true,
            Some(last) => last.checked_add(1) == Some(index),
        };
        if follows {
            self.last = Some(index);
        }
        follows
    }
}

/// Nothing follows the top of `u64`: an index never wraps to 0.
pub proof fn nothing_follows_the_top(index: u64)
    ensures
        !follows(Some(u64::MAX), index),
{
}

/// The entries taken after the applied position are exactly the ones after
/// it, one by one: the i-th is `applied + 1 + i`. None is skipped and none
/// is taken twice.
pub proof fn taken_after_applied_are_the_next(applied: u64, indexes: Seq<u64>)
    requires
        chain(Some(applied), indexes),
    ensures
        forall|i: int| 0 <= i < indexes.len() ==> #[trigger] indexes[i] as int == applied as int + 1 + i,
    decreases indexes.len(),
{
    if indexes.len() > 0 {
        // The first follows `applied`; the rest are a chain after the first.
        let rest = indexes.drop_first();
        taken_after_applied_are_the_next(indexes[0], rest);
        assert forall|i: int| 0 <= i < indexes.len() implies #[trigger] indexes[i] as int
            == applied as int + 1 + i by {
            if i > 0 {
                assert(indexes[i] == rest[i - 1]);
            }
        }
    }
}

/// And the rule refuses none of them: a run of the entries after the
/// applied position is taken whole.
pub proof fn the_next_are_taken(applied: u64, indexes: Seq<u64>)
    requires
        forall|i: int| 0 <= i < indexes.len() ==> #[trigger] indexes[i] as int == applied as int + 1 + i,
    ensures
        chain(Some(applied), indexes),
    decreases indexes.len(),
{
    if indexes.len() > 0 {
        // The first is the next after `applied`, and the rest are the ones
        // after the first.
        let rest = indexes.drop_first();
        assert(indexes[0] as int == applied as int + 1);
        assert forall|i: int| 0 <= i < rest.len() implies #[trigger] rest[i] as int
            == indexes[0] as int + 1 + i by {
            assert(rest[i] == indexes[i + 1]);
        }
        the_next_are_taken(indexes[0], rest);
    }
}

/// From no last index (a bridge that applied nothing), the first entry
/// taken sets where the run starts, and the rest follow it one by one.
pub proof fn taken_from_none_follow_the_first(indexes: Seq<u64>)
    requires
        indexes.len() > 0,
        chain(None, indexes),
    ensures
        forall|i: int| 0 <= i < indexes.len() ==> #[trigger] indexes[i] as int == indexes[0] as int + i,
{
    // Any first entry is taken; the rest are a chain after it.
    let rest = indexes.drop_first();
    taken_after_applied_are_the_next(indexes[0], rest);
    assert forall|i: int| 0 <= i < indexes.len() implies #[trigger] indexes[i] as int
        == indexes[0] as int + i by {
        if i > 0 {
            assert(indexes[i] == rest[i - 1]);
        }
    }
}

} // verus!
