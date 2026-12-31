//! Who writes packs (ADR-068, decision 16): the archiver and an erase take turns,
//! so that neither sees half of what the other does. When both want one, each
//! has the next after the other, so nobody waits for more than one.

use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Who {
    Archiver,
    Erase,
}

/// Who waits for it.
#[derive(Default)]
struct Waits {
    archiver: bool,
    erase: bool,
}

#[derive(Default)]
struct State {
    taken: bool,
    waits: Waits,
    /// Whose it is next: the one's that waited when it was over.
    next: Option<Who>,
    /// Whether an erase has it or waits for it.
    erases: bool,
    /// The packs this node began or gave up of which something may be left.
    tried: Vec<String>,
}

impl State {
    const fn waits(&mut self, who: Who) -> &mut bool {
        match who {
            Who::Archiver => &mut self.waits.archiver,
            Who::Erase => &mut self.waits.erase,
        }
    }

    /// Whether `who`, who waits from now on, has to go on waiting.
    fn blocks(&mut self, who: Who) -> bool {
        *self.waits(who) = true;
        self.taken || self.next.is_some_and(|next| next != who)
    }

    /// It is `who`'s now.
    const fn take(&mut self, who: Who) {
        *self.waits(who) = false;
        self.taken = true;
        self.next = None;
    }

    /// `who` had it.
    const fn over(&mut self, who: Who) {
        self.taken = false;
        let other = match who {
            Who::Archiver => Who::Erase,
            Who::Erase => Who::Archiver,
        };
        if *self.waits(other) {
            self.next = Some(other);
        }
    }
}

/// The turns of a node.
#[derive(Default)]
pub(super) struct Turns {
    state: Mutex<State>,
    over: Condvar,
}

/// The turn of whoever has it; the next one's when it is dropped.
pub(super) struct Turn<'a> {
    turns: &'a Turns,
    /// The packs this node began or gave up of which something may be left: a
    /// name is here before that is asked for.
    pub(super) tried: Vec<String>,
    who: Who,
}

impl Turns {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn taken(&self, mut state: MutexGuard<'_, State>, who: Who) -> Turn<'_> {
        state.take(who);
        Turn {
            turns: self,
            tried: std::mem::take(&mut state.tried),
            who,
        }
    }

    /// The archiver's, once it is.
    pub(super) fn archiver(&self) -> Turn<'_> {
        let who = Who::Archiver;
        let state = self
            .over
            .wait_while(self.state(), |state| state.blocks(who));
        self.taken(state.unwrap_or_else(PoisonError::into_inner), who)
    }

    /// An erase's; `None` when there is another, or the archiver has it for
    /// longer than `most`.
    pub(super) fn erase(&self, most: Duration) -> Option<Turn<'_>> {
        let who = Who::Erase;
        let mut state = self.state();
        if state.erases {
            return None;
        }
        state.erases = true;
        let waited = self
            .over
            .wait_timeout_while(state, most, |state| state.blocks(who));
        let (mut state, over) = waited.unwrap_or_else(PoisonError::into_inner);
        if !over.timed_out() {
            return Some(self.taken(state, who));
        }
        // It was not this one's next, or it would not have waited on.
        state.erases = false;
        state.waits.erase = false;
        drop(state);
        self.over.notify_all();
        None
    }
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        let mut state = self.turns.state();
        state.tried = std::mem::take(&mut self.tried);
        state.over(self.who);
        if self.who == Who::Erase {
            state.erases = false;
        }
        drop(state);
        self.turns.over.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::time::Duration;

    use super::{Turns, Who};

    const LONG: Duration = Duration::from_secs(20);

    /// Waits until `who` waits for the one that has the turn.
    fn until_waits(turns: &Turns, who: Who) {
        while !*turns.state().waits(who) {
            std::thread::yield_now();
        }
    }

    #[test]
    fn each_has_the_next_turn_after_the_other() -> Result<(), &'static str> {
        let turns = Turns::default();
        let (sender, order) = mpsc::channel();
        let mut turn = turns.archiver();
        turn.tried.push("a".to_owned());
        std::thread::scope(|scope| {
            let erases = sender.clone();
            let turns = &turns;
            scope.spawn(move || {
                let mut turn = turns.erase(LONG);
                let tried = turn.as_mut().map(|turn| &mut turn.tried);
                let tried = tried.map(|tried| tried.extend(["b".to_owned()]));
                assert!(tried.is_some());
                // Told while it has it, so in the order they had it.
                let tried = turn.as_ref().map(|turn| turn.tried.clone());
                let _told = erases.send((Who::Erase, tried.unwrap_or_default()));
                until_waits(turns, Who::Archiver);
            });
            until_waits(turns, Who::Erase);
            drop(turn);
            // It is the erase's, however soon this one asks again.
            let turn = turns.archiver();
            let _told = sender.send((Who::Archiver, turn.tried.clone()));
        });
        let first = order.try_recv().map_err(|_| "no first")?;
        let second = order.try_recv().map_err(|_| "no second")?;
        let names = || vec!["a".to_owned(), "b".to_owned()];
        assert_eq!(first, (Who::Erase, names()));
        assert_eq!(second, (Who::Archiver, names()));
        Ok(())
    }

    #[test]
    fn an_erase_waits_so_long_and_for_no_other() {
        let turns = Turns::default();
        let turn = turns.archiver();
        assert!(turns.erase(Duration::from_millis(1)).is_none());
        drop(turn);
        // The one that gave up is not waited for.
        drop(turns.archiver());
        let turn = turns.erase(LONG);
        assert!(turn.is_some() && turns.erase(LONG).is_none());
        drop(turn);
        assert!(turns.erase(LONG).is_some());
    }

    #[test]
    fn an_erase_that_gives_up_takes_nobody_s_turn() {
        let turns = Turns::default();
        turns.state().next = Some(Who::Archiver);
        assert!(turns.erase(Duration::from_millis(1)).is_none());
        assert_eq!(turns.state().next, Some(Who::Archiver));
    }
}
