//! The simulated disk (ADR-041): a member's consensus log in memory, kept to
//! the port's contract. Appended entries are read at once and become durable
//! after a delay the seed draws; truncation, the vote and the voter mark are
//! durable when the call returns; a purge becomes durable later. A crash
//! keeps what was durable and a prefix, drawn by the seed, of what was not,
//! which may cut an append short; a wipe keeps nothing. Each start of the
//! member changes the log through its own handle, and a crash fences the old
//! one: it changes and reads nothing more, as its process is gone though its
//! tasks wind down. A disk that loses its appends breaks the contract on
//! purpose, for a test of the checks.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use wf_ports::consensus::log::{
    ConsensusLog, ConsensusLogError, Durable, Entry, EntryId, ReadFailed,
};

use super::draws::Draws;
use super::space::Space;

/// The first of `entries` that leaves a gap after `last`, which the real
/// log refuses: an empty log takes any first index.
fn gap(last: Option<EntryId>, entries: &[Entry]) -> Option<u64> {
    let mut next = last.and_then(|last| last.index.checked_add(1));
    entries.iter().find_map(|(id, _)| {
        let leaves = next.is_some_and(|next| id.index > next);
        next = id.index.checked_add(1);
        leaves.then_some(id.index)
    })
}

/// The bytes `entries` take on the disk: each its own and its id.
fn bytes<'a>(entries: impl IntoIterator<Item = &'a Entry>) -> u64 {
    let each = entries.into_iter().map(|(_, entry)| entry.len());
    each.fold(0, |all, len| {
        let len = u64::try_from(len).unwrap_or(u64::MAX);
        all.saturating_add(len).saturating_add(24)
    })
}

/// What a disk does with the appends it acknowledges.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Appends {
    /// Acknowledged once durable, as the port requires.
    Kept,
    /// Acknowledged at once and never kept: a broken disk, which the checks
    /// must catch.
    Lost,
}

/// What a log holds.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Image {
    pub(crate) purged: Option<EntryId>,
    pub(crate) entries: BTreeMap<u64, Entry>,
    pub(crate) vote: Option<Vec<u8>>,
    pub(crate) voter: bool,
}

impl Image {
    /// Appends `entries`, replacing what it held from the first one's index.
    fn append(&mut self, entries: &[Entry]) {
        if let Some((first, _)) = entries.first() {
            self.entries.retain(|index, _| *index < first.index);
        }
        for entry in entries {
            self.entries.insert(entry.0.index, entry.clone());
        }
    }

    fn truncate_after(&mut self, after: Option<u64>) {
        match after {
            Some(after) => self.entries.retain(|index, _| *index <= after),
            None => self.entries.clear(),
        }
    }

    fn purge(&mut self, upto: EntryId) {
        self.entries.retain(|index, _| *index > upto.index);
        if self.purged.is_none_or(|purged| purged.index < upto.index) {
            self.purged = Some(upto);
        }
    }

    fn last(&self) -> Option<EntryId> {
        self.entries
            .values()
            .next_back()
            .map(|(id, _)| *id)
            .or(self.purged)
    }
}

enum Change {
    Append(Vec<Entry>),
    Purge(EntryId),
}

/// A change not durable yet, numbered in the order it was made.
struct Pending {
    number: u64,
    change: Change,
    done: Option<Durable>,
}

struct State {
    /// The start whose handle may change the log.
    start: u64,
    closed: bool,
    durable: Image,
    seen: Image,
    pending: VecDeque<Pending>,
    next: u64,
    draws: Draws,
    /// Microseconds a change takes to become durable.
    delay: std::ops::Range<u64>,
    appends: Appends,
    /// The room on it, which the member's snapshots take some of too.
    space: Space,
}

impl State {
    /// Tells the room what the log holds now.
    fn measured(&self) {
        self.space.log(bytes(self.seen.entries.values()));
    }

    /// Makes the changes numbered up to `upto` durable; their callers' calls.
    fn flush_through(&mut self, upto: u64) -> Vec<Durable> {
        let mut dones = Vec::new();
        while self
            .pending
            .front()
            .is_some_and(|pending| pending.number <= upto)
        {
            let Some(pending) = self.pending.pop_front() else {
                break;
            };
            match &pending.change {
                Change::Append(entries) => self.durable.append(entries),
                Change::Purge(upto) => self.durable.purge(*upto),
            }
            dones.extend(pending.done);
        }
        dones
    }

    /// Records `change`; its number and how long it takes to be durable.
    fn defer(&mut self, change: Change, done: Option<Durable>) -> (u64, Duration) {
        let number = self.next;
        self.next = self.next.saturating_add(1);
        self.pending.push_back(Pending {
            number,
            change,
            done,
        });
        let delay = Duration::from_micros(self.draws.within(self.delay.clone()));
        (number, delay)
    }
}

/// One member's disk; clones share it.
#[derive(Clone)]
pub(crate) struct Disk {
    state: Arc<Mutex<State>>,
}

fn fenced() -> ConsensusLogError {
    ConsensusLogError::new("the simulated disk belongs to a later start".to_owned())
}

impl Disk {
    pub(crate) fn new(seed: u64, appends: Appends, space: Space) -> Self {
        Self {
            state: Arc::new(Mutex::new(State {
                start: 0,
                closed: false,
                durable: Image::default(),
                seen: Image::default(),
                pending: VecDeque::new(),
                next: 0,
                draws: Draws::new(seed),
                delay: 200..5_000,
                appends,
                space,
            })),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The handle the member's current start changes the log through.
    pub(crate) fn open(&self) -> Log {
        Log {
            disk: self.clone(),
            start: self.lock().start,
        }
    }

    /// What a reader of the log sees now.
    pub(crate) fn seen(&self) -> Image {
        self.lock().seen.clone()
    }

    /// The member crashed: what was durable stays, with a drawn prefix of
    /// what was not, the last change kept perhaps cut short.
    pub(crate) fn crash(&self) {
        let mut state = self.lock();
        let State {
            durable,
            pending,
            draws,
            ..
        } = &mut *state;
        let kept = draws.index(pending.len().saturating_add(1));
        for pending in pending.iter().take(kept) {
            match &pending.change {
                Change::Append(entries) => durable.append(entries),
                Change::Purge(upto) => durable.purge(*upto),
            }
        }
        if let Some(Change::Append(entries)) = pending.get(kept).map(|pending| &pending.change) {
            let cut = draws.index(entries.len());
            durable.append(entries.get(..cut).unwrap_or_default());
        }
        state.seen = state.durable.clone();
        Self::restart(&mut state);
    }

    /// The member's disk was lost: nothing stays.
    pub(crate) fn wipe(&self) {
        let mut state = self.lock();
        state.durable = Image::default();
        state.seen = Image::default();
        Self::restart(&mut state);
    }

    fn restart(state: &mut State) {
        // The crashed start's waiting callers die with it, uncalled.
        state.pending.clear();
        state.measured();
        state.start = state.start.saturating_add(1);
        state.closed = false;
    }

    fn flush(&self, start: u64, upto: u64) {
        let dones = {
            let mut state = self.lock();
            if state.start != start {
                return;
            }
            state.flush_through(upto)
        };
        for done in dones {
            done(Ok(()));
        }
    }

    fn flush_later(&self, start: u64, (number, delay): (u64, Duration)) {
        let disk = self.clone();
        drop(tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            disk.flush(start, number);
        }));
    }
}

/// A start's handle on its member's log.
pub(crate) struct Log {
    disk: Disk,
    start: u64,
}

impl Log {
    /// The disk, if this start may change it.
    fn changing(&self) -> Result<MutexGuard<'_, State>, ConsensusLogError> {
        let state = self.disk.lock();
        if state.start != self.start || state.closed {
            return Err(fenced());
        }
        Ok(state)
    }
}

impl ConsensusLog for Log {
    fn bounds(&self) -> (Option<EntryId>, Option<EntryId>) {
        let state = self.disk.lock();
        (state.seen.purged, state.seen.last())
    }

    fn vote(&self) -> Option<Vec<u8>> {
        self.disk.lock().seen.vote.clone()
    }

    fn save_vote(&self, vote: &[u8]) -> Result<(), ConsensusLogError> {
        let mut state = self.changing()?;
        state.seen.vote = Some(vote.to_vec());
        state.durable.vote = Some(vote.to_vec());
        Ok(())
    }

    fn voter(&self) -> bool {
        self.disk.lock().seen.voter
    }

    fn save_voter(&self) -> Result<(), ConsensusLogError> {
        let mut state = self.changing()?;
        state.seen.voter = true;
        state.durable.voter = true;
        Ok(())
    }

    fn append(&self, entries: Vec<Entry>, done: Durable) -> Result<(), ConsensusLogError> {
        let deferred = {
            let mut state = self.changing()?;
            if let Some(index) = gap(state.seen.last(), &entries) {
                return Err(ConsensusLogError::new(format!(
                    "entry {index} leaves a gap"
                )));
            }
            state.space.append(bytes(&entries))?;
            state.seen.append(&entries);
            state.measured();
            if entries.is_empty() || state.appends == Appends::Lost {
                // Nothing to make durable, or a disk that never will.
                drop(state);
                done(Ok(()));
                return Ok(());
            }
            state.defer(Change::Append(entries), Some(done))
        };
        self.disk.flush_later(self.start, deferred);
        Ok(())
    }

    fn entries(&self, range: std::ops::Range<u64>) -> Result<Vec<Entry>, ReadFailed> {
        let state = self.disk.lock();
        if state.start != self.start {
            return Err(ReadFailed {
                prefix: Vec::new(),
                error: fenced(),
            });
        }
        if range.start >= range.end {
            return Ok(Vec::new());
        }
        Ok(state
            .seen
            .entries
            .range(range)
            .map(|(_, entry)| entry.clone())
            .collect())
    }

    fn truncate_after(&self, after: Option<u64>) -> Result<(), ConsensusLogError> {
        let dones = {
            let mut state = self.changing()?;
            // Made durable in order: every earlier change is durable first.
            let dones = state.flush_through(u64::MAX);
            state.seen.truncate_after(after);
            state.durable.truncate_after(after);
            state.measured();
            dones
        };
        for done in dones {
            done(Ok(()));
        }
        Ok(())
    }

    fn purge(&self, upto: EntryId) -> Result<(), ConsensusLogError> {
        let deferred = {
            let mut state = self.changing()?;
            state.seen.purge(upto);
            state.measured();
            state.defer(Change::Purge(upto), None)
        };
        self.disk.flush_later(self.start, deferred);
        Ok(())
    }

    fn close(&self) {
        let dones: Vec<Durable> = {
            let mut state = self.disk.lock();
            if state.start != self.start {
                return;
            }
            state.closed = true;
            state
                .pending
                .iter_mut()
                .filter_map(|pending| pending.done.take())
                .collect()
        };
        for done in dones {
            done(Err(ConsensusLogError::new("the log closed".to_owned())));
        }
    }
}

/// The simulation runs a crashed start's tasks on until they wind down, but
/// a crashed process reads nothing: its handle's reads fail, so it never
/// acts on what a later start wrote.
#[test]
fn a_crashed_start_reads_nothing() {
    let disk = Disk::new(1, Appends::Kept, Space::default());
    let crashed = disk.open();
    disk.crash();
    assert!(crashed.entries(0..10).is_err());
    assert!(disk.open().entries(0..10).is_ok());
}
