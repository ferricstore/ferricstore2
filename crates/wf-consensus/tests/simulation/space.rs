//! The room on a simulated member's disk (ADR-060): its log and its
//! snapshots take some of it, and a write that finds none left fails, as a
//! disk's does, which stops the member. As a node's, it tells how much is
//! left before that: a member that takes entries only while the next
//! snapshot still fits never meets a full disk.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::time::Instant;
use wf_ports::consensus::log::ConsensusLogError;
use wf_ports::consensus::reserves::{Common, Left, Reserves};

/// What stays free past the next snapshot: some ten entries.
const MARGIN: u64 = 400;
/// More than a snapshot takes that holds no data.
const EMPTY: u64 = 100;
/// How long what the member took of its group counts on top of what its log
/// holds: until its node looks at the disk again.
const LOOK: Duration = Duration::from_millis(20);

#[derive(Default)]
struct Held {
    /// The bytes there are; no end of them with none.
    size: Option<u64>,
    log: u64,
    snapshots: u64,
    /// The bytes of the newest snapshot.
    newest: u64,
    /// The bytes the log took since the first start.
    given: u64,
    /// The bytes of its group's entries it took since it last looked.
    taken: u64,
    looked: Option<Instant>,
    /// The writes that found no room.
    overrun: u64,
    /// The member's starts.
    starts: u64,
    /// What its last start was last told most of its group has.
    common: Option<Common>,
}

impl Held {
    fn free(&self) -> u64 {
        let used = self.log.saturating_add(self.snapshots);
        self.size.map_or(u64::MAX, |size| size.saturating_sub(used))
    }

    /// The next snapshot, at the most: the newest, what the log did since,
    /// and what one without any data takes.
    fn next(&self) -> u64 {
        let since = self.newest.saturating_add(self.log);
        since.saturating_add(EMPTY)
    }

    /// What is free past the next snapshot.
    fn spare(&self) -> u64 {
        self.free().saturating_sub(self.next())
    }

    /// Whether the log takes `bytes` of its group's entries, as a node's
    /// does: while there is some room, and the last of them reach no further
    /// than into the margin.
    fn take(&mut self, bytes: u64, now: Instant) -> bool {
        let since = |looked| now.saturating_duration_since(looked);
        if self.looked.is_none_or(|looked| since(looked) >= LOOK) {
            (self.looked, self.taken) = (Some(now), 0);
        }
        let room = self.spare().saturating_sub(MARGIN);
        let room = room.saturating_sub(self.taken);
        let takes = room > 0 && bytes <= room.saturating_add(MARGIN >> 1);
        if takes {
            self.taken = self.taken.saturating_add(bytes);
        }
        takes
    }

    fn level(&self) -> u8 {
        match self.spare() {
            0..MARGIN => 5,
            MARGIN..1_200 => 1,
            _ => 0,
        }
    }
}

/// One member's disk space; clones share it.
#[derive(Clone, Default)]
pub(crate) struct Space(Arc<Mutex<Held>>);

/// The space as one start of its member sees it: a start that crashed winds
/// down, still leading in its own eyes, and tells no later start anything.
struct Opened {
    space: Space,
    start: u64,
}

fn full() -> ConsensusLogError {
    ConsensusLogError::new("no space left on the simulated disk".to_owned())
}

impl Space {
    fn lock(&self) -> MutexGuard<'_, Held> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The space for the member's next start.
    pub(crate) fn open(&self) -> impl Reserves + use<> {
        let mut held = self.lock();
        held.starts = held.starts.saturating_add(1);
        held.common = None;
        Opened {
            space: self.clone(),
            start: held.starts,
        }
    }

    /// The log takes `added` bytes more; refused when they do not fit.
    pub(crate) fn append(&self, added: u64) -> Result<(), ConsensusLogError> {
        let mut held = self.lock();
        if held.free() < added {
            held.overrun = held.overrun.saturating_add(1);
            return Err(full());
        }
        held.log = held.log.saturating_add(added);
        held.given = held.given.saturating_add(added);
        Ok(())
    }

    /// The log holds `bytes` now.
    pub(crate) fn log(&self, bytes: u64) {
        self.lock().log = bytes;
    }

    /// A snapshot of `bytes` was written; refused when it does not fit.
    pub(crate) fn snapshot(&self, bytes: u64) -> Result<(), ConsensusLogError> {
        let mut held = self.lock();
        if held.free() < bytes {
            held.overrun = held.overrun.saturating_add(1);
            return Err(full());
        }
        held.snapshots = held.snapshots.saturating_add(bytes);
        Ok(())
    }

    /// The snapshots kept hold `bytes` in all now, and the newest `newest`.
    pub(crate) fn snapshots(&self, bytes: u64, newest: u64) {
        let mut held = self.lock();
        held.snapshots = bytes;
        held.newest = newest;
    }

    /// Other files take all but `left` bytes past the next snapshot's.
    pub(crate) fn fill(&self, left: u64) {
        let mut held = self.lock();
        let used = held.log.saturating_add(held.snapshots);
        let size = used.saturating_add(held.next()).saturating_add(left);
        held.size = Some(size);
    }

    /// They are gone.
    pub(crate) fn clear(&self) {
        self.lock().size = None;
    }

    /// The writes that found no room.
    pub(crate) fn overrun(&self) -> u64 {
        self.lock().overrun
    }

    /// The bytes of the newest snapshot.
    pub(crate) fn newest(&self) -> u64 {
        self.lock().newest
    }

    /// The bytes the log holds.
    pub(crate) fn logged(&self) -> u64 {
        self.lock().log
    }

    /// Whether the member's node takes a client's write: it has room, and so
    /// has most of its group.
    pub(crate) fn takes(&self) -> bool {
        let held = self.lock();
        held.level() < 5 && held.common.is_none_or(|common| common.level < 5)
    }

    /// What the member was last told most of its group has.
    pub(crate) fn common(&self) -> Option<Common> {
        self.lock().common
    }
}

impl Reserves for Opened {
    fn left(&self) -> Left {
        let held = self.space.lock();
        let level = held.level();
        Left {
            memory: 0,
            disk: level,
            small: level < 5,
            large: level < 5,
            room: held.size.map(|_| held.spare().saturating_sub(MARGIN)),
        }
    }

    fn take(&self, bytes: u64) -> bool {
        self.space.lock().take(bytes, Instant::now())
    }

    fn fits(&self, others: u64, own: bool) -> bool {
        let held = self.space.lock();
        let own = if own { held.next() } else { 0 };
        held.free() >= others.saturating_add(own)
    }

    fn wants_snapshot(&self) -> bool {
        self.space.lock().level() > 0
    }

    fn given(&self) -> u64 {
        self.space.lock().given
    }

    fn group(&self, common: Option<Common>) {
        let mut held = self.space.lock();
        if held.starts == self.start {
            held.common = common;
        }
    }
}
