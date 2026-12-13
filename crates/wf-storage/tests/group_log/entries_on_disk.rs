//! The entry log's memory (ADR-024): it keeps the bytes of its newest
//! entries up to a window and reads older ones back from their segments,
//! so a member keeps the log since its last snapshot on disk, not in
//! memory; reopened, truncated and purged, every kept entry reads as it was
//! written. A window changed on an open log drops or keeps bytes in memory
//! and never changes what reads return.

use std::collections::BTreeMap;
use std::sync::mpsc;
use std::time::Duration;

use wf_storage::log::{EntryBytes, EntryId, EntryLog, GroupLogLimits};

use super::{TestResult, directory};

/// Bytes of entry bytes kept in memory in these tests.
const WINDOW: usize = 64 * 1024;
const ENTRY_BYTES: usize = 4 * 1024;

fn id(term: u64, index: u64) -> EntryId {
    EntryId {
        term,
        node: 1,
        index,
    }
}

fn bytes(term: u64, index: u64) -> Vec<u8> {
    sized(term, index, ENTRY_BYTES)
}

/// The bytes of entry `index` of `term`, `len` of them (`len` at least 1).
fn sized(term: u64, index: u64, len: usize) -> Vec<u8> {
    let mut bytes = format!("entry-{term}-{index}-").into_bytes();
    bytes.resize(len, u8::try_from(index % 251).unwrap_or(0));
    bytes
}

/// Appends `entries`, waiting for their completion.
fn append_entries(log: &EntryLog, entries: Vec<(EntryId, EntryBytes)>) -> TestResult {
    let (sender, durable) = mpsc::channel();
    log.append(
        entries,
        Box::new(move |outcome| {
            let _sent = sender.send(outcome);
        }),
    )?;
    durable.recv_timeout(Duration::from_secs(10))??;
    Ok(())
}

/// Appends entries `range` in `term`, 16 at a time, waiting for each
/// batch's completion.
fn append(log: &EntryLog, term: u64, range: std::ops::Range<u64>) -> TestResult {
    let indexes: Vec<u64> = range.collect();
    for chunk in indexes.chunks(16) {
        let entries = chunk
            .iter()
            .map(|index| (id(term, *index), bytes(term, *index).into()))
            .collect();
        append_entries(log, entries)?;
    }
    Ok(())
}

/// Checks that `log` holds entries `range` of `term`, every one as written.
fn holds(log: &EntryLog, term: u64, range: std::ops::Range<u64>) -> TestResult {
    let read = log.entries(range.clone())?;
    assert_eq!(read.len(), range.clone().count(), "entries {range:?}");
    for ((read_id, read_bytes), index) in read.into_iter().zip(range) {
        assert_eq!(read_id, id(term, index));
        assert!(*read_bytes == *bytes(term, index), "entry {index}");
    }
    Ok(())
}

fn limits() -> GroupLogLimits {
    GroupLogLimits {
        max_segment_bytes: 256 * 1024,
        ..GroupLogLimits::default()
    }
}

#[test]
fn only_the_newest_entries_stay_in_memory_and_the_rest_read_from_disk() -> TestResult {
    let path = directory("entries-on-disk")?.join("log");
    {
        let log = EntryLog::open_keeping(&path, limits(), WINDOW)?;
        append(&log, 1, 1..513)?;
        assert!(
            log.memory_bytes() <= WINDOW + ENTRY_BYTES,
            "{} bytes of 2 MiB of entries kept in memory",
            log.memory_bytes()
        );
        holds(&log, 1, 1..513)?;
        holds(&log, 1, 200..210)?;
    }
    let log = EntryLog::open_keeping(&path, limits(), WINDOW)?;
    assert!(
        log.memory_bytes() <= WINDOW + ENTRY_BYTES,
        "reopened: {}",
        log.memory_bytes()
    );
    holds(&log, 1, 1..513)?;
    Ok(())
}

#[test]
fn entries_read_from_disk_follow_truncations_and_purges() -> TestResult {
    let path = directory("entries-on-disk-cut")?.join("log");
    let log = EntryLog::open_keeping(&path, limits(), WINDOW)?;
    append(&log, 1, 1..401)?;
    // A new leader's entries replace a suffix already read from disk.
    log.truncate_after(Some(300))?;
    append(&log, 2, 301..341)?;
    holds(&log, 1, 1..301)?;
    holds(&log, 2, 301..341)?;
    log.purge(id(1, 100))?;
    assert_eq!(log.entries(1..101)?.len(), 0, "purged");
    holds(&log, 1, 101..301)?;
    drop(log);
    let log = EntryLog::open_keeping(&path, limits(), WINDOW)?;
    holds(&log, 1, 101..301)?;
    holds(&log, 2, 301..341)?;
    Ok(())
}

/// A forming leader appends its first entry, then saves its vote: what it
/// wrote between entries does not keep the older entries in memory.
#[test]
fn a_vote_saved_after_an_entry_leaves_the_entries_before_it_to_disk() -> TestResult {
    let path = directory("entries-on-disk-vote")?.join("log");
    let log = EntryLog::open_keeping(&path, limits(), WINDOW)?;
    append(&log, 1, 1..2)?;
    log.save_vote(b"vote")?;
    append(&log, 1, 2..513)?;
    assert!(
        log.memory_bytes() <= WINDOW + ENTRY_BYTES,
        "{} bytes of 2 MiB of entries kept in memory",
        log.memory_bytes()
    );
    holds(&log, 1, 1..513)?;
    Ok(())
}

#[test]
fn a_smaller_window_drops_the_oldest_bytes_at_once_and_a_larger_one_keeps_new_ones() -> TestResult {
    let path = directory("entries-on-disk-window")?.join("log");
    let log = EntryLog::open_keeping(&path, limits(), WINDOW)?;
    append(&log, 1, 1..513)?;
    assert!(
        log.memory_bytes() > WINDOW / 2,
        "a window to shrink: {}",
        log.memory_bytes()
    );
    // Every batch was durable, so every entry's bytes can go at once.
    log.set_window(8 * 1024);
    assert!(
        log.memory_bytes() <= 8 * 1024,
        "{} bytes kept under a window of 8 KiB",
        log.memory_bytes()
    );
    holds(&log, 1, 1..513)?;
    // A larger window keeps the entries appended after it, not the bytes
    // already dropped.
    log.set_window(256 * 1024);
    assert!(log.memory_bytes() <= 8 * 1024, "{}", log.memory_bytes());
    append(&log, 1, 513..1025)?;
    assert!(
        log.memory_bytes() > WINDOW + ENTRY_BYTES,
        "{} bytes kept under a window of 256 KiB",
        log.memory_bytes()
    );
    assert!(
        log.memory_bytes() <= 256 * 1024 + ENTRY_BYTES,
        "{} bytes kept under a window of 256 KiB",
        log.memory_bytes()
    );
    holds(&log, 1, 1..1025)?;
    drop(log);
    // Reopened under another window, every entry reads as written.
    let log = EntryLog::open_keeping(&path, limits(), 16 * 1024)?;
    assert!(log.memory_bytes() <= 16 * 1024, "{}", log.memory_bytes());
    holds(&log, 1, 1..1025)?;
    Ok(())
}

/// A window cut over a full one drops the bytes of more entries than one
/// chunk of the eviction takes, and every one still reads as written.
#[test]
fn a_window_cut_over_many_small_entries_drops_every_chunk() -> TestResult {
    let path = directory("entries-on-disk-chunks")?.join("log");
    let log = EntryLog::open_keeping(&path, limits(), usize::MAX)?;
    let count = 9_000_u64;
    for start in (1..=count).step_by(500) {
        let entries = (start..start + 500)
            .map(|index| (id(1, index), sized(1, index, 16).into()))
            .collect();
        append_entries(&log, entries)?;
    }
    assert_eq!(log.memory_bytes(), 16 * 9_000, "nothing evicted yet");
    log.set_window(1_000);
    assert!(log.memory_bytes() <= 1_000, "{}", log.memory_bytes());
    let read = log.entries(1..count + 1)?;
    assert_eq!(read.len(), 9_000);
    for ((read_id, read_bytes), index) in read.into_iter().zip(1..) {
        assert_eq!(read_id, id(1, index));
        assert!(*read_bytes == *sized(1, index, 16), "entry {index}");
    }
    log.set_window(0);
    assert_eq!(log.memory_bytes(), 0);
    Ok(())
}

/// A seeded generator (xorshift).
struct Random(u64);

impl Random {
    fn draw(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.draw().checked_rem(bound).unwrap_or(0)
    }

    /// One of `items`, which are not empty.
    fn pick<T: Copy + Default>(&mut self, items: &[T]) -> T {
        let at = usize::try_from(self.below(u64::try_from(items.len()).unwrap_or(1)));
        at.ok()
            .and_then(|at| items.get(at))
            .copied()
            .unwrap_or_default()
    }
}

/// What the entries kept are: index to term and bytes.
type Model = BTreeMap<u64, (u64, Vec<u8>)>;

/// The entries of `model` in `range`, up to `budget` bytes (one at least,
/// the last allowed to cross it).
fn expected(
    model: &Model,
    range: std::ops::Range<u64>,
    budget: Option<usize>,
) -> Vec<(EntryId, Vec<u8>)> {
    let mut read = Vec::new();
    let mut taken = 0_usize;
    if range.start >= range.end {
        return read;
    }
    for (index, (term, bytes)) in model.range(range) {
        if budget.is_some_and(|budget| !read.is_empty() && taken >= budget) {
            break;
        }
        taken = taken.saturating_add(bytes.len());
        read.push((id(*term, *index), bytes.clone()));
    }
    read
}

/// An entry log and a model of what it keeps, which knows no window.
struct Run {
    path: std::path::PathBuf,
    log: EntryLog,
    random: Random,
    model: Model,
    /// The window the log keeps, and what memory may hold: the window, and
    /// the last append's bytes, which are not written yet when the window
    /// is applied to them.
    window: usize,
    bound: usize,
    /// The index and term of the next entry.
    next: u64,
    term: u64,
}

impl Run {
    fn append(&mut self) -> TestResult {
        let mut appended = 0_usize;
        let mut entries = Vec::new();
        let count = self.random.below(24).saturating_add(1);
        for index in self.next..self.next.saturating_add(count) {
            let len = self.random.pick(&[1, 100, 1_500, ENTRY_BYTES]);
            let bytes = sized(self.term, index, len);
            appended = appended.saturating_add(len);
            self.model.insert(index, (self.term, bytes.clone()));
            entries.push((id(self.term, index), bytes.into()));
        }
        self.next = self.next.saturating_add(count);
        append_entries(&self.log, entries)?;
        self.bound = self.window.saturating_add(appended);
        Ok(())
    }

    /// A new leader drops a suffix and writes its own after it.
    fn truncate(&mut self) -> TestResult {
        let Some(first) = self.model.keys().next().copied() else {
            return Ok(());
        };
        let span = self.next.saturating_sub(first).saturating_add(1);
        let after = first
            .saturating_sub(1)
            .saturating_add(self.random.below(span));
        self.log.truncate_after(Some(after))?;
        self.model.retain(|index, _| *index <= after);
        self.next = after.saturating_add(1);
        self.term = self.term.saturating_add(1);
        Ok(())
    }

    fn purge(&mut self) -> TestResult {
        let Some(first) = self.model.keys().next().copied() else {
            return Ok(());
        };
        let upto = first.saturating_add(self.random.below(self.next.saturating_sub(first)));
        let term = self.model.get(&upto).map_or(self.term, |(term, _)| *term);
        self.log.purge(id(term, upto))?;
        self.model.retain(|index, _| *index > upto);
        Ok(())
    }

    fn change_window(&mut self) {
        self.window = self.random.pick(&[0, 4 * 1024, 64 * 1024, usize::MAX]);
        self.log.set_window(self.window);
        // Every append was durable, so every entry can leave memory.
        self.bound = self.window;
    }

    /// Closes the log and opens it again under another window.
    fn reopen(self) -> TestResult<Self> {
        let Self {
            path,
            log,
            mut random,
            model,
            next,
            term,
            ..
        } = self;
        drop(log);
        let window = random.pick(&[0, 16 * 1024, 64 * 1024]);
        Ok(Self {
            log: EntryLog::open_keeping(&path, limits(), window)?,
            path,
            random,
            model,
            window,
            bound: window,
            next,
            term,
        })
    }

    /// Checks that the log reads what the model holds: whole and budgeted
    /// ranges, and memory within its bound.
    fn agrees(&mut self, step: usize) {
        assert!(
            self.log.memory_bytes() <= self.bound,
            "step {step}: {} bytes in memory under a window of {}, at most {} expected",
            self.log.memory_bytes(),
            self.window,
            self.bound
        );
        let low = self
            .model
            .keys()
            .next()
            .copied()
            .unwrap_or(1)
            .saturating_sub(3);
        let high = self
            .model
            .keys()
            .next_back()
            .copied()
            .unwrap_or(1)
            .saturating_add(3);
        let mut ranges = Vec::new();
        ranges.push(0..u64::MAX);
        for _ in 0..4 {
            let start = low.saturating_add(
                self.random
                    .below(high.saturating_sub(low).saturating_add(1)),
            );
            ranges.push(start..start.saturating_add(self.random.below(40)));
        }
        for range in ranges {
            let budget = self
                .random
                .pick(&[None, Some(1), Some(5_000), Some(40_000)]);
            let read = match budget {
                Some(budget) => self.log.entries_budgeted(range.clone(), budget),
                None => self.log.entries(range.clone()),
            };
            // No entry here is damaged, so a read never fails.
            assert!(
                read.is_ok(),
                "step {step}: reading {range:?} failed: {:?}",
                read.as_ref().err()
            );
            let read: Vec<(EntryId, Vec<u8>)> = read
                .unwrap_or_default()
                .into_iter()
                .map(|(id, bytes)| (id, bytes.as_slice().to_vec()))
                .collect();
            assert!(
                read == expected(&self.model, range.clone(), budget),
                "step {step}: reading {range:?} with budget {budget:?} differs from the model"
            );
        }
        let last = (self.next > 1).then(|| self.next.saturating_sub(1));
        assert_eq!(self.log.bounds().1.map(|id| id.index), last, "step {step}");
    }
}

/// One seeded run of appends, truncations, purges, window changes and
/// reopens, every read checked against the model.
fn changing_windows(seed: u64) -> TestResult {
    let path = directory("entries-window-model")?.join("log");
    let mut run = Run {
        log: EntryLog::open_keeping(&path, limits(), WINDOW)?,
        path,
        random: Random(seed),
        model: Model::new(),
        window: WINDOW,
        bound: WINDOW,
        next: 1,
        term: 1,
    };
    for step in 0..60 {
        match run.random.below(10) {
            0..=3 => run.append()?,
            4 => run.truncate()?,
            5 => run.purge()?,
            6 | 7 => run.change_window(),
            8 => run = run.reopen()?,
            _ => {}
        }
        run.agrees(step);
    }
    Ok(())
}

#[test]
fn window_changes_never_change_what_reads_return() -> TestResult {
    for seed in [1, 2, 3, 0x9e37_79b9_7f4a_7c15] {
        changing_windows(seed)?;
    }
    Ok(())
}
