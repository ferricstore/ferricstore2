//! A log store's reads of an entry that cannot be read back (ADR-024): an
//! entry older than the entry log's window is read from its block, and a
//! block that is damaged or cut short fails the read. It is an error, never
//! a short answer: a stream of entries that ends early reads as the log's
//! end, and the member that applies it takes the entries it lacks for
//! applied. A range past the log's end, or one that stops short of the
//! damage, is no failure.

use std::fs::OpenOptions;
use std::io::{Seek, SeekFrom, Write};
use std::sync::Arc;

use futures_util::StreamExt;
use openraft::impls::leader_id_adv::LeaderId;
use openraft::storage::{IOFlushed, RaftLogReader, RaftLogStorage};
use openraft::type_config::TypeConfigExt;
use openraft::type_config::alias::EntryOf;
use openraft::{EntryPayload, LogId};
use tokio::runtime::Runtime;
use wf_consensus::group::{Config, LogStore, Proposal};
use wf_ports::consensus::log::ConsensusLog;
use wf_storage::log::{DirectoryStorage, EntryLog, GroupLogLimits};
use wf_test_support::resources::TestResources;

use super::{TestResult, runtime};

/// Bytes of entry bytes the entry log keeps in memory: the newest two.
const WINDOW: usize = 250;
/// Entries 1 to 6 are read from disk, 7 and 8 from memory.
const LAST: u64 = 8;

/// Proposal `index`'s bytes: a mark naming it, then filler.
fn payload(index: u64) -> Vec<u8> {
    let mut bytes = format!("cold-{index:02}-").into_bytes();
    bytes.resize(100, b'.');
    bytes
}

fn entry(index: u64) -> EntryOf<Config> {
    openraft::Entry {
        log_id: LogId::new(
            LeaderId {
                term: 1,
                node_id: 1,
            },
            index,
        ),
        payload: EntryPayload::Normal(Proposal::new(&payload(index))),
    }
}

/// How a block is damaged.
enum Damage {
    /// A byte of the entry's bytes changes: the block's checksum fails.
    Flip,
    /// The segment ends where the entry's block does.
    Cut,
}

/// A log store over entries 1 to [`LAST`], each in a block of its own and
/// every one durable, with the block of entry `damaged` (if any) damaged.
fn store(
    runtime: &Runtime,
    resources: &TestResources,
    damaged: Option<(u64, Damage)>,
) -> TestResult<LogStore> {
    let path = resources.path().join("log");
    let log = Arc::new(EntryLog::open_keeping(
        &path,
        GroupLogLimits::default(),
        WINDOW,
    )?);
    let mut store = LogStore::new(Arc::clone(&log) as Arc<dyn ConsensusLog>);
    runtime.block_on(async {
        for index in 1..=LAST {
            let (done, durable) = Config::oneshot();
            store
                .append([entry(index)], IOFlushed::signal(done))
                .await?;
            durable.await.map_err(std::io::Error::other)??;
        }
        Ok::<_, std::io::Error>(())
    })?;
    assert!(log.memory_bytes() <= WINDOW, "entries 1 to 6 are on disk");
    if let Some((index, how)) = damaged {
        damage(&path, index, &how)?;
    }
    Ok(store)
}

/// Damages the block of entry `index` of the log at `path`.
fn damage(path: &std::path::Path, index: u64, how: &Damage) -> TestResult {
    let file = DirectoryStorage::open(path)?.segment_path(0);
    let mark = format!("cold-{index:02}-").into_bytes();
    let at = std::fs::read(&file)?
        .windows(mark.len())
        .position(|window| window == mark)
        .ok_or("the entry is not in the segment")?;
    let mut file = OpenOptions::new().write(true).open(file)?;
    match how {
        Damage::Flip => {
            file.seek(SeekFrom::Start(u64::try_from(at)?))?;
            file.write_all(b"X")?;
        }
        Damage::Cut => file.set_len(u64::try_from(at)?)?,
    }
    file.sync_all()?;
    Ok(())
}

/// A read's entries as their indexes, a failure as `Err`.
type Read = Vec<Result<u64, ()>>;

fn indexes(entries: &[EntryOf<Config>]) -> Vec<u64> {
    entries.iter().map(|entry| entry.log_id.index).collect()
}

/// What `entries_stream` yields for `range`, item by item.
fn streamed(runtime: &Runtime, store: &mut LogStore, range: std::ops::Range<u64>) -> Read {
    runtime.block_on(async {
        store
            .entries_stream(range)
            .await
            .map(|item| item.map(|entry| entry.log_id.index).map_err(|_| ()))
            .collect()
            .await
    })
}

/// What `try_get_log_entries` answers for `range`.
fn got(
    runtime: &Runtime,
    store: &mut LogStore,
    range: std::ops::Range<u64>,
) -> Result<Vec<u64>, ()> {
    let read = runtime.block_on(store.try_get_log_entries(range));
    read.map(|entries| indexes(&entries)).map_err(|_| ())
}

/// What `limited_get_log_entries` answers for `start..end`.
fn limited(
    runtime: &Runtime,
    store: &mut LogStore,
    (start, end): (u64, u64),
) -> Result<Vec<u64>, ()> {
    let read = runtime.block_on(store.limited_get_log_entries(start, end));
    read.map(|entries| indexes(&entries)).map_err(|_| ())
}

fn oks(indexes: impl IntoIterator<Item = u64>) -> Read {
    indexes.into_iter().map(Ok).collect()
}

#[test]
fn a_stream_yields_the_failure_at_the_first_entry_that_cannot_be_read() -> TestResult {
    let (runtime, resources) = (runtime()?, TestResources::new()?);
    let mut store = store(&runtime, &resources, Some((4, Damage::Flip)))?;
    let mut expected = oks(1..4);
    expected.push(Err(()));
    assert_eq!(streamed(&runtime, &mut store, 1..9), expected);
    // The damaged entry first: nothing before it, and nothing after it.
    assert_eq!(streamed(&runtime, &mut store, 4..9), vec![Err(())]);
    Ok(())
}

#[test]
fn a_stream_of_a_log_cut_short_yields_the_failure_not_the_memory_after_it() -> TestResult {
    let (runtime, resources) = (runtime()?, TestResources::new()?);
    let mut store = store(&runtime, &resources, Some((4, Damage::Cut)))?;
    let mut expected = oks(1..4);
    expected.push(Err(()));
    // Entries 7 and 8 are in memory still: the stream does not skip to them.
    assert_eq!(streamed(&runtime, &mut store, 1..9), expected);
    Ok(())
}

#[test]
fn a_stream_is_whole_when_nothing_in_its_range_is_damaged() -> TestResult {
    let (runtime, resources) = (runtime()?, TestResources::new()?);
    let mut intact = store(&runtime, &resources, None)?;
    assert_eq!(streamed(&runtime, &mut intact, 1..9), oks(1..9));
    // A range past the end is short, no failure.
    assert_eq!(streamed(&runtime, &mut intact, 6..100), oks(6..9));
    drop(intact);
    let other = TestResources::new()?;
    let mut damaged = store(&runtime, &other, Some((5, Damage::Flip)))?;
    assert_eq!(
        streamed(&runtime, &mut damaged, 1..5),
        oks(1..5),
        "stops short of it"
    );
    Ok(())
}

#[test]
fn a_read_of_entries_fails_when_one_cannot_be_read() -> TestResult {
    let (runtime, resources) = (runtime()?, TestResources::new()?);
    let mut store = store(&runtime, &resources, Some((4, Damage::Flip)))?;
    assert_eq!(got(&runtime, &mut store, 1..9), Err(()));
    assert_eq!(got(&runtime, &mut store, 4..5), Err(()));
    // Short of the damage, and past the end, it is whole.
    assert_eq!(got(&runtime, &mut store, 1..4), Ok(vec![1, 2, 3]));
    assert_eq!(got(&runtime, &mut store, 5..100), Ok(vec![5, 6, 7, 8]));
    Ok(())
}

/// A leader's replication read may answer less than it was asked for
/// (`OpenRaft` asks again from the entry after it): the entries read before
/// the one that failed. One that read nothing fails, so the follower is
/// not left asking for the entry that cannot be read.
#[test]
fn a_limited_read_answers_the_entries_before_a_failure_or_fails_when_none() -> TestResult {
    let (runtime, resources) = (runtime()?, TestResources::new()?);
    let mut store = store(&runtime, &resources, Some((4, Damage::Flip)))?;
    assert_eq!(limited(&runtime, &mut store, (1, 9)), Ok(vec![1, 2, 3]));
    assert_eq!(limited(&runtime, &mut store, (4, 9)), Err(()));
    assert_eq!(limited(&runtime, &mut store, (4, 5)), Err(()));
    // Short of the damage, past the end, and an empty range, it is no failure.
    assert_eq!(limited(&runtime, &mut store, (1, 4)), Ok(vec![1, 2, 3]));
    assert_eq!(
        limited(&runtime, &mut store, (5, 100)),
        Ok(vec![5, 6, 7, 8])
    );
    assert_eq!(limited(&runtime, &mut store, (9, 20)), Ok(Vec::new()));
    Ok(())
}

#[test]
fn a_limited_read_of_an_intact_log_is_whole() -> TestResult {
    let (runtime, resources) = (runtime()?, TestResources::new()?);
    let mut store = store(&runtime, &resources, None)?;
    assert_eq!(limited(&runtime, &mut store, (1, 9)), Ok((1..9).collect()));
    assert_eq!(got(&runtime, &mut store, 1..9), Ok((1..9).collect()));
    Ok(())
}
