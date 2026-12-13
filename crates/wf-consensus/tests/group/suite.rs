//! `OpenRaft`'s storage suite (`openraft::testing::log::Suite`) against the
//! entry log: log state, votes, appends, reads, truncation, purge and the
//! initial state after restarts, each on a fresh log, once with the
//! default window and once with every entry read back from disk (ADR-024).

use std::future::{Future, ready};
use std::sync::Arc;

use openraft::StorageError;
use openraft::testing::log::{StoreBuilder, Suite};
use openraft::type_config::TypeConfigExt;
use wf_storage::log::{EntryLog, GroupLogLimits};
use wf_test_support::resources::TestResources;

use super::machine::Machine;
use super::{TestResult, runtime};
use wf_consensus::group::{Config, LogStore};

/// Builds each log with the entry bytes it keeps in memory limited to
/// `window`, or to the default.
struct Builder {
    window: Option<usize>,
}

fn build(
    window: Option<usize>,
) -> Result<(TestResources, LogStore, Machine), StorageError<Config>> {
    let failed = |error: &dyn std::error::Error| {
        StorageError::read(Config::err_from_error(&std::io::Error::other(
            error.to_string(),
        )))
    };
    let resources = TestResources::new().map_err(|error| failed(&error))?;
    let path = resources.path().join("log");
    let log = match window {
        Some(window) => EntryLog::open_keeping(&path, GroupLogLimits::default(), window),
        None => EntryLog::open(&path, GroupLogLimits::default()),
    }
    .map_err(|error| failed(&error))?;
    Ok((resources, LogStore::new(Arc::new(log)), Machine::default()))
}

impl StoreBuilder<Config, LogStore, Machine, TestResources> for Builder {
    fn build(
        &self,
    ) -> impl Future<Output = Result<(TestResources, LogStore, Machine), StorageError<Config>>> + Send
    {
        ready(build(self.window))
    }
}

#[test]
fn the_entry_log_passes_openraft_s_storage_suite() -> TestResult {
    runtime()?.block_on(Suite::test_all(Builder { window: None }))?;
    Ok(())
}

/// With a window of 0 bytes every entry is evicted once its batch is
/// written, so the suite's reads, truncations, purges and restarts run on
/// entries read back from their blocks: what a follower with a small
/// window does once it applied them.
#[test]
fn the_entry_log_passes_openraft_s_storage_suite_with_every_entry_evicted() -> TestResult {
    runtime()?.block_on(Suite::test_all(Builder { window: Some(0) }))?;
    Ok(())
}
