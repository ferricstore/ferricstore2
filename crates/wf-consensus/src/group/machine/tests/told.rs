//! A member's metrics say that it leads only once its Raft core comes round
//! to them: on a busy machine after its term's first entry was applied. The
//! machine is promoted all the same, and only if the member leads.

use std::collections::BTreeSet;
use std::io;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use openraft::type_config::TypeConfigExt;
use openraft::type_config::alias::{VoteOf, WatchReceiverOf, WatchSenderOf};
use openraft::type_config::async_runtime::watch::WatchSender;
use openraft::{RaftMetrics, StoredMembership};

use super::super::super::Config;
use super::decided::blank;
use super::{Bridge, TestResult, bridge};

type Metrics = RaftMetrics<Config>;
type Channel = (
    WatchSenderOf<Config, Metrics>,
    WatchReceiverOf<Config, Metrics>,
);

/// What member 1, a voter, last said: in `term`, led by `leader`.
fn said(term: u64, leader: Option<u64>) -> TestResult<Metrics> {
    let mut metrics = RaftMetrics::new_initial(1);
    let voters = BTreeSet::from([1, 2, 3]);
    metrics.current_term = term;
    metrics.current_leader = leader;
    metrics.membership_config = Arc::new(StoredMembership::new(
        None,
        openraft::Membership::new(vec![voters.clone()], voters)?,
    ));
    Ok(metrics)
}

/// The term the bridge's machine leads in once it applied member 1's first
/// entry of term 4, its core doing `meanwhile` while it does.
fn applied(bridge: &Bridge, meanwhile: impl FnOnce() -> TestResult) -> TestResult<u64> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()?;
    runtime.block_on(async {
        let mut pending = Vec::new();
        let taken = tokio::time::timeout(
            Duration::from_secs(10),
            bridge.take(blank(4, 9), &mut pending),
        );
        let core = async {
            // The entry is applied as far as it goes before the core goes on.
            tokio::task::yield_now().await;
            meanwhile()
        };
        let (taken, core) = futures_util::future::join(taken, core).await;
        core?;
        taken.map_err(|_| io::Error::other("the entry was never applied"))??;
        Ok::<(), Box<dyn std::error::Error>>(())
    })?;
    Ok(bridge.leading().term().load(Ordering::Acquire))
}

/// A bridge whose member said `first`, and where it says what follows.
fn saying(first: Metrics) -> TestResult<(Bridge, WatchSenderOf<Config, Metrics>)> {
    let (bridge, _machine) = bridge(false)?;
    let (publish, watched): Channel = Config::watch_channel(first);
    let _set = bridge.metrics.set(watched);
    Ok((bridge, publish))
}

/// Its metrics still show a member that stands for election, or the follower
/// it was before that.
#[test]
fn a_member_that_leads_before_its_metrics_say_so_is_promoted() -> TestResult {
    for before in [said(4, None)?, said(3, Some(2))?] {
        let (bridge, publish) = saying(before)?;
        let led = applied(&bridge, || Ok(publish.send(said(4, Some(1))?)?))?;
        assert_eq!(led, 4);
    }
    Ok(())
}

/// A lone voter leads as soon as its core runs, which may be before the
/// bridge was given its metrics.
#[test]
fn a_member_that_leads_before_the_bridge_has_its_metrics_is_promoted() -> TestResult {
    let (bridge, _machine) = bridge(false)?;
    let (_publish, watched): Channel = Config::watch_channel(said(4, Some(1))?);
    let set = || {
        let _set = bridge.metrics.set(watched);
        Ok(())
    };
    assert_eq!(applied(&bridge, set)?, 4);
    Ok(())
}

/// What its metrics say in the end is that it does not lead: a later term, in
/// which nobody leads yet, another leader of this term, or its vote for one.
/// The entry is applied all the same.
#[test]
fn a_member_that_does_not_lead_after_all_is_not_promoted() -> TestResult {
    let mut voted = said(4, None)?;
    voted.vote = VoteOf::<Config>::new(4, 2);
    for after in [said(5, None)?, said(5, Some(1))?, said(4, Some(2))?, voted] {
        let (bridge, publish) = saying(said(4, None)?)?;
        let led = applied(&bridge, || Ok(publish.send(after)?))?;
        assert_eq!(led, 0);
    }
    Ok(())
}

/// A core that stopped says nothing more: it is not waited for.
#[test]
fn a_member_whose_core_stopped_is_not_promoted() -> TestResult {
    let (bridge, publish) = saying(said(4, None)?)?;
    let mut stopped = said(4, None)?;
    stopped.running_state = Err(openraft::error::Fatal::Stopped);
    assert_eq!(applied(&bridge, || Ok(publish.send(stopped)?))?, 0);
    let (bridge, publish) = saying(said(4, None)?)?;
    let dropped = || {
        drop(publish);
        Ok(())
    };
    assert_eq!(applied(&bridge, dropped)?, 0);
    Ok(())
}
