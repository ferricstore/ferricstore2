//! A group's member writes a history with its lists shared (ADR-058) only
//! once every member reads that form, which its format level says (ADR-047):
//! in the snapshots it sends, and in the files whose images go with them.

use std::time::Duration;

use wf_application::commands::flow::history::{HistoryEvent, HistoryKind};
use wf_application::commands::queue::Partition;
use wf_consensus::group::{LISTS, OLDEST, RELEASES};
use wf_domain::history::EventKind;
use wf_domain::workflow::admission::{AdmissionLimits, MAX_INLINE_BYTES};
use wf_domain::workflow::restoration::{WorkflowRecordData, restore_record};
use wf_types::identity::RecordId;
use wf_types::version::{Fence, TimestampMillis};

use super::super::super::image::{Carried, Restored};
use super::super::super::level::Active;
use super::super::flow_key;
use super::tests::suite::{parts_of, shard};
use super::{Part, ShardState};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const EVENTS: u64 = 200;

/// Events that each carry the same names of values, 2 KB of them.
fn events(last: EventKind, state: &[u8]) -> Vec<HistoryEvent> {
    let names = format!("{{\"receipt\":\"{}\"}}", "v".repeat(2_000)).into_bytes();
    let event = |version| HistoryEvent {
        kind: if version == EVENTS {
            HistoryKind::Event(last)
        } else {
            HistoryKind::Signaled
        },
        at: 1_000 + version,
        version,
        state: state.to_vec(),
        fence: 0,
        attempts: 0,
        lease: None,
        next_run_at: None,
        priority: 0,
        refs: [None; 3],
        retry: None,
        extras: [
            Some(names.clone().into()),
            None,
            None,
            None,
            None,
            None,
            None,
        ],
    };
    (1..=EVENTS).map(event).collect()
}

fn hold(state: &mut ShardState, id: &str, (last, name): (EventKind, &str)) -> TestResult {
    let record = restore_record(
        WorkflowRecordData {
            id: RecordId::new(id.as_bytes().to_vec())?,
            workflow_type: b"jobs".to_vec(),
            state: name.as_bytes().to_vec(),
            version: EVENTS,
            fence: Fence::new(0),
            attempts: 0,
            created_at: TimestampMillis::new(1_000),
            updated_at: TimestampMillis::new(1_000 + EVENTS),
            next_run_at: None,
            run_state: None,
            lease: None,
            payload: None,
            result: None,
            error: None,
            latest_kind: last,
            latest_version: EVENTS,
            latest_fence: Fence::new(0),
        },
        AdmissionLimits::new(MAX_INLINE_BYTES, usize::MAX, 1)?,
    )?;
    state.restore(Restored {
        partition: Partition::Auto(1),
        id: id.as_bytes().to_vec(),
        priority: 0,
        record,
        meta: None,
        history: Some(Carried::Events(events(last, name.as_bytes()))),
    });
    Ok(())
}

/// A member's shard of one Flow that waits and one that finished, on disk,
/// in a group of format level `level`.
fn member(level: u16) -> TestResult<ShardState> {
    let mut state = shard()?;
    state.list_stubs();
    let active = Active::grouped();
    active.raise(level);
    state.share_level(active);
    hold(&mut state, "waits", (EventKind::Transitioned, "queued"))?;
    hold(&mut state, "ended", (EventKind::Completed, "completed"))?;
    state.cool();
    state.settle_cold(Duration::from_secs(20));
    match state.records.stubs().count() {
        1 => Ok(state),
        others => Err(format!("{others} Flows on disk, not one").into()),
    }
}

#[test]
fn a_member_writes_the_lists_once_when_every_other_reads_them_so() -> TestResult {
    for (level, small) in [(OLDEST, false), (RELEASES, false), (LISTS, true)] {
        let mut parts = parts_of(&mut member(level)?)?;
        let sent: usize = parts
            .iter()
            .map(|part| match part {
                Part::Block(bytes) => bytes.len(),
                Part::Commit => 0,
            })
            .sum();
        // Two Flows of 200 events with 2 KB each, or with that once.
        assert_eq!(sent < 80_000, small, "{sent} bytes at level {level}");
        assert_eq!(sent > 800_000, !small, "{sent} bytes at level {level}");

        // Whichever it is, the other member has the same histories.
        let mut other = shard()?;
        parts.push(Part::Commit);
        let mut parts = parts.into_iter();
        other
            .install_from(&mut || parts.next())
            .ok_or("not installed")?;
        for (id, last, name) in [
            ("waits", EventKind::Transitioned, "queued"),
            ("ended", EventKind::Completed, "completed"),
        ] {
            let key = flow_key(Partition::Auto(1), id.as_bytes().to_vec());
            let seen = other.seen(&key).ok_or("no Flow")?;
            assert_eq!(
                seen.history.events(),
                events(last, name.as_bytes()),
                "{id} at level {level}"
            );
        }
    }
    Ok(())
}
