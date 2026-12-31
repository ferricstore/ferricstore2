//! Cold-store refcount accounting and flag preservation across
//! [`super::ShardState::install_from`] commit, abort, and dropped-receiver
//! cold callbacks.

use std::sync::{Arc, mpsc};

use wf_application::commands::flow::record::FlowMeta;
use wf_application::commands::queue::Partition;
use wf_domain::history::EventKind;
use wf_domain::workflow::admission::{AdmissionLimits, MAX_INLINE_BYTES};
use wf_domain::workflow::restoration::{WorkflowRecordData, restore_record};
use wf_domain::workflow::{FlowValue, OnDisk};
use wf_storage::cold::Location;
use wf_types::identity::RecordId;
use wf_types::version::{Fence, TimestampMillis};

use super::super::super::image::{self, Restored};
use super::super::super::inbox::ShardInbox;
use super::super::cold::answer::{self, Answer};
use super::super::cold::seen;
use super::super::flow_key;
use super::tests::suite::{shard, stub_image};
use super::{Exported, Part, ShardState};

fn trailer_with_stub(file: u64) -> Option<Vec<u8>> {
    let mut trailer = Vec::new();
    let part = Partition::Auto(3);
    let loc = Location {
        file,
        offset: 0,
        length: 40,
    };
    image::encode_stubs(
        &mut trailer,
        &[(
            (&part, b"abort-stub"),
            loc,
            (b"jobs", b"completed"),
            (5, 0, 100),
            (1, 0),
        )],
    )?;
    image::encode_holdings(&mut trailer, &[])?;
    image::encode_stored(&mut trailer, &[])?;
    Some(trailer)
}

fn export_blocks(source: &mut ShardState) -> Option<Vec<Vec<u8>>> {
    let mut blocks = Vec::new();
    source.export_to(10, &mut |item| match item {
        Exported::Block(bytes) => {
            blocks.push(bytes);
            true
        }
        _ => false,
    })?;
    Some(blocks)
}

fn restore_hot_with_cold_values(
    state: &mut ShardState,
    placed_file: u64,
    retained_file: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    let limits = AdmissionLimits::new(MAX_INLINE_BYTES, usize::MAX, 1)?;
    let record = restore_record(
        WorkflowRecordData {
            id: RecordId::new(b"hot-1".to_vec())?,
            workflow_type: b"jobs".to_vec(),
            state: b"queued".to_vec(),
            version: 1,
            fence: Fence::new(0),
            attempts: 0,
            created_at: TimestampMillis::new(10),
            updated_at: TimestampMillis::new(10),
            next_run_at: Some(TimestampMillis::new(10)),
            run_state: None,
            lease: None,
            payload: Some(FlowValue::OnDisk(Box::new(OnDisk {
                file: placed_file,
                offset: 0,
                length: 64,
            }))),
            result: None,
            error: None,
            latest_kind: EventKind::Created,
            latest_version: 1,
            latest_fence: Fence::new(0),
        },
        limits,
    )?;
    let part = Partition::Auto(1);
    state.restore(Restored {
        partition: part.clone(),
        id: b"hot-1".to_vec(),
        priority: 0,
        record,
        meta: Some(FlowMeta::default()),
        history: None,
    });
    state.restore_stored(
        part,
        b"hot-1".to_vec(),
        (
            (b'p', Vec::new(), 1),
            Location {
                file: retained_file,
                offset: 0,
                length: 64,
            },
        ),
    );
    Ok(())
}

#[test]
fn install_releases_cold_holds_once_on_commit_and_abort_and_preserves_flags()
-> Result<(), Box<dyn std::error::Error>> {
    let mut live = shard()?;
    live.put_on_hold();
    live.bind_cold_wake(ShardInbox::new());
    live.restore_stub(stub_image(7, 0)).ok_or("live stub")?;
    restore_hot_with_cold_values(&mut live, 13, 15)?;
    // Simulate a second shard sharing the value files so any double-release
    // drops refcounts to zero prematurely.
    live.cold_store().hold(13, 1);
    live.cold_store().hold(15, 1);
    assert!(live.cold_store().held().contains(&7));

    let mut empty = shard()?;
    let empty_blocks = export_blocks(&mut empty).ok_or("export empty")?;

    // The old Flows go before the first block of the new ones is asked for
    // (ADR-054), and an aborted install (no Part::Commit) releases what it
    // had loaded: the shard holds nothing and says so.
    let mut abort_blocks = empty_blocks.clone();
    if let Some(last) = abort_blocks.last_mut() {
        *last = trailer_with_stub(9).ok_or("trailer")?;
    }
    let mut abort_iter = abort_blocks.into_iter().map(Part::Block);
    let store = Arc::clone(&live.cold.store);
    let mut held_while_loading = Vec::new();
    let aborted = live.install_from(&mut || {
        held_while_loading.push(store.held().contains(&7));
        abort_iter.next()
    });
    assert!(aborted.is_none());
    assert!(held_while_loading.iter().all(|held| !held));
    assert!(!live.cold_store().held().contains(&9));
    assert!(live.broken_off());
    assert!(live.on_hold());
    live.restore_stub(stub_image(7, 0)).ok_or("live stub")?;
    restore_hot_with_cold_values(&mut live, 13, 15)?;

    // Committed install releases old stub, placed, and retained holds exactly once,
    // while preserving `on_hold` and `cold.wake`.
    let mut commit_parts: Vec<Part> = empty_blocks.into_iter().map(Part::Block).collect();
    commit_parts.push(Part::Commit);
    let mut commit_iter = commit_parts.into_iter();
    live.install_from(&mut || commit_iter.next())
        .ok_or("commit install")?;
    assert!(!live.broken_off());
    assert!(!live.cold_store().held().contains(&7));
    assert!(live.cold_store().held().contains(&13));
    assert!(live.cold_store().held().contains(&15));
    drop(live.cold_store().release(13, 1));
    drop(live.cold_store().release(15, 1));
    assert!(!live.cold_store().held().contains(&13));
    assert!(!live.cold_store().held().contains(&15));
    assert!(live.on_hold());
    assert!(live.cold.wake.is_some());

    // Dropped receiver releases in-flight cold batch holds immediately.
    live.cold_store().hold(11, 1);
    let (tx, rx) = mpsc::channel();
    drop(rx);
    let ack = seen::Ack {
        key: flow_key(Partition::Auto(0), b"k".to_vec()),
        seen: seen::Seen {
            version: 1,
            removal: 100,
            from_pack: None,
            old: 0,
        },
        location: Location {
            file: 11,
            offset: 0,
            length: 10,
        },
    };
    let held = answer::HeldAnswer::new(Arc::clone(&live.cold.store), Answer::Cold(vec![ack]), 10);
    answer::deliver_answer(&tx, None, held);
    assert!(!live.cold_store().held().contains(&11));
    Ok(())
}

#[test]
fn buffered_held_answer_releases_cold_holds_when_receiver_drops_unread()
-> Result<(), Box<dyn std::error::Error>> {
    let live = shard()?;
    let make_ack = |file: u64| seen::Ack {
        key: flow_key(Partition::Auto(0), b"k".to_vec()),
        seen: seen::Seen {
            version: 1,
            removal: 100,
            from_pack: None,
            old: 0,
        },
        location: Location {
            file,
            offset: 0,
            length: 10,
        },
    };

    // Sending into a live channel whose receiver then drops unread releases holds.
    live.cold_store().hold(21, 1);
    let (tx, rx) = mpsc::channel();
    let held = answer::HeldAnswer::new(
        Arc::clone(&live.cold.store),
        Answer::Cold(vec![make_ack(21)]),
        10,
    );
    answer::deliver_answer(&tx, None, held);
    drop(tx);
    assert!(live.cold_store().held().contains(&21));
    drop(rx);
    assert!(!live.cold_store().held().contains(&21));

    // Taking a received HeldAnswer disarms its Drop so the shard retains the hold.
    live.cold_store().hold(22, 1);
    let (tx, rx) = mpsc::channel();
    let held = answer::HeldAnswer::new(
        Arc::clone(&live.cold.store),
        Answer::Cold(vec![make_ack(22)]),
        10,
    );
    assert!(tx.send(held).is_ok());
    let received = rx.try_recv()?;
    let taken = received.take();
    assert!(taken.is_some());
    assert!(live.cold_store().held().contains(&22));
    drop(live.cold_store().release(22, 1));
    assert!(!live.cold_store().held().contains(&22));
    Ok(())
}
