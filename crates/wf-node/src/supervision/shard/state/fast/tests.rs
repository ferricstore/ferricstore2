//! Which Flows of an independent batch take the compact way: those that have
//! the node's own limits, with a policy or without.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use wf_application::commands::flow::policy::{FlowPolicy, Installed, Mode, Retention, StatePolicy};
use wf_application::commands::queue::{ByteSpan, PackedCreateItem, Partition};
use wf_storage::cold::{ColdQueue, ColdStore};

use super::super::super::command::RoundLog;
use super::super::ShardState;

static NEXT: AtomicU64 = AtomicU64::new(0);

/// A shard where `none` has no policy, `mode` one that says how its Flows run,
/// and `kept` one that says how many events each keeps.
fn shard() -> Result<ShardState, String> {
    let dir = std::env::temp_dir().join(format!(
        "wf-fast-limits-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    let store = ColdStore::open(&dir).map_err(|e| format!("{e:?}"))?;
    let queue = Arc::new(ColdQueue::spawn(&store).map_err(|e| format!("{e:?}"))?);
    let mut state = ShardState::new(60_000, (store, queue, (16 * 1024, Duration::ZERO)));
    state.go_live();
    let parallel = StatePolicy {
        mode: Some(Mode::Parallel),
        ..StatePolicy::default()
    };
    let mode = FlowPolicy {
        states: [(b"queued".to_vec(), parallel)].into(),
        ..FlowPolicy::default()
    };
    let kept = FlowPolicy {
        retention: Some(Retention {
            history_max_events: Some(4),
            ..Retention::default()
        }),
        ..FlowPolicy::default()
    };
    for (name, policy) in [("mode", mode), ("kept", kept)] {
        let installed = Installed::new(name.into(), 1, policy).map_err(|e| e.to_string())?;
        state.install_policy(Arc::new(installed));
    }
    Ok(state)
}

/// The bytes that the log takes for one Flow of `flow_type`.
fn logged(state: &mut ShardState, flow_type: &str, id: &str) -> Result<usize, String> {
    let mut log = RoundLog::default();
    let item = PackedCreateItem {
        id: ByteSpan::new(0, u32::try_from(id.len()).map_err(|e| e.to_string())?),
        partition: None,
        payload: None,
    };
    let shape = (flow_type.as_bytes(), b"queued".as_slice(), None, 0);
    state
        .create_packed_into(
            1_000,
            id.as_bytes(),
            shape,
            &item,
            Partition::Auto(1),
            &mut log,
        )
        .map_err(|e| format!("{e:?}"))?;
    Ok(log.bytes())
}

#[test]
fn a_policy_without_limits_leaves_a_batch_its_compact_record() -> Result<(), String> {
    let mut state = shard()?;
    let compact = logged(&mut state, "none", "a")?;
    assert_eq!(logged(&mut state, "mode", "b")?, compact);
    assert!(logged(&mut state, "kept", "c")? > compact);
    Ok(())
}
