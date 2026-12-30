use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use wf_application::commands::flow::history::HistoryEvent;
use wf_application::commands::flow::meta::Attributes;
use wf_application::commands::flow::mutate::{Change, Mutation};
use wf_application::commands::flow::policy::{FlowPolicy, Installed, Mode, StatePolicy};
use wf_application::commands::flow::record::{FlowMeta, Include};
use wf_application::commands::flow::signal::Signal;
use wf_application::commands::flow::term::Term;
use wf_application::commands::queue::Partition;
use wf_domain::policy::RetryOverride;
use wf_domain::workflow::{Outcome, WorkflowRecord};
use wf_storage::cold::{ColdQueue, ColdStore};

use super::super::super::super::command::{Logged, RoundLog};
use super::super::super::signal::SignalDirectArgs;
use super::super::super::{Key, ShardState, flow_key};
use super::{CancelArgs, CreateArgs, DirectAttempt, FailArgs, RetryArgs, TransitionArgs};

static NEXT: AtomicU64 = AtomicU64::new(0);

const FLOW_TYPE: &[u8] = b"parallel_jobs";

fn parallel_policy() -> Result<Arc<Installed>, String> {
    let mut states = BTreeMap::new();
    states.insert(
        b"queued".to_vec(),
        StatePolicy {
            mode: Some(Mode::Parallel),
            ..StatePolicy::default()
        },
    );
    let policy = FlowPolicy {
        states,
        ..FlowPolicy::default()
    };
    Installed::new(FLOW_TYPE.to_vec(), 1, policy)
        .map(Arc::new)
        .map_err(|e| e.to_string())
}

fn seeded_shard(part: &Partition) -> Result<(ShardState, Arc<Installed>), String> {
    let dir = std::env::temp_dir().join(format!(
        "wf-direct-policy-parity-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    let store = ColdStore::open(&dir).map_err(|e| format!("{e:?}"))?;
    let queue = Arc::new(ColdQueue::spawn(&store).map_err(|e| format!("{e:?}"))?);
    let mut state = ShardState::new(60_000, (store, queue, (16 * 1024, Duration::ZERO)));
    state.go_live();
    let installed = parallel_policy()?;
    state.install_policy(Arc::clone(&installed));

    for id in [
        b"f_tr".as_slice(),
        b"f_fail",
        b"f_retry",
        b"f_cancel",
        b"f_sig",
    ] {
        state
            .apply_create_direct(
                CreateArgs {
                    now: 100,
                    partition: part.clone(),
                    id: id.to_vec(),
                    flow_type: FLOW_TYPE,
                    state: b"queued",
                    run_at: Some(100),
                    payload: Some(b"payload".to_vec()),
                    priority: 0,
                },
                None,
            )
            .map_err(|e| e.to_string())?;
    }
    for id in [b"f_tr".as_slice(), b"f_fail", b"f_retry"] {
        state
            .apply(&Logged::Claim {
                now: 200,
                partition: part.clone(),
                id: id.to_vec(),
                expected_state: b"queued".to_vec(),
                worker: b"w1".to_vec(),
                token: b"tok-1".to_vec(),
                lease_ms: 30_000,
                reclaim: false,
            })
            .map_err(|e| e.to_string())?;
    }
    Ok((state, installed))
}

fn plain_mutation(
    id: &[u8],
    part: &Partition,
    fence: u64,
    lease_token: Option<&[u8]>,
    change: Change,
) -> Mutation {
    Mutation {
        id: id.to_vec(),
        partition_key: Some(part.name().to_vec()),
        now_ms: None,
        fence,
        lease_token: lease_token.map(<[u8]>::to_vec),
        attributes_merge: Attributes::new(),
        attributes_delete: Vec::new(),
        state_meta: BTreeMap::new(),
        values: BTreeMap::new(),
        value_refs: BTreeMap::new(),
        drop_values: Vec::new(),
        override_values: Vec::new(),
        payload_ref: None,
        change,
        reader: None,
    }
}

fn run_direct_ops(shard: &mut ShardState, part: &Partition) -> Result<RoundLog, String> {
    let mut log = RoundLog::default();
    let tr = shard
        .apply_transition_direct(
            TransitionArgs {
                now: 500,
                partition: part,
                id: b"f_tr",
                from: b"running",
                to: b"step_2",
                fence: 1,
                token: Some(b"tok-1"),
                run_at: Some(750),
                replay: false,
            },
            Some(&mut log),
        )
        .map_err(|e| e.to_string())?;
    if tr != DirectAttempt::Applied(Outcome::Changed) {
        return Err(format!("transition did not take direct path: {tr:?}"));
    }

    let fail = shard
        .apply_fail_direct(
            FailArgs {
                now: 500,
                partition: part,
                id: b"f_fail",
                token: b"tok-1",
                fence: 1,
                error: Some(b"boom".to_vec()),
                replay: false,
            },
            Some(&mut log),
        )
        .map_err(|e| e.to_string())?;
    if fail != DirectAttempt::Applied(Outcome::Changed) {
        return Err(format!("fail did not take direct path: {fail:?}"));
    }

    let cancel = shard
        .apply_cancel_direct(
            CancelArgs {
                now: 500,
                partition: part,
                id: b"f_cancel",
                fence: 0,
                token: None,
                expected_state: Some(b"queued"),
                expected_version: Some(1),
                reason: Some(b"stop".to_vec()),
                replay: false,
            },
            Some(&mut log),
        )
        .map_err(|e| e.to_string())?;
    if cancel != DirectAttempt::Applied(Outcome::Changed) {
        return Err(format!("cancel did not take direct path: {cancel:?}"));
    }

    let retry = shard
        .apply_retry_direct(
            RetryArgs {
                now: 500,
                partition: part,
                id: b"f_retry",
                token: b"tok-1",
                fence: 1,
                explicit_run_at: Some(900),
                committed_run_at: None,
                error: Some(b"transient".to_vec()),
                replay: false,
            },
            Some(&mut log),
        )
        .map_err(|e| e.to_string())?;
    if retry != DirectAttempt::Applied(Outcome::Changed) {
        return Err(format!("retry did not take direct path: {retry:?}"));
    }

    let sig = shard
        .apply_signal_direct(
            SignalDirectArgs {
                now: 500,
                partition: part,
                id: b"f_sig",
                signal: b"approve",
                if_state: &[b"queued".to_vec()],
                transition_to: Some(b"approved"),
                run_at: Some(800),
                replay: false,
            },
            Some(&mut log),
        )
        .map_err(|e| e.to_string())?;
    if sig != DirectAttempt::Applied(Outcome::Changed) {
        return Err(format!("signal did not take direct path: {sig:?}"));
    }
    Ok(log)
}

fn run_decide_ops(shard: &mut ShardState, part: &Partition) -> Result<(), String> {
    let mutations = [
        plain_mutation(
            b"f_tr",
            part,
            1,
            Some(b"tok-1"),
            Change::Transition {
                from: b"running".to_vec(),
                to: b"step_2".to_vec(),
                run_at_ms: Some(750),
                priority: None,
                payload: None,
            },
        ),
        plain_mutation(
            b"f_fail",
            part,
            1,
            Some(b"tok-1"),
            Change::Fail {
                payload: None,
                error: Some(b"boom".to_vec()),
                ttl_ms: None,
            },
        ),
        plain_mutation(
            b"f_cancel",
            part,
            0,
            None,
            Change::Cancel {
                expected_version: Some(1),
                expect_state: Some(b"queued".to_vec()),
                reason: Some(b"stop".to_vec()),
                ttl_ms: None,
            },
        ),
        plain_mutation(
            b"f_retry",
            part,
            1,
            Some(b"tok-1"),
            Change::Retry {
                run_at_ms: Some(900),
                payload: None,
                error: Some(b"transient".to_vec()),
                policy: RetryOverride::default(),
            },
        ),
    ];
    for mutation in &mutations {
        shard
            .try_mutate(500, mutation, part.clone())
            .map_err(|e| e.to_string())?;
    }
    let signal = Signal {
        id: b"f_sig".to_vec(),
        partition_key: Some(part.name().to_vec()),
        signal: b"approve".to_vec(),
        if_state: vec![b"queued".to_vec()],
        transition_to: Some(b"approved".to_vec()),
        run_at_ms: Some(800),
        now_ms: None,
        idempotency_key: None,
        values: BTreeMap::new(),
        value_refs: BTreeMap::new(),
        drop_values: Vec::new(),
        override_values: Vec::new(),
        reader: None,
    };
    let (res, _) = shard.signal(500, &signal, part.clone());
    res.map_err(|e| e.to_string())?;
    Ok(())
}

type FlowSnapshot = (WorkflowRecord, u8, FlowMeta, Term, Vec<HistoryEvent>);

fn snapshot(shard: &ShardState, key: &Key) -> Result<FlowSnapshot, String> {
    let defaults = shard.defaults();
    let entry = shard
        .hot(key)
        .ok_or_else(|| format!("missing hot entry for {:?}", key.1))?;
    let mut meta = entry.meta.as_deref().cloned().unwrap_or(defaults);
    if matches!(
        entry.record.state(),
        b"completed" | b"failed" | b"cancelled"
    ) && meta.terminal_until.is_none()
    {
        meta.terminal_until = Some(
            entry
                .record
                .updated_at()
                .get()
                .saturating_add(meta.retention_ttl_ms),
        );
    }
    let view = shard
        .record_term(key, &Include::default())
        .ok_or_else(|| format!("missing view for {:?}", key.1))?;
    Ok((
        entry.record.clone(),
        entry.priority,
        meta,
        view,
        entry.history.events(),
    ))
}

#[test]
fn flagless_policy_direct_paths_match_decide_after_image_and_history() -> Result<(), String> {
    let part = Partition::Named(b"p1".to_vec());
    let (mut direct, installed) = seeded_shard(&part)?;
    let (mut decide, _) = seeded_shard(&part)?;
    let (mut replayed, _) = seeded_shard(&part)?;

    assert!(!installed.flags.blocks_direct_transition());
    assert!(!installed.flags.blocks_direct_terminal());
    assert!(!installed.flags.blocks_direct_retry());

    let log = run_direct_ops(&mut direct, &part)?;
    assert!(
        log.other.is_empty(),
        "all 5 ops should log compact delta WAL"
    );
    assert_eq!(log.raw_count, 5);
    run_decide_ops(&mut decide, &part)?;

    for raw in log.raw_slices() {
        replayed.apply_raw_record(raw).map_err(|e| e.to_string())?;
    }

    for id in [
        b"f_tr".as_slice(),
        b"f_fail",
        b"f_cancel",
        b"f_retry",
        b"f_sig",
    ] {
        let key = flow_key(part.clone(), id.to_vec());
        let direct_snap = snapshot(&direct, &key)?;
        let decide_snap = snapshot(&decide, &key)?;
        let replay_snap = snapshot(&replayed, &key)?;
        assert_eq!(
            direct_snap, decide_snap,
            "direct vs decide mismatch for {id:?}"
        );
        assert_eq!(
            replay_snap, decide_snap,
            "replay vs decide mismatch for {id:?}"
        );
    }
    Ok(())
}
