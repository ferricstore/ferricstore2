//! Strictly-ADR-018 two-batch (double-buffered) leader `ReadIndex` coalescer.
//!
//! Reads arriving while a quorum `ReadIndex` round is already in flight NEVER
//! piggyback on that in-flight round: they wait in the sealed `next` batch and
//! share the single `ReadPolicy::ReadIndex` quorum round started strictly after
//! they arrived. That preserves linearizability across concurrent writes while
//! collapsing concurrent leader and follower reads into at most one in-flight
//! quorum heartbeat round at a time.

use std::sync::{Arc, Mutex, PoisonError};

use futures_util::future::BoxFuture;
use openraft::Raft;
use openraft::storage::RaftStateMachine;
use tokio::sync::watch;

use super::super::Config;

/// Result of one leader `ReadPolicy::ReadIndex` quorum confirmation.
pub(in super::super) type RoundOutcome = Result<u64, String>;

type RoundTx = watch::Sender<Option<RoundOutcome>>;
pub(super) type RoundRx = watch::Receiver<Option<RoundOutcome>>;
type Runner = Arc<dyn Fn() -> BoxFuture<'static, RoundOutcome> + Send + Sync>;

struct CoalescerState {
    in_flight: bool,
    next_round_id: u64,
    /// Not-yet-started batch that will run in the next quorum round.
    next: Option<(u64, RoundTx)>,
}

struct Inner {
    state: Mutex<CoalescerState>,
    run_once: Runner,
}

/// Shared leader `ReadIndex` coalescer used by both the leader's local reader
/// and its peer server handling followers' `Request::ReadIndex` RPCs.
#[derive(Clone)]
pub(in super::super) struct ReadIndexCoalescer {
    inner: Arc<Inner>,
}

impl ReadIndexCoalescer {
    /// Builds a coalescer backed by `raft.get_local_read_linearizer` using the
    /// ADR-018 quorum read option (`ReadPolicy::ReadIndex`).
    pub(in super::super) fn for_raft<SM>(raft: Raft<Config, SM>) -> Self
    where
        SM: RaftStateMachine<Config>,
    {
        let run_once: Runner = Arc::new(move || {
            let raft = raft.clone();
            Box::pin(async move {
                raft.get_local_read_linearizer(super::read_option())
                    .await
                    .map(|linearizer| linearizer.read_log_id().index())
                    .map_err(|error| error.to_string())
            })
        });
        Self::from_runner(run_once)
    }

    #[cfg(test)]
    pub(super) fn with_runner(run_once: Runner) -> Self {
        Self::from_runner(run_once)
    }

    fn from_runner(run_once: Runner) -> Self {
        Self {
            inner: Arc::new(Inner {
                state: Mutex::new(CoalescerState {
                    in_flight: false,
                    next_round_id: 1,
                    next: None,
                }),
                run_once,
            }),
        }
    }

    /// Registers a caller for a `ReadIndex` round that is guaranteed to start
    /// strictly after this call returns. Returns `(round_id, rx)` so callers
    /// on the same unstarted round can merge without duplicating wakeups.
    pub(super) fn join(&self) -> (u64, RoundRx) {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if !state.in_flight {
            state.in_flight = true;
            let id = alloc_id(&mut state.next_round_id);
            let (tx, rx) = watch::channel(None);
            drop(state);
            drop(tokio::spawn(drive(Arc::clone(&self.inner), tx)));
            return (id, rx);
        }
        if let Some((id, ref tx)) = state.next
            && !tx.is_closed()
        {
            return (id, tx.subscribe());
        }
        let id = alloc_id(&mut state.next_round_id);
        let (tx, rx) = watch::channel(None);
        state.next = Some((id, tx));
        (id, rx)
    }

    /// Waits for a quorum-confirmed `ReadIndex` started strictly after this
    /// call arrived.
    pub(in super::super) async fn read_index(&self) -> RoundOutcome {
        let (_, mut rx) = self.join();
        match rx.wait_for(Option::is_some).await {
            Ok(outcome) => outcome
                .as_ref()
                .cloned()
                .unwrap_or_else(|| Err("read index closed".to_owned())),
            Err(_) => Err("read index stopped".to_owned()),
        }
    }
}

const fn alloc_id(counter: &mut u64) -> u64 {
    let id = *counter;
    *counter = counter.saturating_add(1);
    id
}

async fn drive(inner: Arc<Inner>, mut current_tx: RoundTx) {
    loop {
        let outcome = (inner.run_once)().await;
        let _sent = current_tx.send(Some(outcome));
        let next_tx = take_next_live(&inner.state);
        let Some(tx) = next_tx else {
            return;
        };
        current_tx = tx;
    }
}

fn take_next_live(mutex: &Mutex<CoalescerState>) -> Option<RoundTx> {
    let mut state = mutex.lock().unwrap_or_else(PoisonError::into_inner);
    loop {
        match state.next.take() {
            Some((_, tx)) if tx.is_closed() => {}
            Some((_, tx)) => return Some(tx),
            None => {
                state.in_flight = false;
                return None;
            }
        }
    }
}
