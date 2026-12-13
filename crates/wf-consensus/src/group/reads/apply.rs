//! Non-blocking apply waiter for clustered reads (ADR-018): decouples waiting
//! for `last_applied >= read_index` from requesting the next `ReadIndex`, so
//! slow local replay on a follower or leader never head-of-line blocks new
//! read rounds, and batches are released in index order with independent
//! deadlines.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use openraft::RaftMetrics;
use openraft::type_config::alias::WatchReceiverOf;
use openraft::type_config::async_runtime::watch::WatchReceiver;
use tokio::sync::mpsc;
use tokio::time::{Instant as TokioInstant, Sleep};

use super::super::Config;
use super::Current;

/// Maximum pending batches drained per poll turn so completion and timeout
/// processing cannot be starved under continuous read load.
const MAX_APPLY_DRAIN: usize = 256;

/// One read batch waiting for this member to apply through `index` before
/// `deadline`.
pub(super) struct PendingApply {
    pub(super) index: u64,
    pub(super) deadline: TokioInstant,
    pub(super) batch: Vec<Current>,
}

/// Boxed future yielding the next observed applied index and the source.
pub(super) type WaitFut<S> = Pin<Box<dyn Future<Output = Option<(u64, S)>> + Send>>;

/// Source of monotonically advancing applied log indices.
pub(super) trait AppliedSource: Sized + Send + 'static {
    fn current(&self) -> u64;
    fn wait_change(self) -> WaitFut<Self>;
}

/// Wraps `OpenRaft`'s metrics watch channel as an [`AppliedSource`].
pub(super) struct RaftApplied(pub(super) WatchReceiverOf<Config, RaftMetrics<Config>>);

impl AppliedSource for RaftApplied {
    fn current(&self) -> u64 {
        self.0
            .borrow_watched()
            .last_applied
            .map_or(0, |log_id| log_id.index)
    }

    fn wait_change(mut self) -> WaitFut<Self> {
        Box::pin(async move {
            self.0.changed().await.ok()?;
            let applied = self.current();
            Some((applied, self))
        })
    }
}

enum SourceState<S> {
    Idle(S),
    Waiting(WaitFut<S>),
    Closed,
}

struct ApplyDriver<S> {
    incoming: mpsc::UnboundedReceiver<PendingApply>,
    source: SourceState<S>,
    applied: u64,
    next_seq: u64,
    by_index: BTreeMap<(u64, u64), (TokioInstant, Vec<Current>)>,
    by_deadline: BTreeMap<(TokioInstant, u64), u64>,
    sleep: Option<Pin<Box<Sleep>>>,
}

impl<S: AppliedSource> ApplyDriver<S> {
    fn new(source: S, incoming: mpsc::UnboundedReceiver<PendingApply>) -> Self {
        let applied = source.current();
        Self {
            incoming,
            source: SourceState::Idle(source),
            applied,
            next_seq: 1,
            by_index: BTreeMap::new(),
            by_deadline: BTreeMap::new(),
            sleep: None,
        }
    }

    fn insert(&mut self, item: PendingApply) {
        if item.index <= self.applied {
            release(item.batch, true);
            return;
        }
        let seq = self.next_seq;
        self.next_seq = seq.saturating_add(1);
        self.by_index
            .insert((item.index, seq), (item.deadline, item.batch));
        self.by_deadline.insert((item.deadline, seq), item.index);
    }

    fn release_applied(&mut self) {
        while let Some((&(index, seq), _)) = self.by_index.first_key_value() {
            if index > self.applied {
                break;
            }
            if let Some((deadline, batch)) = self.by_index.remove(&(index, seq)) {
                self.by_deadline.remove(&(deadline, seq));
                release(batch, true);
            }
        }
    }

    fn expire_overdue(&mut self, now: TokioInstant) {
        while let Some((&(deadline, seq), _)) = self.by_deadline.first_key_value() {
            if deadline > now {
                break;
            }
            if let Some(index) = self.by_deadline.remove(&(deadline, seq))
                && let Some((_, batch)) = self.by_index.remove(&(index, seq))
            {
                release(batch, false);
            }
        }
    }

    fn fail_all(&mut self) {
        self.by_deadline.clear();
        for (_, (_, batch)) in std::mem::take(&mut self.by_index) {
            release(batch, false);
        }
    }

    fn poll_incoming(&mut self, cx: &mut Context<'_>) -> Poll<bool> {
        match self.incoming.poll_recv(cx) {
            Poll::Ready(Some(first)) => {
                self.insert(first);
                for _ in 1..MAX_APPLY_DRAIN {
                    match self.incoming.try_recv() {
                        Ok(more) => self.insert(more),
                        Err(_) => break,
                    }
                }
                Poll::Ready(true)
            }
            Poll::Ready(None) => Poll::Ready(false),
            Poll::Pending => Poll::Pending,
        }
    }

    fn poll_source(&mut self, cx: &mut Context<'_>) -> Poll<bool> {
        if self.by_index.is_empty() {
            return Poll::Pending;
        }
        if matches!(self.source, SourceState::Idle(_))
            && let SourceState::Idle(source) =
                std::mem::replace(&mut self.source, SourceState::Closed)
        {
            let current = source.current();
            if current > self.applied {
                self.applied = current;
                self.release_applied();
            }
            if self.by_index.is_empty() {
                self.source = SourceState::Idle(source);
                return Poll::Ready(true);
            }
            self.source = SourceState::Waiting(source.wait_change());
        }
        let SourceState::Waiting(fut) = &mut self.source else {
            return Poll::Ready(false);
        };
        match fut.as_mut().poll(cx) {
            Poll::Ready(Some((next_applied, source))) => {
                self.applied = self.applied.max(next_applied);
                self.release_applied();
                self.source = SourceState::Idle(source);
                Poll::Ready(true)
            }
            Poll::Ready(None) => {
                self.source = SourceState::Closed;
                Poll::Ready(false)
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn poll_deadlines(&mut self, cx: &mut Context<'_>) -> bool {
        let Some((&(earliest, _), _)) = self.by_deadline.first_key_value() else {
            return false;
        };
        let now = TokioInstant::now();
        if earliest <= now {
            self.expire_overdue(now);
            return true;
        }
        if let Some(sleep) = self.sleep.as_mut() {
            if sleep.deadline() != earliest || sleep.is_elapsed() {
                sleep.as_mut().reset(earliest);
            }
        } else {
            self.sleep = Some(Box::pin(tokio::time::sleep_until(earliest)));
        }
        if self
            .sleep
            .as_mut()
            .is_some_and(|sleep| sleep.as_mut().poll(cx).is_ready())
        {
            self.expire_overdue(TokioInstant::now());
            return true;
        }
        false
    }

    fn poll_step(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        loop {
            let mut progressed = false;
            match self.poll_incoming(cx) {
                Poll::Ready(true) => progressed = true,
                Poll::Ready(false) => {
                    self.fail_all();
                    return Poll::Ready(());
                }
                Poll::Pending => {}
            }
            match self.poll_source(cx) {
                Poll::Ready(true) => progressed = true,
                Poll::Ready(false) => {
                    self.fail_all();
                    return Poll::Ready(());
                }
                Poll::Pending => {}
            }
            if self.poll_deadlines(cx) {
                progressed = true;
            }
            if !progressed {
                return Poll::Pending;
            }
        }
    }
}

pub(super) fn release(batch: Vec<Current>, ok: bool) {
    for done in batch {
        done(ok);
    }
}

/// Runs the non-blocking apply waiter until `incoming` or `source` closes.
pub(super) async fn run<S: AppliedSource>(
    source: S,
    incoming: mpsc::UnboundedReceiver<PendingApply>,
) {
    let mut driver = ApplyDriver::new(source, incoming);
    std::future::poll_fn(|cx| driver.poll_step(cx)).await;
}
