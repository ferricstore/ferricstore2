//! Async empty-check phase for governed claims (`governed_claim_definitely_empty?/4`):
//! fans out `Request::Peek` across holder shards when credit spend is refused,
//! short-circuiting as soon as any shard reports claimable Flows.

use std::sync::{Arc, Mutex, PoisonError};

use wf_application::commands::queue::{ClaimFlows, Partition, ServiceError};

use crate::supervision::shard::Request;

use super::super::router::{Router, WakeMask};

/// Result of checking whether any holder shard has claimable Flows right now.
pub(super) enum EmptyOutcome {
    /// Every holder shard reported zero claimable Flows right now, with the
    /// earliest remaining time until a future-scheduled Flow or expiring lease
    /// becomes claimable.
    Empty { wait_ms: Option<u64> },
    /// At least one holder shard reported claimable Flows right now.
    NonEmpty(ServiceError),
}

pub(super) type OnChecked = Box<dyn FnOnce(EmptyOutcome) + Send>;

struct PeekGather {
    remaining: usize,
    wait_ms: Option<u64>,
    error: Option<ServiceError>,
    done: Option<OnChecked>,
}

impl PeekGather {
    fn new(
        remaining: usize,
        initial_wait_ms: Option<u64>,
        error: ServiceError,
        done: OnChecked,
    ) -> Arc<Mutex<Self>> {
        Arc::new(Mutex::new(Self {
            remaining,
            wait_ms: initial_wait_ms,
            error: Some(error),
            done: Some(done),
        }))
    }

    fn arrive(
        &mut self,
        available: usize,
        wait_ms: Option<u64>,
    ) -> Option<(OnChecked, EmptyOutcome)> {
        if available > 0 {
            let done = self.done.take()?;
            let error = self.error.take().unwrap_or(ServiceError::Unavailable);
            return Some((done, EmptyOutcome::NonEmpty(error)));
        }
        self.wait_ms = match (self.wait_ms, wait_ms) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        self.remaining = self.remaining.saturating_sub(1);
        if self.remaining > 0 {
            return None;
        }
        let done = self.done.take()?;
        Some((
            done,
            EmptyOutcome::Empty {
                wait_ms: self.wait_ms,
            },
        ))
    }
}

/// Checks asynchronously whether any holder shard could claim a Flow now:
/// probes the heaviest holder shard first so non-empty queues short-circuit in
/// one shard message, then fans out across the remaining holder shards and
/// short-circuits on the first shard with `available > 0`.
pub(super) fn check(
    router: &Arc<Router>,
    request: &ClaimFlows,
    error: ServiceError,
    done: OnChecked,
) {
    let partitions: Option<Arc<[Partition]>> = request
        .partitions
        .as_ref()
        .map(|names| names.iter().map(|name| Partition::parse(name)).collect());
    let mut holders = router.holders(request, partitions.as_deref());
    if holders.is_empty() {
        return done(EmptyOutcome::Empty { wait_ms: None });
    }
    let best = holders
        .iter()
        .enumerate()
        .max_by_key(|(_, (_, weight))| *weight)
        .map_or(0, |(position, _)| position);
    let (primary, _) = holders.swap_remove(best);
    let limit = request.limit;
    let shared_request = Arc::new(request.clone());
    if holders.is_empty() {
        router.send(
            primary,
            Request::Peek {
                request: shared_request,
                limit,
                partitions,
                done: Box::new(move |peeked| {
                    if peeked.available == 0 {
                        done(EmptyOutcome::Empty {
                            wait_ms: peeked.wait_ms,
                        });
                    } else {
                        done(EmptyOutcome::NonEmpty(error));
                    }
                }),
            },
        );
        return;
    }
    let rest: Vec<usize> = holders.into_iter().map(|(index, _)| index).collect();
    let weak_router = Arc::downgrade(router);
    let rest_request = Arc::clone(&shared_request);
    let rest_partitions = partitions.clone();
    router.send(
        primary,
        Request::Peek {
            request: shared_request,
            limit,
            partitions,
            done: Box::new(move |peeked| {
                if peeked.available > 0 {
                    return done(EmptyOutcome::NonEmpty(error));
                }
                let Some(router) = weak_router.upgrade() else {
                    return done(EmptyOutcome::Empty {
                        wait_ms: peeked.wait_ms,
                    });
                };
                fanout_rest(
                    &router,
                    &rest,
                    (&rest_request, limit, &rest_partitions),
                    (peeked.wait_ms, error, done),
                );
            }),
        },
    );
}

fn fanout_rest(
    router: &Router,
    rest: &[usize],
    (request, limit, partitions): (&Arc<ClaimFlows>, usize, &Option<Arc<[Partition]>>),
    (initial_wait, error, done): (Option<u64>, ServiceError, OnChecked),
) {
    let gather = PeekGather::new(rest.len(), initial_wait, error, done);
    let mut wakes = WakeMask::default();
    for &index in rest {
        let gather = Arc::clone(&gather);
        router.send_deferred(
            index,
            Request::Peek {
                request: Arc::clone(request),
                limit,
                partitions: partitions.clone(),
                done: Box::new(move |peeked| arrive(&gather, peeked.available, peeked.wait_ms)),
            },
            &mut wakes,
        );
    }
    router.flush_wakes(&mut wakes);
}

fn arrive(gather: &Mutex<PeekGather>, available: usize, wait_ms: Option<u64>) {
    let finished = gather
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .arrive(available, wait_ms);
    if let Some((done, outcome)) = finished {
        done(outcome);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;

    use wf_application::commands::queue::ServiceError;

    use super::{EmptyOutcome, PeekGather, arrive};

    #[test]
    fn short_circuits_immediately_on_first_non_empty_shard() {
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&calls);
        let (tx, rx) = mpsc::channel();
        let gather = PeekGather::new(
            16,
            None,
            ServiceError::Busy,
            Box::new(move |outcome| {
                seen.fetch_add(1, Ordering::SeqCst);
                let _sent = tx.send(matches!(
                    outcome,
                    EmptyOutcome::NonEmpty(ServiceError::Busy)
                ));
            }),
        );

        // First shard reports work available while 15 shards have not replied.
        arrive(&gather, 2, None);
        assert_eq!(rx.try_recv(), Ok(true));
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // Remaining 15 shard replies (empty or non-empty) are cheap no-ops.
        for index in 1..16_usize {
            arrive(&gather, index % 2, Some(50));
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn waits_for_all_empty_shards_and_keeps_minimum_wait_ms() {
        let (tx, rx) = mpsc::channel();
        let gather = PeekGather::new(
            3,
            Some(500),
            ServiceError::Busy,
            Box::new(move |outcome| {
                let wait = match outcome {
                    EmptyOutcome::Empty { wait_ms } => Some(wait_ms),
                    EmptyOutcome::NonEmpty(_) => None,
                };
                let _sent = tx.send(wait);
            }),
        );

        arrive(&gather, 0, Some(250));
        assert!(rx.try_recv().is_err());
        arrive(&gather, 0, None);
        assert!(rx.try_recv().is_err());
        arrive(&gather, 0, Some(40));
        assert_eq!(rx.try_recv(), Ok(Some(Some(40))));
    }
}
