//! Read-only commands (`FlowCommand::reads_only`) on this member's shards:
//! the leader's, or a follower's once it applied what the leader had
//! committed when the read arrived (ADR-018).

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use wf_application::commands::flow::get::GetFlow;
use wf_application::commands::flow::query::{self, Query};
use wf_application::commands::flow::{EncodedGetReply, EncodedQueryReply, FlowCommand, Term};
use wf_application::commands::queue::{Partition, Reply};

use crate::supervision::shard::Request;

use super::admission::Class;
use super::router::{Router, WakeMask};
use super::{flow, governance, info, policy};

/// Answers a read-only command from this member's shards, deferring shard
/// wakeups into `wakes` (and batching single-shard reads into `buckets`) when
/// participating in a pipelined batch.
pub(super) fn read(
    router: &Router,
    command: FlowCommand,
    reply: Reply<Term>,
    wakes: Option<&mut WakeMask>,
    buckets: Option<&mut ShardBuckets>,
) {
    match command {
        FlowCommand::ValueMget(read) => {
            if let (Some(buckets), Some(wakes)) = (buckets, wakes) {
                buckets.flush(router, wakes);
            }
            flow::value_read(router, read, reply);
        }
        FlowCommand::PolicyGet(get) => {
            if let (Some(buckets), Some(wakes)) = (buckets, wakes) {
                buckets.flush(router, wakes);
            }
            policy::get(router, get, reply);
        }
        FlowCommand::Info(read) => {
            if let (Some(buckets), Some(wakes)) = (buckets, wakes) {
                buckets.flush(router, wakes);
            }
            info::read(router, *read, reply);
        }
        FlowCommand::Governance(command) => {
            if let (Some(buckets), Some(wakes)) = (buckets, wakes) {
                buckets.flush(router, wakes);
            }
            governance::list(router, *command, reply);
        }
        FlowCommand::QueryIndexes(request) => {
            let now_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |elapsed| {
                    u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
                });
            reply(query::indexes::reply(&request, router.shards.len(), now_ms));
        }
        FlowCommand::Query(query) if query.mode == query::fql::Mode::Explain => {
            reply(Ok(query::answer::planned(&query)));
        }
        // A point read, history or query, on the shard its Flow or
        // partition routes to.
        command => match (buckets, wakes) {
            (Some(buckets), _) => flow::single_bucketed(router, command, reply, buckets),
            (None, Some(wakes)) => flow::single_deferred(router, command, reply, wakes),
            (None, None) => flow::single(router, command, reply),
        },
    }
}

/// Runs a burst of consecutive clustered read-only commands behind a single
/// `when_readable` barrier, bucketing same-shard reads under one `ShardInbox`
/// lock and waking each touched shard once.
pub(super) fn read_batch(router: &Arc<Router>, batch: Vec<(FlowCommand, Reply<Term>)>) {
    let reading = Arc::clone(router);
    router.when_readable(Box::new(move |readable| match readable {
        Ok(()) => {
            let mut wakes = WakeMask::default();
            let mut buckets = ShardBuckets::new(reading.shards.len());
            for (command, reply) in batch {
                read(
                    &reading,
                    command,
                    reply,
                    Some(&mut wakes),
                    Some(&mut buckets),
                );
            }
            buckets.flush(&reading, &mut wakes);
            reading.flush_wakes(&mut wakes);
        }
        Err(error) => {
            for (_, reply) in batch {
                reply(Err(error.clone()));
            }
        }
    }));
}

/// Inline shard slots for zero-heap bucketing on `<= 16`-shard nodes.
const INLINE_BUCKETS: usize = 16;

enum ShardSlot {
    Empty,
    One { request: Request, weight: usize },
    Many { items: Vec<Request>, weight: usize },
}

impl ShardSlot {
    fn weight(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::One { weight, .. } | Self::Many { weight, .. } => *weight,
        }
    }

    fn push(&mut self, request: Request) {
        let add = request.weight();
        match std::mem::replace(self, Self::Empty) {
            Self::Empty => {
                *self = Self::One {
                    request,
                    weight: add,
                };
            }
            Self::One {
                request: first,
                weight,
            } => {
                let mut items = Vec::with_capacity(4);
                items.push(first);
                items.push(request);
                *self = Self::Many {
                    items,
                    weight: weight.saturating_add(add),
                };
            }
            Self::Many { mut items, weight } => {
                items.push(request);
                *self = Self::Many {
                    items,
                    weight: weight.saturating_add(add),
                };
            }
        }
    }
}

/// Groups single-shard requests by target shard so a pipelined burst locks
/// each touched `ShardInbox` at most once (while preserving strict per-shard
/// FIFO order) and avoids heap allocation for shards receiving a single item.
pub(super) struct ShardBuckets {
    inline: [ShardSlot; INLINE_BUCKETS],
    spill: Vec<ShardSlot>,
    len: usize,
    non_empty: bool,
}

impl ShardBuckets {
    pub(super) fn new(shards: usize) -> Self {
        let spill = if shards > INLINE_BUCKETS {
            (INLINE_BUCKETS..shards).map(|_| ShardSlot::Empty).collect()
        } else {
            Vec::new()
        };
        Self {
            inline: std::array::from_fn(|_| ShardSlot::Empty),
            spill,
            len: shards,
            non_empty: false,
        }
    }

    fn slot(&self, index: usize) -> Option<&ShardSlot> {
        if index >= self.len {
            return None;
        }
        if index < INLINE_BUCKETS {
            self.inline.get(index)
        } else {
            index
                .checked_sub(INLINE_BUCKETS)
                .and_then(|offset| self.spill.get(offset))
        }
    }

    fn slot_mut(&mut self, index: usize) -> Option<&mut ShardSlot> {
        if index >= self.len {
            return None;
        }
        if index < INLINE_BUCKETS {
            self.inline.get_mut(index)
        } else {
            index
                .checked_sub(INLINE_BUCKETS)
                .and_then(|offset| self.spill.get_mut(offset))
        }
    }

    pub(super) fn pending_weight(&self, index: usize) -> usize {
        self.slot(index).map_or(0, ShardSlot::weight)
    }

    pub(super) fn push(&mut self, index: usize, request: Request) {
        if let Some(slot) = self.slot_mut(index) {
            slot.push(request);
            self.non_empty = true;
        } else {
            request.fail(wf_application::commands::queue::ServiceError::Unavailable);
        }
    }

    pub(super) fn flush(&mut self, router: &Router, wakes: &mut WakeMask) {
        if !self.non_empty {
            return;
        }
        self.non_empty = false;
        let inline_len = self.len.min(INLINE_BUCKETS);
        for (index, slot) in self
            .inline
            .iter_mut()
            .take(inline_len)
            .chain(self.spill.iter_mut())
            .enumerate()
        {
            match std::mem::replace(slot, ShardSlot::Empty) {
                ShardSlot::Empty => {}
                ShardSlot::One { request, .. } => {
                    router.send_deferred(index, request, wakes);
                }
                ShardSlot::Many { mut items, weight } => {
                    router.send_many_deferred(index, &mut items, weight, wakes);
                }
            }
        }
    }
}

/// Answers `FLOW.GET` directly as FSNP typed-map wire bytes without
/// constructing an intermediate `Term::Map` (Wave 10C).
pub(super) fn get_encoded(router: &Router, get: GetFlow, reply: EncodedGetReply) {
    let mut wakes = WakeMask::default();
    enqueue_get_encoded(router, get, reply, &mut wakes);
    router.flush_wakes(&mut wakes);
}

/// Answers a pipelined burst of `FLOW.GET`s directly as FSNP typed-map wire
/// bytes, bucketing all same-shard reads under one `ShardInbox` lock per shard
/// and waking each touched shard once across the burst.
pub(super) fn get_encoded_batch(router: &Router, gets: Vec<(GetFlow, EncodedGetReply)>) {
    let mut wakes = WakeMask::default();
    if gets.len() <= 1 {
        for (get, reply) in gets {
            enqueue_get_encoded(router, get, reply, &mut wakes);
        }
        router.flush_wakes(&mut wakes);
        return;
    }
    let mut buckets = ShardBuckets::new(router.shards.len());
    for (get, reply) in gets {
        let partition = Partition::for_new_flow(&get.id, get.partition_key.as_deref());
        let index = router.route(&partition);
        if let Err(error) =
            router.admit_shard_with_pending(index, buckets.pending_weight(index), Class::Other)
        {
            reply(Err(error));
            continue;
        }
        buckets.push(
            index,
            Request::GetEncoded {
                id: get.id,
                include: get.include,
                partition,
                done: reply,
            },
        );
    }
    buckets.flush(router, &mut wakes);
    router.flush_wakes(&mut wakes);
}

fn enqueue_get_encoded(
    router: &Router,
    get: GetFlow,
    reply: EncodedGetReply,
    wakes: &mut WakeMask,
) {
    let partition = Partition::for_new_flow(&get.id, get.partition_key.as_deref());
    let index = router.route(&partition);
    if let Err(error) = router.admit([index], Class::Other) {
        return reply(Err(error));
    }
    router.send_deferred(
        index,
        Request::GetEncoded {
            id: get.id,
            include: get.include,
            partition,
            done: reply,
        },
        wakes,
    );
}

/// Answers `FLOW.QUERY` directly as compact `0xA0` or FSNP typed-map wire
/// bytes without constructing intermediate `Term`s (Wave 10F).
pub(super) fn query_encoded(
    router: &Router,
    query: Box<Query>,
    compact: bool,
    reply: EncodedQueryReply,
) {
    let partition =
        Partition::for_new_flow(query.run_id().unwrap_or_default(), query.partition_key());
    let index = router.route(&partition);
    if let Err(error) = router.admit([index], Class::Other) {
        return reply(Err(error));
    }
    router.send(
        index,
        Request::QueryEncoded {
            query,
            partition,
            compact,
            done: reply,
        },
    );
}

/// Answers a pipelined burst of `FLOW.QUERY`s directly as wire bytes,
/// bucketing same-shard queries under one `ShardInbox` lock per shard and
/// waking each touched shard once across the burst.
pub(super) fn query_encoded_batch(
    router: &Router,
    queries: Vec<(Box<Query>, bool, EncodedQueryReply)>,
) {
    if queries.len() <= 1 {
        for (query, compact, reply) in queries {
            query_encoded(router, query, compact, reply);
        }
        return;
    }
    let mut wakes = WakeMask::default();
    let mut buckets = ShardBuckets::new(router.shards.len());
    for (query, compact, reply) in queries {
        let partition =
            Partition::for_new_flow(query.run_id().unwrap_or_default(), query.partition_key());
        let index = router.route(&partition);
        if let Err(error) =
            router.admit_shard_with_pending(index, buckets.pending_weight(index), Class::Other)
        {
            reply(Err(error));
            continue;
        }
        buckets.push(
            index,
            Request::QueryEncoded {
                query,
                partition,
                compact,
                done: reply,
            },
        );
    }
    buckets.flush(router, &mut wakes);
    router.flush_wakes(&mut wakes);
}
