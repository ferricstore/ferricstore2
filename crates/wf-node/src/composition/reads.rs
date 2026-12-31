//! Read-only commands (`FlowCommand::reads_only`) on this member's shards:
//! the leader's, or a follower's once it applied what the leader had
//! committed when the read arrived (ADR-018).

mod encoded;

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use wf_application::commands::flow::archive::Command;
use wf_application::commands::flow::query;
use wf_application::commands::flow::{FlowCommand, Term};
use wf_application::commands::queue::Reply;

use crate::supervision::shard::Request;

pub(super) use encoded::{
    get_encoded, get_encoded_batch, history_encoded, history_encoded_batch, query_encoded,
    query_encoded_batch,
};

use super::router::{Router, WakeMask};
use super::{archive, flow, governance, info, policy};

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
        FlowCommand::Archive(Command::Get(get)) => {
            if let (Some(buckets), Some(wakes)) = (buckets, wakes) {
                buckets.flush(router, wakes);
            }
            archive::get(router, *get, reply);
        }
        FlowCommand::Archive(Command::List(list)) => {
            if let (Some(buckets), Some(wakes)) = (buckets, wakes) {
                buckets.flush(router, wakes);
            }
            archive::list(router, *list, reply);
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
