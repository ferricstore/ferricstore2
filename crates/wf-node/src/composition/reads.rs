//! Read-only commands (`FlowCommand::reads_only`) on this member's shards:
//! the leader's, or a follower's once it applied what the leader had
//! committed when the read arrived (ADR-018).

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
/// wakeups into `wakes` when participating in a pipelined batch.
pub(super) fn read(
    router: &Router,
    command: FlowCommand,
    reply: Reply<Term>,
    wakes: Option<&mut WakeMask>,
) {
    match command {
        FlowCommand::ValueMget(read) => flow::value_read(router, read, reply),
        FlowCommand::PolicyGet(get) => policy::get(router, get, reply),
        FlowCommand::Info(read) => info::read(router, *read, reply),
        FlowCommand::Governance(command) => governance::list(router, *command, reply),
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
        command => match wakes {
            Some(wakes) => flow::single_deferred(router, command, reply, wakes),
            None => flow::single(router, command, reply),
        },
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
/// bytes, coalescing consecutive same-shard reads under one `ShardInbox` lock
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
    let mut current_shard: Option<usize> = None;
    let mut pending: Vec<Request> = Vec::with_capacity(gets.len().min(32));
    for (get, reply) in gets {
        let partition = Partition::for_new_flow(&get.id, get.partition_key.as_deref());
        let index = router.route(&partition);
        if let Err(error) = router.admit([index], Class::Other) {
            reply(Err(error));
            continue;
        }
        if current_shard.is_some_and(|cur| cur != index)
            && let Some(cur) = current_shard.take()
        {
            let weight = pending.len();
            router.send_many_deferred(cur, &mut pending, weight, &mut wakes);
        }
        current_shard = Some(index);
        pending.push(Request::GetEncoded {
            id: get.id,
            include: get.include,
            partition,
            done: reply,
        });
    }
    if let Some(cur) = current_shard {
        let weight = pending.len();
        router.send_many_deferred(cur, &mut pending, weight, &mut wakes);
    }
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
