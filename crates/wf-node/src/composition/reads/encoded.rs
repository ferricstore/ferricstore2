//! Zero-`Term` encoded read dispatch (`FLOW.GET`, `FLOW.HISTORY`, and
//! `FLOW.QUERY`), bucketing same-shard reads under one `ShardInbox` lock per
//! burst and waking each touched shard once.

use wf_application::commands::flow::get::GetFlow;
use wf_application::commands::flow::history::HistoryQuery;
use wf_application::commands::flow::query::Query;
use wf_application::commands::flow::{EncodedGetReply, EncodedHistoryReply, EncodedQueryReply};
use wf_application::commands::queue::Partition;

use crate::supervision::shard::Request;

use super::super::admission::Class;
use super::super::router::{Router, WakeMask};
use super::ShardBuckets;

/// Answers `FLOW.GET` directly as FSNP typed-map wire bytes without
/// constructing an intermediate `Term::Map` (Wave 10C).
pub(in super::super) fn get_encoded(router: &Router, get: GetFlow, reply: EncodedGetReply) {
    let mut wakes = WakeMask::default();
    enqueue_get_encoded(router, get, reply, &mut wakes);
    router.flush_wakes(&mut wakes);
}

/// Answers a pipelined burst of `FLOW.GET`s directly as FSNP typed-map wire
/// bytes, bucketing all same-shard reads under one `ShardInbox` lock per shard
/// and waking each touched shard once across the burst.
pub(in super::super) fn get_encoded_batch(router: &Router, gets: Vec<(GetFlow, EncodedGetReply)>) {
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
                id: get.id.into_boxed_slice(),
                include: get.include,
                reader: get.reader,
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
            id: get.id.into_boxed_slice(),
            include: get.include,
            reader: get.reader,
            partition,
            done: reply,
        },
        wakes,
    );
}

/// Answers `FLOW.HISTORY` directly as FSNP typed-list wire bytes without
/// constructing intermediate `Term` trees (Wave 11F).
pub(in super::super) fn history_encoded(
    router: &Router,
    query: HistoryQuery,
    reply: EncodedHistoryReply,
) {
    let partition = Partition::for_new_flow(&query.id, query.partition_key.as_deref());
    let index = router.route(&partition);
    if let Err(error) = router.admit([index], Class::Other) {
        return reply(Err(error));
    }
    router.send(
        index,
        Request::HistoryEncoded {
            query: Box::new(query),
            partition,
            done: reply,
        },
    );
}

/// Answers a pipelined burst of `FLOW.HISTORY`s directly as wire bytes,
/// bucketing same-shard reads under one `ShardInbox` lock per shard and waking
/// each touched shard once across the burst.
pub(in super::super) fn history_encoded_batch(
    router: &Router,
    histories: Vec<(HistoryQuery, EncodedHistoryReply)>,
) {
    if histories.len() <= 1 {
        for (query, reply) in histories {
            history_encoded(router, query, reply);
        }
        return;
    }
    let mut wakes = WakeMask::default();
    let mut buckets = ShardBuckets::new(router.shards.len());
    for (query, reply) in histories {
        let partition = Partition::for_new_flow(&query.id, query.partition_key.as_deref());
        let index = router.route(&partition);
        if let Err(error) =
            router.admit_shard_with_pending(index, buckets.pending_weight(index), Class::Other)
        {
            reply(Err(error));
            continue;
        }
        buckets.push(
            index,
            Request::HistoryEncoded {
                query: Box::new(query),
                partition,
                done: reply,
            },
        );
    }
    buckets.flush(router, &mut wakes);
    router.flush_wakes(&mut wakes);
}

/// Answers `FLOW.QUERY` directly as compact `0xA0` or FSNP typed-map wire
/// bytes without constructing intermediate `Term`s (Wave 10F).
pub(in super::super) fn query_encoded(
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
pub(in super::super) fn query_encoded_batch(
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
