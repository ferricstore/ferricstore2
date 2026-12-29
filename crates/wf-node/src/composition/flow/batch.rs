//! Wakeup-coalesced multi-shard Flow batch dispatchers (`FLOW.CREATE_MANY`,
//! `FLOW.COMPLETE_MANY`/mutation batches, `FLOW.RUN_STEPS_MANY`, and
//! `FLOW.VALUE.MGET`), each with a zero-gather single-shard fast path.

use std::collections::HashSet;
use std::sync::Arc;

use wf_application::commands::flow::Term;
use wf_application::commands::flow::create_many::{self, CreateMany};
use wf_application::commands::flow::many::{self, ManyMutation};
use wf_application::commands::flow::start::RunSteps;
use wf_application::commands::flow::value::{self, ValueMget};
use wf_application::commands::queue::{
    Partition, Reply, ServiceError, shard_for_slot, slot_for_tag,
};

use crate::supervision::shard::Request;
use crate::supervision::shard::state::{BatchItems, CreateItems, Unit};

use super::super::admission::{Class, occupied};
use super::super::gather::ItemGather;
use super::super::router::{Router, WakeMask};

fn into_outcomes(
    items: Vec<(usize, Result<Term, ServiceError>)>,
) -> Vec<Result<Term, ServiceError>> {
    items.into_iter().map(|(_, outcome)| outcome).collect()
}

fn values_in_order(items: Vec<(usize, Term)>) -> Term {
    Term::List(items.into_iter().map(|(_, term)| term).collect())
}

fn run_steps_reply(outcomes: Vec<Result<Term, ServiceError>>) -> Term {
    if outcomes.iter().all(Result::is_ok) {
        return Term::text("OK");
    }
    Term::List(
        outcomes
            .into_iter()
            .map(|outcome| match outcome {
                Ok(_) => Term::text("ok"),
                Err(error) => Term::List(vec![
                    Term::text("error"),
                    Term::Bin(error.to_string().into_bytes()),
                ]),
            })
            .collect(),
    )
}

/// `FLOW.CREATE_MANY` (audit gaps G2 and G27): items grouped by shard and
/// decided in units, coalescing shard wakeups into `wakes`.
pub(super) fn batch_create(
    router: &Router,
    mut batch: CreateMany,
    reply: Reply<Term>,
    wakes: &mut WakeMask,
) {
    let total = batch.items.len();
    let mut per_shard: Vec<CreateItems> = (0..router.shards.len()).map(|_| Vec::new()).collect();
    for (position, create) in std::mem::take(&mut batch.items).into_iter().enumerate() {
        let partition = Partition::for_new_flow(&create.id, create.partition_key.as_deref());
        if let Some(items) = per_shard.get_mut(router.route(&partition)) {
            items.push((position, create, partition));
        }
    }
    if let Err(error) = router.admit(occupied(&per_shard), Class::New) {
        return reply(Err(error));
    }
    let parts = per_shard.iter().filter(|items| !items.is_empty()).count();
    let unit = Unit::of(batch.independent, batch.atomic());
    if parts == 1 {
        let single = per_shard
            .into_iter()
            .enumerate()
            .find(|(_, items)| !items.is_empty());
        if let Some((index, items)) = single {
            router.send_deferred(
                index,
                Request::CreateBatch {
                    items,
                    unit,
                    done: Box::new(move |result| {
                        reply(
                            result
                                .and_then(|items| create_many::reply(&batch, into_outcomes(items))),
                        );
                    }),
                },
                wakes,
            );
        }
        return;
    }
    let gather = Arc::new(ItemGather::new(
        total,
        parts,
        Box::new(
            move |outcomes: Result<Vec<Result<Term, ServiceError>>, ServiceError>| {
                reply(outcomes.and_then(|outcomes| create_many::reply(&batch, outcomes)));
            },
        ),
    ));
    for (index, items) in per_shard
        .into_iter()
        .enumerate()
        .filter(|(_, items)| !items.is_empty())
    {
        let part = Arc::clone(&gather);
        router.send_deferred(
            index,
            Request::CreateBatch {
                items,
                unit,
                done: Box::new(move |result| part.part(result)),
            },
            wakes,
        );
    }
}

/// Typed mutation batches (`TRANSITION_MANY`, `RETRY_MANY`, `FAIL_MANY`,
/// `CANCEL_MANY`, `COMPLETE_MANY`), coalescing shard wakeups into `wakes`.
pub(super) fn batch_mutation(
    router: &Router,
    mut batch: ManyMutation,
    reply: Reply<Term>,
    wakes: &mut WakeMask,
) {
    let total = batch.items.len();
    let class = Class::of_batch(&batch);
    let mut per_shard: Vec<BatchItems> = (0..router.shards.len()).map(|_| Vec::new()).collect();
    for (position, mutation) in std::mem::take(&mut batch.items).into_iter().enumerate() {
        let partition = Partition::for_new_flow(&mutation.id, mutation.partition_key.as_deref());
        if let Some(items) = per_shard.get_mut(router.route(&partition)) {
            items.push((position, mutation, partition));
        }
    }
    if let Err(error) = router.admit(occupied(&per_shard), class) {
        return reply(Err(error));
    }
    let parts = per_shard.iter().filter(|items| !items.is_empty()).count();
    let unit = Unit::of(batch.independent, batch.atomic());
    if unit == Unit::Batch && parts > 1 {
        return reply(Err(ServiceError::rejected(
            "ERR flow batch crosses shards".to_owned(),
        )));
    }
    if parts == 1 {
        let single = per_shard
            .into_iter()
            .enumerate()
            .find(|(_, items)| !items.is_empty());
        if let Some((index, items)) = single {
            router.send_deferred(
                index,
                Request::FlowBatch {
                    items,
                    unit,
                    done: Box::new(move |result| {
                        reply(result.and_then(|items| many::reply(&batch, into_outcomes(items))));
                    }),
                },
                wakes,
            );
        }
        return;
    }
    let gather = Arc::new(ItemGather::new(
        total,
        parts,
        Box::new(
            move |outcomes: Result<Vec<Result<Term, ServiceError>>, ServiceError>| {
                reply(outcomes.and_then(|outcomes| many::reply(&batch, outcomes)));
            },
        ),
    ));
    for (index, items) in per_shard
        .into_iter()
        .enumerate()
        .filter(|(_, items)| !items.is_empty())
    {
        let part = Arc::clone(&gather);
        router.send_deferred(
            index,
            Request::FlowBatch {
                items,
                unit,
                done: Box::new(move |result| part.part(result)),
            },
            wakes,
        );
    }
}

/// Reads values by reference: each reference goes to the shard its hash tag
/// routes to; one that is not a value reference reads as nil.
pub(in super::super) fn value_read(router: &Router, read: ValueMget, reply: Reply<Term>) {
    let total = read.refs.len();
    let mut per_shard: Vec<Vec<(usize, Vec<u8>)>> =
        (0..router.shards.len()).map(|_| Vec::new()).collect();
    let mut misses = Vec::new();
    for (position, reference) in read.refs.into_iter().enumerate() {
        let shard = value::parse_ref_tag(&reference)
            .and_then(|tag| shard_for_slot(slot_for_tag(tag), router.shard_count))
            .map(usize::from);
        match shard.and_then(|index| per_shard.get_mut(index)) {
            Some(items) => items.push((position, reference)),
            None => misses.push((position, Term::Nil)),
        }
    }
    if let Err(error) = router.admit(occupied(&per_shard), Class::Other) {
        return reply(Err(error));
    }
    let parts = per_shard.iter().filter(|items| !items.is_empty()).count();
    if parts == 0 {
        return reply(Ok(Term::List(vec![Term::Nil; total])));
    }
    if parts == 1 && misses.is_empty() {
        let single = per_shard
            .into_iter()
            .enumerate()
            .find(|(_, refs)| !refs.is_empty());
        if let Some((index, refs)) = single {
            router.send(
                index,
                Request::ValueRead {
                    refs,
                    reader: read.reader,
                    max_bytes: read.max_bytes,
                    done: Box::new(move |result| reply(result.map(values_in_order))),
                },
            );
        }
        return;
    }
    let gather = Arc::new(ItemGather::new(
        total,
        parts.saturating_add(1),
        Box::new(move |values: Result<Vec<Term>, ServiceError>| reply(values.map(Term::List))),
    ));
    gather.part(Ok(misses));
    let mut wakes = WakeMask::default();
    for (index, refs) in per_shard
        .into_iter()
        .enumerate()
        .filter(|(_, refs)| !refs.is_empty())
    {
        let part = Arc::clone(&gather);
        router.send_deferred(
            index,
            Request::ValueRead {
                refs,
                reader: read.reader.clone(),
                max_bytes: read.max_bytes,
                done: Box::new(move |result| part.part(result)),
            },
            &mut wakes,
        );
    }
    router.flush_wakes(&mut wakes);
}

/// Runs step chains, each on the shard owning its Flow, coalescing shard
/// wakeups into `wakes` with a zero-gather single-shard fast path.
pub(super) fn run_steps(
    router: &Router,
    mut spec: RunSteps,
    reply: Reply<Term>,
    wakes: &mut WakeMask,
) {
    let items = std::mem::take(&mut spec.items);
    let total = items.len();
    let mut seen: HashSet<(&[u8], Option<&[u8]>)> = HashSet::with_capacity(total);
    let duplicate = !items
        .iter()
        .all(|(id, partition)| seen.insert((id.as_slice(), partition.as_deref())));
    if duplicate {
        let error = Term::List(vec![
            Term::text("error"),
            Term::text("ERR flow duplicate id in batch"),
        ]);
        return reply(Ok(Term::List(vec![error; total])));
    }
    let mut per_shard: Vec<Vec<(usize, Vec<u8>, Partition)>> =
        (0..router.shards.len()).map(|_| Vec::new()).collect();
    for (position, (id, explicit)) in items.into_iter().enumerate() {
        let partition = Partition::for_new_flow(&id, explicit.as_deref());
        if let Some(items) = per_shard.get_mut(router.route(&partition)) {
            items.push((position, id, partition));
        }
    }
    if let Err(error) = router.admit(occupied(&per_shard), Class::New) {
        return reply(Err(error));
    }
    let parts = per_shard.iter().filter(|items| !items.is_empty()).count();
    let spec = Arc::new(spec);
    if parts == 1 {
        let single = per_shard
            .into_iter()
            .enumerate()
            .find(|(_, items)| !items.is_empty());
        if let Some((index, items)) = single {
            router.send_deferred(
                index,
                Request::RunSteps {
                    spec,
                    items,
                    done: Box::new(move |result| {
                        reply(result.map(|items| run_steps_reply(into_outcomes(items))));
                    }),
                },
                wakes,
            );
        }
        return;
    }
    let gather = Arc::new(ItemGather::new(
        total,
        parts,
        Box::new(
            move |outcomes: Result<Vec<Result<Term, ServiceError>>, ServiceError>| {
                reply(outcomes.map(run_steps_reply));
            },
        ),
    ));
    for (index, items) in per_shard
        .into_iter()
        .enumerate()
        .filter(|(_, items)| !items.is_empty())
    {
        let part = Arc::clone(&gather);
        router.send_deferred(
            index,
            Request::RunSteps {
                spec: Arc::clone(&spec),
                items,
                done: Box::new(move |result| part.part(result)),
            },
            wakes,
        );
    }
}
