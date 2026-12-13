//! Routes Flow commands beyond the queue fast path to their shards
//! (ADR-014): a single-Flow command to its owner, a batch split by owner and
//! joined back in request order, and pipelined bursts sharing one [`WakeMask`].

mod batch;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use wf_application::commands::flow::get::GetFlow;
use wf_application::commands::flow::keys;
use wf_application::commands::flow::query::Query;
use wf_application::commands::flow::schedule::Command as ScheduleCommand;
use wf_application::commands::flow::value;
use wf_application::commands::flow::{
    EncodedGetReply, EncodedQueryReply, FlowCommand, FlowService, Term,
};
use wf_application::commands::queue::{Partition, Reply, ServiceError};

use crate::supervision::scheduler::Job;
use crate::supervision::shard::Request;

use super::QueueNode;
use super::admission::Class;
use super::router::{Router, WakeMask};
use super::{cleanup, fork, policy, reads};

pub(super) use batch::value_read;

impl FlowService for QueueNode {
    fn execute(&self, command: FlowCommand, reply: Reply<Term>) {
        let Some(router) = self.router.as_ref() else {
            return reply(Err(ServiceError::Unavailable));
        };
        let mut wakes = WakeMask::default();
        self.dispatch_one(router, command, reply, &mut wakes, None);
        router.flush_wakes(&mut wakes);
    }

    fn execute_batch(&self, commands: Vec<(FlowCommand, Reply<Term>)>) {
        if commands.is_empty() {
            return;
        }
        let Some(router) = self.router.as_ref() else {
            for (_, reply) in commands {
                reply(Err(ServiceError::Unavailable));
            }
            return;
        };
        let clustered = router.reader.get().is_some();
        let mut wakes = WakeMask::default();
        if commands.len() == 1 {
            for (command, reply) in commands {
                self.dispatch_one(router, command, reply, &mut wakes, None);
            }
            router.flush_wakes(&mut wakes);
            return;
        }
        let mut buckets = reads::ShardBuckets::new(router.shards.len());
        let mut pending_reads: Vec<(FlowCommand, Reply<Term>)> = Vec::new();
        for (command, reply) in commands {
            if clustered && command.reads_only() {
                buckets.flush(router, &mut wakes);
                pending_reads.push((command, reply));
                continue;
            }
            if !pending_reads.is_empty() {
                reads::read_batch(router, std::mem::take(&mut pending_reads));
            }
            self.dispatch_one(router, command, reply, &mut wakes, Some(&mut buckets));
        }
        buckets.flush(router, &mut wakes);
        if !pending_reads.is_empty() {
            reads::read_batch(router, pending_reads);
        }
        router.flush_wakes(&mut wakes);
    }

    fn get_encoded(&self, get: GetFlow, reply: EncodedGetReply) {
        let Some(router) = self.router.as_ref() else {
            return reply(Err(ServiceError::Unavailable));
        };
        if router.reader.get().is_none() {
            return match router.serving() {
                Ok(()) => reads::get_encoded(router, get, reply),
                Err(error) => reply(Err(error)),
            };
        }
        let reading = Arc::clone(router);
        router.when_readable(Box::new(move |readable| match readable {
            Ok(()) => reads::get_encoded(&reading, get, reply),
            Err(error) => reply(Err(error)),
        }));
    }

    fn get_encoded_batch(&self, gets: Vec<(GetFlow, EncodedGetReply)>) {
        if gets.is_empty() {
            return;
        }
        let Some(router) = self.router.as_ref() else {
            return fail_gets(gets, &ServiceError::Unavailable);
        };
        if router.reader.get().is_none() {
            return match router.serving() {
                Ok(()) => reads::get_encoded_batch(router, gets),
                Err(error) => fail_gets(gets, &error),
            };
        }
        let reading = Arc::clone(router);
        router.when_readable(Box::new(move |readable| match readable {
            Ok(()) => reads::get_encoded_batch(&reading, gets),
            Err(error) => fail_gets(gets, &error),
        }));
    }

    fn query_encoded(&self, query: Box<Query>, compact: bool, reply: EncodedQueryReply) {
        let Some(router) = self.router.as_ref() else {
            return reply(Err(ServiceError::Unavailable));
        };
        if router.reader.get().is_none() {
            return match router.serving() {
                Ok(()) => reads::query_encoded(router, query, compact, reply),
                Err(error) => reply(Err(error)),
            };
        }
        let reading = Arc::clone(router);
        router.when_readable(Box::new(move |readable| match readable {
            Ok(()) => reads::query_encoded(&reading, query, compact, reply),
            Err(error) => reply(Err(error)),
        }));
    }

    fn query_encoded_batch(&self, queries: Vec<(Box<Query>, bool, EncodedQueryReply)>) {
        if queries.is_empty() {
            return;
        }
        let Some(router) = self.router.as_ref() else {
            return fail_queries(queries, &ServiceError::Unavailable);
        };
        if router.reader.get().is_none() {
            return match router.serving() {
                Ok(()) => reads::query_encoded_batch(router, queries),
                Err(error) => fail_queries(queries, &error),
            };
        }
        let reading = Arc::clone(router);
        router.when_readable(Box::new(move |readable| match readable {
            Ok(()) => reads::query_encoded_batch(&reading, queries),
            Err(error) => fail_queries(queries, &error),
        }));
    }
}

fn fail_gets(gets: Vec<(GetFlow, EncodedGetReply)>, error: &ServiceError) {
    for (_, reply) in gets {
        reply(Err(error.clone()));
    }
}

fn fail_queries(queries: Vec<(Box<Query>, bool, EncodedQueryReply)>, error: &ServiceError) {
    for (_, _, reply) in queries {
        reply(Err(error.clone()));
    }
}

fn flush_buckets(
    buckets: &mut Option<&mut reads::ShardBuckets>,
    router: &Router,
    wakes: &mut WakeMask,
) {
    if let Some(buckets) = buckets.as_deref_mut() {
        buckets.flush(router, wakes);
    }
}

impl QueueNode {
    fn dispatch_one(
        &self,
        router: &Arc<Router>,
        command: FlowCommand,
        reply: Reply<Term>,
        wakes: &mut WakeMask,
        mut buckets: Option<&mut reads::ShardBuckets>,
    ) {
        if command.reads_only() {
            if router.reader.get().is_none() {
                return match router.serving() {
                    Ok(()) => reads::read(router, command, reply, Some(wakes), buckets),
                    Err(error) => reply(Err(error)),
                };
            }
            flush_buckets(&mut buckets, router, wakes);
            let reading = Arc::clone(router);
            return router.when_readable(Box::new(move |readable| match readable {
                Ok(()) => reads::read(&reading, command, reply, None, None),
                Err(error) => reply(Err(error)),
            }));
        }
        if let Err(error) = router.serving() {
            return reply(Err(error));
        }
        let command = match command {
            FlowCommand::Many(batch) => {
                flush_buckets(&mut buckets, router, wakes);
                return batch::batch_mutation(router, *batch, reply, wakes);
            }
            FlowCommand::CreateMany(batch) => {
                flush_buckets(&mut buckets, router, wakes);
                return batch::batch_create(router, *batch, reply, wakes);
            }
            FlowCommand::RunSteps(spec) => {
                flush_buckets(&mut buckets, router, wakes);
                return batch::run_steps(router, *spec, reply, wakes);
            }
            FlowCommand::PolicySet(set) => {
                flush_buckets(&mut buckets, router, wakes);
                return policy::set(router, set, reply);
            }
            FlowCommand::Fork(command) => {
                flush_buckets(&mut buckets, router, wakes);
                return fork::run(router, *command, reply);
            }
            FlowCommand::RetentionCleanup(request) => {
                flush_buckets(&mut buckets, router, wakes);
                return cleanup::run(router, &request, reply);
            }
            FlowCommand::Governance(mut command) => {
                if let Err(error) = command.admit(router.shards.len()) {
                    return reply(Err(error));
                }
                FlowCommand::Governance(command)
            }
            FlowCommand::Schedule(command) => {
                flush_buckets(&mut buckets, router, wakes);
                return self.schedule(router, *command, reply);
            }
            FlowCommand::SpawnChildren(spawn) => {
                // A spawn is decided on the parent's shard, so its children
                // share the parent's slot: then they stay together under
                // any shard count and on any node that owns the slot.
                let slot = Partition::parse(&spawn.partition_key).slot();
                let elsewhere = spawn.children.iter().any(|child| {
                    Partition::for_new_flow(&child.id, child.partition_key.as_deref()).slot()
                        != slot
                });
                if elsewhere {
                    return reply(Err(ServiceError::rejected(
                        "CROSSSLOT Flow dependency keys must hash to the same shard".to_owned(),
                    )));
                }
                FlowCommand::SpawnChildren(spawn)
            }
            FlowCommand::ValuePut(mut put) if put.named.is_none() => {
                // A shared value's reference is chosen here, so its auto
                // bucket is known before routing.
                let id = value::shared_id(&entropy());
                let partition = Partition::for_new_flow(&id, put.partition_key.as_deref());
                put.shared_ref = Some(keys::value_ref(&partition, 's', &id, 1));
                let index = router.route(&partition);
                let pending = buckets.as_deref().map_or(0, |b| b.pending_weight(index));
                if let Err(error) = router.admit_shard_with_pending(index, pending, Class::Other) {
                    return reply(Err(error));
                }
                let request = Request::Flow {
                    command: Box::new(FlowCommand::ValuePut(put)),
                    partition,
                    done: reply,
                };
                if let Some(buckets) = buckets {
                    buckets.push(index, request);
                } else {
                    router.send_deferred(index, request, wakes);
                }
                return;
            }
            command => command,
        };
        if let Some(buckets) = buckets {
            single_bucketed(router, command, reply, buckets);
        } else {
            single_deferred(router, command, reply, wakes);
        }
    }

    /// Queues a schedule command for the schedule thread (ADR-014 step 13).
    fn schedule(&self, router: &Arc<Router>, command: ScheduleCommand, reply: Reply<Term>) {
        let router = Arc::downgrade(router);
        let job: Job = Box::new(move || {
            let result = router
                .upgrade()
                .map_or(Err(ServiceError::Unavailable), |router| {
                    super::schedule::run(&router, command)
                });
            reply(result);
        });
        let Some(jobs) = &self.schedule_jobs else {
            return job();
        };
        if let Err(returned) = jobs.send(job) {
            // The thread has stopped; the job finds no node and refuses.
            (returned.0)();
        }
    }
}

/// A command for one Flow, on the shard that owns it (immediate wake).
pub(super) fn single(router: &Router, command: FlowCommand, reply: Reply<Term>) {
    let mut wakes = WakeMask::default();
    single_deferred(router, command, reply, &mut wakes);
    router.flush_wakes(&mut wakes);
}

/// A command for one Flow, enqueued with its shard wake deferred into `wakes`.
pub(super) fn single_deferred(
    router: &Router,
    command: FlowCommand,
    reply: Reply<Term>,
    wakes: &mut WakeMask,
) {
    let Some((id, explicit)) = command.target() else {
        return reply(Err(ServiceError::Unavailable));
    };
    let partition = Partition::for_new_flow(id, explicit);
    let index = router.route(&partition);
    if let Err(error) = router.admit([index], Class::of(&command)) {
        return reply(Err(error));
    }
    router.send_deferred(
        index,
        Request::Flow {
            command: Box::new(command),
            partition,
            done: reply,
        },
        wakes,
    );
}

/// A command for one Flow, queued into `buckets` so same-shard items in a
/// pipelined burst share one `ShardInbox` lock.
pub(super) fn single_bucketed(
    router: &Router,
    command: FlowCommand,
    reply: Reply<Term>,
    buckets: &mut reads::ShardBuckets,
) {
    let Some((id, explicit)) = command.target() else {
        return reply(Err(ServiceError::Unavailable));
    };
    let partition = Partition::for_new_flow(id, explicit);
    let index = router.route(&partition);
    if let Err(error) =
        router.admit_shard_with_pending(index, buckets.pending_weight(index), Class::of(&command))
    {
        return reply(Err(error));
    }
    buckets.push(
        index,
        Request::Flow {
            command: Box::new(command),
            partition,
            done: reply,
        },
    );
}

/// Seed of a shared value id: process id, wall-clock nanoseconds and a
/// process-wide counter, so ids never repeat within a node.
fn entropy() -> Vec<u8> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos());
    let mut seed = std::process::id().to_be_bytes().to_vec();
    seed.extend_from_slice(&nanos.to_be_bytes());
    seed.extend_from_slice(&NEXT.fetch_add(1, Ordering::Relaxed).to_be_bytes());
    seed
}
