//! `FLOW.FORK` across shards (ADR-035): the source's shard reads the event
//! a fork copies; shard 0 copies the source type's policy to the fork type
//! when the two differ, as any policy set; then the group's shard creates
//! the arm's missing runs and answers. A group read or cancel, and the
//! creates, go to the group's shard alone.

use std::sync::Arc;

use wf_application::commands::flow::fork::{Command, Fork, Seed};
use wf_application::commands::flow::{FlowCommand, Term};
use wf_application::commands::queue::{Reply, ServiceError};

use super::flow::single;
use super::policy;
use super::router::Router;

/// Runs a fork command.
pub(super) fn run(router: &Arc<Router>, command: Command, reply: Reply<Term>) {
    let Command::Fork(fork) = command else {
        return single(router, command.into(), reply);
    };
    let shards = Arc::clone(router);
    let read: FlowCommand = Command::Fork(fork.clone()).into();
    single(
        router,
        read,
        Box::new(move |seed| match seed {
            Ok(seed) => create(&shards, *fork, &seed, reply),
            Err(error) => reply(Err(error)),
        }),
    );
}

/// Copies the policy if needed, then creates the runs.
fn create(router: &Arc<Router>, fork: Fork, seed: &Term, reply: Reply<Term>) {
    let Some(seed) = Seed::from_term(seed) else {
        return reply(Err(ServiceError::Unavailable));
    };
    let (copy, create) = match fork.plan(seed) {
        Ok(planned) => planned,
        Err(error) => return reply(Err(error)),
    };
    let creates: FlowCommand = Command::Create(Box::new(create)).into();
    let Some(set) = copy else {
        return single(router, creates, reply);
    };
    let shards = Arc::clone(router);
    policy::set(
        router,
        Box::new(set),
        Box::new(move |copied| match copied {
            Ok(_) => single(&shards, creates, reply),
            Err(error) => reply(Err(error)),
        }),
    );
}
