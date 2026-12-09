//! Routes key-value commands to the shards owning their keys (ADR-036): a
//! command whose keys share a shard goes to it whole; `DEL`, `UNLINK`,
//! `EXISTS` and `MGET` over several shards are split by shard and their
//! replies joined back, counts added and values put in request order.

use std::sync::Arc;

use wf_application::commands::flow::Term;
use wf_application::commands::kv::{KvCommand, KvService};
use wf_application::commands::queue::{Reply, ServiceError};

use crate::supervision::shard::Request;

use super::QueueNode;
use super::admission::Class;
use super::gather::ItemGather;
use super::replay::key_shard;
use super::router::Router;

impl KvService for QueueNode {
    fn kv(&self, command: KvCommand, reply: Reply<Term>) {
        let Some(router) = self.router.as_ref() else {
            return reply(Err(ServiceError::Unavailable));
        };
        match command.one_slot() {
            Err(refusal) => return reply(Err(refusal)),
            // A native DEL, MGET or MSET of no keys touches no shard.
            Ok(None) => return reply(Ok(nothing(&command))),
            Ok(Some(_)) => {}
        }
        if command.reads_only() {
            let reading = Arc::clone(router);
            return router.when_readable(Box::new(move |readable| match readable {
                Ok(()) => route(&reading, command, reply),
                Err(error) => reply(Err(error)),
            }));
        }
        if let Err(error) = router.serving() {
            return reply(Err(error));
        }
        route(router, command, reply);
    }
}

/// The reply to a command naming no keys.
fn nothing(command: &KvCommand) -> Term {
    match command {
        KvCommand::MGet { .. } => Term::List(Vec::new()),
        KvCommand::MSet { .. } => Term::text("OK"),
        _ => Term::Int(0),
    }
}

/// Positions of the command's keys, by the shard owning each.
fn by_shard(router: &Router, command: &KvCommand) -> Vec<(usize, Vec<usize>)> {
    let mut parts: Vec<(usize, Vec<usize>)> = Vec::new();
    for (position, key) in command.keys().into_iter().enumerate() {
        let index = key_shard(key, router.shard_count).unwrap_or(0);
        match parts.iter_mut().find(|(owner, _)| *owner == index) {
            Some((_, positions)) => positions.push(position),
            None => parts.push((index, vec![position])),
        }
    }
    parts
}

fn route(router: &Router, command: KvCommand, reply: Reply<Term>) {
    let parts = by_shard(router, &command);
    if let Err(error) = router.admit(parts.iter().map(|(index, _)| *index), Class::Other) {
        return reply(Err(error));
    }
    let [(index, _)] = parts.as_slice() else {
        return split(router, &command, parts, reply);
    };
    router.send(
        *index,
        Request::Kv {
            command: Box::new(command),
            done: reply,
        },
    );
}

/// Sends each shard its part and joins the replies.
fn split(
    router: &Router,
    command: &KvCommand,
    parts: Vec<(usize, Vec<usize>)>,
    reply: Reply<Term>,
) {
    let mut sends = Vec::with_capacity(parts.len());
    for (index, positions) in &parts {
        let Some(part) = command.part(positions) else {
            return reply(Err(ServiceError::Unavailable));
        };
        sends.push((*index, part));
    }
    let keys = command.keys().len();
    let mget = matches!(command, KvCommand::MGet { .. });
    let placed: Vec<Vec<usize>> = parts.into_iter().map(|(_, positions)| positions).collect();
    let gather = Arc::new(ItemGather::new(
        sends.len(),
        sends.len(),
        Box::new(move |result: Result<Vec<Term>, ServiceError>| {
            reply(result.and_then(|replies| join(replies, &placed, (mget, keys))));
        }),
    ));
    for (part, (index, command)) in sends.into_iter().enumerate() {
        let gather = Arc::clone(&gather);
        router.send(
            index,
            Request::Kv {
                command: Box::new(command),
                done: Box::new(move |result| gather.part(result.map(|term| vec![(part, term)]))),
            },
        );
    }
}

/// The shards' replies as one: an `MGET`'s values at their keys'
/// positions, or the sum of the counts.
fn join(
    replies: Vec<Term>,
    placed: &[Vec<usize>],
    (mget, keys): (bool, usize),
) -> Result<Term, ServiceError> {
    if !mget {
        let mut total: i64 = 0;
        for reply in replies {
            let Term::Int(count) = reply else {
                return Err(ServiceError::Unavailable);
            };
            total = total.saturating_add(count);
        }
        return Ok(Term::Int(total));
    }
    let mut values = vec![Term::Nil; keys];
    for (reply, positions) in replies.into_iter().zip(placed) {
        let Term::List(part) = reply else {
            return Err(ServiceError::Unavailable);
        };
        for (value, position) in part.into_iter().zip(positions) {
            if let Some(slot) = values.get_mut(*position) {
                *slot = value;
            }
        }
    }
    Ok(Term::List(values))
}
