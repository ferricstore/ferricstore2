//! Routes one request frame to the handshake or the queue service.

use std::sync::Arc;

use wf_application::authorization::Session;
use wf_application::authorization::touched::Touched;
use wf_application::commands::flow::{self, FlowCommand, NodeService, Term};
use wf_application::commands::gateway::{Caller, refused};
use wf_application::commands::queue::{BatchOp, Cancellation, ServiceError};

use crate::frame::{FLAG_COMPRESSED, FLAG_CUSTOM_PAYLOAD, FLAG_MORE_CHUNKS, Header, Opcode};
use crate::request::{self, RequestError};
use crate::response::{self, Handshake, STATUS_ERROR};

use super::ServerInfo;
use super::budget::ConnBudget;
use super::connection::{ReplyTo, outbox};
use super::deadline::{self, Late};
pub(super) use super::negotiated::Negotiated;
use super::{
    cluster, complete_claim, complete_many, exec, generic, mutate_many, pipeline, push, translate,
};

/// What every request of a connection shares.
pub(super) struct Context {
    pub(super) service: Arc<dyn NodeService>,
    pub(super) info: Arc<ServerInfo>,
    pub(super) client_id: u64,
    /// Set when the connection stops reading; cancels its waiting claims.
    pub(super) closed: Cancellation,
    /// What every connection shares of the node's limits.
    pub(super) node: Arc<super::budget::Node>,
    /// The connection's user (ADR-030): `default` until it authenticates.
    pub(super) session: Session,
    /// The client's address, which authentication attempts count by.
    pub(super) peer: std::net::IpAddr,
    /// Authentication attempts, shared by every connection.
    pub(super) limiter: Arc<super::auth::Limiter>,
    /// The server's stop, which its connections tell their clients of
    /// (ADR-033).
    pub(super) stop: super::stop::Stop,
    /// Per-connection active credit-based push subscriptions (ADR-037).
    pub(super) subscriptions: Option<Arc<push::Registry>>,
    /// The connection's place among the tasks its server wakes when it
    /// tells clients to go or the users change (ADR-039).
    pub(super) watching: super::watchers::Watching,
    /// The connection's place among those the listener may hold at once,
    /// given back when the connection ends. Kept here so the connection's
    /// task holds nothing but the connection (ADR-039).
    pub(super) _place: Option<tokio::sync::OwnedSemaphorePermit>,
}

impl Context {
    /// A command's options as the node may read them: refused once their
    /// `deadline_ms` passed, and without it (audit gap G62); without the
    /// client's `now_ms` unless the server trusts client clocks (ADR-015).
    pub(super) fn admit(&self, args: Term) -> Result<Term, Late> {
        deadline::admit(args).map(|args| self.clock(args))
    }

    /// Whether the connection's user may run `command` (ADR-030).
    ///
    /// # Errors
    /// `NOAUTH` before authentication when the connection had to
    /// authenticate; `NOPERM` for a command or keys outside the user's
    /// rules.
    pub(super) fn check(&self, command: &str) -> Result<(), ServiceError> {
        self.service.check(&self.session, command).map_err(refused)
    }

    /// Whether the connection's user may run `command` on what it `touched`
    /// (ADR-030 step 3, ADR-062), without allocating.
    ///
    /// # Errors
    /// `NOPERM` for a key or a type outside the user's rules.
    pub(super) fn check_touched(
        &self,
        command: &str,
        touched: &dyn Touched,
    ) -> Result<(), ServiceError> {
        self.service
            .check_touched(&self.session, command, touched)
            .map_err(refused)
    }

    /// As [`Self::check_touched`], for a Flow command about to run (ADR-062).
    pub(super) fn check_flow(
        &self,
        name: &str,
        command: &mut FlowCommand,
    ) -> Result<(), ServiceError> {
        self.service
            .check_flow(&self.session, name, command)
            .map_err(refused)
    }

    fn clock(&self, mut args: Term) -> Term {
        if !self.info.client_clock {
            flow::strip_client_time(&mut args);
        }
        args
    }

    /// The connection's user and node, as the gateway every transport
    /// shares runs a command for them (ADR-038).
    pub(super) fn caller(&self) -> Caller<'_> {
        Caller {
            service: &*self.service,
            session: &self.session,
            members: &*self.info,
            health: self.info.health,
            client_clock: self.info.client_clock,
            closed: &self.closed,
            now_ms: deadline::now_ms,
        }
    }
}

/// Whether the connection continues after a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Next {
    Continue,
    Quit,
}

/// Sends an `ERR ...` error map.
pub(super) fn refuse(reply: ReplyTo, message: &str) {
    reply.send_with(0, |out| {
        response::refusal_into(STATUS_ERROR, "error", message, out)
    });
}

/// Sends a refused request's reply: a bad request's map with status 6,
/// or the `ERR ...` map.
pub(super) fn refuse_request(reply: ReplyTo, error: &RequestError) {
    if error.is_bad_request() {
        generic::failed(reply, &ServiceError::BadRequest(error.message().to_owned()));
    } else {
        refuse(reply, error.message());
    }
}

fn handshake_reply(context: &Context, negotiated: Negotiated, reply: ReplyTo) {
    let selected = negotiated.selected();
    let body = response::handshake(&Handshake {
        node: &context.info.node,
        host: &context.info.host,
        port: context.info.port,
        shard_count: context.info.shard_count,
        client_id: context.client_id,
        compact: negotiated.compact_flow_responses(),
        selected: &selected,
        max_response_bytes: context.info.connections.max_response_bytes,
        auth_required: context.session.auth_pending(),
    });
    match body {
        Ok(body) => reply.send(0, &body),
        Err(_) => refuse(reply, "ERR handshake reply exceeds the frame limit"),
    }
}

/// The slot table: this node's own, or a replicated group's leader's
/// (ADR-018).
fn shards_reply(context: &Context, reply: ReplyTo) {
    let info = &context.info;
    let route = if info.members.is_empty() {
        None
    } else {
        context.service.route()
    };
    let leader = route
        .and_then(|route| route.leader)
        .and_then(|id| info.members.get(&id));
    let own = |epoch, hint| response::Topology {
        node: &info.node,
        host: &info.host,
        port: info.port,
        shard_count: info.shard_count,
        epoch,
        hint,
        tls_port: info.tls_port,
    };
    let topology = match (route, leader) {
        (Some(route), Some(member)) => response::Topology {
            node: &member.node,
            host: &member.host,
            port: member.port,
            shard_count: info.shard_count,
            epoch: route.term,
            hint: "leader",
            tls_port: info.tls_port,
        },
        (Some(route), None) => own(route.term, "leader_unknown"),
        // The handshake's epoch: one node's table never changes while it runs.
        (None, _) => own(1, "leader"),
    };
    match response::shards(&topology) {
        Ok(body) => reply.send(0, &body),
        Err(_) => refuse(reply, "ERR SHARDS reply exceeds the frame limit"),
    }
}

/// The command an opcode runs, as the user's rules name it; `None` for the
/// handshake, `AUTH` and `QUIT`, which run before authentication, and for
/// `COMMAND_EXEC` and `PIPELINE`, whose commands are checked one by one.
fn checked_name(opcode: Opcode) -> Option<&'static str> {
    Some(match opcode {
        Opcode::Options
        | Opcode::Hello
        | Opcode::Startup
        | Opcode::Auth
        | Opcode::Quit
        | Opcode::CommandExec
        | Opcode::Pipeline
        | Opcode::FlowCompleteAndClaim
        | Opcode::FlowPushSubscribe
        | Opcode::FlowPushCredit
        | Opcode::FlowPushUnsubscribe => return None,
        Opcode::Shards => "SHARDS",
        Opcode::Ping => "PING",
        Opcode::FlowCreateMany => "FLOW.CREATE_MANY",
        Opcode::FlowClaimDue => "FLOW.CLAIM_DUE",
        Opcode::FlowReclaim => "FLOW.RECLAIM",
        Opcode::FlowCompleteMany => "FLOW.COMPLETE_MANY",
        Opcode::Flow(name) | Opcode::Cluster(name) => name,
    })
}

/// Whether a frame can be coalesced into a pipelined [`BatchOp`] burst.
pub(super) fn is_batchable_write(header: &Header) -> bool {
    header.flags & (FLAG_COMPRESSED | FLAG_MORE_CHUNKS) == 0
        && header.flags & FLAG_CUSTOM_PAYLOAD != 0
        && (header.opcode == Opcode::FlowCreateMany.code()
            || header.opcode == Opcode::FlowCompleteMany.code()
            || header.opcode == Opcode::FlowCompleteAndClaim.code()
            || mutate_many::compact_opcode_name(header.opcode).is_some())
}

/// Decodes a compact batch write frame into a [`BatchOp`] for wakeup-coalesced
/// dispatch, or handles refusals/non-fast batches directly (flushing `ops`
/// first to preserve strict request order).
pub(super) fn push_batchable(
    context: &Context,
    negotiated: Negotiated,
    header: &Header,
    body: &[u8],
    reply: ReplyTo,
    ops: &mut Vec<BatchOp>,
) {
    if header.opcode == Opcode::FlowCompleteAndClaim.code() {
        if let Some(op) = complete_claim::prepare_batch(context, header, body, reply, ops) {
            ops.push(op);
        }
        return;
    }
    if let Some(name) = mutate_many::compact_opcode_name(header.opcode) {
        if let Err(refusal) = context.check(name) {
            generic::failed(reply, &refusal);
            return;
        }
        if let Some(op) = mutate_many::prepare_mutate_many_batch(
            context,
            negotiated,
            name,
            header.flags,
            body,
            reply,
            ops,
        ) {
            ops.push(op);
        }
        return;
    }
    let command = if header.opcode == Opcode::FlowCreateMany.code() {
        "FLOW.CREATE_MANY"
    } else {
        "FLOW.COMPLETE_MANY"
    };
    if let Err(refusal) = context.check(command) {
        generic::failed(reply, &refusal);
        return;
    }
    let prepared = if header.opcode == Opcode::FlowCreateMany.code() {
        translate::prepare_create_many_batch(context, negotiated, body, reply, ops)
    } else {
        complete_many::prepare_batch(context, negotiated, header, body, reply, ops)
    };
    if let Some(op) = prepared {
        ops.push(op);
    }
}

/// Handles one request; the reply may be sent later from another thread.
pub(super) fn handle(
    context: &mut Context,
    negotiated: &mut Negotiated,
    push_target: (&outbox::Sender, &Arc<ConnBudget>),
    header: &Header,
    body: &[u8],
    reply: ReplyTo,
) -> Next {
    if header.flags & (FLAG_COMPRESSED | FLAG_MORE_CHUNKS) != 0 {
        refuse(
            reply,
            "ERR compressed or chunked frames are not supported by this server",
        );
        return Next::Continue;
    }
    let opcode = Opcode::from_code(header.opcode);
    if let Some(command) = opcode.and_then(checked_name)
        && let Err(refusal) = context.check(command)
    {
        generic::failed(reply, &refusal);
        return Next::Continue;
    }
    match opcode {
        Some(Opcode::Options) => handshake_reply(context, *negotiated, reply),
        // The connection reader answers `AUTH` before dispatch.
        Some(Opcode::Auth) => refuse(reply, "ERR native AUTH was not read"),
        // HELLO negotiates as STARTUP does (audit gap G63).
        Some(opcode @ (Opcode::Hello | Opcode::Startup)) => {
            let command = if opcode == Opcode::Hello {
                "HELLO"
            } else {
                "STARTUP"
            };
            match request::handshake(command, body) {
                Ok(startup) => {
                    *negotiated = Negotiated::from_startup(&startup);
                    handshake_reply(context, *negotiated, reply);
                }
                Err(error) => refuse_request(reply, &error),
            }
        }
        Some(Opcode::Shards) => shards_reply(context, reply),
        Some(Opcode::Ping) => {
            if body.is_empty() {
                reply.send_ok_text(b"PONG");
            } else {
                let message = crate::request::options("PING", body)
                    .map_or_else(|_| Term::text("PONG"), |body| pipeline::pong(&body));
                generic::send(reply, &message);
            }
        }
        Some(Opcode::Quit) => {
            reply.send_ok_text(b"OK");
            return Next::Quit;
        }
        Some(Opcode::FlowCreateMany) => {
            translate::create_many(context, *negotiated, header, body, reply);
        }
        Some(Opcode::Flow(name)) => {
            generic::flow(context, *negotiated, name, header.flags, body, reply);
        }
        Some(Opcode::FlowClaimDue) if header.flags & FLAG_CUSTOM_PAYLOAD == 0 => {
            generic::claim(context, "FLOW.CLAIM_DUE", body, reply);
        }
        Some(Opcode::FlowClaimDue) => {
            translate::claim_due(context, *negotiated, header, body, reply);
        }
        Some(Opcode::FlowReclaim) => generic::claim(context, "FLOW.RECLAIM", body, reply),
        Some(Opcode::Pipeline) => pipeline::pipeline(context, header.flags, body, reply),
        Some(Opcode::CommandExec) => exec::exec(context, body, reply),
        Some(Opcode::Cluster(name)) => cluster::frame(context, name, body, reply),
        Some(Opcode::FlowCompleteMany) if header.flags & FLAG_CUSTOM_PAYLOAD == 0 => {
            generic::flow(
                context,
                *negotiated,
                "FLOW.COMPLETE_MANY",
                header.flags,
                body,
                reply,
            );
        }
        Some(Opcode::FlowCompleteMany) => {
            complete_many::handle(context, *negotiated, header, body, reply);
        }
        Some(Opcode::FlowCompleteAndClaim) => {
            complete_claim::handle(context, header, body, reply);
        }
        Some(Opcode::FlowPushSubscribe) => {
            push::subscribe(context, push_target, header, body, reply);
        }
        Some(Opcode::FlowPushCredit) => {
            push::credit(context, header, body, reply);
        }
        Some(Opcode::FlowPushUnsubscribe) => {
            push::unsubscribe(context, header, body, reply);
        }
        None => refuse(
            reply,
            &format!(
                "ERR FSNP opcode {:#06x} is not supported by this server",
                header.opcode
            ),
        ),
    }
    Next::Continue
}
