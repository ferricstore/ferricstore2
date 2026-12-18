//! The member role commands (ADR-020) as their own opcodes, with an `args`
//! list: `CLUSTER.ROLE`, `CLUSTER.PROMOTE <node>` and `CLUSTER.DEMOTE
//! <node>`. They run through the gateway every transport shares
//! (`wf_application::commands::gateway`, ADR-038), which also runs them as
//! text through `COMMAND_EXEC`; `<node>` is a member's name as the slot
//! table names it.

use wf_application::commands::flow::Term;
use wf_application::commands::gateway::{self, Members};
use wf_application::commands::queue::ServiceError;

use crate::request;

use super::ServerInfo;
use super::connection::ReplyTo;
use super::deadline;
use super::dispatch::{Context, refuse_request};
use super::generic;

impl Members for ServerInfo {
    fn id(&self, name: &[u8]) -> Option<u64> {
        self.members
            .iter()
            .find(|(_, endpoint)| endpoint.node.as_bytes() == name)
            .map(|(id, _)| *id)
    }

    fn names(&self) -> Vec<String> {
        self.members
            .values()
            .map(|endpoint| endpoint.node.clone())
            .collect()
    }
}

/// Runs a member role command's own frame: its `args` list body.
pub(super) fn frame(context: &Context, name: &str, body: &[u8], reply: ReplyTo) {
    let payload = match request::options(name, body) {
        Ok(payload) => payload,
        Err(error) => return refuse_request(reply, &error),
    };
    if let Err(late) = deadline::check(&payload) {
        return deadline::refuse(late, reply);
    }
    let args = match payload.get(b"args") {
        None | Some(Term::Nil) => &[][..],
        Some(Term::List(args)) => args.as_slice(),
        Some(_) => {
            return generic::failed(
                reply,
                &ServiceError::rejected(format!("ERR native {name} args must be a list")),
            );
        }
    };
    gateway::text(
        &context.caller(),
        name.as_bytes(),
        args,
        Box::new(move |outcome| match outcome {
            Ok(term) => generic::send(reply, &term),
            Err(error) => generic::failed(reply, &error),
        }),
    );
}
