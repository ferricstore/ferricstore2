//! The policies after an install: every shard holds them.

use std::sync::mpsc;

use wf_ports::consensus::log::ConsensusLogError;

use crate::composition::router::Router;
use crate::supervision::shard::Request;

use super::machine_error;

/// Gives every shard the policies shard 0 has: a member of an earlier release
/// wrote them in shard 0's part alone.
pub(super) fn share(router: &Router) -> Result<(), ConsensusLogError> {
    let (sender, policies) = mpsc::channel();
    let done = Box::new(move |held| {
        // The installer may have stopped waiting.
        drop(sender.send(held));
    });
    router.send(0, Request::Policies { done });
    let Some(policies) = policies.recv().ok().and_then(Result::ok) else {
        return Err(machine_error("shard 0 did not hand over its policies"));
    };
    for index in 1..router.shards.len() {
        let policies = policies.clone();
        router.send(index, Request::Hold { policies });
    }
    Ok(())
}
