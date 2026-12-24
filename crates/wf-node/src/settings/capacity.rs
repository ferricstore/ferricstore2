//! What the node may take of its machine (ADR-054): the memory and the disk
//! space it stays within, and what its queues and buffers share of it.

use std::collections::BTreeMap;

use wf_api_tcp::session::Connections;
use wf_storage::usage;

use crate::composition::{Guard, KeepFree};

/// What the node can tell of its machine.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Machine {
    /// Its CPUs; `None` when it cannot tell.
    pub cpus: Option<usize>,
    /// The memory the process may hold: its control groups' limit or all
    /// the machine has; `None` when it cannot tell.
    pub memory: Option<u64>,
}

impl Machine {
    /// The one this process runs on.
    #[must_use]
    pub fn here() -> Self {
        Self {
            cpus: std::thread::available_parallelism().ok().map(usize::from),
            memory: usage::memory_limit(),
        }
    }
}

/// What the node stays within: `FERRICSTORE_MAX_MEMORY` and
/// `FERRICSTORE_MIN_FREE_DISK`, each a number of bytes, `auto` (as when not
/// given) or `0` not to look.
///
/// # Errors
/// A value that is none of them.
pub fn guard(settings: &BTreeMap<String, String>, machine: Machine) -> Result<Guard, String> {
    Ok(Guard {
        memory: match limit(settings, "FERRICSTORE_MAX_MEMORY")? {
            Limit::Auto => machine.memory,
            Limit::Off => None,
            Limit::Bytes(bytes) => Some(bytes),
        },
        disk: match limit(settings, "FERRICSTORE_MIN_FREE_DISK")? {
            Limit::Auto => KeepFree::AsNeeded,
            Limit::Off => KeepFree::Nothing,
            Limit::Bytes(bytes) => KeepFree::Bytes(bytes),
        },
    })
}

/// What a limit's setting asks for.
enum Limit {
    Auto,
    Off,
    Bytes(u64),
}

/// The limit `name` gives; one below zero is off, as in Elixir's node.
fn limit(settings: &BTreeMap<String, String>, name: &str) -> Result<Limit, String> {
    let given = settings.get(name).map_or("", |value| value.trim());
    if given.is_empty() || given.eq_ignore_ascii_case("auto") {
        return Ok(Limit::Auto);
    }
    let refused = |_| format!("{name} needs a number of bytes, auto or 0, not {given:?}");
    let bytes: i64 = given.parse().map_err(refused)?;
    Ok(match u64::try_from(bytes) {
        Ok(0) | Err(_) => Limit::Off,
        Ok(bytes) => Limit::Bytes(bytes),
    })
}

/// The bytes the node's queues and buffers may hold when no setting says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Shares {
    /// Requests of every connection together.
    pub(super) inbound: u32,
    /// Replies of every connection together.
    pub(super) outbound: u64,
    /// Records that wait for the log.
    pub(super) queued: usize,
}

impl Shares {
    /// Those of a process that may hold `limit` bytes, where records that
    /// wait for the log take `queued` at the most: a sixteenth of the limit
    /// for requests and as much for records, and a quarter for replies, which
    /// only clients that do not read leave waiting. A request larger than its
    /// share goes on its own; replies keep room for what one connection may
    /// have waiting, or the node's limit would close it before its own does.
    pub(super) fn of(limit: Option<u64>, queued: usize) -> Self {
        let most = Connections::default();
        let part = |shift: u32| limit.map_or(u64::MAX, |limit| limit >> shift);
        let inbound = u32::try_from(part(4)).unwrap_or(u32::MAX);
        let waiting = usize::try_from(part(4)).unwrap_or(usize::MAX);
        Self {
            inbound: most.node_inbound_bytes.min(inbound),
            outbound: most
                .node_outbound_bytes
                .min(part(2).max(most.max_outbound_bytes)),
            queued: queued.min(waiting),
        }
    }

    /// The connections' limits with these shares.
    pub(super) fn connections(self) -> Connections {
        Connections {
            node_inbound_bytes: self.inbound,
            node_outbound_bytes: self.outbound,
            ..Connections::default()
        }
    }
}

#[cfg(test)]
mod tests;
