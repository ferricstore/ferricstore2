//! The Flow commands of a run (ADR-045), and what their answers say in the
//! checker's terms. A Flow's id begins with its partition (`p2-c1-7` is in
//! `p2`), which every command names: a Flow is found in its partition. A
//! done answer the model cannot read is strange: its outcome is unknown,
//! and the run fails.

use serde_json::Value;

use crate::client;
use crate::history::{Lease, Outcome, Phase, Seen};

/// The type of every Flow of a run.
const TYPE: &str = "h";

/// The lease a claim or an extension asks for.
pub(crate) const LEASE_MS: u64 = 2_000;

/// The most Flows one claim takes.
const LIMIT: &str = "4";

/// A command's outcome as the checker takes it, and what of a done answer
/// the model could not read.
pub(crate) struct Answer<T> {
    pub(crate) outcome: Outcome<T>,
    pub(crate) strange: Option<String>,
}

/// The partition a Flow's id names.
pub(crate) fn partition(flow: &str) -> &str {
    flow.split('-').next().unwrap_or(flow)
}

/// Creates `flow`, queued.
pub(crate) fn create(port: u16, flow: &str) -> Answer<()> {
    let command = words(&[
        "FLOW.CREATE",
        flow,
        "TYPE",
        TYPE,
        "PARTITION",
        partition(flow),
    ]);
    take(client::send(port, &command), ok)
}

/// Claims up to four of the Flows due in `partition` for `worker`.
pub(crate) fn claim(port: u16, worker: &str, partition: &str) -> Answer<Vec<Lease>> {
    let lease = LEASE_MS.to_string();
    let command = words(&[
        "FLOW.CLAIM_DUE",
        TYPE,
        "WORKER",
        worker,
        "LEASE_MS",
        &lease,
        "LIMIT",
        LIMIT,
        "PARTITION",
        partition,
    ]);
    take(client::send(port, &command), leases)
}

/// Completes the leased Flow.
pub(crate) fn complete(port: u16, lease: &Lease) -> Answer<()> {
    let fence = lease.fence.to_string();
    let command = words(&[
        "FLOW.COMPLETE",
        &lease.flow,
        &lease.token,
        "FENCING",
        &fence,
        "PARTITION",
        partition(&lease.flow),
    ]);
    take(client::send(port, &command), ok)
}

/// Extends the lease; the answer is the Flow's record.
pub(crate) fn extend(port: u16, lease: &Lease) -> Answer<()> {
    let fence = lease.fence.to_string();
    let ms = LEASE_MS.to_string();
    let command = words(&[
        "FLOW.EXTEND_LEASE",
        &lease.flow,
        &lease.token,
        "FENCING",
        &fence,
        "LEASE_MS",
        &ms,
        "PARTITION",
        partition(&lease.flow),
    ]);
    let record = |value: &Value| seen(value).filter(|seen| *seen != Seen::Absent).map(|_| ());
    take(client::send(port, &command), record)
}

/// Reads `flow` on the member whose HTTP port is `port`.
pub(crate) fn read(port: u16, flow: &str) -> Answer<Seen> {
    take(client::send(port, &get(flow)), seen)
}

/// The command that reads `flow`.
pub(crate) fn get(flow: &str) -> Vec<String> {
    words(&["FLOW.GET", flow, "PARTITION", partition(flow)])
}

/// A Flow as a `FLOW.GET` answer shows it: null while absent.
pub(crate) fn seen(value: &Value) -> Option<Seen> {
    if value.is_null() {
        return Some(Seen::Absent);
    }
    let phase = match value.get("state")?.as_str()? {
        "queued" => Phase::Queued,
        "running" => Phase::Running,
        "completed" => Phase::Completed,
        _ => return None,
    };
    Some(Seen::Present {
        phase,
        fence: value.get("fencing_token")?.as_u64()?,
        version: value.get("version")?.as_u64()?,
    })
}

/// Each Flow's lease in a `FLOW.CLAIM_DUE` answer.
pub(crate) fn leases(value: &Value) -> Option<Vec<Lease>> {
    let lease = |record: &Value| {
        Some(Lease {
            flow: record.get("id")?.as_str()?.to_owned(),
            fence: record.get("fencing_token")?.as_u64()?,
            token: record.get("lease_token")?.as_str()?.to_owned(),
        })
    };
    value.as_array()?.iter().map(lease).collect()
}

/// `()` for the `OK` a create and a complete answer.
fn ok(value: &Value) -> Option<()> {
    (value.as_str() == Some("OK")).then_some(())
}

fn words(words: &[&str]) -> Vec<String> {
    words.iter().map(|word| (*word).to_owned()).collect()
}

/// `sent`, its done value as `read` takes it.
pub(crate) fn take<T>(sent: Outcome<Value>, read: impl FnOnce(&Value) -> Option<T>) -> Answer<T> {
    let (outcome, strange) = match sent {
        Outcome::Done(value) => match read(&value) {
            Some(taken) => (Outcome::Done(taken), None),
            None => (
                Outcome::Unknown(format!("strange answer: {value}")),
                Some(value.to_string()),
            ),
        },
        Outcome::Refused(why) => (Outcome::Refused(why), None),
        Outcome::Unknown(why) => (Outcome::Unknown(why), None),
    };
    Answer { outcome, strange }
}
