//! The Flow commands of a run (ADR-045), and what their answers say in the
//! checker's terms. A Flow's id begins with its partition (`p2-c1-7` is in
//! `p2`), which every command names: a Flow is found in its partition. A
//! done answer the model cannot read is strange: its outcome is unknown,
//! and the run fails.

use serde_json::Value;

use crate::client;
use crate::history::{Change, Lease, Outcome, Phase, Seen};

/// The type of every Flow of a run.
const TYPE: &str = "h";

/// The state a transition moves a Flow to, to wait for a claim again.
const AGAIN: &str = "again";

/// The retries a retry allows its Flow: its second retry fails it, so runs
/// see retries run out, which the default of three leaves to about one Flow
/// in several thousand.
const MAX_RETRIES: &str = "1";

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

/// Claims up to four of the Flows due in `partitions` for `worker`: one is
/// named by `PARTITION`, more by `PARTITIONS` and their count.
pub(crate) fn claim(port: u16, worker: &str, partitions: &[String]) -> Answer<Vec<Lease>> {
    let lease = LEASE_MS.to_string();
    let mut command = words(&[
        "FLOW.CLAIM_DUE",
        TYPE,
        "WORKER",
        worker,
        "LEASE_MS",
        &lease,
        "LIMIT",
        LIMIT,
    ]);
    if let [one] = partitions {
        command.extend(words(&["PARTITION", one]));
    } else {
        command.extend(words(&["PARTITIONS", &partitions.len().to_string()]));
        command.extend(partitions.iter().cloned());
    }
    take(client::send(port, &command), |value| {
        claimed(value, partitions)
    })
}

/// Sends `change` under the lease. A retry lets its Flow wait for a claim
/// after a backoff, or fails it once its retries ran out, answering `OK`
/// either way; a transition moves it from running to `again`, due at once.
pub(crate) fn change(port: u16, change: Change, lease: &Lease) -> Answer<()> {
    match change {
        Change::Complete => leased(port, "FLOW.COMPLETE", lease, &[]),
        Change::Extend => extend(port, lease),
        Change::Fail => leased(port, "FLOW.FAIL", lease, &[]),
        Change::Retry => leased(port, "FLOW.RETRY", lease, &["MAX_RETRIES", MAX_RETRIES]),
        Change::Transition => transition(port, lease),
        Change::Cancel => cancel(port, &lease.flow, lease.fence, Some(&lease.token)),
    }
}

/// Cancels `flow` at `fence`, under a lease's token if it has one.
pub(crate) fn cancel(port: u16, flow: &str, fence: u64, token: Option<&str>) -> Answer<()> {
    let fence = fence.to_string();
    let mut command = words(&["FLOW.CANCEL", flow, "FENCING", &fence]);
    if let Some(token) = token {
        command.extend(words(&["LEASE_TOKEN", token]));
    }
    command.extend(words(&["PARTITION", partition(flow)]));
    take(client::send(port, &command), ok)
}

/// `verb` for the leased Flow, under its lease's token and fence, with
/// `options`.
fn leased(port: u16, verb: &str, lease: &Lease, options: &[&str]) -> Answer<()> {
    let fence = lease.fence.to_string();
    let mut command = words(&[verb, &lease.flow, &lease.token, "FENCING", &fence]);
    command.extend(words(options));
    command.extend(words(&["PARTITION", partition(&lease.flow)]));
    take(client::send(port, &command), ok)
}

/// Extends the lease; the answer is the Flow's record.
fn extend(port: u16, lease: &Lease) -> Answer<()> {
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

/// Moves the leased Flow from running to `again`.
fn transition(port: u16, lease: &Lease) -> Answer<()> {
    let fence = lease.fence.to_string();
    let command = words(&[
        "FLOW.TRANSITION",
        &lease.flow,
        "running",
        AGAIN,
        "FENCING",
        &fence,
        "LEASE_TOKEN",
        &lease.token,
        "PARTITION",
        partition(&lease.flow),
    ]);
    take(client::send(port, &command), ok)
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
        "queued" | AGAIN => Phase::Waiting,
        "running" => Phase::Running,
        "completed" => Phase::Completed,
        "failed" => Phase::Failed,
        "cancelled" => Phase::Cancelled,
        _ => return None,
    };
    Some(Seen::Present {
        phase,
        fence: value.get("fencing_token")?.as_u64()?,
        version: value.get("version")?.as_u64()?,
    })
}

/// Each Flow's lease in the answer of a claim from the partitions `from`;
/// none when the answer names a Flow of another, which the claim cannot
/// take.
pub(crate) fn claimed(value: &Value, from: &[String]) -> Option<Vec<Lease>> {
    let leases = leases(value)?;
    let named = |lease: &Lease| from.iter().any(|name| name == partition(&lease.flow));
    let all_from = leases.iter().all(named);
    all_from.then_some(leases)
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

/// `()` for the `OK` a create and every change but an extension answer.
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
