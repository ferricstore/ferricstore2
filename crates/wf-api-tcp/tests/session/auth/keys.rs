//! Key patterns on a connection (ADR-030 step 3), as Elixir checks them: a
//! Flow command touches its Flow's partition, or its id without one, and a
//! command over every partition, or naming none, touches `*`. Each key
//! needs a pattern of the user's taking it: one granting reads for a read,
//! writes for a write. alice may read and write `p:*` and read `r:*`.

use std::io::Write;

use wf_api_tcp::frame::FLAG_CUSTOM_PAYLOAD;

use super::super::compact_create::{Batch, INDEPENDENT, body};
use super::super::handshake::negotiate;
use super::super::pipeline_rules::{command, items, pipeline};
use super::super::queue::SDK_COMPLETE_MANY;
use super::super::typed::{Typed, bin, encode, map, reply};
use super::super::{Client, Running, TestResult};
use super::{COMMAND_EXEC, Guarded, STATUS_NOPERM, auth, exec, message, serving};

const CREATE: u16 = 0x0201;
const GET: u16 = 0x0202;
const CLAIM_DUE: u16 = 0x0203;
const COMPLETE: u16 = 0x0204;
const TRANSITION: u16 = 0x0205;
const RELEASE: u16 = 0x0261;
const RETRY: u16 = 0x0206;
const FAIL: u16 = 0x0207;
const CANCEL: u16 = 0x0208;
const HISTORY: u16 = 0x020A;
const VALUE_PUT: u16 = 0x020B;
const CREATE_MANY: u16 = 0x020F;
const COMPLETE_MANY: u16 = 0x0210;
const PIPELINE: u16 = 0x000E;

const KEYS: &str =
    "NOPERM this user has no permissions to access one of the keys mentioned in the command";

/// A node where alice may read and write `p:*` and read `r:*`, and alice
/// signed in.
fn scoped() -> TestResult<(Running, Client)> {
    let guarded = Guarded::new()?;
    guarded.alice(&["resetkeys", "~p:*", "%R~r:*"])?;
    let (running, _) = serving(guarded)?;
    let mut client = Client::connect(&running)?;
    assert_eq!(auth(&mut client, "alice", "secret")?, (0, bin("OK")));
    Ok((running, client))
}

fn typed(client: &mut Client, opcode: u16, entries: &[(&str, Typed)]) -> TestResult<u16> {
    let (status, value) = reply(&client.call(opcode, 0, 0, &encode(&map(entries))?)?.body)?;
    if status == STATUS_NOPERM {
        assert_eq!(message(&value)?, bin(KEYS));
    }
    Ok(status)
}

fn create(id: &str, partition: Option<&str>) -> Vec<(&'static str, Typed)> {
    let mut entries = vec![
        ("id", bin(id)),
        ("type", bin("jobs")),
        ("state", bin("queued")),
    ];
    if let Some(partition) = partition {
        entries.push(("partition_key", bin(partition)));
    }
    entries
}

#[test]
fn a_flow_command_touches_its_partition_or_its_id() -> TestResult {
    let (_running, mut client) = scoped()?;
    assert_eq!(typed(&mut client, CREATE, &create("f1", Some("p:1")))?, 0);
    assert_eq!(
        typed(&mut client, CREATE, &create("f1", Some("q:1")))?,
        STATUS_NOPERM
    );
    assert_eq!(
        typed(&mut client, CREATE, &create("p:f2", None))?,
        0,
        "by id"
    );
    assert_eq!(
        typed(&mut client, CREATE, &create("f3", None))?,
        STATUS_NOPERM
    );
    assert_eq!(
        typed(&mut client, CREATE, &create("p:f4", Some("GLOBAL")))?,
        STATUS_NOPERM,
        "GLOBAL is every partition"
    );
    // `%R~r:*` grants reads only.
    let read = [("id", bin("f1")), ("partition_key", bin("r:1"))];
    assert_eq!(typed(&mut client, GET, &read)?, 0);
    assert_eq!(
        typed(&mut client, CREATE, &create("f1", Some("r:1")))?,
        STATUS_NOPERM
    );
    // A read without a partition touches `*`.
    assert_eq!(
        typed(&mut client, GET, &[("id", bin("p:f2"))])?,
        STATUS_NOPERM
    );
    Ok(())
}

#[test]
fn text_and_pipelined_commands_are_checked_alike() -> TestResult {
    let (_running, mut client) = scoped()?;
    let mut text = |args: &[&str]| -> TestResult<u16> {
        let body = exec("FLOW.GET", args)?;
        Ok(reply(&client.call(COMMAND_EXEC, 0, 0, &body)?.body)?.0)
    };
    assert_eq!(text(&["f1", "PARTITION", "p:1"])?, 0);
    assert_eq!(text(&["f1", "PARTITION", "q:1"])?, STATUS_NOPERM);
    assert_eq!(text(&["f1"])?, STATUS_NOPERM);
    let get = |request, partition: &str| {
        command(
            i64::from(GET),
            request,
            map(&[("id", bin("f1")), ("partition_key", bin(partition))]),
        )
    };
    let text_get = command(
        i64::from(COMMAND_EXEC),
        3,
        map(&[
            ("command", bin("FLOW.GET")),
            ("args", Typed::List(vec![bin("f1")])),
        ]),
    );
    let body = pipeline(None, vec![get(1, "p:1"), get(2, "q:1"), text_get])?;
    let statuses: Vec<Typed> = items(&client.call(PIPELINE, 0, 0, &body)?.body)?
        .into_iter()
        .map(|(status, _)| status)
        .collect();
    assert_eq!(
        statuses,
        [bin("ok"), bin("noperm"), bin("noperm")],
        "each item on its own"
    );
    Ok(())
}

/// Writes `frames` in one write, so the server reads them as one buffered
/// burst and takes its coalesced dispatch, and returns each reply's status.
pub(super) fn burst(client: &mut Client, frames: &[(u16, Vec<u8>)]) -> TestResult<Vec<u16>> {
    let mut out = Vec::new();
    let mut ids = Vec::new();
    for (opcode, body) in frames {
        let id = client.next_id;
        client.next_id += 1;
        out.extend_from_slice(b"FSNP\x01\x00");
        out.extend_from_slice(&0_u32.to_be_bytes());
        out.extend_from_slice(&opcode.to_be_bytes());
        out.extend_from_slice(&id.to_be_bytes());
        out.extend_from_slice(&u32::try_from(body.len())?.to_be_bytes());
        out.extend_from_slice(body);
        ids.push(id);
    }
    client.stream.write_all(&out)?;
    let mut statuses = Vec::new();
    for id in ids {
        let frame = client.receive()?;
        assert_eq!(frame.request_id, id);
        let (status, value) = reply(&frame.body)?;
        if status == STATUS_NOPERM {
            assert_eq!(message(&value)?, bin(KEYS));
        }
        statuses.push(status);
    }
    Ok(statuses)
}

/// Back-to-back Flow frames in one read are dispatched together; each is
/// still checked on its own, so one outside the user's keys is refused
/// without refusing or letting through its neighbours.
#[test]
fn frames_read_in_one_burst_are_checked_one_by_one() -> TestResult {
    let (_running, mut client) = scoped()?;
    let typed_body = |entries: &[(&str, Typed)]| encode(&map(entries));
    let creates = [
        (CREATE, typed_body(&create("b1", Some("p:1")))?),
        (CREATE, typed_body(&create("b2", Some("q:1")))?),
        (CREATE, typed_body(&create("b3", Some("p:2")))?),
        (CREATE, typed_body(&create("b4", None))?),
    ];
    assert_eq!(
        burst(&mut client, &creates)?,
        [0, STATUS_NOPERM, 0, STATUS_NOPERM]
    );
    let get = |id: &str, partition: &str| {
        typed_body(&[("id", bin(id)), ("partition_key", bin(partition))])
    };
    let gets = [
        (GET, get("b1", "p:1")?),
        (GET, get("b2", "q:1")?),
        (GET, get("r1", "r:1")?),
        (GET, typed_body(&[("id", bin("p:b5"))])?),
    ];
    assert_eq!(
        burst(&mut client, &gets)?,
        [0, STATUS_NOPERM, 0, STATUS_NOPERM]
    );
    let histories = [
        (HISTORY, get("b1", "p:1")?),
        (HISTORY, get("b2", "q:1")?),
        (HISTORY, get("r1", "r:1")?),
        (HISTORY, typed_body(&[("id", bin("p:b5"))])?),
    ];
    assert_eq!(
        burst(&mut client, &histories)?,
        [0, STATUS_NOPERM, 0, STATUS_NOPERM]
    );
    // A write under a read-only pattern, between allowed writes.
    let mixed = [
        (CREATE, typed_body(&create("b6", Some("p:3")))?),
        (CREATE, typed_body(&create("b7", Some("r:1")))?),
        (CREATE, typed_body(&create("b8", Some("p:4")))?),
    ];
    assert_eq!(burst(&mut client, &mixed)?, [0, STATUS_NOPERM, 0]);
    Ok(())
}

/// Fast-path typed mutations (`FLOW.COMPLETE`, `FLOW.TRANSITION`,
/// `FLOW.RETRY`, `FLOW.FAIL`, `FLOW.CANCEL`), `FLOW.VALUE.PUT`, and packed
/// typed `FLOW.CLAIM_DUE` (`return: "jobs"`) check ACL key patterns per frame
/// even when sent together in one TCP burst.
#[test]
fn fast_typed_mutations_value_put_and_claim_are_checked_in_a_burst() -> TestResult {
    let (_running, mut client) = scoped()?;
    let typed_body = |entries: &[(&str, Typed)]| encode(&map(entries));
    let mut_frame = |opcode: u16, id: &str, part: &str, extra: &[(&str, Typed)]| {
        let mut entries = vec![
            ("id", bin(id)),
            ("partition_key", bin(part)),
            ("lease_token", bin("tok")),
            ("fencing_token", Typed::Int(1)),
        ];
        entries.extend_from_slice(extra);
        Ok::<_, Box<dyn std::error::Error>>((opcode, typed_body(&entries)?))
    };
    let tr_extra = [("from_state", bin("running")), ("to_state", bin("next"))];
    let val_frame = |part: &str| {
        Ok::<_, Box<dyn std::error::Error>>((
            VALUE_PUT,
            typed_body(&[("value", bin("v")), ("partition_key", bin(part))])?,
        ))
    };
    let claim_frame = |part: &str| {
        Ok::<_, Box<dyn std::error::Error>>((
            CLAIM_DUE,
            typed_body(&[
                ("type", bin("jobs")),
                ("worker", bin("w1")),
                ("limit", Typed::Int(1)),
                ("return", bin("jobs")),
                ("partition_key", bin(part)),
            ])?,
        ))
    };

    // Allowed frames touch `p:*` (status 0 on the guarded service); refused
    // frames touch `q:*` or read-only `r:*` and must be rejected with
    // STATUS_NOPERM.
    let frames = [
        mut_frame(COMPLETE, "f1", "p:1", &[])?,
        mut_frame(COMPLETE, "f1", "q:1", &[])?,
        mut_frame(TRANSITION, "f1", "p:1", &tr_extra)?,
        mut_frame(TRANSITION, "f1", "r:1", &tr_extra)?,
        mut_frame(RETRY, "f1", "p:1", &[])?,
        mut_frame(RETRY, "f1", "q:1", &[])?,
        mut_frame(RELEASE, "f1", "p:1", &[])?,
        mut_frame(RELEASE, "f1", "q:1", &[])?,
        mut_frame(FAIL, "f1", "p:1", &[])?,
        mut_frame(FAIL, "f1", "r:1", &[])?,
        mut_frame(CANCEL, "f1", "p:1", &[])?,
        mut_frame(CANCEL, "f1", "q:1", &[])?,
        val_frame("p:1")?,
        val_frame("q:1")?,
        val_frame("r:1")?,
        claim_frame("p:1")?,
        claim_frame("q:1")?,
    ];
    let statuses = burst(&mut client, &frames)?;
    assert_eq!(
        statuses,
        [
            0,
            STATUS_NOPERM,
            0,
            STATUS_NOPERM,
            0,
            STATUS_NOPERM,
            0,
            STATUS_NOPERM,
            0,
            STATUS_NOPERM,
            0,
            STATUS_NOPERM,
            0,
            STATUS_NOPERM,
            STATUS_NOPERM,
            0,
            STATUS_NOPERM,
        ]
    );
    Ok(())
}

#[test]
fn claims_and_batches_touch_every_partition_they_name() -> TestResult {
    let (_running, mut client) = scoped()?;
    let claim = |partition: Option<&str>| {
        let mut entries = vec![
            ("type", bin("jobs")),
            ("worker", bin("w")),
            ("lease_ms", Typed::Int(1_000)),
            ("limit", Typed::Int(1)),
        ];
        if let Some(partition) = partition {
            entries.push(("partition_key", bin(partition)));
        }
        entries
    };
    assert_eq!(typed(&mut client, CLAIM_DUE, &claim(Some("p:1")))?, 0);
    assert_eq!(
        typed(&mut client, CLAIM_DUE, &claim(Some("q:1")))?,
        STATUS_NOPERM
    );
    assert_eq!(
        typed(&mut client, CLAIM_DUE, &claim(None))?,
        STATUS_NOPERM,
        "a claim naming no partition takes from any"
    );
    // A typed batch, each item by its id.
    let batch = |ids: &[&str]| -> Vec<(&'static str, Typed)> {
        vec![
            ("type", bin("jobs")),
            ("state", bin("queued")),
            ("independent", Typed::Bool(true)),
            (
                "items",
                Typed::List(ids.iter().map(|id| Typed::List(vec![bin(id)])).collect()),
            ),
        ]
    };
    assert_eq!(typed(&mut client, CREATE_MANY, &batch(&["p:a", "p:b"]))?, 0);
    assert_eq!(
        typed(&mut client, CREATE_MANY, &batch(&["p:a", "z"]))?,
        STATUS_NOPERM,
        "one item outside refuses the batch"
    );
    // The SDK's compact frames, by each item's partition.
    negotiate(&mut client)?;
    let mut compact = |items: &[&[&str]]| -> TestResult<u16> {
        let frame = body(0x9E, Batch::Absent, INDEPENDENT, true, items)?;
        let answer = client.call(CREATE_MANY, 1, FLAG_CUSTOM_PAYLOAD, &frame)?;
        Ok(reply(&answer.body).map_or(0, |(status, _)| status))
    };
    assert_eq!(compact(&[&["a", "p:1", "x"]])?, 0);
    assert_eq!(
        compact(&[&["a", "p:1", "x"], &["b", "q:1", "y"]])?,
        STATUS_NOPERM
    );
    let completed = client.call(COMPLETE_MANY, 1, FLAG_CUSTOM_PAYLOAD, SDK_COMPLETE_MANY)?;
    assert_eq!(
        reply(&completed.body)?.0,
        STATUS_NOPERM,
        "the SDK's completions name Flows outside p:*"
    );
    Ok(())
}
