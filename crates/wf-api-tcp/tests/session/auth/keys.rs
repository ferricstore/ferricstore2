//! Key patterns on a connection (ADR-030 step 3), as Elixir checks them: a
//! Flow command touches its Flow's partition, or its id without one, and a
//! command over every partition, or naming none, touches `*`. Each key
//! needs a pattern of the user's taking it: one granting reads for a read,
//! writes for a write. alice may read and write `p:*` and read `r:*`.

use std::sync::Arc;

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

#[test]
fn a_key_value_command_reads_or_writes_its_keys_as_elixir_lists_them() -> TestResult {
    let guarded = Guarded::new()?;
    guarded.alice(&["resetkeys", "~p:*", "%R~r:*", "+@all"])?;
    let (running, _) = serving(Arc::clone(&guarded))?;
    let mut client = Client::connect(&running)?;
    assert_eq!(auth(&mut client, "alice", "secret")?, (0, bin("OK")));
    let mut text = |args: &[&str]| -> TestResult<u16> {
        let (name, rest) = args.split_first().ok_or("a command")?;
        let (status, value) = reply(&client.call(COMMAND_EXEC, 0, 0, &exec(name, rest)?)?.body)?;
        if status == STATUS_NOPERM {
            assert_eq!(message(&value)?, bin(KEYS));
        }
        Ok(status)
    };
    // `r:*` is read only: reads pass, writes and read-writes do not.
    for allowed in [
        &["GET", "r:1"][..],
        &["MGET", "p:1", "r:1"],
        &["TTL", "r:1"],
        &["SET", "p:1", "v", "GET"],
        &["DEL", "p:1", "p:2"],
    ] {
        assert_eq!(text(allowed)?, 0, "{allowed:?}");
    }
    for refused in [
        &["SET", "r:1", "v"][..],
        &["SET", "r:1", "v", "NX"],
        &["INCR", "r:1"],
        &["DEL", "p:1", "r:1"],
        &["GET", "q:1"],
        &["EXPIRE", "r:1", "10"],
    ] {
        assert_eq!(text(refused)?, STATUS_NOPERM, "{refused:?}");
    }
    // The native opcodes and the SDK's compact MGET check alike.
    assert_eq!(typed(&mut client, 0x0101, &[("key", bin("r:1"))])?, 0);
    assert_eq!(
        typed(
            &mut client,
            0x0102,
            &[("key", bin("r:1")), ("value", bin("v"))]
        )?,
        STATUS_NOPERM
    );
    let mut mget = vec![0x94, 2, 0, 0, 0, 1, 0, 0, 0, 3];
    mget.extend_from_slice(b"q:1");
    let refused = client.call(0x0104, 0, FLAG_CUSTOM_PAYLOAD, &mget)?;
    assert_eq!(reply(&refused.body)?.0, STATUS_NOPERM);
    Ok(())
}
