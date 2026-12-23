//! Session tests for credit-based Flow push delivery (`0x025D`–`0x0260`, ADR-037).

use wf_api_tcp::frame::{FLAG_CUSTOM_PAYLOAD, FLAG_NO_REPLY};
use wf_api_tcp::response::{STATUS_BAD_REQUEST, STATUS_ERROR, STATUS_NOPERM, STATUS_REROUTE};
use wf_api_tcp::session::Connections;

use super::typed::{Typed, at, bin, encode, map, reply, texts};
use super::{Client, Frame, TestResult, serving_connections, start};

const HELLO: u16 = 0x0001;
const PING: u16 = 0x0003;
const STARTUP: u16 = 0x000C;
pub(super) const PUSH_SUBSCRIBE: u16 = 0x025D;
pub(super) const PUSH_CREDIT: u16 = 0x025E;
const PUSH_UNSUBSCRIBE: u16 = 0x025F;
const PUSH_BATCH: u16 = 0x0260;

pub(super) type ClaimedTuple = (Vec<u8>, Vec<u8>, Vec<u8>, i64);

fn put_u32(value: usize, out: &mut Vec<u8>) -> TestResult {
    out.extend_from_slice(&u32::try_from(value)?.to_be_bytes());
    Ok(())
}

fn put_bin(bytes: &[u8], out: &mut Vec<u8>) -> TestResult {
    put_u32(bytes.len(), out)?;
    out.extend_from_slice(bytes);
    Ok(())
}

fn put_opt_bin(bytes: Option<&[u8]>, out: &mut Vec<u8>) -> TestResult {
    if let Some(bytes) = bytes {
        put_bin(bytes, out)
    } else {
        out.extend_from_slice(&u32::MAX.to_be_bytes());
        Ok(())
    }
}

pub(super) fn build_subscribe(
    sub_id: u64,
    initial_credits: u32,
    max_batch: u32,
    worker: &[u8],
    shape: u8,
) -> TestResult<Vec<u8>> {
    let mut body = Vec::new();
    body.push(0xA1);
    body.extend_from_slice(&sub_id.to_be_bytes());
    body.extend_from_slice(&initial_credits.to_be_bytes());
    body.extend_from_slice(&max_batch.to_be_bytes());
    // Embedded compact FLOW.CLAIM_DUE body (tag 0x91).
    body.push(0x91);
    put_bin(b"jobs", &mut body)?;
    put_opt_bin(Some(b"queued"), &mut body)?;
    put_bin(worker, &mut body)?;
    body.extend_from_slice(&30_000_i64.to_be_bytes());
    body.extend_from_slice(&i64::from(max_batch).to_be_bytes());
    body.extend_from_slice(&(-1_i64).to_be_bytes());
    body.push(0); // reclaim_expired = false
    body.extend_from_slice(&0_i64.to_be_bytes()); // reclaim_ratio
    body.extend_from_slice(&i64::MIN.to_be_bytes()); // priority = none
    body.push(shape);
    body.push(0); // partitions = any
    Ok(body)
}

pub(super) fn build_credit(sub_id: u64, grant: u32) -> Vec<u8> {
    let mut body = Vec::with_capacity(13);
    body.push(0xA2);
    body.extend_from_slice(&sub_id.to_be_bytes());
    body.extend_from_slice(&grant.to_be_bytes());
    body
}

fn build_unsubscribe(sub_id: u64) -> Vec<u8> {
    let mut body = Vec::with_capacity(9);
    body.push(0xA3);
    body.extend_from_slice(&sub_id.to_be_bytes());
    body
}

struct Cursor<'a>(&'a [u8]);

impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize) -> TestResult<&'a [u8]> {
        let (head, tail) = self
            .0
            .split_at_checked(n)
            .ok_or("truncated compact push reply")?;
        self.0 = tail;
        Ok(head)
    }

    fn u8(&mut self) -> TestResult<u8> {
        Ok(self.take(1)?.first().copied().ok_or("empty")?)
    }

    fn u16(&mut self) -> TestResult<u16> {
        Ok(u16::from_be_bytes(self.take(2)?.try_into()?))
    }

    fn u32(&mut self) -> TestResult<u32> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into()?))
    }

    fn u64(&mut self) -> TestResult<u64> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into()?))
    }

    fn i64(&mut self) -> TestResult<i64> {
        Ok(i64::from_be_bytes(self.take(8)?.try_into()?))
    }

    fn bin(&mut self) -> TestResult<Vec<u8>> {
        let len = usize::try_from(self.u32()?)?;
        Ok(self.take(len)?.to_vec())
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum DecodedPush {
    Jobs(u64, Vec<ClaimedTuple>),
    Terminated(u64, u16, String),
}

pub(super) fn decode_push_batch(frame: &Frame) -> TestResult<DecodedPush> {
    assert_eq!(
        (frame.lane, frame.opcode, frame.request_id),
        (0, PUSH_BATCH, 0)
    );
    assert_eq!(frame.flags & FLAG_CUSTOM_PAYLOAD, FLAG_CUSTOM_PAYLOAD);
    let mut cursor = Cursor(&frame.body);
    assert_eq!(cursor.u16()?, 0);
    assert_eq!(cursor.u8()?, 0x8B);
    let sub_id = cursor.u64()?;
    match cursor.u8()? {
        0 => {
            let count = cursor.u32()?;
            let mut jobs = Vec::with_capacity(usize::try_from(count)?);
            for _ in 0..count {
                jobs.push((cursor.bin()?, cursor.bin()?, cursor.bin()?, cursor.i64()?));
            }
            assert!(cursor.0.is_empty(), "trailing bytes: {:?}", cursor.0);
            Ok(DecodedPush::Jobs(sub_id, jobs))
        }
        1 => {
            let status = cursor.u16()?;
            let msg = String::from_utf8(cursor.bin()?)?;
            assert!(cursor.0.is_empty(), "trailing bytes: {:?}", cursor.0);
            Ok(DecodedPush::Terminated(sub_id, status, msg))
        }
        other => Err(format!("unexpected push batch kind {other}").into()),
    }
}

fn negotiate(client: &mut Client) -> TestResult<Typed> {
    let startup = encode(&map(&[
        ("compression", bin("none")),
        ("compact_flow_responses", Typed::Bool(true)),
        (
            "compact_response_codecs",
            Typed::List(vec![bin("flow_push_batch_v1")]),
        ),
    ]))?;
    let frame = client.call(STARTUP, 0, 0, &startup)?;
    let (status, value) = reply(&frame.body)?;
    assert_eq!(status, 0);
    Ok(value)
}

#[test]
fn handshake_advertises_and_startup_selects_flow_push_batch() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    let hello = client.call(HELLO, 0, 0, &encode(&map(&[("compression", bin("none"))]))?)?;
    let (status, value) = reply(&hello.body)?;
    assert_eq!(status, 0);
    let codecs = at(
        &value,
        &[
            "capabilities",
            "response_codecs",
            "compact_response_opcodes",
        ],
    )?;
    assert_eq!(
        at(codecs, &["flow_push_batch_v1"])?,
        &Typed::List(vec![Typed::Int(i64::from(PUSH_BATCH))])
    );
    let startup = negotiate(&mut client)?;
    let selected = texts(at(
        &startup,
        &["capabilities", "response_codecs", "selected_compact"],
    )?)?;
    assert_eq!(selected, ["flow_push_batch_v1"]);
    Ok(())
}

#[test]
fn push_subscribe_credit_no_reply_and_unsubscribe() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    negotiate(&mut client)?;

    // Subscribe with 5 credits and max_batch 2 -> expects OK + batches of 2, 2, 1.
    let sub_body = build_subscribe(42, 5, 2, b"multi", 1)?;
    let ok = client.call(PUSH_SUBSCRIBE, 1, FLAG_CUSTOM_PAYLOAD, &sub_body)?;
    assert_eq!(reply(&ok.body)?, (0, bin("OK")));

    let mut counts = Vec::new();
    for _ in 0..3 {
        let frame = client.receive()?;
        match decode_push_batch(&frame)? {
            DecodedPush::Jobs(sub_id, jobs) => {
                assert_eq!(sub_id, 42);
                counts.push(jobs.len());
            }
            other @ DecodedPush::Terminated(..) => {
                return Err(format!("expected jobs, got {other:?}").into());
            }
        }
    }
    assert_eq!(counts, vec![2, 2, 1]);

    // Grant 3 more credits with FLAG_NO_REPLY -> no OK reply, followed by batches 2, 1 and a PING.
    client.send(
        PUSH_CREDIT,
        1,
        FLAG_CUSTOM_PAYLOAD | FLAG_NO_REPLY,
        &build_credit(42, 3),
    )?;
    let ping_id = client.send(PING, 0, 0, &[])?;

    let mut refill_counts = Vec::new();
    let mut got_pong = false;
    while !got_pong || refill_counts.iter().sum::<usize>() < 3 {
        let frame = client.receive()?;
        if frame.request_id == ping_id {
            assert_eq!(reply(&frame.body)?, (0, bin("PONG")));
            got_pong = true;
        } else {
            match decode_push_batch(&frame)? {
                DecodedPush::Jobs(sub_id, jobs) => {
                    assert_eq!(sub_id, 42);
                    refill_counts.push(jobs.len());
                }
                other @ DecodedPush::Terminated(..) => {
                    return Err(format!("expected jobs, got {other:?}").into());
                }
            }
        }
    }
    assert_eq!(refill_counts, vec![2, 1]);

    // Unsubscribe (twice, idempotent) then verify credit fails as unknown.
    let unsub = build_unsubscribe(42);
    let r1 = client.call(PUSH_UNSUBSCRIBE, 1, FLAG_CUSTOM_PAYLOAD, &unsub)?;
    assert_eq!(reply(&r1.body)?, (0, bin("OK")));
    let r2 = client.call(PUSH_UNSUBSCRIBE, 1, FLAG_CUSTOM_PAYLOAD, &unsub)?;
    assert_eq!(reply(&r2.body)?, (0, bin("OK")));

    let unknown = client.call(PUSH_CREDIT, 1, FLAG_CUSTOM_PAYLOAD, &build_credit(42, 1))?;
    let (status, _) = reply(&unknown.body)?;
    assert_eq!(status, STATUS_ERROR);
    Ok(())
}

#[test]
fn push_service_error_emits_terminated_frame_and_cleans_up() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    negotiate(&mut client)?;

    let sub_body = build_subscribe(7, 2, 2, b"reroute-worker", 1)?;
    let ok = client.call(PUSH_SUBSCRIBE, 1, FLAG_CUSTOM_PAYLOAD, &sub_body)?;
    assert_eq!(reply(&ok.body)?, (0, bin("OK")));

    let frame = client.receive()?;
    match decode_push_batch(&frame)? {
        DecodedPush::Terminated(sub_id, status, _) => {
            assert_eq!(sub_id, 7);
            assert_eq!(status, STATUS_REROUTE);
        }
        other @ DecodedPush::Jobs(..) => {
            return Err(format!("expected terminated, got {other:?}").into());
        }
    }

    // Terminated subscription was removed from the registry.
    let credit = client.call(PUSH_CREDIT, 1, FLAG_CUSTOM_PAYLOAD, &build_credit(7, 1))?;
    let (status, _) = reply(&credit.body)?;
    assert_eq!(status, STATUS_ERROR);
    Ok(())
}

#[test]
fn push_validation_errors_are_rejected() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    negotiate(&mut client)?;

    // Zero subscription_id.
    let r = client.call(
        PUSH_SUBSCRIBE,
        1,
        FLAG_CUSTOM_PAYLOAD,
        &build_subscribe(0, 1, 1, b"w", 1)?,
    )?;
    assert_eq!(reply(&r.body)?.0, STATUS_ERROR);

    // Zero max_batch.
    let r = client.call(
        PUSH_SUBSCRIBE,
        1,
        FLAG_CUSTOM_PAYLOAD,
        &build_subscribe(1, 1, 0, b"w", 1)?,
    )?;
    assert_eq!(reply(&r.body)?.0, STATUS_ERROR);

    // Non-compact request rejected.
    let r = client.call(PUSH_SUBSCRIBE, 1, 0, &encode(&map(&[]))?)?;
    assert_eq!(reply(&r.body)?.0, STATUS_ERROR);

    // Duplicate active subscription_id rejected.
    let ok = client.call(
        PUSH_SUBSCRIBE,
        1,
        FLAG_CUSTOM_PAYLOAD,
        &build_subscribe(9, 0, 1, b"w", 1)?,
    )?;
    assert_eq!(reply(&ok.body)?, (0, bin("OK")));
    let dup = client.call(
        PUSH_SUBSCRIBE,
        1,
        FLAG_CUSTOM_PAYLOAD,
        &build_subscribe(9, 0, 1, b"w", 1)?,
    )?;
    assert_eq!(reply(&dup.body)?.0, STATUS_ERROR);
    Ok(())
}

#[test]
fn push_subscribe_requires_flow_claim_due_acl() -> TestResult {
    let guarded = super::auth::Guarded::new()?;
    guarded.alice(&[
        "on",
        "#pbkdf2-sha256$1$AA$AA",
        "+flow.complete_many",
        "-flow.claim_due",
        "~*",
    ])?;
    let (authed, _guarded) = super::auth::serving(guarded)?;
    let mut client = Client::connect(&authed)?;
    let (status, _) = super::auth::auth(&mut client, "alice", "secret")?;
    assert_eq!(status, 0);

    let body = build_subscribe(1, 1, 1, b"w", 1)?;
    let frame = client.call(PUSH_SUBSCRIBE, 1, FLAG_CUSTOM_PAYLOAD, &body)?;
    let (status, _) = reply(&frame.body)?;
    assert_eq!(status, STATUS_NOPERM);
    Ok(())
}

#[test]
fn a_governed_subscription_waits_for_work_and_credit_instead_of_stopping() -> TestResult {
    // The node does not park a governed claim: it answers with no Flows when
    // none is due and refuses a claim for more Flows than its limit has
    // credits free, as Elixir does. A subscription keeps asking, for fewer
    // Flows each time it is refused, until a Flow comes.
    let running = start()?;
    let mut client = Client::connect(&running)?;
    negotiate(&mut client)?;
    let sub_body = build_subscribe(9, 8, 8, b"governed", 1)?;
    let ok = client.call(PUSH_SUBSCRIBE, 1, FLAG_CUSTOM_PAYLOAD, &sub_body)?;
    assert_eq!(reply(&ok.body)?, (0, bin("OK")));
    let pushed = decode_push_batch(&client.receive()?)?;
    let DecodedPush::Jobs(9, jobs) = pushed else {
        return Err(format!("expected one job, got {pushed:?}").into());
    };
    assert_eq!(jobs.len(), 1);
    Ok(())
}

#[test]
fn a_batch_over_the_response_limit_ends_its_subscription() -> TestResult {
    // A batch the connection may not send ends the subscription with the
    // reason, as a pulled claim answers it, instead of going quiet.
    let running = serving_connections(Connections {
        max_response_bytes: 16_384,
        ..Connections::default()
    })?;
    let mut client = Client::connect(&running)?;
    negotiate(&mut client)?;
    let sub_body = build_subscribe(11, 1_000, 1_000, b"multi", 1)?;
    let ok = client.call(PUSH_SUBSCRIBE, 1, FLAG_CUSTOM_PAYLOAD, &sub_body)?;
    assert_eq!(reply(&ok.body)?, (0, bin("OK")));
    let pushed = decode_push_batch(&client.receive()?)?;
    let DecodedPush::Terminated(11, status, message) = pushed else {
        return Err(format!("expected the subscription to end, got {pushed:?}").into());
    };
    assert_eq!(status, STATUS_BAD_REQUEST);
    assert_eq!(message, "ERR native response byte limit exceeded");
    Ok(())
}
