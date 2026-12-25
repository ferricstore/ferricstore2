//! Session tests for compact `FLOW.COMPLETE_AND_CLAIM` (opcode `0x025C`,
//! ADR-036): handshake advertisement, happy path, partial completion errors,
//! claim service errors, pipelined bursts, and ACL enforcement.

use wf_api_tcp::frame::FLAG_CUSTOM_PAYLOAD;
use wf_api_tcp::response::{STATUS_BUSY, STATUS_ERROR, STATUS_NOPERM};

use super::typed::{Typed, at, bin, encode, map, reply, texts};
use super::{Client, TestResult, start};

const HELLO: u16 = 0x0001;
const STARTUP: u16 = 0x000C;
pub(super) const COMPLETE_AND_CLAIM: u16 = 0x025C;

fn put_u32(value: usize, out: &mut Vec<u8>) -> TestResult {
    out.extend_from_slice(&u32::try_from(value)?.to_be_bytes());
    Ok(())
}

fn put_bin(bytes: &[u8], out: &mut Vec<u8>) -> TestResult {
    put_u32(bytes.len(), out)?;
    out.extend_from_slice(bytes);
    Ok(())
}

type CompleteItem<'a> = (&'a [u8], Option<&'a [u8]>, &'a [u8], i64);
type ClaimedTuple = (Vec<u8>, Vec<u8>, Vec<u8>, i64);

fn put_opt_bin(bytes: Option<&[u8]>, out: &mut Vec<u8>) -> TestResult {
    if let Some(bytes) = bytes {
        put_bin(bytes, out)
    } else {
        out.extend_from_slice(&u32::MAX.to_be_bytes());
        Ok(())
    }
}

pub(super) fn build_request(
    items: &[CompleteItem<'_>],
    worker: &[u8],
    limit: i64,
    shape: u8,
) -> TestResult<Vec<u8>> {
    let mut body = Vec::new();
    body.push(0x9F);
    // Compact FLOW.COMPLETE_MANY section (tag 0x93 = ok_on_success).
    body.push(0x93);
    put_opt_bin(None, &mut body)?;
    body.extend_from_slice(&0_i64.to_be_bytes());
    body.push(2); // independent = true
    put_u32(items.len(), &mut body)?;
    for &(id, partition, lease_token, fence) in items {
        put_bin(id, &mut body)?;
        put_opt_bin(partition, &mut body)?;
        put_bin(lease_token, &mut body)?;
        body.extend_from_slice(&fence.to_be_bytes());
    }
    // Compact FLOW.CLAIM_DUE section (tag 0x91).
    body.push(0x91);
    put_bin(b"jobs", &mut body)?;
    put_opt_bin(Some(b"queued"), &mut body)?;
    put_bin(worker, &mut body)?;
    body.extend_from_slice(&30_000_i64.to_be_bytes());
    body.extend_from_slice(&limit.to_be_bytes());
    body.extend_from_slice(&(-1_i64).to_be_bytes()); // no blocking
    body.push(0); // reclaim_expired = false
    body.extend_from_slice(&0_i64.to_be_bytes()); // reclaim_ratio
    body.extend_from_slice(&i64::MIN.to_be_bytes()); // priority = none
    body.push(shape);
    body.push(0); // partitions = any
    Ok(body)
}

struct Cursor<'a>(&'a [u8]);

impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize) -> TestResult<&'a [u8]> {
        let (head, tail) = self
            .0
            .split_at_checked(n)
            .ok_or("truncated compact reply")?;
        self.0 = tail;
        Ok(head)
    }

    fn u8(&mut self) -> TestResult<u8> {
        Ok(self.take(1)?.first().copied().ok_or("empty")?)
    }

    fn u16(&mut self) -> TestResult<u16> {
        let bytes: [u8; 2] = self.take(2)?.try_into()?;
        Ok(u16::from_be_bytes(bytes))
    }

    fn u32(&mut self) -> TestResult<u32> {
        let bytes: [u8; 4] = self.take(4)?.try_into()?;
        Ok(u32::from_be_bytes(bytes))
    }

    fn i64(&mut self) -> TestResult<i64> {
        let bytes: [u8; 8] = self.take(8)?.try_into()?;
        Ok(i64::from_be_bytes(bytes))
    }

    fn bin(&mut self) -> TestResult<Vec<u8>> {
        let len = usize::try_from(self.u32()?)?;
        Ok(self.take(len)?.to_vec())
    }
}

#[derive(Debug, PartialEq, Eq)]
enum DecodedComplete {
    AllOk(u32),
    Items(Vec<Result<(), String>>),
    Error(u16, String),
}

#[derive(Debug, PartialEq, Eq)]
enum DecodedClaim {
    Jobs(Vec<ClaimedTuple>),
    Error(u16, String),
}

fn decode_compact_reply(body: &[u8]) -> TestResult<(DecodedComplete, DecodedClaim)> {
    let mut cursor = Cursor(body);
    let status = cursor.u16()?;
    if status != 0 {
        return Err(format!("expected status 0, got {status}").into());
    }
    let tag = cursor.u8()?;
    if tag != 0x8A {
        return Err(format!("expected tag 0x8A, got {tag:#04x}").into());
    }
    let complete = match cursor.u8()? {
        0 => DecodedComplete::AllOk(cursor.u32()?),
        1 => {
            let count = cursor.u32()?;
            let mut items = Vec::new();
            for _ in 0..count {
                match cursor.u8()? {
                    0 => items.push(Ok(())),
                    1 => items.push(Err(String::from_utf8(cursor.bin()?)?)),
                    other => return Err(format!("unknown item status {other}").into()),
                }
            }
            DecodedComplete::Items(items)
        }
        2 => {
            let err_status = cursor.u16()?;
            let message = String::from_utf8(cursor.bin()?)?;
            DecodedComplete::Error(err_status, message)
        }
        other => return Err(format!("unknown complete kind {other}").into()),
    };
    let claim = match cursor.u8()? {
        0 => {
            let count = cursor.u32()?;
            let mut jobs = Vec::new();
            for _ in 0..count {
                let id = cursor.bin()?;
                let partition = cursor.bin()?;
                let token = cursor.bin()?;
                let fence = cursor.i64()?;
                jobs.push((id, partition, token, fence));
            }
            DecodedClaim::Jobs(jobs)
        }
        1 => {
            let err_status = cursor.u16()?;
            let message = String::from_utf8(cursor.bin()?)?;
            DecodedClaim::Error(err_status, message)
        }
        other => return Err(format!("unknown claim kind {other}").into()),
    };
    if !cursor.0.is_empty() {
        return Err("trailing bytes in compact reply".into());
    }
    Ok((complete, claim))
}

#[test]
fn hello_advertises_and_startup_negotiates_complete_and_claim() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    let hello = encode(&map(&[("compression", bin("none"))]))?;
    let (status, value) = reply(&client.call(HELLO, 0, 0, &hello)?.body)?;
    assert_eq!(status, 0);
    let opcodes = at(
        &value,
        &[
            "capabilities",
            "response_codecs",
            "compact_response_opcodes",
        ],
    )?;
    assert_eq!(
        at(opcodes, &["flow_complete_and_claim_v1"])?,
        &Typed::List(vec![Typed::Int(0x025C)])
    );
    let startup = encode(&map(&[
        ("compression", bin("none")),
        ("compact_flow_responses", Typed::Bool(true)),
        (
            "compact_response_codecs",
            Typed::List(vec![
                bin("flow_claim_jobs_v1"),
                bin("flow_complete_and_claim_v1"),
                bin("ok_list_v1"),
            ]),
        ),
    ]))?;
    let (status, value) = reply(&client.call(STARTUP, 0, 0, &startup)?.body)?;
    assert_eq!(status, 0);
    let selected = texts(at(
        &value,
        &["capabilities", "response_codecs", "selected_compact"],
    )?)?;
    assert_eq!(
        selected,
        [
            "flow_claim_jobs_v1",
            "flow_complete_and_claim_v1",
            "ok_list_v1"
        ]
    );
    Ok(())
}

#[test]
fn complete_and_claim_succeeds_and_reports_partial_errors_independently() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    let body = build_request(&[(b"job-1", None, b"tok-1", 1)], b"w1", 2, 1)?;
    let frame = client.call(COMPLETE_AND_CLAIM, 1, FLAG_CUSTOM_PAYLOAD, &body)?;
    assert_eq!(frame.flags & FLAG_CUSTOM_PAYLOAD, FLAG_CUSTOM_PAYLOAD);
    let (complete, claim) = decode_compact_reply(&frame.body)?;
    assert_eq!(complete, DecodedComplete::AllOk(1));
    assert_eq!(
        claim,
        DecodedClaim::Jobs(vec![(
            b"f1".to_vec(),
            b"__flow_auto__:7".to_vec(),
            b"w1:1:1".to_vec(),
            1
        )])
    );

    // A stale lease in completions does not drop newly claimed jobs.
    let partial = build_request(
        &[
            (b"job-1", None, b"tok-1", 1),
            (b"stale-2", None, b"tok-2", 1),
        ],
        b"w2",
        1,
        1,
    )?;
    let frame = client.call(COMPLETE_AND_CLAIM, 1, FLAG_CUSTOM_PAYLOAD, &partial)?;
    let (complete, claim) = decode_compact_reply(&frame.body)?;
    assert!(matches!(
        complete,
        DecodedComplete::Items(ref items) if items.len() == 2 && items[0].is_ok() && items[1].is_err()
    ));
    assert!(matches!(claim, DecodedClaim::Jobs(ref jobs) if jobs.len() == 1));

    // A busy claim preserves successful completions.
    let busy_claim = build_request(&[(b"job-1", None, b"tok-1", 1)], b"busy-worker", 1, 1)?;
    let frame = client.call(COMPLETE_AND_CLAIM, 1, FLAG_CUSTOM_PAYLOAD, &busy_claim)?;
    let (complete, claim) = decode_compact_reply(&frame.body)?;
    assert_eq!(complete, DecodedComplete::AllOk(1));
    assert!(matches!(claim, DecodedClaim::Error(status, _) if status == STATUS_BUSY));
    Ok(())
}

/// A completion that is not independent goes together here as in
/// `FLOW.COMPLETE_MANY`, and the claim runs either way.
#[test]
fn a_batch_that_goes_together_is_refused_together_and_still_claims() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    let items: [CompleteItem<'_>; 2] = [
        (b"job-1", None, b"w:1:1", 1),
        (b"stale-2", None, b"w:1:1", 1),
    ];
    let body = |partition: &[u8], items: &[CompleteItem<'_>]| -> TestResult<Vec<u8>> {
        let whole = build_request(items, b"w1", 1, 1)?;
        // After both tags: the batch's partition, the clock and the mark.
        let (tags, rest) = whole.split_at(2);
        let (_none, rest) = rest.split_at(4);
        let (clock, rest) = rest.split_at(8);
        let mut out = tags.to_vec();
        put_bin(partition, &mut out)?;
        out.extend_from_slice(clock);
        out.push(1);
        out.extend_from_slice(rest.get(1..).unwrap_or_default());
        Ok(out)
    };
    let refused = body(b"p", &items)?;
    let frame = client.call(COMPLETE_AND_CLAIM, 1, FLAG_CUSTOM_PAYLOAD, &refused)?;
    let (complete, claim) = decode_compact_reply(&frame.body)?;
    let stale = "ERR stale flow lease".to_owned();
    assert_eq!(complete, DecodedComplete::Error(STATUS_ERROR, stale));
    assert!(matches!(claim, DecodedClaim::Jobs(ref jobs) if jobs.len() == 1));

    let good = body(b"p", items.get(..1).unwrap_or_default())?;
    let frame = client.call(COMPLETE_AND_CLAIM, 1, FLAG_CUSTOM_PAYLOAD, &good)?;
    let (complete, claim) = decode_compact_reply(&frame.body)?;
    assert_eq!(complete, DecodedComplete::AllOk(1));
    assert!(matches!(claim, DecodedClaim::Jobs(ref jobs) if jobs.len() == 1));
    Ok(())
}

#[test]
fn complete_and_claim_refuses_non_compact_and_enforces_acls() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    let bad = client.call(COMPLETE_AND_CLAIM, 1, 0, &[])?;
    let (status, _) = reply(&bad.body)?;
    assert_eq!(status, STATUS_ERROR);

    // ACL test: user with +flow.complete_many -flow.claim_due is refused with NOPERM.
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
    let body = build_request(&[(b"job-1", None, b"tok-1", 1)], b"w1", 1, 1)?;
    let refused = client.call(COMPLETE_AND_CLAIM, 1, FLAG_CUSTOM_PAYLOAD, &body)?;
    let (status, _) = reply(&refused.body)?;
    assert_eq!(status, STATUS_NOPERM);
    Ok(())
}
