//! A native claim that asks for each Flow's attributes gets them, in every
//! answer that has rows of jobs: the compact and the typed `FLOW.CLAIM_DUE`,
//! `FLOW.COMPLETE_AND_CLAIM` and a pushed batch.

use wf_api_tcp::frame::FLAG_CUSTOM_PAYLOAD;

use super::complete_claim::{COMPLETE_AND_CLAIM, build_request};
use super::handshake::negotiate;
use super::options::{CLAIM_DUE, claim_by};
use super::push::{PUSH_SUBSCRIBE, build_subscribe};
use super::typed::{bin, reply};
use super::{Client, TestResult, start};

/// `{"model": "big"}`, and a map with nothing in it.
const BIG: &[u8] = b"\x06\0\0\0\x01\0\0\0\x05model\x04\0\0\0\x03big";
const EMPTY: &[u8] = b"\x06\0\0\0\0";

/// The reply shapes with attributes: without the run state, and with it.
const WITH_ATTRIBUTES: [u8; 2] = [3, 4];

/// A compact claim by `worker` for rows of this `shape`.
fn claim(worker: &[u8], shape: u8) -> TestResult<Vec<u8>> {
    let mut body = claim_by(worker, 0, 25, -1)?;
    let Some(asked) = body.iter_mut().nth_back(1) else {
        return Err("a claim ends with its shape and its partitions".into());
    };
    *asked = shape;
    Ok(body)
}

fn assert_ends_with(body: &[u8], attributes: &[u8], what: &str) {
    assert!(
        body.ends_with(attributes),
        "{what}: {}",
        body.escape_ascii()
    );
}

#[test]
fn claimed_rows_carry_the_attributes_of_their_flows() -> TestResult {
    let running = start()?;
    for compact in [true, false] {
        let mut client = Client::connect(&running)?;
        if compact {
            negotiate(&mut client)?;
        }
        for shape in WITH_ATTRIBUTES {
            for (worker, attributes) in [(&b"tagged"[..], BIG), (b"plain", EMPTY)] {
                let body = claim(worker, shape)?;
                let answer = client.call(CLAIM_DUE, 1, FLAG_CUSTOM_PAYLOAD, &body)?;
                assert_eq!(answer.flags & FLAG_CUSTOM_PAYLOAD != 0, compact);
                let what = format!("compact {compact}, shape {shape}");
                assert_ends_with(&answer.body, attributes, &what);
            }
        }
    }
    Ok(())
}

#[test]
fn rows_without_attributes_do_not_name_any() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    for shape in [1, 2] {
        let body = claim(b"tagged", shape)?;
        let answer = client.call(CLAIM_DUE, 1, FLAG_CUSTOM_PAYLOAD, &body)?;
        assert!(!answer.body.ends_with(BIG), "shape {shape}");
        assert!(!answer.body.ends_with(EMPTY), "shape {shape}");
    }
    Ok(())
}

#[test]
fn the_claim_after_a_completion_carries_them() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    for shape in WITH_ATTRIBUTES {
        let body = build_request(&[(b"job-1", None, b"tok-1", 1)], b"tagged", 1, shape)?;
        let answer = client.call(COMPLETE_AND_CLAIM, 1, FLAG_CUSTOM_PAYLOAD, &body)?;
        assert_ends_with(&answer.body, BIG, &format!("shape {shape}"));
    }
    Ok(())
}

#[test]
fn a_pushed_batch_carries_them() -> TestResult {
    let running = start()?;
    for shape in WITH_ATTRIBUTES {
        let mut client = Client::connect(&running)?;
        let body = build_subscribe(7, 1, 1, b"tagged", shape)?;
        let accepted = client.call(PUSH_SUBSCRIBE, 1, FLAG_CUSTOM_PAYLOAD, &body)?;
        assert_eq!(reply(&accepted.body)?, (0, bin("OK")));
        let batch = client.receive()?;
        assert_ends_with(&batch.body, BIG, &format!("shape {shape}"));
    }
    Ok(())
}
