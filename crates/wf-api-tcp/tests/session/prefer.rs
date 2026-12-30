//! A compact claim names the partitions it prefers (ADR-050), by bit 7 of its
//! partition mode, and the states, by bit 6 (ADR-066): then come the window and
//! the names of each, in `FLOW.CLAIM_DUE` and in the claims inside
//! `FLOW.COMPLETE_AND_CLAIM` and `FLOW.PUSH.SUBSCRIBE`.

use wf_api_tcp::frame::FLAG_CUSTOM_PAYLOAD;
use wf_api_tcp::request::ClaimShape;
use wf_api_tcp::response::{self, ClaimedJob, STATUS_ERROR};

use super::complete_claim::{COMPLETE_AND_CLAIM, build_request};
use super::options::{CLAIM_DUE, claim_by, refusal};
use super::push::{PUSH_SUBSCRIBE, build_subscribe};
use super::typed::{Typed, at, bin, encode, map, reply};
use super::{Client, TestResult, start};

const HELLO: u16 = 0x0001;

fn name(out: &mut Vec<u8>, bytes: &[u8]) -> TestResult {
    out.extend_from_slice(&u32::try_from(bytes.len())?.to_be_bytes());
    out.extend_from_slice(bytes);
    Ok(())
}

/// What a claim sends after its reply shape: the partitions with bit 7 set,
/// the window and the preferred names.
fn preferring(partitions: &[&str], window_ms: i64, preferred: &[&str]) -> TestResult<Vec<u8>> {
    let mut out = Vec::new();
    match partitions {
        [] => out.push(0x80),
        [one] => {
            out.push(0x81);
            name(&mut out, one.as_bytes())?;
        }
        many => {
            out.push(0x82);
            out.extend_from_slice(&u32::try_from(many.len())?.to_be_bytes());
            for one in many {
                name(&mut out, one.as_bytes())?;
            }
        }
    }
    out.extend_from_slice(&window_ms.to_be_bytes());
    out.extend_from_slice(&u32::try_from(preferred.len())?.to_be_bytes());
    for one in preferred {
        name(&mut out, one.as_bytes())?;
    }
    Ok(out)
}

/// [`preferring`] with bit 6 set and `states` after it; without bit 7 when no
/// partition is preferred.
fn with_states(
    partitions: &[&str],
    window_ms: i64,
    (preferred, states): (&[&str], &[&str]),
) -> TestResult<Vec<u8>> {
    let mut out = preferring(partitions, window_ms, preferred)?;
    let mode = out.first_mut().ok_or("no partition mode")?;
    *mode |= 0x40;
    if preferred.is_empty() {
        *mode &= !0x80;
        // The empty count of partitions goes with its bit.
        out.truncate(out.len().saturating_sub(4));
    }
    out.extend_from_slice(&u32::try_from(states.len())?.to_be_bytes());
    for one in states {
        name(&mut out, one.as_bytes())?;
    }
    Ok(out)
}

/// `body` ends with the partition mode `0`; it now ends with `preference`.
fn ending(mut body: Vec<u8>, preference: &[u8]) -> TestResult<Vec<u8>> {
    if body.pop() != Some(0) {
        return Err("the claim does not end with its partition mode".into());
    }
    body.extend_from_slice(preference);
    Ok(body)
}

/// Worker `prefers` answers with its preference as the run state.
fn claim(preference: &[u8]) -> TestResult<Vec<u8>> {
    ending(claim_by(b"prefers", 0, 25, -1)?, preference)
}

fn echoed(run_state: &str) -> TestResult<Vec<u8>> {
    let job = ClaimedJob {
        id: b"f1",
        partition: b"__flow_auto__:7",
        lease_token: b"prefers:1:1",
        fencing_token: 1,
        run_state: run_state.as_bytes(),
        attributes: &[],
    };
    Ok(response::typed_claim_jobs(&[job], ClaimShape::JobsState)?)
}

#[test]
fn a_preference_reaches_the_service() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    for (partitions, window_ms, preferred, run_state) in [
        (&["ANY"][..], -1, &["m-b", "m-a"][..], "60000:m-b,m-a"),
        (&["m-a", "m-b"], 250, &["m-b"], "250:m-b"),
        (&["m-a"], 1, &["m-a", "m-a"], "1:m-a"),
        (&[], -1, &["__flow_auto__:7"], "60000:__flow_auto__:7"),
        (&["ANY"], -1, &[], "none"),
    ] {
        let body = claim(&preferring(partitions, window_ms, preferred)?)?;
        let reply = client.call(CLAIM_DUE, 1, FLAG_CUSTOM_PAYLOAD, &body)?;
        assert_eq!(reply.body, echoed(run_state)?, "{run_state}");
    }
    // A claim without bit 7 prefers nothing.
    let plain = claim_by(b"prefers", 0, 25, -1)?;
    let reply = client.call(CLAIM_DUE, 1, FLAG_CUSTOM_PAYLOAD, &plain)?;
    assert_eq!(reply.body, echoed("none")?);
    Ok(())
}

#[test]
fn a_wrong_preference_is_refused() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    assert_eq!(
        refusal(&mut client, &claim(&preferring(&[], -1, &["model-a"])?)?)?,
        "ERR flow prefer_partitions names 'model-a', which this claim does not take from; claim \
         partition_key ANY or list it in partition_keys"
    );
    assert_eq!(
        refusal(&mut client, &claim(&preferring(&["ANY"], 0, &["a"])?)?)?,
        "ERR flow prefer_window_ms must be a positive integer"
    );
    let whole = preferring(&["ANY"], -1, &["a"])?;
    let (cut, _) = whole.split_at(whole.len().saturating_sub(1));
    let long = [whole.as_slice(), &[0]].concat();
    for broken in [cut, &long, &[0x83], &[0x80]] {
        assert_eq!(
            refusal(&mut client, &claim(broken)?)?,
            "ERR native compact FLOW.CLAIM_DUE payload is invalid"
        );
    }
    Ok(())
}

#[test]
fn preferred_states_reach_the_service() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    for (partitions, window_ms, preferred, run_state) in [
        (
            &["ANY"][..],
            -1,
            (&[][..], &["render", "letter"][..]),
            "60000:;render,letter",
        ),
        (
            &["m-a", "m-b"],
            250,
            (&["m-b"], &["render"]),
            "250:m-b;render",
        ),
        (&[], 1, (&[], &["a", "a"]), "1:;a"),
        (&["ANY"], -1, (&["m"], &[]), "60000:m"),
        (&["ANY"], -1, (&[], &[]), "none"),
    ] {
        let body = claim(&with_states(partitions, window_ms, preferred)?)?;
        let reply = client.call(CLAIM_DUE, 1, FLAG_CUSTOM_PAYLOAD, &body)?;
        assert_eq!(reply.body, echoed(run_state)?, "{run_state}");
    }
    Ok(())
}

#[test]
fn wrong_preferred_states_are_refused() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    assert_eq!(
        refusal(
            &mut client,
            &claim(&with_states(&[], -1, (&[], &["running"]))?)?
        )?,
        "ERR flow prefer_states names 'running', which this claim does not take from; claim \
         state ANY or list it in states"
    );
    let whole = with_states(&["ANY"], -1, (&["a"], &["b"]))?;
    let (cut, _) = whole.split_at(whole.len().saturating_sub(1));
    let long = [whole.as_slice(), &[0]].concat();
    // It ends after the preferred partitions, where the states are to follow.
    let mut no_states = preferring(&["ANY"], -1, &["a"])?;
    if let Some(mode) = no_states.first_mut() {
        *mode |= 0x40;
    }
    for broken in [cut, &long, &no_states, &[0x43], &[0x40], &[0xC0], &[0x20]] {
        assert_eq!(
            refusal(&mut client, &claim(broken)?)?,
            "ERR native compact FLOW.CLAIM_DUE payload is invalid"
        );
    }
    // Eight and eight are 64 pairs; nine and eight are not.
    let each: Vec<String> = (0..9).map(|index| format!("n{index}")).collect();
    let each: Vec<&str> = each.iter().map(String::as_str).collect();
    let (eight, _) = each.split_at(8);
    let most = claim(&with_states(&["ANY"], -1, (eight, eight))?)?;
    let reply = client.call(CLAIM_DUE, 1, FLAG_CUSTOM_PAYLOAD, &most)?;
    let listed = eight.join(",");
    assert_eq!(reply.body, echoed(&format!("60000:{listed};{listed}"))?);
    assert_eq!(
        refusal(
            &mut client,
            &claim(&with_states(&["ANY"], -1, (&each, eight))?)?
        )?,
        "ERR flow prefer_partitions times prefer_states exceeds maximum 64"
    );
    let many = ["s"; 65];
    assert_eq!(
        refusal(&mut client, &claim(&with_states(&[], -1, (&[], &many))?)?)?,
        "ERR flow prefer_states exceeds maximum 16"
    );
    Ok(())
}

#[test]
fn the_claims_inside_other_commands_carry_one() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    // These claims take from `queued` alone.
    let good = with_states(&["ANY"], -1, (&["m-b"], &["queued"]))?;
    let outside = [
        (
            preferring(&["m-a"], -1, &["m-b"])?,
            "ERR flow prefer_partitions names 'm-b'",
        ),
        (
            with_states(&["ANY"], -1, (&["m-b"], &["render"]))?,
            "ERR flow prefer_states names 'render'",
        ),
    ];
    for (opcode, body) in [
        (
            COMPLETE_AND_CLAIM,
            build_request(&[(b"f1", None, b"w:1:1", 1)], b"prefers", 1, 2)?,
        ),
        (PUSH_SUBSCRIBE, build_subscribe(7, 1, 1, b"prefers", 2)?),
    ] {
        for (outside, refused) in &outside {
            let sent = ending(body.clone(), outside)?;
            let answer = client.call(opcode, 1, FLAG_CUSTOM_PAYLOAD, &sent)?;
            let (status, value) = reply(&answer.body)?;
            assert_eq!(status, STATUS_ERROR);
            let Typed::Bin(message) = at(&value, &["message"])? else {
                return Err("no message".into());
            };
            let message = String::from_utf8_lossy(message);
            assert!(message.starts_with(refused), "{message}");
        }
        let sent = ending(body, &good)?;
        let id = client.send(opcode, 1, FLAG_CUSTOM_PAYLOAD, &sent)?;
        // The subscription is acknowledged first, then its batch comes.
        let mut answer = client.receive()?;
        if opcode == PUSH_SUBSCRIBE {
            assert_eq!(answer.request_id, id);
            assert_eq!(reply(&answer.body)?, (0, bin("OK")));
            answer = client.receive()?;
        }
        let echo = b"60000:m-b;queued";
        assert!(
            answer.body.windows(echo.len()).any(|part| part == echo),
            "{:?}",
            String::from_utf8_lossy(&answer.body)
        );
    }
    Ok(())
}

#[test]
fn the_handshake_says_that_claims_can_prefer() -> TestResult {
    let running = start()?;
    let mut client = Client::connect(&running)?;
    let hello = encode(&map(&[("compression", bin("none"))]))?;
    let (status, value) = reply(&client.call(HELLO, 0, 0, &hello)?.body)?;
    assert_eq!(status, 0);
    for told in ["claim_preference", "claim_state_preference"] {
        assert_eq!(at(&value, &["capabilities", told])?, &Typed::Bool(true));
    }
    Ok(())
}
