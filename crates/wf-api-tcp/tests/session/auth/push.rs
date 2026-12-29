//! What a sign-in on a connection does to its push subscriptions
//! (ADR-037): another user's end, and the client is told, since it grants
//! credits without asking for a reply and would otherwise wait for ever;
//! the same user's go on.

use super::super::push::{
    DecodedPush, PUSH_CREDIT, PUSH_SUBSCRIBE, build_credit, build_subscribe, decode_push_batch,
};
use super::*;

const SUBSCRIPTION: u64 = 42;

/// alice's connection with a subscription that has no credits yet, on a
/// node that knows bob as well.
fn subscribed() -> TestResult<(Running, Client)> {
    let guarded = Guarded::new()?;
    let bob = guarded.users.get(b"alice");
    guarded.users.put(b"bob", bob);
    let (running, _guarded) = serving(guarded)?;
    let mut client = Client::connect(&running)?;
    assert_eq!(auth(&mut client, "alice", "secret")?, (0, bin("OK")));
    let body = build_subscribe(SUBSCRIPTION, 0, 2, b"multi", 1)?;
    let ok = client.call(PUSH_SUBSCRIBE, 1, FLAG_CUSTOM_PAYLOAD, &body)?;
    assert_eq!(reply(&ok.body)?, (0, bin("OK")));
    Ok((running, client))
}

#[test]
fn signing_in_as_another_user_ends_the_subscriptions_and_tells_the_client() -> TestResult {
    let (_running, mut client) = subscribed()?;
    let body = encode(&map(&[
        ("username", bin("bob")),
        ("password", bin("secret")),
    ]))?;
    let signed_in = client.send(AUTH, 0, 0, &body)?;
    let (mut answered, mut ended) = (false, None);
    while !answered || ended.is_none() {
        let frame = client.receive()?;
        if frame.request_id == signed_in {
            assert_eq!(reply(&frame.body)?, (0, bin("OK")));
            answered = true;
        } else {
            ended = Some(decode_push_batch(&frame)?);
        }
    }
    let why = "NOAUTH the connection signed in as another user".to_owned();
    assert_eq!(
        ended,
        Some(DecodedPush::Terminated(SUBSCRIPTION, STATUS_AUTH, why))
    );
    Ok(())
}

#[test]
fn signing_in_again_as_the_same_user_keeps_the_subscriptions() -> TestResult {
    let (_running, mut client) = subscribed()?;
    assert_eq!(auth(&mut client, "alice", "secret")?, (0, bin("OK")));
    let credit = build_credit(SUBSCRIPTION, 2);
    let ok = client.send(PUSH_CREDIT, 1, FLAG_CUSTOM_PAYLOAD, &credit)?;
    let (mut answered, mut jobs) = (false, 0);
    while !answered || jobs == 0 {
        let frame = client.receive()?;
        if frame.request_id == ok {
            assert_eq!(reply(&frame.body)?, (0, bin("OK")));
            answered = true;
        } else {
            match decode_push_batch(&frame)? {
                DecodedPush::Jobs(SUBSCRIPTION, claimed) => jobs += claimed.len(),
                other => return Err(format!("expected jobs, got {other:?}").into()),
            }
        }
    }
    assert_eq!(jobs, 2);
    Ok(())
}

/// ADR-062: a subscription ends with its login, whose connection is closed.
#[test]
fn a_subscription_ends_when_its_login_does() -> TestResult {
    let guarded = Guarded::new()?;
    let ends = wall_ms().saturating_add(900);
    guarded.alice(&[&format!("expireat:{ends}")])?;
    let (running, _guarded) = serving(guarded)?;
    let mut client = Client::connect(&running)?;
    assert_eq!(auth(&mut client, "alice", "secret")?, (0, bin("OK")));
    let body = build_subscribe(SUBSCRIPTION, 0, 2, b"multi", 1)?;
    let ok = client.call(PUSH_SUBSCRIBE, 1, FLAG_CUSTOM_PAYLOAD, &body)?;
    assert_eq!(reply(&ok.body)?, (0, bin("OK")));
    assert!(wall_ms() < ends, "too slow to subscribe in time");
    assert!(closed(&mut client.stream)?, "still open");
    assert!(wall_ms() >= ends, "closed before its end");
    Ok(())
}
