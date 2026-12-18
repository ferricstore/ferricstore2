//! What bounds sign-ins (review of ADR-038): the node's one attempt
//! limiter, and how many checks one address has under way.

use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

use wf_application::authorization::attempts::{Limiter, MAX_ATTEMPTS};

use crate::codec::base64;
use crate::error::Refusal;

use super::super::{Gate, MAX_UNDER_WAY};
use super::{ALICE, KEEP, Node, RULES, TestResult, WRONG, gate, peer, run};

/// What the gate answers `header` from `peer`, within a few seconds: a
/// sign-in nothing bounds would wait on the held password thread forever.
async fn admitted(
    gate: &Arc<Gate>,
    peer: IpAddr,
    header: &[u8],
) -> TestResult<Result<Vec<u8>, Refusal>> {
    let answered = tokio::time::timeout(Duration::from_secs(5), gate.admit(peer, Some(header)));
    let session = answered.await.map_err(|_| "the gate gave no answer")?;
    Ok(session.map(|session| session.user().to_vec()))
}

/// `Authorization: Basic` for `user` with password `x`.
fn basic(user: &str) -> Vec<u8> {
    let mut header = b"Basic ".to_vec();
    base64::encode(format!("{user}:x").as_bytes(), &mut header);
    header
}

/// Waits until the password thread holds `count` sign-ins.
async fn holding(node: &Node, count: usize) -> TestResult {
    for _ in 0..100_000 {
        if node.waiting() == count {
            return Ok(());
        }
        tokio::task::yield_now().await;
    }
    Err(format!("{} sign-ins reached the password thread", node.waiting()).into())
}

#[test]
fn attempts_are_counted_where_the_node_counts_them() -> TestResult {
    let counted = Arc::new(Limiter::default());
    let node = Arc::new(Node {
        attempts: Some(Arc::clone(&counted)),
        ..Node::default()
    });
    node.alice(&RULES)?;
    // Another transport counted alice's attempts from this address.
    for _ in 0..MAX_ATTEMPTS {
        assert!(counted.permit(peer(1), b"alice", Instant::now()).is_ok());
    }
    let gate = gate(&node, Some(KEEP))?;
    run(async {
        assert!(matches!(
            gate.admit(peer(1), Some(ALICE)).await,
            Err(Refusal::RateLimited { .. })
        ));
        assert_eq!(node.checks(), 0, "a limited attempt checks nothing");
        // And the attempts made here count for the other transport.
        for _ in 0..MAX_ATTEMPTS {
            assert_eq!(
                gate.admit(peer(2), Some(WRONG)).await,
                Err(Refusal::Unauthenticated)
            );
        }
        assert!(counted.permit(peer(2), b"alice", Instant::now()).is_err());
        Ok(())
    })
}

/// A client that hangs up leaves its check with the password thread, so
/// one that sends sign-ins and hangs up could queue any number of them
/// (F5). An address has only so many under way, gone or not.
#[test]
fn an_address_has_only_so_many_sign_ins_under_way() -> TestResult {
    let node = Node::with_alice()?;
    let gate = gate(&node, Some(KEEP))?;
    run(async {
        node.hold();
        let requests: Vec<_> = (0..MAX_UNDER_WAY)
            .map(|index| {
                let gate = Arc::clone(&gate);
                let header = basic(&format!("user-{index}"));
                tokio::spawn(async move { gate.admit(peer(1), Some(&header)).await })
            })
            .collect();
        holding(&node, MAX_UNDER_WAY).await?;
        // Their clients go away: the checks are still with the thread.
        for request in &requests {
            request.abort();
        }
        for request in requests {
            assert!(request.await.is_err());
        }
        // One more from that address is told to come back, and nothing
        // more reaches the thread.
        let more = basic("one-more");
        assert_eq!(
            admitted(&gate, peer(1), &more).await?,
            Err(Refusal::RateLimited {
                retry_after_ms: 1_000
            })
        );
        assert_eq!(node.waiting(), MAX_UNDER_WAY);
        // Another address is not held up by it.
        let elsewhere = {
            let gate = Arc::clone(&gate);
            tokio::spawn(async move { gate.admit(peer(2), Some(ALICE)).await })
        };
        holding(&node, MAX_UNDER_WAY + 1).await?;
        // The checks answered, the address has room again.
        node.release();
        assert_eq!(elsewhere.await??.user(), b"alice");
        assert_eq!(
            admitted(&gate, peer(1), &more).await?,
            Err(Refusal::Unauthenticated)
        );
        Ok(())
    })
}

/// Being told to come back is no attempt: it counts against no user.
#[test]
fn a_sign_in_told_to_come_back_is_not_an_attempt() -> TestResult {
    let counted = Arc::new(Limiter::default());
    let node = Arc::new(Node {
        attempts: Some(Arc::clone(&counted)),
        ..Node::default()
    });
    node.alice(&RULES)?;
    let gate = gate(&node, Some(KEEP))?;
    run(async {
        node.hold();
        let requests: Vec<_> = (0..MAX_UNDER_WAY)
            .map(|index| {
                let gate = Arc::clone(&gate);
                let header = basic(&format!("user-{index}"));
                tokio::spawn(async move { gate.admit(peer(1), Some(&header)).await })
            })
            .collect();
        holding(&node, MAX_UNDER_WAY).await?;
        for _ in 0..MAX_ATTEMPTS.saturating_mul(2) {
            assert!(matches!(
                admitted(&gate, peer(1), WRONG).await?,
                Err(Refusal::RateLimited { .. })
            ));
        }
        node.release();
        for request in requests {
            assert_eq!(request.await?, Err(Refusal::Unauthenticated));
        }
        // Alice's attempts from that address are all still to be made.
        for _ in 0..MAX_ATTEMPTS {
            assert!(counted.permit(peer(1), b"alice", Instant::now()).is_ok());
        }
        Ok(())
    })
}

/// A sign-in the node could not check told its client nothing about the
/// password, so it is no attempt: a client that came back through an
/// overload is not locked out by it.
#[test]
fn a_sign_in_the_node_could_not_check_is_not_an_attempt() -> TestResult {
    let node = Node::with_alice()?;
    let gate = gate(&node, Some(KEEP))?;
    run(async {
        let unavailable = Err(Refusal::AuthenticationUnavailable);
        // Its password thread takes no more, then is gone altogether.
        for flag in [&node.full, &node.gone] {
            flag.store(true, Ordering::SeqCst);
            for _ in 0..MAX_ATTEMPTS.saturating_mul(2) {
                assert_eq!(admitted(&gate, peer(1), ALICE).await?, unavailable);
            }
            flag.store(false, Ordering::SeqCst);
        }
        assert_eq!(node.checks(), 0);
        assert_eq!(
            admitted(&gate, peer(1), ALICE).await?,
            Ok(b"alice".to_vec())
        );
        Ok(())
    })
}

/// The request that waits for a sign-in's outcome, woken by whoever tells
/// it: woken, it notes whether its address could start one more sign-in
/// where one is the most.
struct Woken {
    gate: Arc<Gate>,
    room: AtomicBool,
}

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        let room = self.gate.sessions.begin(peer(1), 1);
        if room {
            self.gate.sessions.end(peer(1));
        }
        self.room.store(room, Ordering::SeqCst);
    }
}

/// A client that hears a sign-in's answer may send its next at once. The
/// place the answered one held is free by then: a client with as many
/// under way as may be is otherwise told to come back by its own last one.
#[test]
fn a_sign_in_s_place_is_free_by_the_time_its_answer_is_told() -> TestResult {
    let node = Node::with_alice()?;
    let gate = gate(&node, Some(KEEP))?;
    node.hold();
    let woken = Arc::new(Woken {
        gate: Arc::clone(&gate),
        room: AtomicBool::new(false),
    });
    let waker = Waker::from(Arc::clone(&woken));
    let mut context = Context::from_waker(&waker);
    let mut admitting = Box::pin(gate.admit(peer(1), Some(ALICE)));
    assert!(admitting.as_mut().poll(&mut context).is_pending());
    assert_eq!(node.waiting(), 1);
    // The password thread answers, and wakes the request as it does.
    node.release();
    assert!(
        woken.room.load(Ordering::SeqCst),
        "the answered sign-in still held its place"
    );
    let Poll::Ready(Ok(session)) = admitting.as_mut().poll(&mut context) else {
        return Err("the sign-in was not answered".into());
    };
    assert_eq!(session.user(), b"alice");
    Ok(())
}
