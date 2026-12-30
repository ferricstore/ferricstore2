//! Protected mode and a member of a group that catches up (ADR-063): it does
//! not know yet that no user has a password.

use std::sync::{Arc, PoisonError};
use std::task::{Context, Poll, Waker};

use wf_application::authorization::attempts::{PROTECTED, protected_refuses};
use wf_application::authorization::{AccessService, Credential};

use crate::error::Refusal;

use super::{DEFAULT, KEEP, Node, TestResult, gate, peer};

/// A client on another host whose sign-in outlasts the wait is turned away
/// once the node knows that nobody has a password.
#[test]
fn who_signs_in_while_a_member_catches_up_is_turned_away_once_it_knows() -> TestResult {
    let node = Arc::new(Node::default());
    node.users.expect_more();
    let gate = gate(&node, Some(KEEP))?;
    let turned_away = || {
        let auth_required = node.session().auth_pending();
        protected_refuses(true, peer(1), auth_required).then_some(PROTECTED)
    };
    assert_eq!(turned_away(), None, "some user may have a password");
    node.hold();
    let mut asked = Box::pin(gate.admit_unless(turned_away, peer(1), Some(DEFAULT)));
    let mut context = Context::from_waker(Waker::noop());
    assert!(asked.as_mut().poll(&mut context).is_pending());
    // The node caught up and answers: `default` needs no password.
    node.users.complete();
    let Credential::Open(session) = node.users.credential(b"default", 0) else {
        return Err("default has a password".into());
    };
    let held = {
        let mut held = node.held.lock().unwrap_or_else(PoisonError::into_inner);
        held.take().and_then(|mut held| held.pop())
    };
    let (_, reply) = held.ok_or("no sign-in reached the password thread")?;
    reply(Ok(Some(session)));
    let refused = Err(Refusal::Forbidden { message: PROTECTED });
    assert_eq!(asked.as_mut().poll(&mut context), Poll::Ready(refused));
    Ok(())
}
