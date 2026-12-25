//! A limit with every place in use, some by Flows whose workers are lost
//! (ADR-014 step 15d): a Flow whose lease ended keeps its place until a claim
//! takes it back, and a claim needs a place to take anything. So a claim that
//! is refused first has those places given back, then spends once more. A claim
//! that finds a place never asks.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use wf_application::commands::queue::ServiceError;

use crate::supervision::shard::state::lost::GivenBack;
use crate::supervision::shard::{LimitOp, Request};

use super::super::router::{Router, WakeMask};
use super::claim_run::{self, GovernedRun};
use super::wall_ms;

/// A refused claim that waits for the shards it asked.
struct Asked {
    left: AtomicUsize,
    /// Whether any place was given back, or more are left to look at.
    any: AtomicBool,
    more: AtomicBool,
    refused: Mutex<Option<(Box<GovernedRun>, ServiceError)>>,
}

impl Asked {
    /// Takes one shard's answer. Its places are on their way to their limits
    /// already, before any spend sent from here.
    fn answer(&self, given_back: GivenBack) {
        let GivenBack { places, more } = given_back;
        self.any.fetch_or(places > 0 || more, Ordering::Relaxed);
        self.more.fetch_or(more, Ordering::Relaxed);
        if self.left.fetch_sub(1, Ordering::AcqRel) != 1 {
            return;
        }
        let refused = self
            .refused
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let Some((mut run, error)) = refused else {
            return;
        };
        let Some(router) = run.upgrade_router() else {
            return run.fail(ServiceError::Unavailable);
        };
        run.ask_for_lost = self.more.load(Ordering::Relaxed);
        if self.any.load(Ordering::Relaxed) {
            claim_run::spend_strict(&router, run);
        } else {
            claim_run::handle_spend_refusal(&router, run, error);
        }
    }
}

/// Has the shards in which a lease ended give back the places of lost Flows,
/// then runs the claim, which was refused with `error`, again; refuses it for
/// good when there are none.
pub(super) fn give_back(router: &Arc<Router>, mut run: Box<GovernedRun>, error: ServiceError) {
    // A caller's clock may be ahead: only its own leases end by it.
    let now = run.now.min(wall_ms());
    let shards = router.with_ended_leases(now);
    if shards.is_empty() {
        run.ask_for_lost = false;
        return claim_run::handle_spend_refusal(router, run, error);
    }
    let asked = Arc::new(Asked {
        left: AtomicUsize::new(shards.len()),
        any: AtomicBool::new(false),
        more: AtomicBool::new(false),
        refused: Mutex::new(Some((run, error))),
    });
    let mut wakes = WakeMask::default();
    for index in shards {
        let asked = Arc::clone(&asked);
        // A shard that does not answer gives nothing back.
        let done = Box::new(move |given_back: Result<GivenBack, ServiceError>| {
            asked.answer(given_back.unwrap_or_default());
        });
        let request = Request::Limit(LimitOp::GiveBackLost { now, done });
        router.send_deferred(index, request, &mut wakes);
    }
    router.flush_wakes(&mut wakes);
}
