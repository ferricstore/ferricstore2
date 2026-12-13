//! Lock-free `OnceLock`-slot gather for typed `PIPELINE` replies (Wave 11F).
//!
//! Each item writes its own `OnceLock<Outcome>` slot independently without
//! locking any shared mutex, then decrements `remaining` with `AcqRel`. Only
//! the single thread observing the final `1 -> 0` transition encodes and sends
//! the pipeline reply.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock, PoisonError};

use wf_application::commands::queue::ServiceError;

use crate::response::{self, PipelineMeta, PipelineValue};

use super::super::connection::ReplyTo;

pub(super) type Outcome = Result<PipelineValue, ServiceError>;

/// Lock-free gather state for one in-flight `PIPELINE` frame.
pub(super) struct Pending {
    outcomes: Box<[OnceLock<Outcome>]>,
    remaining: AtomicUsize,
    reply: Mutex<Option<ReplyTo>>,
    meta: Vec<PipelineMeta>,
    /// Answer `[status, value]` pairs instead of maps (audit gap G59).
    pairs: bool,
}

impl Pending {
    pub(super) fn new(len: usize, reply: ReplyTo, meta: Vec<PipelineMeta>, pairs: bool) -> Self {
        let outcomes: Box<[OnceLock<Outcome>]> = (0..len).map(|_| OnceLock::new()).collect();
        Self {
            outcomes,
            remaining: AtomicUsize::new(len),
            reply: Mutex::new(Some(reply)),
            meta,
            pairs,
        }
    }

    /// Records the outcome at `position` lock-free and sends the assembled
    /// response once the final command completes.
    pub(super) fn settle(&self, position: usize, outcome: Outcome) {
        if let Some(slot) = self.outcomes.get(position) {
            let _already = slot.set(outcome);
        }
        if self.remaining.fetch_sub(1, Ordering::AcqRel) != 1 {
            return;
        }
        let Some(reply) = self
            .reply
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        else {
            return;
        };
        let cap = response::pipeline_encoded_cap(&self.outcomes, self.pairs);
        reply.send_with_cap(0, cap, |out| {
            response::pipeline_outcomes_into(&self.meta, &self.outcomes, self.pairs, out)
        });
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tokio::sync::mpsc;
    use wf_application::commands::flow::Term;

    use crate::codec::decode_term_exact;
    use crate::frame::{HEADER_LEN, Header};
    use crate::response::PipelineValue;
    use crate::session::budget::{ConnBudget, Node};
    use crate::session::connection::{Outgoing, ReplyTo};
    use crate::session::{Connections, InFlight};

    use super::Pending;

    fn settle_stride(pending: &Pending, total: usize, worker: usize) {
        for idx in (0..total).rev().filter(|i| i % 8 == worker) {
            let val = i64::try_from(idx).unwrap_or(0);
            pending.settle(idx, Ok(PipelineValue::Term(Term::Int(val))));
        }
    }

    #[test]
    fn concurrent_out_of_order_settles_emit_exact_ordered_reply_once() -> Result<(), String> {
        const N: usize = 64;
        let (tx, mut rx) = mpsc::unbounded_channel::<Outgoing>();
        let guards = Connections::default();
        let budget = Arc::new(ConnBudget::new(
            InFlight::default(),
            guards,
            Node::new(&guards),
        ));
        let permits = budget.try_admit(0).ok_or("admit failed")?;
        let reply = ReplyTo::for_test(
            tx,
            Header {
                opcode: 0x000E,
                flags: 0,
                lane: 0,
                request_id: 7,
                body_len: 0,
            },
            0,
            permits,
        );
        let pending = Arc::new(Pending::new(N, reply, Vec::new(), true));

        let mut threads = Vec::with_capacity(8);
        for worker in 0..8 {
            let shared = Arc::clone(&pending);
            threads.push(std::thread::spawn(move || {
                settle_stride(&shared, N, worker);
            }));
        }
        for handle in threads {
            handle.join().map_err(|_| "worker panicked".to_owned())?;
        }

        let outgoing = rx.try_recv().map_err(|_| "missing reply".to_owned())?;
        assert!(rx.try_recv().is_err(), "expected exactly one reply");
        let raw = outgoing.frame_bytes();
        let body = raw.get(HEADER_LEN..).ok_or("short frame")?;
        assert_eq!(body.get(..2), Some([0_u8, 0].as_slice()));
        let decoded = decode_term_exact(body.get(2..).unwrap_or_default())
            .map_err(|e| format!("decode failed: {e:?}"))?;
        let Term::List(items) = decoded else {
            return Err("expected list".to_owned());
        };
        assert_eq!(items.len(), N);
        for (idx, item) in items.iter().enumerate() {
            let expected = Term::List(vec![
                Term::text("ok"),
                Term::Int(i64::try_from(idx).unwrap_or(0)),
            ]);
            assert_eq!(item, &expected);
        }
        Ok(())
    }
}
