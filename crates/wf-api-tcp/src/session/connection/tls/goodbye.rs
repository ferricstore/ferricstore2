//! How a connection ends (ADR-071): with every answer written, the client is
//! told the end, and what it still sends is read and dropped until it hangs
//! up, for a moment at most.
//!
//! Closed with any of that unread, the connection would be reset: the
//! system drops the answers still on their way, and a client on a Mac may
//! not even learn that the connection closed.

use std::pin::Pin;
use std::task::{Context as TaskContext, Poll};

use tokio::io::ReadBuf;
use tokio::time::Instant as TokioInstant;

use super::super::super::opening::{READ_MEANWHILE, TELLING};
use super::read::ReadStage;
use super::{DuplexConn, DuplexStream, Step};

/// What one look at what the client still sends reads of it.
const DROPPED_AT_ONCE: usize = 4 * 1024;

impl<S: DuplexStream> DuplexConn<S> {
    /// How much of what the client still sends is read: all it may have
    /// under way, or its first requests when it never signed in.
    pub(super) fn reads_on(&self) -> u64 {
        if self.context.session.auth_pending() {
            READ_MEANWHILE
        } else {
            u64::from(self.context.info.in_flight.bytes).max(READ_MEANWHILE)
        }
    }

    /// Gives back what the connection held for its requests, and begins to
    /// say goodbye: every answer is written.
    pub(super) fn begin_goodbye(&mut self, cx: &mut TaskContext<'_>) -> Poll<Step> {
        let ReadStage::Eof { unread } = self.stage else {
            return Poll::Ready(Step::Exit);
        };
        self.frames.release_all();
        self.batch_ops = Vec::new();
        self.out.shrink_idle();
        self.budget.release_idle_reserves();
        let now = TokioInstant::now();
        self.stage = ReadStage::Goodbye {
            unread,
            until: now.checked_add(TELLING).unwrap_or(now),
            told: false,
        };
        self.poll_goodbye(cx)
    }

    /// Tells the client the end, and reads on until it hangs up, its time
    /// is over or it sent more than it may. A client that hangs up is told
    /// all the same: it may read on what was sent before.
    pub(super) fn poll_goodbye(&mut self, cx: &mut TaskContext<'_>) -> Poll<Step> {
        let ReadStage::Goodbye {
            unread,
            until,
            told,
        } = &mut self.stage
        else {
            return Poll::Ready(Step::Exit);
        };
        let until = *until;
        // A client that sends without a pause may use up the turn of the
        // task, and no timer fires then.
        if TokioInstant::now() >= until {
            return Poll::Ready(Step::Exit);
        }
        if !*told {
            match Pin::new(&mut self.stream).poll_shutdown(cx) {
                Poll::Ready(Ok(())) => *told = true,
                Poll::Ready(Err(_)) => return Poll::Ready(Step::Exit),
                // What was written before fills the way to the client.
                Poll::Pending => {}
            }
        }
        while *unread > 0 {
            let mut bytes = [0_u8; DROPPED_AT_ONCE];
            let mut dropped = ReadBuf::new(&mut bytes);
            match Pin::new(&mut self.stream).poll_read(cx, &mut dropped) {
                Poll::Ready(Ok(())) if !dropped.filled().is_empty() => {
                    let got = u64::try_from(dropped.filled().len()).unwrap_or(u64::MAX);
                    *unread = unread.saturating_sub(got);
                }
                Poll::Ready(_) => *unread = 0,
                Poll::Pending => break,
            }
        }
        if (*told && *unread == 0) || self.poll_deadline(until, cx) {
            return Poll::Ready(Step::Exit);
        }
        Poll::Pending
    }
}
