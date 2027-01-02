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

    /// Tells the client the end, once, and reads on until it hangs up, its
    /// time is over or it sent more than it may.
    pub(super) fn poll_goodbye(&mut self, cx: &mut TaskContext<'_>) -> Poll<Step> {
        let ReadStage::Eof { mut unread, until } = self.stage else {
            return Poll::Ready(Step::Exit);
        };
        let now = TokioInstant::now();
        let until = until.unwrap_or_else(|| now.checked_add(TELLING).unwrap_or(now));
        // A client that sends without a pause may use up the turn of the
        // task, and no timer fires then.
        if now >= until {
            return Poll::Ready(Step::Exit);
        }
        let told = Pin::new(&mut self.stream).poll_shutdown(cx);
        if matches!(told, Poll::Ready(Err(_))) {
            return Poll::Ready(Step::Exit);
        }
        while unread > 0 {
            let mut bytes = [0_u8; DROPPED_AT_ONCE];
            let mut dropped = ReadBuf::new(&mut bytes);
            match Pin::new(&mut self.stream).poll_read(cx, &mut dropped) {
                Poll::Ready(Ok(())) if !dropped.filled().is_empty() => {
                    let got = u64::try_from(dropped.filled().len()).unwrap_or(u64::MAX);
                    unread = unread.saturating_sub(got);
                }
                Poll::Ready(_) => return Poll::Ready(Step::Exit),
                Poll::Pending if self.poll_deadline(until, cx) => {
                    return Poll::Ready(Step::Exit);
                }
                Poll::Pending => {
                    self.stage = ReadStage::Eof {
                        unread,
                        until: Some(until),
                    };
                    return Poll::Pending;
                }
            }
        }
        Poll::Ready(Step::Exit)
    }
}
