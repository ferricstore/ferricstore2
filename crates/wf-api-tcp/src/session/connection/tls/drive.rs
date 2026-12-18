//! The task that drives a connection (ADR-039).
//!
//! Tokio keeps a task in 128 bytes while its future is at most 24, and in
//! 256 past that. This future is the pointer to the connection. An
//! `async fn` held 40 bytes, for the two waits of a sign-in that most
//! connections are never in; what a sign-in under way needs is kept with
//! the connection, boxed, while it lasts.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context as TaskContext, Poll};

use wf_application::commands::queue::ServiceError;

use super::super::super::auth::{self, Checking};
use super::super::ReplyTo;
use super::{DuplexConn, DuplexStream, Step};

/// An `AUTH` frame's credentials.
type Credentials = Result<(Vec<u8>, Vec<u8>), ServiceError>;

/// A sign-in under way. The connection reads no frame meanwhile, so the
/// commands sent after `AUTH` see its outcome.
pub(super) struct SignIn {
    /// What was asked and where its answer goes, until the replies queued
    /// before it are written.
    asked: Option<(Credentials, ReplyTo)>,
    /// The password thread's check, once it is asked for.
    checking: Option<Checking>,
}

impl SignIn {
    pub(super) fn asked(credentials: Credentials, reply: ReplyTo) -> Box<Self> {
        Box::new(Self {
            asked: Some((credentials, reply)),
            checking: None,
        })
    }
}

/// Drives a connection to its end, and holds nothing once it ended.
pub(super) struct Drive<S>(Option<Box<DuplexConn<S>>>);

impl<S: DuplexStream> Drive<S> {
    pub(super) const fn new(conn: Box<DuplexConn<S>>) -> Self {
        Self(Some(conn))
    }
}

impl<S: DuplexStream> Future for Drive<S> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<()> {
        let held = &mut self.get_mut().0;
        let Some(conn) = held.as_mut() else {
            return Poll::Ready(());
        };
        if conn.poll_to_end(cx).is_pending() {
            return Poll::Pending;
        }
        conn.enter_eof();
        *held = None;
        Poll::Ready(())
    }
}

impl<S: DuplexStream> DuplexConn<S> {
    /// Serves the connection until it ends.
    fn poll_to_end(&mut self, cx: &mut TaskContext<'_>) -> Poll<()> {
        loop {
            match self.poll_signed_in(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(false) => return Poll::Ready(()),
                Poll::Ready(true) => {}
            }
            match self.poll_step(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Step::Exit) => return Poll::Ready(()),
                Poll::Ready(Step::Auth(sign_in)) => self.sign_in = Some(sign_in),
            }
        }
    }

    /// Goes on with the sign-in under way, when one is. Whether the
    /// connection goes on.
    fn poll_signed_in(&mut self, cx: &mut TaskContext<'_>) -> Poll<bool> {
        let Some(mut sign_in) = self.sign_in.take() else {
            return Poll::Ready(true);
        };
        let went = self.poll_sign_in(&mut sign_in, cx);
        if went.is_pending() {
            self.sign_in = Some(sign_in);
        }
        went
    }

    /// Takes a sign-in on: once the replies queued before it are written,
    /// the password thread checks it, and its answer is sent. Whether the
    /// connection goes on: not when it broke before the check.
    fn poll_sign_in(&mut self, sign_in: &mut SignIn, cx: &mut TaskContext<'_>) -> Poll<bool> {
        if sign_in.asked.is_some() {
            match self.poll_flush_pending(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(false) => return Poll::Ready(false),
                Poll::Ready(true) => {}
            }
            if let Some((credentials, reply)) = sign_in.asked.take() {
                sign_in.checking = auth::begin(&self.context, credentials, reply);
            }
        }
        let Some(checking) = sign_in.checking.as_mut() else {
            return Poll::Ready(true);
        };
        let Poll::Ready(answer) = checking.poll(cx) else {
            return Poll::Pending;
        };
        if let Some(checking) = sign_in.checking.take() {
            auth::finish(&mut self.context, checking, answer);
        }
        Poll::Ready(true)
    }
}
