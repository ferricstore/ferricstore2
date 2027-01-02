//! Non-blocking read-stage machine for [`super::DuplexConn`].

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};

use tokio::time::Instant as TokioInstant;
use wf_application::commands::queue::ServiceError;

use crate::frame::{HEADER_LEN, Header};

use super::super::super::budget::Permits;
use super::super::reader::{BodyRef, FillNow, MAX_READ_BUF_BYTES, Spare, Waits};
use super::super::{ReplyTo, login, session_allows, session_ends};
use super::{DuplexConn, DuplexStream};

pub(super) type AdmitFut = Pin<Box<dyn Future<Output = Option<Permits>> + Send>>;

pub(super) enum ReadStage {
    Idle,
    Header {
        deadline: TokioInstant,
    },
    Admit {
        header: Header,
        length: usize,
        wait: AdmitFut,
    },
    /// Reading an admitted body: its frame time starts at the first read
    /// that has to wait, as the plain reader's does.
    Body {
        header: Header,
        length: usize,
        permits: Permits,
        deadline: Option<TokioInstant>,
        large: bool,
    },
    /// No more requests are read; what is left is to write every answer.
    /// Then up to `unread` bytes of what the client still sends are read.
    Eof {
        unread: u64,
    },
    /// Every answer is written. The client is `told` the end, and what it
    /// still sends is dropped `until` it hangs up (ADR-071).
    Goodbye {
        unread: u64,
        until: TokioInstant,
        told: bool,
    },
}

pub(super) enum ReadOutcome {
    Progress,
    Pending,
    Exit,
    Auth(Result<(Vec<u8>, Vec<u8>), ServiceError>, ReplyTo),
}

impl<S: DuplexStream> DuplexConn<S> {
    fn begin_body(&mut self, header: Header, length: usize, permits: Permits) {
        let large = length > MAX_READ_BUF_BYTES;
        if large {
            self.frames.prime_scratch(length);
        } else if length > 0 {
            self.frames.prepare_buffered(length);
        }
        self.stage = ReadStage::Body {
            header,
            length,
            permits,
            deadline: None,
            large,
        };
    }

    fn accept_header(&mut self, header: Header) -> ReadOutcome {
        let Ok(length) = usize::try_from(header.body_len) else {
            self.enter_eof();
            return ReadOutcome::Progress;
        };
        if !session_allows(&mut self.context, length) {
            self.enter_eof();
            return ReadOutcome::Progress;
        }
        if let Some(permits) = self.budget.try_admit(length) {
            self.begin_body(header, length, permits);
            return ReadOutcome::Progress;
        }
        let budget = Arc::clone(&self.budget);
        self.stage = ReadStage::Admit {
            header,
            length,
            wait: Box::pin(async move { budget.admit(length).await }),
        };
        ReadOutcome::Progress
    }

    fn poll_buffered_complete(&mut self, peeked: Result<(Header, usize), ()>) -> ReadOutcome {
        let Ok((header, length)) = peeked else {
            self.enter_eof();
            return ReadOutcome::Progress;
        };
        if !session_allows(&mut self.context, length) {
            self.enter_eof();
            return ReadOutcome::Progress;
        }
        if let Some(permits) = self.budget.try_admit(length) {
            let body_ref = self.frames.take_complete_buffered(length);
            return self.dispatch_ready(header, body_ref, permits);
        }
        let Some(header) = self.frames.take_header_buffered() else {
            self.enter_eof();
            return ReadOutcome::Progress;
        };
        let budget = Arc::clone(&self.budget);
        self.stage = ReadStage::Admit {
            header,
            length,
            wait: Box::pin(async move { budget.admit(length).await }),
        };
        ReadOutcome::Progress
    }

    fn poll_idle_stage(&mut self, cx: &mut TaskContext<'_>) -> ReadOutcome {
        if let Some(peeked) = self.frames.peek_complete_buffered() {
            return self.poll_buffered_complete(peeked);
        }
        if self.frames.available() >= HEADER_LEN {
            let Some(header) = self.frames.take_header_buffered() else {
                self.enter_eof();
                return ReadOutcome::Progress;
            };
            return self.accept_header(header);
        }
        if self.frames.available() > 0 {
            self.stage = ReadStage::Header {
                deadline: self.frame_deadline(),
            };
            return ReadOutcome::Progress;
        }
        let spare = if self.batch_ops.capacity() > 0 {
            Spare::Grown
        } else {
            self.out.spare()
        };
        let mut waits = Waits {
            idle: self.idle_waits.0,
            shrink: self.idle_waits.1,
            budget: &self.budget,
            spare,
            ends: session_ends(&self.context.session),
        };
        let context = &mut self.context;
        let batch_ops = &mut self.batch_ops;
        let out = &mut self.out;
        let polled = self.frames.poll_idle_read(
            &mut self.stream,
            &mut waits,
            (
                &mut self.last_session_check,
                &mut || login(context),
                &mut || {
                    if batch_ops.is_empty() && batch_ops.capacity() > 0 {
                        batch_ops.shrink_to(0);
                    }
                    out.shrink_idle();
                },
            ),
            cx,
        );
        match polled {
            Poll::Pending => ReadOutcome::Pending,
            Poll::Ready(None) => ReadOutcome::Exit,
            Poll::Ready(Some(0)) => {
                self.enter_eof();
                ReadOutcome::Progress
            }
            Poll::Ready(Some(got)) => {
                self.frames.record_read(got);
                ReadOutcome::Progress
            }
        }
    }

    fn poll_header_stage(
        &mut self,
        deadline: TokioInstant,
        cx: &mut TaskContext<'_>,
    ) -> ReadOutcome {
        self.frames.prepare_buffered(HEADER_LEN);
        match self.frames.poll_fill_now(&mut self.stream, cx, HEADER_LEN) {
            FillNow::Done => {
                if let Some(header) = self.frames.take_header_buffered() {
                    self.accept_header(header)
                } else {
                    self.enter_eof();
                    ReadOutcome::Progress
                }
            }
            FillNow::Eof => {
                self.enter_eof();
                ReadOutcome::Progress
            }
            FillNow::Pending => {
                if self.poll_given_up(Some(deadline), cx) {
                    self.enter_eof();
                    ReadOutcome::Progress
                } else {
                    self.stage = ReadStage::Header { deadline };
                    ReadOutcome::Pending
                }
            }
        }
    }

    fn poll_body_stage(
        &mut self,
        (header, length, permits, deadline, large): (
            Header,
            usize,
            Permits,
            Option<TokioInstant>,
            bool,
        ),
        cx: &mut TaskContext<'_>,
    ) -> ReadOutcome {
        if length == 0 {
            let body = self.frames.take_buffered_body(0);
            return self.dispatch_ready(header, body, permits);
        }
        let fill = if large {
            self.frames.poll_fill_scratch(&mut self.stream, cx, length)
        } else {
            self.frames.poll_fill_now(&mut self.stream, cx, length)
        };
        match fill {
            FillNow::Done => {
                let body = if large {
                    BodyRef::Scratch { len: length }
                } else {
                    self.frames.take_buffered_body(length)
                };
                self.dispatch_ready(header, body, permits)
            }
            FillNow::Eof => {
                self.enter_eof();
                ReadOutcome::Progress
            }
            FillNow::Pending => {
                let deadline = deadline.unwrap_or_else(|| self.frame_deadline());
                if self.poll_given_up(Some(deadline), cx) {
                    self.enter_eof();
                    ReadOutcome::Progress
                } else {
                    self.stage = ReadStage::Body {
                        header,
                        length,
                        permits,
                        deadline: Some(deadline),
                        large,
                    };
                    ReadOutcome::Pending
                }
            }
        }
    }

    pub(super) fn poll_read_stage(&mut self, cx: &mut TaskContext<'_>) -> ReadOutcome {
        match std::mem::replace(&mut self.stage, ReadStage::Idle) {
            ReadStage::Idle => self.poll_idle_stage(cx),
            ReadStage::Header { deadline } => self.poll_header_stage(deadline, cx),
            ReadStage::Admit {
                header,
                length,
                mut wait,
            } => match wait.as_mut().poll(cx) {
                Poll::Ready(Some(permits)) => {
                    self.begin_body(header, length, permits);
                    ReadOutcome::Progress
                }
                Poll::Ready(None) => {
                    self.enter_eof();
                    ReadOutcome::Progress
                }
                Poll::Pending if self.poll_given_up(None, cx) => {
                    self.enter_eof();
                    ReadOutcome::Progress
                }
                Poll::Pending => {
                    self.stage = ReadStage::Admit {
                        header,
                        length,
                        wait,
                    };
                    ReadOutcome::Pending
                }
            },
            ReadStage::Body {
                header,
                length,
                permits,
                deadline,
                large,
            } => self.poll_body_stage((header, length, permits, deadline, large), cx),
            ending @ (ReadStage::Eof { .. } | ReadStage::Goodbye { .. }) => {
                self.stage = ending;
                ReadOutcome::Pending
            }
        }
    }
}
