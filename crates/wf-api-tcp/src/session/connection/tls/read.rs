//! Non-blocking read-stage machine for [`super::TlsConn`].

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};

use tokio::io::{AsyncRead, AsyncWrite};
use tokio::time::Instant as TokioInstant;
use wf_application::commands::queue::ServiceError;

use crate::frame::{HEADER_LEN, Header};

use super::super::super::budget::Permits;
use super::super::reader::{BodyRef, FillNow, MAX_READ_BUF_BYTES};
use super::super::{ReplyTo, session_allows};
use super::TlsConn;

pub(super) type AdmitFut = Pin<Box<dyn Future<Output = Option<Permits>> + Send>>;

pub(super) enum ReadStage {
    Idle,
    Header {
        deadline: TokioInstant,
    },
    Admit {
        header: Header,
        length: usize,
        deadline: TokioInstant,
        wait: AdmitFut,
    },
    Body {
        header: Header,
        length: usize,
        permits: Permits,
        deadline: TokioInstant,
        large: bool,
    },
    Eof,
}

pub(super) enum ReadOutcome {
    Progress,
    Pending,
    Exit,
    Auth(Result<(Vec<u8>, Vec<u8>), ServiceError>, ReplyTo),
}

impl<S: AsyncRead + AsyncWrite + Unpin + Send + 'static> TlsConn<S> {
    fn begin_body(
        &mut self,
        header: Header,
        length: usize,
        permits: Permits,
        deadline: TokioInstant,
    ) {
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
            deadline,
            large,
        };
    }

    fn accept_header(&mut self, header: Header, deadline: TokioInstant) -> ReadOutcome {
        let Ok(length) = usize::try_from(header.body_len) else {
            self.enter_eof();
            return ReadOutcome::Progress;
        };
        if !session_allows(&mut self.context, length) {
            self.enter_eof();
            return ReadOutcome::Progress;
        }
        if let Some(permits) = self.budget.try_admit(length) {
            self.begin_body(header, length, permits, deadline);
            return ReadOutcome::Progress;
        }
        let budget = Arc::clone(&self.budget);
        self.stage = ReadStage::Admit {
            header,
            length,
            deadline,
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
        let deadline = self.frame_deadline();
        let budget = Arc::clone(&self.budget);
        self.stage = ReadStage::Admit {
            header,
            length,
            deadline,
            wait: Box::pin(async move { budget.admit(length).await }),
        };
        ReadOutcome::Progress
    }

    fn poll_idle_stage(&mut self, cx: &mut TaskContext<'_>) -> ReadOutcome {
        if let Some(peeked) = self.frames.peek_complete_buffered() {
            return self.poll_buffered_complete(peeked);
        }
        if self.frames.available() >= HEADER_LEN {
            let deadline = self.frame_deadline();
            let Some(header) = self.frames.take_header_buffered() else {
                self.enter_eof();
                return ReadOutcome::Progress;
            };
            return self.accept_header(header, deadline);
        }
        if self.frames.available() > 0 {
            self.stage = ReadStage::Header {
                deadline: self.frame_deadline(),
            };
            return ReadOutcome::Progress;
        }
        let extra = self.batch_ops.capacity() > 0 || self.out.has_idle_cap();
        let (idle_wait, shrink_wait) = self.idle_waits;
        let context = &mut self.context;
        let batch_ops = &mut self.batch_ops;
        let out = &mut self.out;
        let polled = self.frames.poll_idle_read(
            &mut self.stream,
            (idle_wait, shrink_wait, &self.budget, extra),
            (
                &mut self.last_session_check,
                &mut || context.service.current(&mut context.session),
                &mut || {
                    if batch_ops.is_empty() && batch_ops.capacity() > 0 {
                        batch_ops.shrink_to(0);
                    }
                    out.shrink_idle();
                },
            ),
            &mut self.closed,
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
                    self.accept_header(header, deadline)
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
                if self.poll_frame_deadline(deadline, cx) {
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
        (header, length, permits, deadline, large): (Header, usize, Permits, TokioInstant, bool),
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
                if self.poll_frame_deadline(deadline, cx) {
                    self.enter_eof();
                    ReadOutcome::Progress
                } else {
                    self.stage = ReadStage::Body {
                        header,
                        length,
                        permits,
                        deadline,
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
                deadline,
                mut wait,
            } => match wait.as_mut().poll(cx) {
                Poll::Ready(Some(permits)) => {
                    self.begin_body(header, length, permits, deadline);
                    ReadOutcome::Progress
                }
                Poll::Ready(None) => {
                    self.enter_eof();
                    ReadOutcome::Progress
                }
                Poll::Pending => {
                    self.stage = ReadStage::Admit {
                        header,
                        length,
                        deadline,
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
            ReadStage::Eof => {
                self.stage = ReadStage::Eof;
                ReadOutcome::Pending
            }
        }
    }
}
