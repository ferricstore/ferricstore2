//! A batch's run (ADR-038): its commands one after another, each after
//! the one before it answered, through the gateway every transport shares
//! (`wf_application::commands::gateway`).
//!
//! A command that would start after the request's time answers
//! `deadline_exceeded` in its place; one that started is waited for. A
//! waiting claim ends, and answers what it has, at the request's time, at
//! the end of its login (ADR-062), when the listener stops, and once its client is gone: hyper drops a
//! request whose connection closed, and the drop cancels the claim.

use std::future::Future;
use std::pin::Pin;
use std::task::Poll;
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::sync::{oneshot, watch};
use tokio::time::Instant;
use wf_application::authorization::Session;
use wf_application::commands::flow::{Term, term};
use wf_application::commands::gateway::deadline::Late;
use wf_application::commands::gateway::failure::{self, Failure, Status};
use wf_application::commands::gateway::{self, Caller, Done};
use wf_application::commands::queue::{Closed, ServiceError};

use crate::request::{Batch, Command, Wire};
use crate::response::{Reply, Results};

use super::Shared;

/// The server's clock, in milliseconds since the epoch.
fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|since| i64::try_from(since.as_millis()).ok())
        .unwrap_or(i64::MAX)
}

/// Ends a batch's waiting claim when the batch is dropped while a command
/// is under way: its client is gone.
struct Gone {
    closed: Closed,
    under_way: bool,
}

impl Drop for Gone {
    fn drop(&mut self) {
        if self.under_way {
            self.closed.cancel();
        }
    }
}

/// How a command that would start after the request's time answers.
fn late() -> Failure {
    Failure {
        status: Status::Error,
        details: term::map(vec![
            ("code", Term::text(Late::Exceeded.code())),
            ("message", Term::text("ERR request deadline exceeded")),
            ("retry_after_ms", Term::Int(0)),
            ("retryable", Term::Bool(false)),
            ("safe_to_retry", Term::Bool(false)),
        ]),
    }
}

/// Starts `command` for `session`'s user; its outcome goes to `done`.
fn start(shared: &Shared, session: &Session, closed: &Closed, command: Command, done: Done) {
    let caller = Caller {
        service: &*shared.node.service,
        session,
        members: &*shared.node.members,
        health: shared.settings.health,
        client_clock: shared.settings.client_clock,
        closed,
        now_ms,
    };
    match command {
        Command::Text { name, args } => gateway::text(&caller, &name, &args, done),
        Command::Typed { name, options } => gateway::typed(&caller, name, options, done),
    }
}

/// When the session's login ends (ADR-062): a claim waits no longer.
fn session_ends(session: &Session) -> Option<Instant> {
    let left = session.left(|| u64::try_from(now_ms()).unwrap_or(0))?;
    Instant::now().checked_add(left)
}

/// Why a waiting claim waits no longer.
#[derive(PartialEq, Eq)]
enum End {
    Time,
    Stopped,
}

/// Resolves at `deadline`, or once the listener stops.
async fn ending(deadline: Instant, mut stopping: watch::Receiver<bool>) -> End {
    let stopped = async move {
        // A listener that is gone has stopped as well.
        let _stopped = stopping.wait_for(|stopping| *stopping).await;
    };
    match tokio::time::timeout_at(deadline, stopped).await {
        Ok(()) => End::Stopped,
        Err(_) => End::Time,
    }
}

/// What a started command answered; the error is its dropped callback.
type Answered = Result<Result<Term, ServiceError>, oneshot::error::RecvError>;

/// The command's answer, or the end when `ending` resolves before it.
async fn first(
    outcome: &mut oneshot::Receiver<Result<Term, ServiceError>>,
    ending: &mut Pin<Box<impl Future<Output = End>>>,
) -> Result<Answered, End> {
    std::future::poll_fn(|context| match Pin::new(&mut *outcome).poll(context) {
        Poll::Ready(answered) => Poll::Ready(Ok(answered)),
        Poll::Pending => ending.as_mut().poll(context).map(Err),
    })
    .await
}

/// Runs `batch` for `session`'s user, each command with the rights the user
/// has by then, and answers it over `wire`.
pub(super) async fn run(
    shared: &Shared,
    mut session: Session,
    batch: Batch,
    wire: Wire,
    deadline: Instant,
) -> Reply {
    let closed = Closed::new();
    let mut gone = Gone {
        closed: closed.clone(),
        under_way: false,
    };
    let limit = shared.settings.max_response_bytes;
    let mut results = Results::new(wire, batch.encoding, batch.commands.len(), limit);
    let until = |session: &Session| {
        let ends = session_ends(session);
        ends.map_or(deadline, |ends| ends.min(deadline))
    };
    let mut ends = Box::pin(ending(until(&session), shared.stopping.clone()));
    let mut ended = false;
    for command in batch.commands {
        if Instant::now() >= deadline {
            results.push(Err(late()));
            continue;
        }
        // Whom it holds for no longer is refused as the command is checked.
        let _holds = shared.node.service.current(&mut session);
        let (sender, mut outcome) = oneshot::channel();
        gone.under_way = true;
        start(
            shared,
            &session,
            &closed,
            command,
            Box::new(move |outcome| {
                // The batch may be gone with its client.
                let _sent = sender.send(outcome);
            }),
        );
        let answered = loop {
            if ended {
                break outcome.await;
            }
            let end = match first(&mut outcome, &mut ends).await {
                Ok(answered) => break answered,
                Err(end) => end,
            };
            // A login that was renewed meanwhile goes on (ADR-062).
            let later = until(&session);
            if end == End::Time && later > Instant::now() {
                ends = Box::pin(ending(later, shared.stopping.clone()));
                continue;
            }
            // The request's time is up or the listener stops: a waiting
            // claim ends, and what started is waited for.
            ended = true;
            closed.cancel();
        };
        gone.under_way = false;
        results.push(match answered {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(error)) => Err(failure::of(&error)),
            Err(_) => Err(failure::of(&ServiceError::Unavailable)),
        });
    }
    results.finish()
}
