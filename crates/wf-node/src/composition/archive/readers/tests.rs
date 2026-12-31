//! What a question is told when its turn comes.

use std::sync::atomic::AtomicBool;
use std::sync::{Mutex, mpsc};
use std::time::Instant;

use wf_application::commands::queue::ServiceError;

use super::{LONGEST, Waiting, run};

/// What a question is told that came at `came`, on a node that stops or not.
fn told(came: Instant, stops: bool) -> Result<Result<(), ServiceError>, mpsc::RecvError> {
    let (told, heard) = mpsc::channel();
    let (sender, questions) = mpsc::channel::<Waiting>();
    let question = Box::new(move |may| drop(told.send(may)));
    let sent = sender.send((came, question));
    drop((sender, sent));
    run(&Mutex::new(questions), &AtomicBool::new(stops));
    heard.recv()
}

#[test]
fn a_question_that_waited_too_long_is_not_asked() -> Result<(), Box<dyn std::error::Error>> {
    let now = Instant::now();
    let long_ago = now.checked_sub(LONGEST).ok_or("the clock began later")?;
    assert_eq!(told(now, false)?, Ok(()));
    assert_eq!(told(long_ago, false)?, Err(ServiceError::Busy));
    assert_eq!(told(now, true)?, Err(ServiceError::Unavailable));
    assert_eq!(told(long_ago, true)?, Err(ServiceError::Unavailable));
    Ok(())
}
