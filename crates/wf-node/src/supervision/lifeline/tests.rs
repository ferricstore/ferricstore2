//! A stop request ends the wait for one at once, not on the next check.

use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use super::{Requests, Stop, stopped};

/// How long after `request` the wait for a stop ended, on a paused clock:
/// the clock only moves while every task sleeps.
fn waited(request: impl FnOnce(&Requests)) -> Result<(Stop, Duration), String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .map_err(|error| error.to_string())?;
    runtime.block_on(async {
        let requests = Arc::new(Requests::default());
        let waiting = tokio::spawn(stopped(|| None, Arc::clone(&requests)));
        tokio::time::sleep(Duration::from_millis(20)).await;
        let asked = Instant::now();
        request(&requests);
        let stop = waiting.await.map_err(|error| error.to_string())?;
        Ok((stop, asked.elapsed()))
    })
}

#[test]
fn a_stop_signal_ends_the_wait_at_once() -> Result<(), String> {
    let (stop, after) = waited(|requests| requests.signaled("SIGTERM"))?;
    assert_eq!((stop, after), (Stop::Signaled("SIGTERM"), Duration::ZERO));
    Ok(())
}

#[test]
fn closed_standard_input_ends_the_wait_at_once() -> Result<(), String> {
    let (stop, after) = waited(Requests::input_closed)?;
    assert_eq!((stop, after), (Stop::InputClosed, Duration::ZERO));
    Ok(())
}

#[test]
fn only_the_first_stop_signal_is_kept() -> Result<(), String> {
    let (stop, _) = waited(|requests| {
        requests.signaled("SIGINT");
        requests.signaled("SIGTERM");
    })?;
    assert_eq!(stop, Stop::Signaled("SIGINT"));
    Ok(())
}
