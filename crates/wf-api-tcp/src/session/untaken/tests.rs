use std::io::{Error, ErrorKind};
use std::time::Duration;

use tokio::time::Instant;

use super::{PAUSE, Untaken, WARN_EVERY};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// A runtime whose clock moves only when every task waits.
fn runtime() -> TestResult<tokio::runtime::Runtime> {
    Ok(tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()?)
}

/// What the operating system answers a process that may open no more
/// files (`EMFILE`, 24 on Linux and macOS).
fn out_of_files() -> Error {
    Error::from_raw_os_error(24)
}

#[test]
fn a_client_that_left_before_it_was_taken_is_not_waited_for() {
    let mut untaken = Untaken::default();
    for kind in [
        ErrorKind::ConnectionAborted,
        ErrorKind::ConnectionReset,
        ErrorKind::Interrupted,
    ] {
        let pause = untaken.pause(&Error::from(kind), Instant::now());
        assert_eq!(pause, Duration::ZERO, "{kind:?}");
    }
    assert!(untaken.warned.is_none(), "a client that left was warned of");
}

#[test]
fn a_node_out_of_open_files_waits_before_it_takes_the_next() {
    let mut untaken = Untaken::default();
    let now = Instant::now();
    assert_eq!(untaken.pause(&out_of_files(), now), PAUSE);
    assert_eq!(untaken.pause(&Error::other("anything else"), now), PAUSE);
    assert!(PAUSE >= Duration::from_millis(10), "no pause to speak of");
}

#[test]
fn what_a_listener_cannot_take_is_warned_of_only_so_often() -> TestResult {
    let mut untaken = Untaken::default();
    let first = Instant::now();
    let at = |after: Duration| first.checked_add(after).ok_or("time overflows");
    assert!(untaken.warns(first), "the first failure was not warned of");
    assert!(!untaken.warns(at(PAUSE)?), "warned again at once");
    let before = WARN_EVERY.saturating_sub(Duration::from_millis(1));
    assert!(!untaken.warns(at(before)?), "warned again too soon");
    assert!(untaken.warns(at(WARN_EVERY)?), "not warned of again");
    assert!(!untaken.warns(at(WARN_EVERY.saturating_add(PAUSE))?));
    Ok(())
}

#[test]
fn a_listener_that_waited_tries_again() -> TestResult {
    runtime()?.block_on(async {
        let mut untaken = Untaken::default();
        let mut never = Box::pin(std::future::pending::<()>());
        let started = Instant::now();
        let goes_on = untaken.wait(&out_of_files(), never.as_mut()).await;
        assert!(goes_on, "the listener ended");
        assert_eq!(started.elapsed(), PAUSE);

        let started = Instant::now();
        let left = Error::from(ErrorKind::ConnectionAborted);
        assert!(untaken.wait(&left, never.as_mut()).await);
        assert_eq!(started.elapsed(), Duration::ZERO, "waited for a client");
        Ok(())
    })
}

#[test]
fn a_listener_that_waits_ends_with_its_server() -> TestResult {
    runtime()?.block_on(async {
        let mut untaken = Untaken::default();
        let mut closing = Box::pin(tokio::time::sleep(Duration::from_millis(1)));
        let started = Instant::now();
        let goes_on = untaken.wait(&out_of_files(), closing.as_mut()).await;
        assert!(!goes_on, "the listener went on after its server stopped");
        assert_eq!(started.elapsed(), Duration::from_millis(1));
        Ok(())
    })
}
