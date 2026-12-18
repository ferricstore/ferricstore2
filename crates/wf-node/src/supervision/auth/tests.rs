//! The password pool and the users' file thread.

use std::sync::{Arc, Barrier, mpsc};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::{
    CryptoJob, IoJob, MAX_WAITING_BYTES, MAX_WAITING_CHECKS, check, hash, start_with_workers,
};

type TestResult = Result<(), Box<dyn std::error::Error>>;

#[test]
fn a_hash_checks_its_password_only() {
    let random = ring::rand::SystemRandom::new();
    let stored = hash(&random, b"secret").unwrap_or_default();
    assert!(stored.starts_with("pbkdf2-sha256$100000$"), "{stored}");
    assert!(check(&stored, b"secret"));
    assert!(!check(&stored, b"Secret"));
    assert!(!check("pbkdf2-sha256$0$AA$AA", b"secret"));
    assert!(!check("sha256$1$AA$AA", b"secret"));
}

#[test]
fn parallel_crypto_pool_runs_concurrently_without_blocking_io() -> TestResult {
    let pool = start_with_workers(2).ok_or("failed to start auth pool")?;
    let random = ring::rand::SystemRandom::new();
    let stored = hash(&random, b"secret").ok_or("failed to hash password")?;

    // Two crypto workers must both enter `done` at the same time to pass
    // `entered`, and stay parked on `release` while IO jobs run.
    let entered = Arc::new(Barrier::new(3));
    let release = Arc::new(Barrier::new(3));
    let (done_tx, done_rx) = mpsc::channel();
    for password in [b"secret".as_slice(), b"wrong".as_slice()] {
        let entered = Arc::clone(&entered);
        let release = Arc::clone(&release);
        let done_tx = done_tx.clone();
        let stored = stored.clone();
        pool.send_crypto(CryptoJob::Check {
            hash: stored,
            password: password.to_vec(),
            room: pool.room(password.len()).ok_or("no room for a check")?,
            done: Box::new(move |matched| {
                entered.wait();
                release.wait();
                let _sent = done_tx.send(matched);
            }),
        });
    }
    // Wait until BOTH crypto workers are concurrently busy inside `done`.
    entered.wait();

    // While all 2 crypto workers are occupied, ACL SAVE + LOAD must still
    // finish promptly on the dedicated `wf-auth-io` thread.
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos());
    let dir =
        std::env::temp_dir().join(format!("wf-auth-pool-test-{}-{stamp}", std::process::id()));
    std::fs::create_dir_all(&dir)?;

    let (save_tx, save_rx) = mpsc::channel();
    pool.send_io(IoJob::Save {
        directory: dir.clone(),
        contents: b"user default on nopass ~* +@all\n".to_vec(),
        done: Box::new(move |result| {
            let _sent = save_tx.send(result);
        }),
    });
    let saved = save_rx.recv_timeout(Duration::from_secs(5))?;
    assert!(saved.is_ok(), "save failed: {saved:?}");

    let (load_tx, load_rx) = mpsc::channel();
    pool.send_io(IoJob::Load {
        directory: dir.clone(),
        done: Box::new(move |result| {
            let _sent = load_tx.send(result);
        }),
    });
    let loaded = load_rx.recv_timeout(Duration::from_secs(5))??;
    assert_eq!(loaded, b"user default on nopass ~* +@all\n");

    // Release both crypto workers and verify both results arrived.
    release.wait();
    let mut results = vec![
        done_rx.recv_timeout(Duration::from_secs(5))?,
        done_rx.recv_timeout(Duration::from_secs(5))?,
    ];
    results.sort_unstable();
    assert_eq!(results, vec![false, true]);

    let _removed = std::fs::remove_dir_all(&dir);
    Ok(())
}

/// `ACL SETUSER`s that set passwords apply in the order they came, as one
/// password thread applied them: a later password is never overwritten by
/// an earlier one whose hash happened to finish second.
#[test]
fn password_hashes_finish_in_the_order_they_were_sent() -> TestResult {
    let pool = start_with_workers(2).ok_or("failed to start auth pool")?;
    let (order_tx, order_rx) = mpsc::channel();
    let (second_tx, second_rx) = mpsc::channel::<()>();
    let first_order = order_tx.clone();
    pool.send_crypto(CryptoJob::Hash {
        password: b"first".to_vec(),
        done: Box::new(move |hashed| {
            // Gives a second hash every chance to finish first.
            let _second = second_rx.recv_timeout(Duration::from_millis(500));
            let _sent = first_order.send(("first", hashed.is_some()));
        }),
    });
    pool.send_crypto(CryptoJob::Hash {
        password: b"second".to_vec(),
        done: Box::new(move |hashed| {
            let _sent = order_tx.send(("second", hashed.is_some()));
            let _told = second_tx.send(());
        }),
    });
    let order = [
        order_rx.recv_timeout(Duration::from_secs(10))?,
        order_rx.recv_timeout(Duration::from_secs(10))?,
    ];
    assert_eq!(order, [("first", true), ("second", true)]);
    Ok(())
}

/// A check waits for a worker with its password and outlasts a client
/// that hangs up, so only so many wait (review of ADR-038, F5).
#[test]
fn only_so_many_checks_wait_for_a_worker() -> TestResult {
    let pool = start_with_workers(1).ok_or("failed to start auth pool")?;
    let mut rooms = Vec::new();
    for _ in 0..MAX_WAITING_CHECKS {
        rooms.push(pool.room(8).ok_or("no room below the most")?);
    }
    assert_eq!(pool.waiting(), (MAX_WAITING_CHECKS, MAX_WAITING_CHECKS * 8));
    assert!(pool.room(8).is_none(), "one more than may wait");
    rooms.pop();
    assert!(pool.room(8).is_some(), "room given back is room again");
    Ok(())
}

#[test]
fn waiting_checks_hold_only_so_many_bytes_of_passwords() -> TestResult {
    let pool = start_with_workers(1).ok_or("failed to start auth pool")?;
    let half = MAX_WAITING_BYTES / 2;
    let first = pool.room(half).ok_or("no room for half the bytes")?;
    let second = pool.room(half).ok_or("no room for the other half")?;
    assert!(pool.room(1).is_none(), "one byte more than may wait");
    drop(first);
    let again = pool.room(half);
    assert!(again.is_some(), "room given back is room again");
    drop((second, again));
    assert_eq!(pool.waiting(), (0, 0));
    Ok(())
}

#[test]
fn a_check_waits_no_more_once_a_worker_has_it() -> TestResult {
    let pool = start_with_workers(1).ok_or("failed to start auth pool")?;
    let entered = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let (done_tx, done_rx) = mpsc::channel();
    // The one worker takes the first check and is held in its answer.
    let (inside, held, first_done) = (Arc::clone(&entered), Arc::clone(&release), done_tx.clone());
    pool.send_crypto(CryptoJob::Check {
        hash: "pbkdf2-sha256$1$AA$AA".to_owned(),
        password: b"first".to_vec(),
        room: pool.room(5).ok_or("no room for a check")?,
        done: Box::new(move |_matched| {
            inside.wait();
            held.wait();
            let _sent = first_done.send(1_u8);
        }),
    });
    entered.wait();
    assert_eq!(pool.waiting(), (0, 0), "the worker has it");
    // The second waits behind it, with its password.
    pool.send_crypto(CryptoJob::Check {
        hash: "pbkdf2-sha256$1$AA$AA".to_owned(),
        password: b"second!".to_vec(),
        room: pool.room(7).ok_or("no room for a check")?,
        done: Box::new(move |_matched| {
            let _sent = done_tx.send(2_u8);
        }),
    });
    assert_eq!(pool.waiting(), (1, 7));
    release.wait();
    assert_eq!(done_rx.recv_timeout(Duration::from_secs(5))?, 1);
    assert_eq!(done_rx.recv_timeout(Duration::from_secs(5))?, 2);
    assert_eq!(pool.waiting(), (0, 0));
    Ok(())
}
