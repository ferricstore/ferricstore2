//! The clients' waits (ADR-045, step 9): while one member hangs, as one cut
//! off from its peers or paused does, some workers go on with another.

use std::collections::BTreeSet;
use std::io::{Read as _, Write as _};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use crate::TestResult;
use crate::group::MEMBERS;
use crate::history::{Act, Outcome};
use crate::workload::{self, Shared, WORKERS};

/// How long the members hang: less than the first worker waits, and enough
/// for the others to have left two that do.
const HANG: Duration = Duration::from_secs(3);

/// What a member that answers says to every command: it is done.
const ANSWER: &str = "HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n\
                      {\"results\":[{\"status\":\"ok\",\"value\":\"OK\"}]}";

/// Takes requests until `gone`, and answers each; one that `hangs` keeps
/// each without a word until `over`, and closes them all then.
fn member(
    listener: &TcpListener,
    hangs: bool,
    over: &AtomicBool,
    gone: &AtomicBool,
) -> std::io::Result<()> {
    listener.set_nonblocking(true)?;
    let mut held = Vec::new();
    while !gone.load(Ordering::SeqCst) {
        if over.load(Ordering::SeqCst) {
            held.clear();
        }
        let Ok((mut stream, _)) = listener.accept() else {
            thread::sleep(Duration::from_millis(1));
            continue;
        };
        if hangs {
            held.push(stream);
            continue;
        }
        stream.set_nonblocking(false)?;
        // The client sends its request at once and in one write.
        let _read = stream.read(&mut [0; 4096])?;
        stream.write_all(ANSWER.as_bytes())?;
    }
    Ok(())
}

#[test]
fn while_a_member_hangs_some_workers_create_flows_at_another_and_some_wait_on() -> TestResult {
    let listeners = [
        TcpListener::bind("127.0.0.1:0")?,
        TcpListener::bind("127.0.0.1:0")?,
        TcpListener::bind("127.0.0.1:0")?,
    ];
    let ports = listeners
        .iter()
        .map(|listener| listener.local_addr().map(|address| address.port()))
        .collect::<Result<Vec<_>, _>>()?;
    // Only one member answers, and the workers that would start there do not
    // run, so only one that leaves a hanging member reaches it.
    let answers = 2;
    let shared = Shared::new(ports);
    let (over, gone) = (AtomicBool::new(false), AtomicBool::new(false));
    thread::scope(|scope| {
        for (index, listener) in listeners.iter().enumerate() {
            let (over, gone) = (&over, &gone);
            scope.spawn(move || member(listener, index != answers, over, gone));
        }
        let shared = &shared;
        let workers: Vec<_> = (0..WORKERS)
            .filter(|client| client % MEMBERS != answers)
            .map(|client| scope.spawn(move || workload::work(shared, client, 7)))
            .collect();
        thread::sleep(HANG);
        shared.stop();
        over.store(true, Ordering::SeqCst);
        for worker in workers {
            let _ended = worker.join();
        }
        gone.store(true, Ordering::SeqCst);
    });
    let made: BTreeSet<usize> = shared
        .done()
        .ops
        .iter()
        .filter(|op| {
            matches!(
                op.act,
                Act::Create {
                    outcome: Outcome::Done(()),
                    ..
                }
            )
        })
        .map(|op| op.client)
        .collect();
    if made.is_empty() {
        return Err(format!("no worker left a hanging member in {HANG:?}").into());
    }
    if made.contains(&0) {
        return Err("the first worker did not wait on".into());
    }
    Ok(())
}
