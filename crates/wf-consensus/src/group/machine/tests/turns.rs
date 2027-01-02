//! A machine that is told late that a term is over, as when the thread that
//! tells it gets no processor for a while, may lead in a later one by then: it
//! leads on.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use wf_ports::consensus::log::{
    Applied, Captured, CommittedProposal, ReplicatedMachine, SnapshotSource,
};

use super::super::Leading;
use super::{Bridge, TestResult, store};

const WAIT: Duration = Duration::from_secs(10);

/// A machine whose demotion takes as long as the test says: it tells when one
/// begins, and ends it once it is let go.
struct Slow {
    serves: AtomicBool,
    began: Sender<()>,
    go: Mutex<Receiver<()>>,
}

impl ReplicatedMachine for Slow {
    fn apply(&self, _proposals: Vec<CommittedProposal>, done: Applied) {
        done(Ok(()));
    }
    fn promote(&self, done: Applied) {
        self.serves.store(true, Ordering::SeqCst);
        done(Ok(()));
    }
    fn demote(&self) {
        let _told = self.began.send(());
        let go = self.go.lock().unwrap_or_else(PoisonError::into_inner);
        let _let_go = go.recv_timeout(WAIT);
        self.serves.store(false, Ordering::SeqCst);
    }
    fn snapshot(&self, _done: Captured) -> bool {
        false
    }
    fn install(&self, _snapshot: Box<dyn SnapshotSource>, done: Applied) {
        done(Ok(()));
    }
}

/// The machine, where it tells that a demotion began, and where to let it go.
fn slow() -> (Arc<Slow>, Receiver<()>, Sender<()>) {
    let (began, begins) = channel();
    let (let_go, go) = channel();
    let machine = Slow {
        serves: AtomicBool::new(false),
        began,
        go: Mutex::new(go),
    };
    (Arc::new(machine), begins, let_go)
}

/// The member led in term 2, another in term 3, and it leads again in term 4
/// while the watcher still tells the machine that term 2 is over.
#[test]
fn a_machine_told_late_that_a_term_is_over_leads_in_the_next() -> TestResult {
    let (machine, begins, let_go) = slow();
    let leading = Leading::of(Arc::clone(&machine) as _);
    leading.term().store(2, Ordering::SeqCst);
    std::thread::scope(|threads| {
        let watcher = leading.clone();
        threads.spawn(move || watcher.end_if(|term| term.swap(0, Ordering::SeqCst) == 2));
        begins.recv_timeout(WAIT)?;
        threads.spawn(|| leading.begin(4, Box::new(|_led| {})));
        // Time enough to lead, were it not for the demotion under way.
        std::thread::sleep(Duration::from_millis(50));
        let_go.send(())?;
        Ok::<(), Box<dyn std::error::Error>>(())
    })?;
    assert_eq!(leading.term().load(Ordering::SeqCst), 4);
    assert!(machine.serves.load(Ordering::SeqCst), "it leads in term 4");
    Ok(())
}

/// What a leader owes its group is asked before it is acted on, and it may lead
/// in a later term by then, in which it is not to go.
#[test]
fn a_hand_over_meant_for_an_earlier_term_leaves_the_machine_leading() -> TestResult {
    let (machine, _begins, let_go) = slow();
    let bridge = Bridge::new(Arc::clone(&machine) as _, (1, 7), store()?);
    bridge.leading().begin(4, Box::new(|_led| {}));
    let_go.send(())?;
    assert!(!bridge.rests(2), "it does not lead in term 2 any more");
    assert!(machine.serves.load(Ordering::SeqCst));
    assert!(bridge.rests(4));
    assert!(!machine.serves.load(Ordering::SeqCst));
    Ok(())
}
