use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, mpsc};
use std::task::{Wake, Waker};
use std::time::Duration;

use super::{AT_ONCE, Watchers, Watching};

/// A task that counts how often it was woken.
#[derive(Default)]
struct Woken(AtomicUsize);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::AcqRel);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::AcqRel);
    }
}

impl Woken {
    fn times(&self) -> usize {
        self.0.load(Ordering::Acquire)
    }
}

fn task() -> (Arc<Woken>, Waker) {
    let woken = Arc::new(Woken::default());
    (Arc::clone(&woken), Waker::from(woken))
}

#[test]
fn a_task_that_watches_is_woken_at_every_change() {
    let watchers = Arc::new(Watchers::default());
    let (woken, waker) = task();
    let mut watching = Watching::new(Arc::clone(&watchers));
    watchers.wake();
    assert_eq!(woken.times(), 0, "woken before it watched");

    watching.keep(&waker);
    watchers.wake();
    watchers.wake();
    assert_eq!(woken.times(), 2);
    assert_eq!(watchers.watching(), 1);
}

#[test]
fn a_task_that_watches_anew_is_woken_in_place_of_the_one_before() {
    let watchers = Arc::new(Watchers::default());
    let (first, first_waker) = task();
    let (second, second_waker) = task();
    let mut watching = Watching::new(Arc::clone(&watchers));
    watching.keep(&first_waker);
    watching.keep(&second_waker);
    watchers.wake();
    assert_eq!((first.times(), second.times()), (0, 1));
    assert_eq!(watchers.watching(), 1, "a connection has one place");
}

#[test]
fn a_task_that_ended_is_no_longer_woken_and_leaves_nothing_behind() {
    let watchers = Arc::new(Watchers::default());
    let (gone, gone_waker) = task();
    let (stays, stays_waker) = task();
    let mut ended = Watching::new(Arc::clone(&watchers));
    let mut open = Watching::new(Arc::clone(&watchers));
    ended.keep(&gone_waker);
    open.keep(&stays_waker);
    drop(ended);
    watchers.wake();
    assert_eq!((gone.times(), stays.times()), (0, 1));
    assert_eq!(watchers.watching(), 1);

    // One that never watched leaves nothing either.
    drop(Watching::new(Arc::clone(&watchers)));
    drop(open);
    assert_eq!(watchers.watching(), 0);
}

#[test]
fn every_task_is_woken_once_however_many_watch() {
    let watchers = Arc::new(Watchers::default());
    let count = AT_ONCE.saturating_mul(3).saturating_add(7);
    let mut tasks = Vec::with_capacity(count);
    for _ in 0..count {
        let (woken, waker) = task();
        let mut watching = Watching::new(Arc::clone(&watchers));
        watching.keep(&waker);
        tasks.push((woken, watching));
    }
    watchers.wake();
    let missed = tasks.iter().filter(|(woken, _)| woken.times() != 1).count();
    assert_eq!(missed, 0, "of {count} tasks");
}

/// A task that stops watching as it is woken, as one that ends at once
/// does.
#[derive(Default)]
struct Leaves {
    place: Mutex<Option<Watching>>,
    woken: Woken,
}

impl Wake for Leaves {
    fn wake(self: Arc<Self>) {
        self.woken.0.fetch_add(1, Ordering::AcqRel);
        let left = self
            .place
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        drop(left);
    }
}

#[test]
fn a_task_may_stop_watching_as_it_is_woken() {
    let watchers = Arc::new(Watchers::default());
    let leaves = Arc::new(Leaves::default());
    let mut watching = Watching::new(Arc::clone(&watchers));
    watching.keep(&Waker::from(Arc::clone(&leaves)));
    *leaves.place.lock().unwrap_or_else(PoisonError::into_inner) = Some(watching);

    // The wake holds no lock while it wakes, or this would never end.
    let (done, waited) = mpsc::channel();
    let waking = Arc::clone(&watchers);
    let wake = std::thread::spawn(move || {
        waking.wake();
        done.send(())
    });
    assert!(
        waited.recv_timeout(Duration::from_secs(10)).is_ok(),
        "the wake never ended"
    );
    assert!(wake.join().is_ok());
    assert_eq!(leaves.woken.times(), 1);
    assert_eq!(watchers.watching(), 0);
}
