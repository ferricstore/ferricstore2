use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};

use super::super::super::budget::{ConnBudget, Node};
use super::super::super::{Connections, InFlight};
use super::super::{Outgoing, ReplyFrame};
use super::{Receiver, Sender, channel};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// Counts how often the task it stands for was woken.
#[derive(Default)]
struct Woken(AtomicUsize);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

impl Woken {
    fn times(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }
}

fn budget() -> Arc<ConnBudget> {
    let guards = Connections::default();
    ConnBudget::new(InFlight::default(), guards, Node::new(&guards))
}

/// A reply that holds one request's permits of `budget`.
fn reply(budget: &Arc<ConnBudget>, lane: u32, order: u64) -> TestResult<Outgoing> {
    let held = budget
        .try_admit(16)
        .and_then(|permits| permits.charge(24))
        .ok_or("no room for a reply")?;
    Ok(Outgoing {
        lane,
        order,
        unsolicited: false,
        frame: ReplyFrame::empty(),
        held,
    })
}

fn send(sender: &Sender, budget: &Arc<ConnBudget>, lane: u32, order: u64) -> TestResult {
    sender
        .send(reply(budget, lane, order)?)
        .map_err(|_| "the receiver is gone".into())
}

/// The orders of what `receiver` holds now, as it gives them.
fn orders(receiver: &mut Receiver) -> Vec<u64> {
    let mut seen = Vec::new();
    while let Ok(reply) = receiver.try_recv() {
        seen.push(reply.order);
    }
    seen
}

#[test]
fn replies_arrive_in_the_order_sent() -> TestResult {
    let budget = budget();
    let (sender, mut receiver) = channel();
    for order in 1..=3 {
        send(&sender, &budget, 0, order)?;
    }
    assert_eq!(orders(&mut receiver), [1, 2, 3]);
    // Replies sent while earlier ones were being taken follow them.
    send(&sender, &budget, 0, 4)?;
    let first = receiver.try_recv()?;
    send(&sender, &budget, 0, 5)?;
    assert_eq!(first.order, 4);
    assert_eq!(orders(&mut receiver), [5]);
    assert!(receiver.try_recv().is_err(), "nothing was left");
    Ok(())
}

#[test]
fn a_waiting_receiver_is_woken_by_the_next_reply_and_only_once() -> TestResult {
    let budget = budget();
    let (sender, mut receiver) = channel();
    let woken = Arc::new(Woken::default());
    let waker = Waker::from(Arc::clone(&woken));
    let mut cx = Context::from_waker(&waker);
    assert!(receiver.poll_recv(&mut cx).is_pending());
    assert_eq!(woken.times(), 0);
    send(&sender, &budget, 0, 1)?;
    assert_eq!(woken.times(), 1, "the reply did not wake the task");
    // The task has not run yet: a second reply need not wake it again.
    send(&sender, &budget, 0, 2)?;
    assert_eq!(woken.times(), 1);
    let Poll::Ready(Some(first)) = receiver.poll_recv(&mut cx) else {
        return Err("no reply for the woken task".into());
    };
    assert_eq!(first.order, 1);
    assert_eq!(orders(&mut receiver), [2]);
    // Waiting again, it is woken again.
    assert!(receiver.poll_recv(&mut cx).is_pending());
    send(&sender, &budget, 0, 3)?;
    assert_eq!(woken.times(), 2);
    Ok(())
}

#[test]
fn the_receiver_learns_once_every_sender_is_gone() -> TestResult {
    let budget = budget();
    let (sender, mut receiver) = channel();
    let woken = Arc::new(Woken::default());
    let waker = Waker::from(Arc::clone(&woken));
    let mut cx = Context::from_waker(&waker);
    let other = sender.clone();
    assert!(receiver.poll_recv(&mut cx).is_pending());
    drop(sender);
    assert_eq!(woken.times(), 0, "a sender is still there");
    assert!(receiver.poll_recv(&mut cx).is_pending());
    // What the last sender queued is given before the end is.
    send(&other, &budget, 0, 9)?;
    drop(other);
    let Poll::Ready(Some(last)) = receiver.poll_recv(&mut cx) else {
        return Err("the last reply was lost".into());
    };
    assert_eq!(last.order, 9);
    assert!(matches!(receiver.poll_recv(&mut cx), Poll::Ready(None)));
    Ok(())
}

#[test]
fn the_last_sender_going_wakes_a_waiting_receiver() {
    let (sender, mut receiver) = channel();
    let woken = Arc::new(Woken::default());
    let waker = Waker::from(Arc::clone(&woken));
    let mut cx = Context::from_waker(&waker);
    assert!(receiver.poll_recv(&mut cx).is_pending());
    drop(sender);
    assert_eq!(woken.times(), 1);
    assert!(matches!(receiver.poll_recv(&mut cx), Poll::Ready(None)));
}

#[test]
fn a_reply_sent_once_the_receiver_went_comes_back() -> TestResult {
    let budget = budget();
    let (sender, receiver) = channel();
    drop(receiver);
    let refused = sender.send(reply(&budget, 0, 1)?);
    assert!(refused.is_err(), "nobody takes the reply any more");
    assert!(
        !budget.idle(),
        "the reply given back still holds its permits"
    );
    drop(refused);
    assert!(budget.idle(), "dropping it gave the permits back");
    Ok(())
}

#[test]
fn replies_left_when_the_receiver_goes_give_back_what_they_hold() -> TestResult {
    let budget = budget();
    let (sender, mut receiver) = channel();
    for order in 0..5 {
        send(&sender, &budget, 0, order)?;
    }
    // Taking one moves all five to the receiver; two more wait behind.
    let first = receiver.try_recv()?;
    send(&sender, &budget, 0, 5)?;
    send(&sender, &budget, 0, 6)?;
    drop(first);
    assert!(!budget.idle());
    drop(receiver);
    assert!(budget.idle(), "a reply nobody will write kept its permits");
    drop(sender);
    Ok(())
}

#[test]
fn an_outbox_with_nothing_queued_holds_no_queue() -> TestResult {
    let budget = budget();
    let (sender, mut receiver) = channel();
    assert_eq!(receiver.held_bytes(), 0, "a new outbox set memory aside");
    assert!(!receiver.has_capacity());
    for order in 0..40 {
        send(&sender, &budget, 0, order)?;
    }
    assert_eq!(orders(&mut receiver).len(), 40);
    for order in 0..40 {
        send(&sender, &budget, 0, order)?;
    }
    assert_eq!(orders(&mut receiver).len(), 40);
    assert!(receiver.has_capacity());
    assert!(
        receiver.held_bytes() > 0,
        "both queues grew with the bursts"
    );
    receiver.shrink_idle();
    assert_eq!(receiver.held_bytes(), 0, "an idle outbox kept its queues");
    assert!(!receiver.has_capacity());
    // It still works after giving its memory back.
    send(&sender, &budget, 0, 7)?;
    assert_eq!(orders(&mut receiver), [7]);
    Ok(())
}

#[test]
fn an_outbox_keeps_replies_queued_while_it_shrinks() -> TestResult {
    let budget = budget();
    let (sender, mut receiver) = channel();
    send(&sender, &budget, 0, 1)?;
    receiver.shrink_idle();
    assert_eq!(orders(&mut receiver), [1]);
    Ok(())
}

#[test]
fn replies_from_many_threads_all_arrive_in_each_sender_s_order() -> TestResult {
    const SENDERS: u32 = 4;
    const EACH: u64 = 2_000;
    let guards = Connections::default();
    let in_flight = InFlight {
        requests: 16_384,
        ..InFlight::default()
    };
    let budget = ConnBudget::new(in_flight, guards, Node::new(&guards));
    let (sender, mut receiver) = channel();
    let mut threads = Vec::new();
    for lane in 0..SENDERS {
        let sender = sender.clone();
        let budget = Arc::clone(&budget);
        threads.push(std::thread::spawn(move || {
            (0..EACH).all(|order| send(&sender, &budget, lane, order).is_ok())
        }));
    }
    drop(sender);
    let parked = Waker::from(Arc::new(Parked(std::thread::current())));
    let mut cx = Context::from_waker(&parked);
    let mut next = [0_u64; 4];
    let mut total = 0_u64;
    loop {
        match receiver.poll_recv(&mut cx) {
            Poll::Ready(Some(reply)) => {
                let lane = usize::try_from(reply.lane)?;
                let expected = next.get_mut(lane).ok_or("unknown lane")?;
                assert_eq!(reply.order, *expected, "lane {lane} out of order");
                *expected = expected.saturating_add(1);
                total = total.saturating_add(1);
            }
            Poll::Ready(None) => break,
            Poll::Pending => std::thread::park(),
        }
    }
    for thread in threads {
        assert!(thread.join().map_err(|_| "a sender panicked")?);
    }
    assert_eq!(total, u64::from(SENDERS).saturating_mul(EACH));
    Ok(())
}

/// Unparks the thread that waits for replies.
struct Parked(std::thread::Thread);

impl Wake for Parked {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}
