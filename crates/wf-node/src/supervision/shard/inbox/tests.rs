use super::*;

fn dummy_request() -> Request {
    Request::Quiet {
        done: Box::new(|_| {}),
    }
}

fn finish_quiet(req: Request) {
    if let Request::Quiet { done } = req {
        done(Ok(()));
    }
}

#[test]
fn fifo_batch_drain_respects_max_and_closes() {
    let inbox = ShardInbox::new();
    let sender = ShardSender::new(Arc::clone(&inbox));
    inbox.bind_current_thread();

    for _ in 0..5 {
        assert!(sender.push(dummy_request(), false).is_ok());
    }
    let mut round = Vec::new();
    assert_eq!(inbox.recv_round(&mut round, 3), RecvOutcome::Requests);
    assert_eq!(round.len(), 3);
    round.clear();
    assert_eq!(inbox.recv_round(&mut round, 3), RecvOutcome::Requests);
    assert_eq!(round.len(), 2);
    round.clear();

    drop(sender);
    assert_eq!(inbox.recv_round(&mut round, 3), RecvOutcome::Disconnected);
}

#[test]
fn deferred_wake_and_idle_tick_unpark_parked_shard() {
    let inbox = ShardInbox::new();
    let sender = ShardSender::new(Arc::clone(&inbox));
    let worker_inbox = Arc::clone(&inbox);
    let handle = std::thread::spawn(move || {
        worker_inbox.bind_current_thread();
        let mut round = Vec::new();
        let first = worker_inbox.recv_round(&mut round, 16);
        let second = worker_inbox.recv_round(&mut round, 16);
        let count = round.len();
        round.clear();
        let third = worker_inbox.recv_round(&mut round, 16);
        (first, second, count, third)
    });

    while !inbox.parked.load(Ordering::Relaxed) {
        std::thread::yield_now();
    }
    inbox.wake_idle();

    while !inbox.parked.load(Ordering::Relaxed) {
        std::thread::yield_now();
    }
    let woke1 = sender.push(dummy_request(), true).ok();
    let woke2 = sender.push(dummy_request(), true).ok();
    assert_eq!(woke1, Some(true));
    assert_eq!(woke2, Some(false));
    sender.unpark();

    while !inbox.parked.load(Ordering::Relaxed) {
        std::thread::yield_now();
    }
    drop(sender);

    let result = handle.join().ok();
    assert_eq!(
        result,
        Some((
            RecvOutcome::IdleTick,
            RecvOutcome::Requests,
            2,
            RecvOutcome::Disconnected
        ))
    );
}

#[test]
fn try_recv_round_never_parks_and_observes_requests_and_close() {
    let inbox = ShardInbox::new();
    let sender = ShardSender::new(Arc::clone(&inbox));
    let mut round = Vec::new();
    assert_eq!(inbox.try_recv_round(&mut round, 16), None);
    assert!(!inbox.parked.load(Ordering::Relaxed));
    assert!(sender.push(dummy_request(), false).is_ok());
    assert_eq!(
        inbox.try_recv_round(&mut round, 16),
        Some(RecvOutcome::Requests)
    );
    assert_eq!(round.len(), 1);
    round.clear();
    drop(sender);
    assert_eq!(
        inbox.try_recv_round(&mut round, 16),
        Some(RecvOutcome::Disconnected)
    );
}

#[test]
fn burst_drain_preserves_strict_fifo_order_and_shrinks_capacity() {
    let inbox = ShardInbox::new();
    let sender = ShardSender::new(Arc::clone(&inbox));
    inbox.bind_current_thread();

    let observed = Arc::new(Mutex::new(Vec::with_capacity(5_000)));
    for seq in 0_usize..5_000 {
        let log = Arc::clone(&observed);
        let req = Request::Quiet {
            done: Box::new(move |_| {
                log.lock().unwrap_or_else(PoisonError::into_inner).push(seq);
            }),
        };
        assert!(sender.push(req, false).is_ok());
    }

    let mut round = Vec::with_capacity(256);
    let mut drained = 0_usize;
    while drained < 5_000 {
        assert_eq!(inbox.recv_round(&mut round, 256), RecvOutcome::Requests);
        assert!(!round.is_empty() && round.len() <= 256);
        drained = drained.saturating_add(round.len());
        round.drain(..).for_each(finish_quiet);
    }
    assert_eq!(drained, 5_000);
    let got = observed
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    let expected: Vec<usize> = (0_usize..5_000).collect();
    assert_eq!(got, expected);

    let capacity = inbox
        .state
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .queue
        .capacity();
    assert!(
        capacity <= 512,
        "expected VecDeque capacity to shrink after draining burst, got {capacity}"
    );
}

#[test]
fn push_many_preserves_order_and_fails_cleanly_when_closed() {
    let inbox = ShardInbox::new();
    let sender = ShardSender::new(Arc::clone(&inbox));
    inbox.bind_current_thread();
    let mut batch = vec![dummy_request(), dummy_request(), dummy_request()];
    assert_eq!(sender.push_many(&mut batch, true), Ok(false));
    assert!(batch.is_empty());
    let mut round = Vec::new();
    assert_eq!(inbox.recv_round(&mut round, 8), RecvOutcome::Requests);
    assert_eq!(round.len(), 3);
    inbox.close();
    let mut rejected = vec![dummy_request()];
    assert_eq!(sender.push_many(&mut rejected, true), Err(()));
    assert_eq!(rejected.len(), 1);
}

#[test]
fn wake_cold_returns_cold_wake_distinct_from_idle_tick() {
    let inbox = ShardInbox::new();
    let mut round = Vec::new();
    inbox.wake_cold();
    assert_eq!(
        inbox.try_recv_round(&mut round, 8),
        Some(RecvOutcome::ColdWake)
    );
    assert_eq!(inbox.try_recv_round(&mut round, 8), None);
}
