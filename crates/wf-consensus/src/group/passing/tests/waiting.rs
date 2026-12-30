//! Commands that wait for their turn (ADR-064): how many, how long, and what
//! they are told when there is none.

use super::*;

/// A leader that takes every command and never answers.
fn holding() -> Decides {
    Decides {
        waits: Some(Mutex::default()),
        ..Decides::default()
    }
}

fn started(asker: Asker<Tcp>) -> (Passing, impl Future<Output = ()> + Send + 'static) {
    let Asker {
        known,
        place,
        transport,
        machine,
    } = asker;
    start(known, place, transport, &machine)
}

type Tell = mpsc::UnboundedSender<Result<Vec<u8>, Unanswered>>;

/// Passes `words` on; its answer goes to `tell`.
fn pass(passing: &Passing, words: Vec<u8>, tell: &Tell) {
    let tell = tell.clone();
    let done = move |answer| {
        let _sent = tell.send(answer);
    };
    passing.pass(words, Box::new(done));
}

/// More commands than go at once all get their answer.
#[test]
fn many_commands_take_turns() -> TestResult {
    const MANY: usize = AT_ONCE * 3;
    runtime()?.block_on(async {
        let machine = Decides {
            answers: Mutex::new(vec![Some(b"done"); MANY]),
            waits: None,
        };
        let (_known, asker) = asker(Some(1), "", machine);
        let (passing, passes) = started(asker);
        let passes = tokio::spawn(passes);
        let (tell, mut answers) = mpsc::unbounded_channel();
        for _ in 0..MANY {
            pass(&passing, b"question".to_vec(), &tell);
        }
        for _ in 0..MANY {
            assert_eq!(answers.recv().await, Some(Ok(b"done".to_vec())));
        }
        passes.abort();
        let _stopped = passes.await;
        pass(&passing, b"question".to_vec(), &tell);
        assert_eq!(answers.recv().await, Some(Err(Unanswered::NotLed)));
        Ok(())
    })
}

type Answers = mpsc::UnboundedReceiver<(usize, Result<Vec<u8>, Unanswered>)>;

/// As many commands as go at once, to a leader that never answers, and one
/// more, which came a while before; with where their answers go.
fn stuck(before: Duration) -> TestResult<(tokio::task::JoinHandle<()>, Answers)> {
    let (known, asker) = asker(Some(1), "", holding());
    let (questions, waiting) = mpsc::unbounded_channel();
    let (tell, answers) = mpsc::unbounded_channel();
    for number in 0..=AT_ONCE {
        let tell = tell.clone();
        let came = if number == AT_ONCE {
            Instant::now().checked_sub(before)
        } else {
            Some(Instant::now())
        };
        let done: Passed = Box::new(move |answer| {
            let _sent = tell.send((number, answer));
        });
        let sent = questions.send(Question {
            words: b"question".to_vec(),
            came: came.ok_or("a clock that just began")?,
            waiter: Waiter::of(done),
        });
        sent.map_err(|_| "no one takes them")?;
    }
    let passes = tokio::spawn(async move {
        run(Arc::new(asker), waiting).await;
        drop((known, questions));
    });
    Ok((passes, answers))
}

/// A leader that takes commands and answers none holds every turn: whoever
/// waits for one is told in time.
#[test]
fn a_command_waits_for_its_turn_no_longer_than_for_a_leader() -> TestResult {
    runtime()?.block_on(async {
        let began = Instant::now();
        let left = Duration::from_millis(300);
        let (passes, mut answers) = stuck(LOOK_FOR.saturating_sub(left))?;
        let told = answers.recv().await;
        assert_eq!(told, Some((AT_ONCE, Err(Unanswered::Busy))));
        let took = began.elapsed();
        assert!(took >= left && took < LOOK_FOR, "after {took:?}");
        passes.abort();
        Ok(())
    })
}

/// Everyone who asked is told when the member stops: one that was on its way
/// may have been done.
#[test]
fn a_member_that_stops_tells_who_waits() -> TestResult {
    runtime()?.block_on(async {
        let (passes, mut answers) = stuck(Duration::ZERO)?;
        // Until each that has a turn is on its way.
        tokio::time::sleep(Duration::from_millis(200)).await;
        passes.abort();
        let mut told = Vec::new();
        while let Some(answer) = answers.recv().await {
            told.push(answer);
        }
        told.sort_by_key(|(number, _)| *number);
        let lost = (0..AT_ONCE).map(|number| (number, Err(Unanswered::Lost)));
        let waited = (AT_ONCE, Err(Unanswered::NotLed));
        assert_eq!(told, lost.chain([waited]).collect::<Vec<_>>());
        Ok(())
    })
}

/// A client that hangs up leaves its command behind, so the requests in
/// flight do not bound what waits: its bytes do.
#[test]
fn what_waits_for_a_leader_is_bounded() -> TestResult {
    runtime()?.block_on(async {
        for (bytes, fit) in [(1024 * 1024, 15), (0, ROOM / EACH)] {
            let (_known, asker) = asker(Some(1), "", holding());
            let (passing, passes) = started(asker);
            let passes = tokio::spawn(passes);
            let (tell, mut answers) = mpsc::unbounded_channel();
            for _ in 0..fit {
                pass(&passing, vec![0; bytes], &tell);
            }
            assert!(answers.try_recv().is_err(), "{bytes} bytes");
            pass(&passing, vec![0; bytes], &tell);
            assert_eq!(answers.try_recv(), Ok(Err(Unanswered::Busy)), "{bytes}");
            // Whoever is told makes room.
            passes.abort();
            let _stopped = passes.await;
            for _ in 0..fit {
                let told = answers.recv().await;
                assert!(matches!(told, Some(Err(_))), "{bytes} bytes");
            }
            pass(&passing, vec![0; bytes], &tell);
            assert_eq!(answers.recv().await, Some(Err(Unanswered::NotLed)));
        }
        Ok(())
    })
}

/// One that is larger than all that may wait goes when nothing else does.
#[test]
fn a_command_of_any_size_goes_alone() -> TestResult {
    runtime()?.block_on(async {
        let (_known, asker) = asker(Some(1), "", holding());
        let (passing, _passes) = started(asker);
        let (tell, mut answers) = mpsc::unbounded_channel();
        for _ in 0..2 {
            pass(&passing, vec![0; ROOM * 2], &tell);
        }
        assert_eq!(answers.try_recv(), Ok(Err(Unanswered::Busy)));
        assert!(answers.try_recv().is_err());
        Ok(())
    })
}
