//! A command passed on to the leader (ADR-064) is asked again only while
//! nothing was done with it.

use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use openraft::type_config::TypeConfigExt;
use openraft::type_config::alias::WatchSenderOf;
use openraft::type_config::async_runtime::watch::WatchSender;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use wf_ports::consensus::log::{Applied, Captured, CommittedProposal, SnapshotSource, Told};

use super::super::testing::{TestResult, runtime};
use super::super::transport::Tcp;
use super::super::wire::{Request, decode_request, encode_response};
use super::*;

const LIMIT: u32 = 64 * 1024;

/// A machine that answers a command with what `answers` holds next: `None`
/// says that it does not lead, and with none left it never tells: it forgets
/// who asked, or lets them wait where `waits` keeps them.
#[derive(Default)]
struct Decides {
    answers: Mutex<Vec<Option<&'static [u8]>>>,
    waits: Option<Mutex<Vec<Told>>>,
}

impl ReplicatedMachine for Decides {
    fn apply(&self, _proposals: Vec<CommittedProposal>, done: Applied) {
        done(Ok(()));
    }

    fn promote(&self, done: Applied) {
        done(Ok(()));
    }

    fn demote(&self) {}

    fn snapshot(&self, _done: Captured) -> bool {
        false
    }

    fn install(&self, _snapshot: Box<dyn SnapshotSource>, done: Applied) {
        done(Ok(()));
    }

    fn asked(&self, question: Vec<u8>, told: Told) {
        let next = self.answers.lock().map(|mut answers| answers.pop());
        if let Ok(Some(answer)) = next
            && question == b"question"
        {
            told(answer.map(<[u8]>::to_vec));
        } else if let Some(Ok(mut waits)) = self.waits.as_ref().map(Mutex::lock) {
            waits.push(told);
        }
    }
}

/// Another member: it answers each command with the next of `answers`, and
/// closes the connection once there is none. Its address, and how often it
/// was asked.
async fn member(answers: Vec<Response>) -> TestResult<(String, Arc<AtomicUsize>)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?.to_string();
    let asked = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&asked);
    tokio::spawn(async move {
        let mut answers = answers.into_iter();
        while let Ok((stream, _)) = listener.accept().await {
            let _closed = answer(stream, &count, answers.next()).await;
        }
    });
    Ok((address, asked))
}

async fn answer(
    mut stream: TcpStream,
    asked: &AtomicUsize,
    response: Option<Response>,
) -> TestResult {
    let mut request = vec![0; usize::try_from(stream.read_u32().await?)?];
    stream.read_exact(&mut request).await?;
    let (to, Request::Asked(question)) = decode_request(&request)? else {
        return Err("another request".into());
    };
    if to.member != 2 || question != b"question" {
        return Err("not what was asked".into());
    }
    asked.fetch_add(1, Ordering::SeqCst);
    if let Some(response) = response {
        let response = encode_response(&response)?;
        stream.write_u32(u32::try_from(response.len())?).await?;
        stream.write_all(&response).await?;
    }
    Ok(())
}

type Tells = WatchSenderOf<Config, RaftMetrics<Config>>;

fn leads(known: &Tells, leader: Option<u64>) {
    known.send_if_modified(|metrics| {
        metrics.current_leader = leader;
        true
    });
}

/// Member 1, which knows `leader`, of a group whose member 2 is at `address`.
fn asker(leader: Option<u64>, address: &str, machine: Decides) -> (Tells, Asker<Tcp>) {
    let (known, metrics) = Config::watch_channel(RaftMetrics::new_initial(1));
    leads(&known, leader);
    let peers = BTreeMap::from([(1, String::new()), (2, address.to_owned())]);
    let own = Recipient::of(&peers, 1);
    let asker = Asker {
        known: metrics,
        place: (peers, own, LIMIT),
        transport: Tcp,
        machine: Arc::new(machine),
    };
    (known, asker)
}

fn told(answer: &[u8]) -> Response {
    Response::Told(answer.to_vec())
}

fn refused(why: &str) -> Response {
    Response::Failed(why.to_owned())
}

/// A leader that just stepped down did nothing: it, or the next, is asked
/// again.
#[test]
fn a_command_goes_to_the_leader_and_again_while_none_took_it() -> TestResult {
    runtime()?.block_on(async {
        let (address, times) = member(vec![refused(NOT_LED), told(b"done")]).await?;
        let (_known, asker) = asker(Some(2), &address, Decides::default());
        let answer = asker.ask(b"question", Instant::now()).await;
        assert_eq!(answer, Ok(b"done".to_vec()));
        assert_eq!(times.load(Ordering::SeqCst), 2);
        Ok(())
    })
}

/// A leader that is gone was sent nothing: the one elected after it is asked.
#[test]
fn a_command_waits_for_the_next_leader() -> TestResult {
    runtime()?.block_on(async {
        let gone = TcpListener::bind("127.0.0.1:0").await?.local_addr()?;
        let machine = Decides {
            answers: Mutex::new(vec![Some(b"own"), None]),
            waits: None,
        };
        let (known, asker) = asker(Some(2), &gone.to_string(), machine);
        let elected = tokio::spawn(async move {
            for leader in [None, Some(1)] {
                tokio::time::sleep(Duration::from_millis(200)).await;
                leads(&known, leader);
            }
            known
        });
        let began = Instant::now();
        // This member itself: not yet serving at first.
        let answer = asker.ask(b"question", began).await;
        assert_eq!(answer, Ok(b"own".to_vec()));
        assert!(began.elapsed() >= Duration::from_millis(400));
        drop(elected.await?);
        Ok(())
    })
}

/// It may have been decided: asked again, it could be done twice.
#[test]
fn a_command_sent_and_not_answered_is_never_sent_again() -> TestResult {
    runtime()?.block_on(async {
        for answers in [vec![], vec![refused(NOT_TOLD), told(b"twice")]] {
            let (address, times) = member(answers).await?;
            let (_known, asker) = asker(Some(2), &address, Decides::default());
            let answer = asker.ask(b"question", Instant::now()).await;
            assert_eq!(answer, Err(Unanswered::Lost));
            assert_eq!(times.load(Ordering::SeqCst), 1);
        }
        Ok(())
    })
}

/// A leader that runs an earlier release refuses the question itself, and
/// goes on doing so: nobody waits for it.
#[test]
fn an_earlier_release_is_asked_once() -> TestResult {
    runtime()?.block_on(async {
        let refusal = refused("malformed peer message");
        let (address, times) = member(vec![refusal, told(b"never")]).await?;
        let (_known, asker) = asker(Some(2), &address, Decides::default());
        let answer = asker.ask(b"question", Instant::now()).await;
        assert_eq!(answer, Err(Unanswered::NotLed));
        assert_eq!(times.load(Ordering::SeqCst), 1);
        Ok(())
    })
}

/// Without a leader a command is refused in time, also one that waited for
/// its turn that long.
#[test]
fn no_leader_is_looked_for_no_longer_than_that() -> TestResult {
    runtime()?.block_on(async {
        let (_known, asker) = asker(None, "", Decides::default());
        let waited = LOOK_FOR.saturating_sub(Duration::from_millis(300));
        let came = Instant::now().checked_sub(waited);
        let came = came.ok_or("a clock that just began")?;
        assert_eq!(asker.ask(b"question", came).await, Err(Unanswered::NotLed));
        assert!((LOOK_FOR..LOOK_FOR * 2).contains(&came.elapsed()));
        Ok(())
    })
}

/// What a member answers another that passes a command on to it.
#[test]
fn a_member_answers_for_its_machine() -> TestResult {
    runtime()?.block_on(async {
        let machine: Arc<dyn ReplicatedMachine> = Arc::new(Decides {
            answers: Mutex::new(vec![None, Some(b"done")]),
            waits: None,
        });
        let machine = Some(&machine);
        for expected in [Ok(b"done".to_vec()), Err(NOT_LED), Err(NOT_TOLD)] {
            let answer = match answered(machine, b"question".to_vec()).await {
                Response::Told(answer) => Ok(answer),
                Response::Failed(why) => Err(why),
                _ => return Err("another response".into()),
            };
            assert_eq!(answer, expected.map_err(str::to_owned));
        }
        let none = answered(None, b"question".to_vec()).await;
        assert!(matches!(none, Response::Failed(why) if why == NOT_LED));
        Ok(())
    })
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
        let Asker {
            known,
            place,
            transport,
            machine,
        } = asker;
        let (passing, passes) = start(known, place, transport, &machine);
        let passes = tokio::spawn(passes);
        let (tell, mut answers) = mpsc::unbounded_channel();
        for _ in 0..MANY {
            let tell = tell.clone();
            let done = Box::new(move |answer| {
                let _sent = tell.send(answer);
            });
            passing.pass(b"question".to_vec(), done);
        }
        for _ in 0..MANY {
            assert_eq!(answers.recv().await, Some(Ok(b"done".to_vec())));
        }
        passes.abort();
        let _stopped = passes.await;
        let refused = Box::new(move |answer| {
            let _sent = tell.send(answer);
        });
        passing.pass(b"question".to_vec(), refused);
        assert_eq!(answers.recv().await, Some(Err(Unanswered::NotLed)));
        Ok(())
    })
}

type Answers = mpsc::UnboundedReceiver<(usize, Result<Vec<u8>, Unanswered>)>;

/// As many commands as go at once, to a leader that never answers, and one
/// more, which came a while before; with where their answers go.
fn stuck(before: Duration) -> TestResult<(tokio::task::JoinHandle<()>, Answers)> {
    let machine = Decides {
        waits: Some(Mutex::default()),
        ..Decides::default()
    };
    let (known, asker) = asker(Some(1), "", machine);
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
