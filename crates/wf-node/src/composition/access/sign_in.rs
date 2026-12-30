//! Signing in: the user's password or a temporary login's secret, checked
//! once this node knows its users (ADR-063).

use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

use wf_application::authorization::{Credential, Session, secret};
use wf_application::commands::flow::policy::PolicyGet;
use wf_application::commands::queue::{Reply, ServiceError};

use super::super::policy;
use super::super::router::Router;
use super::wall_ms;
use crate::supervision::auth::{CryptoJob, Room, STAND_IN};

/// What a sign-in is told while as many wait for the password threads as
/// may: to come back, in the words of an attempt past the limit.
const TOO_MANY_WAIT: &str = "ERR too many authentication attempts; retry after 1000 ms";

/// Who waits for this node to know its users. One question to the group
/// answers them all, so any number of clients that connect meanwhile delays
/// no one's answer.
#[derive(Debug, Default)]
pub(super) struct Waiting(Arc<Mutex<Vec<Asked>>>);

struct Asked(Reply<()>);

impl fmt::Debug for Asked {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Asked")
    }
}

impl Waiting {
    /// Adds `done`; the question to ask for everyone, when no one waited yet.
    fn join(&self, done: Reply<()>) -> Option<Question> {
        let mut waiting = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        waiting.push(Asked(done));
        (waiting.len() == 1).then(|| Question(Some(Arc::clone(&self.0))))
    }
}

/// The question everyone in the list waits for the answer to.
struct Question(Option<Arc<Mutex<Vec<Asked>>>>);

impl Question {
    /// Tells everyone what the group answered. Who comes after asks again.
    fn answer(mut self, known: &Result<(), ServiceError>) {
        self.tell(known);
    }

    fn tell(&mut self, known: &Result<(), ServiceError>) {
        let Some(waiting) = self.0.take() else {
            return;
        };
        let told = std::mem::take(&mut *waiting.lock().unwrap_or_else(PoisonError::into_inner));
        for Asked(done) in told {
            done(known.clone());
        }
    }
}

impl Drop for Question {
    /// A thread that was to answer may end with the question unanswered.
    fn drop(&mut self) {
        self.tell(&Err(ServiceError::Unavailable));
    }
}

/// Calls `done` once this node knows its users: at once, but in a group's
/// member that started and has not caught up since. That asks the leader as a
/// read does, then shard 0, which applies the changes of users; an error when
/// the group does not answer.
pub(super) fn when_known(router: &Arc<Router>, done: Reply<()>) {
    if !router.access.users.partial() {
        return done(Ok(()));
    }
    let Some(question) = router.access.waiting.join(done) else {
        return;
    };
    let asked = Arc::clone(router);
    router.when_readable(Box::new(move |readable| {
        if readable.is_err() {
            return question.answer(&readable);
        }
        let known = Arc::clone(&asked);
        // Any read of shard 0 is answered after what was applied before it.
        let any = PolicyGet {
            flow_type: Vec::new(),
            state: None,
        };
        policy::get(
            &asked,
            any,
            Box::new(move |answered| {
                question.answer(&answered.map(|_| known.access.users.complete()));
            }),
        );
    }));
}

/// Signs in as `name` with `password`. A member that has not caught up with
/// its group waits for it, since the user may be new, gone or have another
/// password there; when the group does not answer it signs in no one.
pub(super) fn authenticate(
    router: &Arc<Router>,
    name: &[u8],
    password: Vec<u8>,
    reply: Reply<Option<Session>>,
) {
    if !router.access.users.partial() {
        return check(router, name, (password, None), reply);
    }
    // It waits with its password, so it counts as one that waits.
    let Some(room) = router.access.pool.room(password.len()) else {
        return reply(Err(too_many()));
    };
    let (waited, name) = (Arc::clone(router), name.to_vec());
    when_known(
        router,
        Box::new(move |known| match known {
            Ok(()) => check(&waited, &name, (password, Some(room)), reply),
            Err(error) => reply(Err(error)),
        }),
    );
}

fn too_many() -> ServiceError {
    ServiceError::NoAuth(TOO_MANY_WAIT.to_owned())
}

/// Checks `password` against the users this node has now; `room` when it has
/// waited already.
fn check(
    router: &Router,
    name: &[u8],
    (password, room): (Vec<u8>, Option<Room>),
    reply: Reply<Option<Session>>,
) {
    // Every sign-in checks a hash, so a refused or password-less one
    // takes as long as one with a password.
    let (hash, session, open) = match router.access.users.credential(name, wall_ms()) {
        // A random secret needs no slow hash (ADR-062), so a worker's
        // sign-in waits for no password thread; a wrong one does, as it
        // would tell that the login lives.
        Credential::Digest(kept, session) if secret::matches(&kept, &password) => {
            return reply(Ok(Some(session)));
        }
        Credential::Refused | Credential::Digest(..) => (STAND_IN.to_owned(), None, false),
        Credential::Open(session) => (STAND_IN.to_owned(), Some(session), true),
        Credential::Hash(hash, session) => (hash, Some(session), false),
    };
    // A check outlasts a client that hangs up, so only so many wait.
    let Some(room) = room.or_else(|| router.access.pool.room(password.len())) else {
        return reply(Err(too_many()));
    };
    let job = CryptoJob::Check {
        hash,
        password,
        room,
        done: Box::new(move |matched| reply(Ok(session.filter(|_| open || matched)))),
    };
    router.access.send_crypto(job);
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use wf_application::commands::queue::ServiceError;

    use super::Waiting;

    #[test]
    fn one_question_answers_everyone_who_waits() -> Result<(), &'static str> {
        let waiting = Waiting::default();
        let (known, refused) = (Arc::new(AtomicUsize::new(0)), Arc::<AtomicUsize>::default());
        let join = || {
            let (known, refused) = (Arc::clone(&known), Arc::clone(&refused));
            waiting.join(Box::new(move |told| {
                let count = if told.is_ok() { known } else { refused };
                count.fetch_add(1, Ordering::SeqCst);
            }))
        };
        let told = || (known.load(Ordering::SeqCst), refused.load(Ordering::SeqCst));
        let question = join().ok_or("no question")?;
        assert!(join().is_none() && join().is_none());
        question.answer(&Err(ServiceError::Unavailable));
        assert_eq!(told(), (0, 3));
        // Who comes after that asks again.
        let question = join().ok_or("no question")?;
        assert!(join().is_none());
        question.answer(&Ok(()));
        assert_eq!(told(), (2, 3));
        // One that nobody answers, as its thread is gone, leaves no one waiting.
        let question = join().ok_or("no question")?;
        assert!(join().is_none());
        drop(question);
        assert_eq!(told(), (2, 5));
        assert!(join().is_some());
        Ok(())
    }
}
