//! A command that changes the temporary logins (ADR-064), decided by shard 0
//! of the member that leads: a member that does not passes it on, so that a
//! client may ask any. It passes on who asked, the words, and for `ACL ISSUE`
//! the name and the digest of the secret it made: the secret itself stays
//! with the member that tells it.

use std::sync::Arc;

use wf_application::authorization::SignedIn;
use wf_application::authorization::issued::{self, Issue};
use wf_application::commands::flow::Term;
use wf_application::commands::queue::{Reply, ServiceError};
use wf_consensus::group::Unanswered;
use wf_ports::consensus::log::Told;

use crate::supervision::shard::Request;
use crate::supervision::shard::state::{LoginChange, Revoked, UserChange};

use super::super::admission::Class;
use super::super::router::Router;
use super::{OWNER, rejected, wall_ms};

/// The commands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Command {
    /// `ACL ISSUE`: its words follow the login's name and digest.
    Issue,
    Renew,
    Revoke,
}

impl Command {
    const ALL: [Self; 3] = [Self::Issue, Self::Renew, Self::Revoke];

    const fn name(self) -> &'static [u8] {
        match self {
            Self::Issue => b"ISSUE",
            Self::Renew => b"RENEW",
            Self::Revoke => b"REVOKE",
        }
    }
}

/// One command: who asks, and with which words.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Asked {
    pub(super) caller: SignedIn,
    pub(super) command: Command,
    pub(super) words: Vec<Vec<u8>>,
}

fn is(word: &[u8], name: &[u8]) -> bool {
    word.eq_ignore_ascii_case(name)
}

impl Asked {
    /// What it changes.
    ///
    /// # Errors
    /// Words that are not the command's.
    fn change(&self) -> Result<LoginChange, ServiceError> {
        let form = match (self.command, self.words.as_slice()) {
            (Command::Issue, [name, digest, words @ ..]) => {
                return Ok(LoginChange::Issue {
                    name: name.clone(),
                    issue: Box::new(Issue::read(words).map_err(rejected)?),
                    digest: String::from_utf8_lossy(digest).into_owned(),
                });
            }
            (Command::Issue, _) => "ACL ISSUE TTL <seconds> <rules>...",
            (Command::Renew, [name, ttl, seconds]) if is(ttl, b"TTL") => {
                return Ok(LoginChange::Renew {
                    name: name.clone(),
                    ttl_ms: issued::lasting_ms("TTL", seconds).map_err(rejected)?,
                });
            }
            (Command::Renew, _) => "ACL RENEW <username> TTL <seconds>",
            (Command::Revoke, [all]) if is(all, b"ALL") => {
                return Ok(LoginChange::Revoke(Revoked::Of(
                    self.caller.name().to_vec(),
                )));
            }
            (Command::Revoke, [all, by, issuer]) if is(all, b"ALL") && is(by, b"BY") => {
                return Ok(LoginChange::Revoke(Revoked::Of(issuer.clone())));
            }
            (Command::Revoke, [first, ..]) if !is(first, b"ALL") => {
                return Ok(LoginChange::Revoke(Revoked::Named(self.words.clone())));
            }
            (Command::Revoke, _) => "ACL REVOKE <username>... or ACL REVOKE ALL [BY <issuer>]",
        };
        Err(rejected(format!("ERR use {form}")))
    }

    /// Its bytes on the way to the leader: a list of who asks, the digest of
    /// how it signed in, the command and its words.
    fn encode(&self) -> Option<Vec<u8>> {
        let head = [
            self.caller.name().to_vec(),
            self.caller.credentials().to_vec(),
            self.command.name().to_vec(),
        ];
        let words = head.into_iter().chain(self.words.iter().cloned());
        let mut out = Vec::new();
        Term::List(words.map(Term::Bin).collect()).encode(&mut out)?;
        Some(out)
    }

    /// What [`Self::encode`] wrote; `None` for a command this release does
    /// not know.
    fn decode(question: &[u8]) -> Option<Self> {
        let (Term::List(words), []) = Term::decode(question)? else {
            return None;
        };
        let mut words = words.into_iter().map(|word| match word {
            Term::Bin(word) => Some(word),
            _ => None,
        });
        let (name, credentials, command) = (words.next()??, words.next()??, words.next()??);
        Some(Self {
            caller: SignedIn::told(name, credentials),
            command: Command::ALL
                .into_iter()
                .find(|known| known.name() == command)?,
            words: words.collect::<Option<_>>()?,
        })
    }
}

/// Why this member did not decide a command: nothing was done.
#[derive(Clone, Copy)]
enum Undecided {
    /// It does not lead.
    NotLed,
    /// It leads as far as it knows, and no quorum said so in time.
    Alone,
}

/// Called once with what was decided, or why nothing was.
type Decided = Box<dyn FnOnce(Result<Result<Term, ServiceError>, Undecided>) + Send>;

/// Has shard 0 decide `asked`, here if this member leads, otherwise on the
/// member that does.
pub(super) fn decide(router: &Arc<Router>, asked: Asked, reply: Reply<Term>) {
    let asked = Arc::new(asked);
    let (next, again) = (Arc::clone(router), Arc::clone(&asked));
    let told = Box::new(move |decided| match decided {
        Ok(outcome) => reply(outcome),
        Err(Undecided::NotLed) => pass(next, &again, reply),
        // It looked for a leader as long as passing it on would.
        Err(Undecided::Alone) => reply(Err(ServiceError::Reroute)),
    });
    here(router, &asked, told);
}

/// Has this member's shard 0 decide `asked`, if it leads. A quorum confirms
/// that first, as before a read: what shard 0 refuses, and what changes
/// nothing, is logged nowhere, and a leader cut off from the others would
/// tell of logins as they were before.
fn here(router: &Arc<Router>, asked: &Asked, done: Decided) {
    let change = asked.change().and_then(|change| {
        router.serving()?;
        if asked.command == Command::Issue {
            // It only adds, so a node that has hardly any room left takes none.
            router.admit([OWNER], Class::Adds)?;
        }
        Ok(change)
    });
    let change = match change {
        Ok(change) => Box::new(change),
        Err(error) => return done(decided(Err(error))),
    };
    let (shards, caller) = (Arc::clone(router), asked.caller.clone());
    router.when_readable(Box::new(move |leads| match leads {
        Ok(()) => shards.send(
            OWNER,
            Request::User {
                change: UserChange::Login {
                    caller,
                    change,
                    now_ms: wall_ms(),
                },
                done: Box::new(move |outcome| done(decided(outcome))),
            },
        ),
        Err(ServiceError::Reroute) => done(Err(Undecided::Alone)),
        Err(error) => done(Ok(Err(error))),
    }));
}

/// What a member that leads answered; one that does not refuses all alike.
fn decided(outcome: Result<Term, ServiceError>) -> Result<Result<Term, ServiceError>, Undecided> {
    match outcome {
        Err(ServiceError::Reroute) => Err(Undecided::NotLed),
        outcome => Ok(outcome),
    }
}

/// Has the member that leads decide `asked`. Its answer is given once this
/// member applied what it tells of, so that whoever asks here next, and the
/// connections here of a login it renewed, go by it.
fn pass(router: Arc<Router>, asked: &Asked, reply: Reply<Term>) {
    let (Some(passing), Some(question)) = (router.passing.get().cloned(), asked.encode()) else {
        return reply(Err(ServiceError::Reroute));
    };
    let told = Box::new(move |answer: Result<Vec<u8>, Unanswered>| {
        let outcome = match answer {
            Ok(answer) => outcome(&answer),
            Err(Unanswered::NotLed) => Err(ServiceError::Reroute),
            Err(Unanswered::Busy) => Err(ServiceError::Busy),
            Err(Unanswered::Lost) => Err(ServiceError::Unavailable),
        };
        match outcome {
            // It is done, also if this member cannot follow now.
            Ok(told) => router.when_readable(Box::new(move |_| reply(Ok(told)))),
            Err(error) => reply(Err(error)),
        }
    });
    passing.pass(question, told);
}

/// Answers a command another member passed on, as its group's machine
/// (`ReplicatedMachine::asked`). It is never passed on again.
pub(in super::super) fn answer(router: &Arc<Router>, question: &[u8], told: Told) {
    let Some(asked) = Asked::decode(question) else {
        return told(Some(encoded(&Err(ServiceError::Reroute))));
    };
    let done = Box::new(move |decided: Result<_, Undecided>| {
        told(decided.ok().map(|outcome| encoded(&outcome)));
    });
    here(router, &asked, done);
}

/// An outcome's bytes on the way back: `0` and the reply, or what kind of
/// refusal it is and its text.
fn encoded(outcome: &Result<Term, ServiceError>) -> Vec<u8> {
    let (kind, value) = match outcome {
        Ok(reply) => (0, reply.clone()),
        Err(error) => {
            let kind = match error {
                ServiceError::NoPerm(_) => 2,
                ServiceError::Busy => 3,
                ServiceError::Unavailable => 4,
                ServiceError::Reroute => 5,
                ServiceError::NoAuth(_) => 6,
                _ => 1,
            };
            (kind, Term::text(&error.to_string()))
        }
    };
    let mut out = vec![kind];
    // One too large for its lengths does not read back: unknown there.
    let _fits = value.encode(&mut out);
    out
}

/// The outcome `answer` tells; one that does not read back is not known.
fn outcome(answer: &[u8]) -> Result<Term, ServiceError> {
    let read = answer.split_first().and_then(|(kind, value)| {
        let (value, []) = Term::decode(value)? else {
            return None;
        };
        Some((*kind, value))
    });
    let text = |value| match value {
        Term::Bin(text) => String::from_utf8_lossy(&text).into_owned(),
        _ => String::new(),
    };
    match read {
        Some((0, reply)) => Ok(reply),
        Some((1, value)) => Err(ServiceError::rejected(text(value))),
        Some((2, value)) => Err(ServiceError::NoPerm(text(value))),
        Some((3, _)) => Err(ServiceError::Busy),
        Some((5, _)) => Err(ServiceError::Reroute),
        Some((6, value)) => Err(ServiceError::NoAuth(text(value))),
        _ => Err(ServiceError::Unavailable),
    }
}

#[cfg(test)]
mod tests;
