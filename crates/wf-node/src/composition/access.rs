//! The node's users for its transports (ADR-030): the view shard 0 keeps
//! current, passwords checked and hashed on the parallel PBKDF2 pool, and the
//! `ACL` subcommands, whose changes shard 0 decides and logs; `ACL SAVE`,
//! `ACL LOAD` and auto-save write and read `acl.conf` on the serialized auth
//! I/O thread.

use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};

use wf_application::authorization::attempts::Limiter;
use wf_application::authorization::touched::Touched;
use wf_application::authorization::{
    self, AccessService, Credential, Refusal, Rule, Session, User, Users, parse_rule, secret,
};
use wf_application::commands::flow::{FlowCommand, Term};
use wf_application::commands::queue::{Reply, ServiceError};

use crate::supervision::auth::{AuthPool, CryptoJob, IoJob, STAND_IN};
use crate::supervision::shard::Request;
use crate::supervision::shard::state::UserChange;

use super::QueueNode;
use super::router::Router;

mod issue;

pub(super) use issue::sweep;

/// Shard 0, which keeps the users.
const OWNER: usize = 0;

/// What a sign-in is told while as many wait for the password threads as
/// may: to come back, in the words of an attempt past the limit.
const TOO_MANY_WAIT: &str = "ERR too many authentication attempts; retry after 1000 ms";

/// The node's users, its auth worker pool, and the directory of its users'
/// file. 64-byte aligned so `Router` (`#[repr(C)]`) isolates its leading
/// `claim_turn` atomic on its own cache line ahead of `access`.
#[repr(align(64))]
pub(crate) struct Access {
    pub(crate) users: Arc<Users>,
    pool: AuthPool,
    directory: PathBuf,
    /// The sign-in attempts of every transport (ADR-038).
    attempts: Arc<Limiter>,
}

impl Access {
    pub(crate) fn new(users: Arc<Users>, pool: AuthPool, directory: PathBuf) -> Self {
        Self {
            users,
            pool,
            directory,
            attempts: Arc::default(),
        }
    }

    /// Saves the users after every later change (Elixir's
    /// `FERRICSTORE_ACL_AUTO_SAVE`). The view holds the hook, so the hook
    /// holds the view weakly.
    pub(crate) fn save_on_change(&self) {
        let io = Mutex::new(self.pool.clone_io());
        let directory = self.directory.clone();
        let users = Arc::downgrade(&self.users);
        self.users.on_change(Box::new(move || {
            let Some(users) = users.upgrade() else {
                return;
            };
            let job = IoJob::AutoSave {
                directory: directory.clone(),
                users,
            };
            // The thread is gone only once the node stops.
            let _sent = io.lock().unwrap_or_else(PoisonError::into_inner).send(job);
        }));
    }

    /// Hands a CPU-bound password job to the parallel PBKDF2 pool; one it can
    /// no longer take fails at once.
    fn send_crypto(&self, job: CryptoJob) {
        self.pool.send_crypto(job);
    }

    /// Hands a serialized `acl.conf` file job to the auth I/O thread; one it
    /// can no longer take fails at once.
    fn send_io(&self, job: IoJob) {
        self.pool.send_io(job);
    }
}

fn rejected(text: impl Into<String>) -> ServiceError {
    ServiceError::rejected(text.into())
}

fn wall_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        })
}

impl AccessService for QueueNode {
    fn session(&self) -> Session {
        self.router
            .as_ref()
            .map_or_else(Session::default, |router| router.access.users.open())
    }

    fn current(&self, session: &mut Session) -> bool {
        self.router
            .as_ref()
            .is_none_or(|router| router.access.users.current_with_clock(session, wall_ms))
    }

    fn auth_generation(&self) -> Option<u64> {
        self.router
            .as_ref()
            .map(|router| router.access.users.generation())
    }

    fn check(&self, session: &Session, command: &str) -> Result<(), Refusal> {
        self.router.as_ref().map_or(Ok(()), |router| {
            router
                .access
                .users
                .check_with_clock(session, command, wall_ms)
        })
    }

    fn user(&self, name: &[u8]) -> Option<User> {
        self.router.as_ref()?.access.users.get(name)
    }

    fn check_touched(
        &self,
        session: &Session,
        command: &str,
        touched: &dyn Touched,
    ) -> Result<(), Refusal> {
        self.router.as_ref().map_or(Ok(()), |router| {
            router.access.users.check_touched(session, command, touched)
        })
    }

    fn check_flow(
        &self,
        session: &Session,
        name: &str,
        command: &mut FlowCommand,
    ) -> Result<(), Refusal> {
        self.router.as_ref().map_or(Ok(()), |router| {
            router.access.users.check_flow(session, name, command)
        })
    }

    fn authenticate(&self, name: &[u8], password: Vec<u8>, reply: Reply<Option<Session>>) {
        let Some(router) = self.router.as_ref() else {
            return reply(Err(ServiceError::Unavailable));
        };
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
        let Some(room) = router.access.pool.room(password.len()) else {
            return reply(Err(ServiceError::NoAuth(TOO_MANY_WAIT.to_owned())));
        };
        let job = CryptoJob::Check {
            hash,
            password,
            room,
            done: Box::new(move |matched| reply(Ok(session.filter(|_| open || matched)))),
        };
        router.access.send_crypto(job);
    }

    fn attempts(&self) -> Option<Arc<Limiter>> {
        let router = self.router.as_ref()?;
        Some(Arc::clone(&router.access.attempts))
    }

    fn acl(&self, caller: &[u8], args: Vec<Vec<u8>>, reply: Reply<Term>) {
        let Some(router) = self.router.as_ref() else {
            return reply(Err(ServiceError::Unavailable));
        };
        run(router, caller, args, reply);
    }
}

/// Runs one `ACL` subcommand.
fn run(router: &Arc<Router>, caller: &[u8], args: Vec<Vec<u8>>, reply: Reply<Term>) {
    let mut args = args.into_iter();
    let subcommand = args
        .next()
        .map(|name| String::from_utf8_lossy(&name).to_ascii_uppercase())
        .unwrap_or_default();
    let rest: Vec<Vec<u8>> = args.collect();
    let users = &router.access.users;
    match (subcommand.as_str(), rest.as_slice()) {
        ("SETUSER", [name, rules @ ..]) => set_user(router, name.clone(), rules, reply),
        ("DELUSER", names) if !names.is_empty() => delete_users(router, names.to_vec(), 0, reply),
        ("GETUSER", [name]) => reply(Ok(users
            .get(name)
            .map_or(Term::Nil, |user| describe(&user)))),
        ("LIST", []) => reply(Ok(Term::List(
            users
                .names()
                .into_iter()
                .filter_map(|name| {
                    users
                        .get(&name)
                        .map(|user| Term::text(&user.describe(&name)))
                })
                .collect(),
        ))),
        ("USERS", []) => reply(Ok(Term::List(
            users.names().into_iter().map(Term::Bin).collect(),
        ))),
        ("WHOAMI", []) => reply(Ok(Term::Bin(caller.to_vec()))),
        ("CAT", []) => reply(Ok(Term::List(
            authorization::category_names()
                .iter()
                .map(|name| Term::text(name))
                .collect(),
        ))),
        ("ISSUE", words) => issue::issue(router, caller, words, reply),
        ("RENEW", words) => issue::renew(router, caller, words, reply),
        ("REVOKE", words) => issue::revoke(router, caller, words, reply),
        ("ISSUED", words) => issue::list(router, caller, words, reply),
        ("SAVE", []) => save(router, reply),
        ("LOAD", []) => load(router, reply),
        (
            "SETUSER" | "DELUSER" | "GETUSER" | "LIST" | "USERS" | "WHOAMI" | "CAT" | "SAVE"
            | "LOAD",
            _,
        ) => {
            reply(Err(rejected(format!(
                "ERR wrong number of arguments for 'acl|{}' command",
                subcommand.to_ascii_lowercase()
            ))));
        }
        _ => reply(Err(rejected(format!(
            "ERR unknown subcommand '{}'. Try ACL HELP.",
            subcommand.to_ascii_lowercase()
        )))),
    }
}

/// `ACL GETUSER`'s map: flags, password hashes, commands, keys, channels.
fn describe(user: &User) -> Term {
    let line = user.describe(b"");
    wf_application::commands::flow::term::map(vec![
        ("enabled", Term::Bool(user.enabled())),
        (
            "passwords",
            Term::List(user.password().map(Term::text).into_iter().collect()),
        ),
        ("keys", Term::text(&user.key_rules().describe())),
        ("rules", Term::text(line.trim_start_matches("user  "))),
    ])
}

/// `ACL SETUSER`: every rule read first, so a bad one changes nothing, the
/// passwords hashed on the password thread, then shard 0 decides.
fn set_user(router: &Arc<Router>, name: Vec<u8>, texts: &[Vec<u8>], reply: Reply<Term>) {
    let rules = match texts
        .iter()
        .map(|text| parse_rule(text))
        .collect::<Result<Vec<_>, _>>()
    {
        Ok(rules) => rules,
        Err(error) => return reply(Err(rejected(error))),
    };
    let router = Arc::clone(router);
    hash_passwords(
        &Arc::clone(&router),
        rules,
        Box::new(move |hashed| match hashed {
            Some(rules) => router.send(
                OWNER,
                Request::User {
                    change: UserChange::Set(name, rules),
                    done: reply,
                },
            ),
            None => reply(Err(ServiceError::Unavailable)),
        }),
    );
}

/// `rules` with every password hashed; `None` if one could not be.
fn hash_passwords(
    router: &Arc<Router>,
    mut rules: Vec<Rule>,
    done: Box<dyn FnOnce(Option<Vec<Rule>>) + Send>,
) {
    let Some(at) = rules
        .iter()
        .position(|rule| matches!(rule, Rule::Password(_)))
    else {
        return done(Some(rules));
    };
    let Some(Rule::Password(password)) = rules.get(at).cloned() else {
        return done(None);
    };
    let next = Arc::clone(router);
    let job = CryptoJob::Hash {
        password,
        done: Box::new(move |hash| {
            let Some(hash) = hash else {
                return done(None);
            };
            if let Some(rule) = rules.get_mut(at) {
                *rule = Rule::Hash(hash);
            }
            hash_passwords(&next, rules, done);
        }),
    };
    router.access.send_crypto(job);
}

/// `ACL DELUSER`: each name in turn on shard 0; replies how many went.
fn delete_users(router: &Arc<Router>, mut names: Vec<Vec<u8>>, removed: u64, reply: Reply<Term>) {
    let Some(name) = names.pop() else {
        return reply(Ok(Term::int(removed)));
    };
    let next = Arc::clone(router);
    router.send(
        OWNER,
        Request::User {
            change: UserChange::Delete(name),
            done: Box::new(move |result| match result {
                Ok(Term::Int(count)) => {
                    let count = u64::try_from(count).unwrap_or(0);
                    delete_users(&next, names, removed.saturating_add(count), reply);
                }
                Ok(_) => delete_users(&next, names, removed, reply),
                Err(error) => reply(Err(error)),
            }),
        },
    );
}

/// `ACL SAVE`: the users as they are, written to `acl.conf` on the
/// password thread.
fn save(router: &Arc<Router>, reply: Reply<Term>) {
    let access = &router.access;
    let contents = authorization::file::render(
        &access.users.all(),
        &authorization::file::timestamp(wall_ms()),
    );
    access.send_io(IoJob::Save {
        directory: access.directory.clone(),
        contents: contents.into_bytes(),
        done: Box::new(move |saved| reply(saved.map(|()| Term::text("OK")).map_err(rejected))),
    });
}

/// `ACL LOAD`: `acl.conf` read and checked whole on the password thread,
/// then shard 0 replaces the users with its own as one logged change.
fn load(router: &Arc<Router>, reply: Reply<Term>) {
    let next = Arc::clone(router);
    router.access.send_io(IoJob::Load {
        directory: router.access.directory.clone(),
        done: Box::new(move |read| {
            let users = read
                .and_then(|bytes| {
                    String::from_utf8(bytes).map_err(|_| "ERR Invalid ACL file contents".to_owned())
                })
                .and_then(|text| authorization::file::parse(&text));
            match users {
                Ok(users) => next.send(
                    OWNER,
                    Request::User {
                        change: UserChange::Load(users),
                        done: reply,
                    },
                ),
                Err(error) => reply(Err(rejected(error))),
            }
        }),
    });
}
