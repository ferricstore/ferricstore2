//! Authentication and ACL on a connection (ADR-030), as Elixir's native
//! server: once a user has a password, every command but the handshake,
//! `AUTH` and `COMMAND_EXEC` is refused with `NOAUTH` until the connection
//! authenticates; `AUTH` (opcode 0x0002, or as text) with a wrong password
//! is `WRONGPASS` and failures are limited; a command outside the user's
//! rules is `NOPERM`; the handshake says `auth_required`; frames are capped
//! at 64 KiB until then. Whether a connection must authenticate is decided
//! as it opens, as Elixir's `require_auth`; a session closes once its
//! user's credentials change, while a permission change applies to the
//! next command. The service here holds a real view of the users and
//! takes `secret` as alice's password.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use wf_api_tcp::frame::FLAG_CUSTOM_PAYLOAD;
use wf_api_tcp::session::{ClientRules, Connections, InFlight, ServerInfo};
use wf_application::authorization::attempts::Limiter;
use wf_application::authorization::touched::Touched;
use wf_application::authorization::{
    AccessService, Credential, Refusal, Session, SignedIn, User, Users, parse_rule,
};
use wf_application::commands::flow::{FlowCommand, FlowService, Term};
use wf_application::commands::queue::{
    ClaimFlows, ClaimedFlow, CompleteFlow, CreateFlows, ItemOutcome, QueueService, Reply,
    ServiceError,
};

use super::connection_guards::closed;
use super::typed::{Typed, at, bin, encode, map, reply};
use super::{Client, Running, Scripted, TestResult, info, listening, serving_as};

const PING: u16 = 0x0003;
const AUTH: u16 = 0x0002;
const HELLO: u16 = 0x0001;
const COMMAND_EXEC: u16 = 0x0100;
const STATUS_AUTH: u16 = 2;
/// What the node tells a sign-in while as many wait as may.
const COME_BACK: &str = "ERR too many authentication attempts; retry after 1000 ms";
const STATUS_NOPERM: u16 = 3;

mod attempts;
mod keys;
mod push;
mod reads;
mod workers;

/// The clock a user's end is on, in milliseconds since the epoch.
fn wall_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        })
}

/// alice's rules: `+@flow -flow.policy.set`, a stand-in hash.
const ALICE: [&str; 5] = [
    "on",
    "#pbkdf2-sha256$1$AA$AA",
    "+@flow",
    "-flow.policy.set",
    "~*",
];

/// The scripted service with a real view of the users.
pub(super) struct Guarded {
    users: Users,
    /// The limiter the node counts every transport's attempts in.
    attempts: Option<Arc<Limiter>>,
    /// As many sign-ins wait for the password thread as may.
    full: AtomicBool,
    /// For each read the node checks (ADR-062), whether it came with its
    /// caller's rights.
    reads: Mutex<Vec<bool>>,
}

impl Guarded {
    /// With alice.
    pub(super) fn new() -> TestResult<Arc<Self>> {
        Self::counting(None)
    }

    /// With alice, on a node that counts sign-in attempts in `attempts`.
    fn counting(attempts: Option<Arc<Limiter>>) -> TestResult<Arc<Self>> {
        let guarded = Arc::new(Self {
            users: Users::default(),
            attempts,
            full: AtomicBool::new(false),
            reads: Mutex::default(),
        });
        guarded.alice(&ALICE)?;
        Ok(guarded)
    }

    /// The reads since it was last asked.
    fn reads(&self) -> Vec<bool> {
        std::mem::take(&mut self.reads.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// alice as these rules make her, changed from what she was.
    pub(super) fn alice(&self, rules: &[&str]) -> TestResult {
        let rules = rules
            .iter()
            .map(|rule| parse_rule(rule.as_bytes()))
            .collect::<Result<Vec<_>, _>>()?;
        let mut alice = self.users.get(b"alice").unwrap_or_default();
        alice.apply(&rules)?;
        self.users.put(b"alice", Some(alice));
        Ok(())
    }
}

impl QueueService for Guarded {
    fn create(&self, request: CreateFlows, reply: Reply<Vec<ItemOutcome>>) {
        Scripted.create(request, reply);
    }

    fn claim(&self, request: ClaimFlows, reply: Reply<Vec<ClaimedFlow>>) {
        Scripted.claim(request, reply);
    }

    fn complete(&self, completions: Vec<CompleteFlow>, reply: Reply<Vec<ItemOutcome>>) {
        Scripted.complete(completions, reply);
    }
}

impl FlowService for Guarded {
    fn execute(&self, command: FlowCommand, reply: Reply<Term>) {
        let carried = match &command {
            FlowCommand::Get(get) => Some(get.reader.is_some()),
            FlowCommand::ValueMget(read) => Some(read.reader.is_some()),
            _ => None,
        };
        let mut reads = self.reads.lock().unwrap_or_else(PoisonError::into_inner);
        reads.extend(carried);
        drop(reads);
        Scripted.execute(command, reply);
    }
}

impl AccessService for Guarded {
    fn session(&self) -> Session {
        self.users.open()
    }

    fn current(&self, session: &mut Session) -> bool {
        self.users.current_with_clock(session, wall_ms)
    }

    fn check(&self, session: &Session, command: &str) -> Result<(), Refusal> {
        self.users.check_with_clock(session, command, wall_ms)
    }

    fn user(&self, name: &[u8]) -> Option<User> {
        self.users.get(name)
    }

    fn check_touched(
        &self,
        session: &Session,
        command: &str,
        touched: &dyn Touched,
    ) -> Result<(), Refusal> {
        self.users.check_touched(session, command, touched)
    }

    fn check_flow(
        &self,
        session: &Session,
        name: &str,
        command: &mut FlowCommand,
    ) -> Result<(), Refusal> {
        self.users.check_flow(session, name, command)
    }

    fn attempts(&self) -> Option<Arc<Limiter>> {
        self.attempts.clone()
    }

    /// The password thread's answer, with `secret` standing for alice's
    /// hash.
    fn authenticate(&self, name: &[u8], password: Vec<u8>, reply: Reply<Option<Session>>) {
        if self.full.load(Ordering::SeqCst) {
            return reply(Err(ServiceError::NoAuth(COME_BACK.to_owned())));
        }
        reply(Ok(match self.users.credential(name, wall_ms()) {
            Credential::Refused => None,
            Credential::Open(session) => Some(session),
            Credential::Hash(_, session) | Credential::Digest(_, session) => {
                (password == b"secret").then_some(session)
            }
        }));
    }

    fn acl(&self, caller: &SignedIn, args: Vec<Vec<u8>>, reply: Reply<Term>) {
        let whoami = args
            .first()
            .is_some_and(|sub| sub.eq_ignore_ascii_case(b"WHOAMI"));
        reply(Ok(if whoami {
            Term::Bin(caller.name().to_vec())
        } else {
            Term::Nil
        }));
    }
}

fn guarded() -> TestResult<Running> {
    Ok(serving(Guarded::new()?)?.0)
}

pub(super) fn serving(guarded: Arc<Guarded>) -> TestResult<(Running, Arc<Guarded>)> {
    let running = listening(
        false,
        InFlight::default(),
        Arc::clone(&guarded) as Arc<_>,
        BTreeMap::new(),
        Connections::default(),
    )?;
    Ok((running, guarded))
}

fn exec(command: &str, args: &[&str]) -> TestResult<Vec<u8>> {
    encode(&map(&[
        ("command", bin(command)),
        (
            "args",
            Typed::List(args.iter().map(|arg| bin(arg)).collect()),
        ),
    ]))
}

pub(super) fn auth(client: &mut Client, user: &str, password: &str) -> TestResult<(u16, Typed)> {
    let body = encode(&map(&[
        ("username", bin(user)),
        ("password", bin(password)),
    ]))?;
    reply(&client.call(AUTH, 0, 0, &body)?.body)
}

fn message(value: &Typed) -> TestResult<Typed> {
    Ok(at(value, &["message"])?.clone())
}

#[test]
fn before_authenticating_a_command_is_refused_with_noauth() -> TestResult {
    let running = guarded()?;
    let mut client = Client::connect(&running)?;
    let (status, refused) = reply(&client.call(PING, 0, 0, &[])?.body)?;
    assert_eq!(status, STATUS_AUTH);
    assert_eq!(message(&refused)?, bin("NOAUTH Authentication required."));
    let (status, _) = reply(
        &client
            .call(COMMAND_EXEC, 0, 0, &exec("FLOW.GET", &["f1"])?)?
            .body,
    )?;
    assert_eq!(status, STATUS_AUTH, "the text form is checked too");
    // The handshake passes, and says authentication is required.
    let (status, hello) = reply(&client.call(HELLO, 0, 0, &encode(&map(&[]))?)?.body)?;
    assert_eq!(status, 0);
    assert_eq!(at(&hello, &["auth_required"])?, &Typed::Bool(true));
    Ok(())
}

#[test]
fn auth_with_the_password_lets_the_user_s_commands_through() -> TestResult {
    let running = guarded()?;
    let mut client = Client::connect(&running)?;
    assert_eq!(auth(&mut client, "alice", "secret")?, (0, bin("OK")));
    assert_eq!(
        reply(&client.call(PING, 0, 0, &[])?.body)?.0,
        STATUS_NOPERM,
        "PING is not @flow"
    );
    let whoami = client.call(COMMAND_EXEC, 0, 0, &exec("ACL", &["WHOAMI"])?)?;
    assert_eq!(reply(&whoami.body)?.0, STATUS_NOPERM, "ACL is @admin");
    let (status, refused) = reply(
        &client
            .call(COMMAND_EXEC, 0, 0, &exec("FLOW.POLICY.SET", &[])?)?
            .body,
    )?;
    assert_eq!(status, STATUS_NOPERM);
    assert_eq!(
        message(&refused)?,
        bin("NOPERM this user has no permissions to run the 'flow.policy.set' command")
    );
    // AUTH as text, on another connection.
    let mut other = Client::connect(&running)?;
    let authed = other.call(COMMAND_EXEC, 0, 0, &exec("AUTH", &["alice", "secret"])?)?;
    assert_eq!(reply(&authed.body)?, (0, bin("OK")));
    Ok(())
}

#[test]
fn a_wrong_password_is_wrongpass_and_failures_are_limited() -> TestResult {
    // Elixir: 10 attempts a minute per client address and user.
    let running = guarded()?;
    let mut client = Client::connect(&running)?;
    let (status, refused) = auth(&mut client, "alice", "wrong")?;
    assert_eq!(status, STATUS_AUTH);
    assert_eq!(
        message(&refused)?,
        bin("WRONGPASS invalid username-password pair or user is disabled.")
    );
    for _ in 1..10 {
        auth(&mut client, "alice", "wrong")?;
    }
    let (status, limited) = auth(&mut client, "alice", "secret")?;
    assert_eq!(status, STATUS_AUTH);
    let Typed::Bin(text) = message(&limited)? else {
        return Err("no message".into());
    };
    assert!(
        text.starts_with(b"ERR too many authentication attempts; retry after "),
        "{}",
        String::from_utf8_lossy(&text)
    );
    Ok(())
}

#[test]
fn before_authenticating_a_frame_over_64_kib_closes_the_connection() -> TestResult {
    // Elixir's `native_unauthenticated_max_frame_bytes`.
    let running = guarded()?;
    let mut client = Client::connect(&running)?;
    client.send(PING, 0, FLAG_CUSTOM_PAYLOAD, &vec![0; 64 * 1024 + 1])?;
    assert!(closed(&mut client.stream)?, "the frame was read");
    Ok(())
}

#[test]
fn a_connection_opened_before_any_password_keeps_running_as_default() -> TestResult {
    // Elixir decides `require_auth` as a connection opens: the SDK's
    // admin connection sets users up with passwords and goes on.
    let (running, guarded) = serving(Arc::new(Guarded {
        users: Users::default(),
        attempts: None,
        full: AtomicBool::new(false),
        reads: Mutex::default(),
    }))?;
    let mut admin = Client::connect(&running)?;
    assert_eq!(reply(&admin.call(PING, 0, 0, &[])?.body)?.0, 0);
    guarded.alice(&ALICE)?;
    assert_eq!(
        reply(&admin.call(PING, 0, 0, &[])?.body)?.0,
        0,
        "opened before the password: still default"
    );
    let (_, hello) = reply(&admin.call(HELLO, 0, 0, &encode(&map(&[]))?)?.body)?;
    assert_eq!(at(&hello, &["auth_required"])?, &Typed::Bool(false));
    let mut later = Client::connect(&running)?;
    assert_eq!(reply(&later.call(PING, 0, 0, &[])?.body)?.0, STATUS_AUTH);
    let (_, hello) = reply(&later.call(HELLO, 0, 0, &encode(&map(&[]))?)?.body)?;
    assert_eq!(at(&hello, &["auth_required"])?, &Typed::Bool(true));
    Ok(())
}

#[test]
fn a_session_closes_once_its_user_s_credentials_change() -> TestResult {
    // Elixir closes a session whose user changed; here a permission
    // change applies to the next command and a credential change closes.
    let (running, guarded) = serving(Guarded::new()?)?;
    let mut client = Client::connect(&running)?;
    assert_eq!(auth(&mut client, "alice", "secret")?, (0, bin("OK")));
    let get = exec("FLOW.GET", &["f1"])?;
    let (status, _) = reply(&client.call(COMMAND_EXEC, 0, 0, &get)?.body)?;
    assert!(status != STATUS_AUTH && status != STATUS_NOPERM, "{status}");
    guarded.alice(&["-flow.get"])?;
    let (status, _) = reply(&client.call(COMMAND_EXEC, 0, 0, &get)?.body)?;
    assert_eq!(
        status, STATUS_NOPERM,
        "the permission change applies at once"
    );
    guarded.alice(&["#pbkdf2-sha256$1$AQ$AQ"])?;
    client.send(COMMAND_EXEC, 0, 0, &get)?;
    assert!(closed(&mut client.stream)?, "the password changed");
    // Turned off and on again, the old session does not come back.
    let mut other = Client::connect(&running)?;
    assert_eq!(auth(&mut other, "alice", "secret")?, (0, bin("OK")));
    guarded.alice(&["off"])?;
    guarded.alice(&["on"])?;
    other.send(COMMAND_EXEC, 0, 0, &get)?;
    assert!(closed(&mut other.stream)?, "off, then on");
    Ok(())
}

#[test]
fn an_idle_session_closes_once_its_user_s_credentials_change() -> TestResult {
    // Elixir pushes the close to a session whose user changed. A connection
    // waiting for its next frame, idle or with a claim waiting, closes
    // within a second, so a waiting claim cannot answer a revoked user.
    let (running, guarded) = serving(Guarded::new()?)?;
    let mut client = Client::connect(&running)?;
    assert_eq!(auth(&mut client, "alice", "secret")?, (0, bin("OK")));
    guarded.alice(&["#pbkdf2-sha256$1$AQ$AQ"])?;
    assert!(
        closed(&mut client.stream)?,
        "closed with no frame sent after the change"
    );
    Ok(())
}

#[test]
fn in_protected_mode_a_client_on_this_host_is_served() -> TestResult {
    // Elixir's protected mode turns away clients on other hosts while no
    // user has a password, and serves this host's. Tests connect from this
    // host only; the refusal is `session::auth`'s own test.
    let guarded = Arc::new(Guarded {
        users: Users::default(),
        attempts: None,
        full: AtomicBool::new(false),
        reads: Mutex::default(),
    });
    let running = serving_as(guarded, |port| ServerInfo {
        clients: ClientRules {
            protected_mode: true,
            ..ClientRules::default()
        },
        ..info(port)
    })?;
    let mut client = Client::connect(&running)?;
    assert_eq!(reply(&client.call(PING, 0, 0, &[])?.body)?.0, 0);
    Ok(())
}

#[test]
fn pipeline_enforces_noauth_and_per_command_acl_rules() -> TestResult {
    use super::pipeline_rules::{command, items, pipeline};

    const PIPELINE: u16 = 0x000E;
    let running = guarded()?;
    let mut client = Client::connect(&running)?;

    // Before AUTH, every item inside PIPELINE must be refused with NOAUTH ("auth").
    let pre_auth = pipeline(
        None,
        vec![
            command(i64::from(PING), 1, map(&[])),
            command(0x0202, 2, map(&[("id", bin("f1"))])),
            command(
                0x0203,
                3,
                map(&[
                    ("type", bin("jobs")),
                    ("state", bin("queued")),
                    ("worker", bin("w1")),
                ]),
            ),
        ],
    )?;
    let pre_items = items(&client.call(PIPELINE, 0, 0, &pre_auth)?.body)?;
    assert_eq!(pre_items.len(), 3);
    for (status, value) in &pre_items {
        assert_eq!(*status, bin("auth"), "{value:?}");
    }

    // After AUTH as alice (+@flow -flow.policy.set ~*), allowed FLOW.GET and
    // FLOW.CLAIM_DUE run while denied PING and FLOW.POLICY.SET return NOPERM ("noperm").
    assert_eq!(auth(&mut client, "alice", "secret")?, (0, bin("OK")));
    let post_auth = pipeline(
        None,
        vec![
            command(i64::from(PING), 10, map(&[])),
            command(0x0202, 11, map(&[("id", bin("f1"))])),
            command(0x021E, 12, map(&[("type", bin("jobs"))])),
            command(
                0x0203,
                13,
                map(&[
                    ("type", bin("jobs")),
                    ("state", bin("queued")),
                    ("worker", bin("w1")),
                ]),
            ),
        ],
    )?;
    let post_items = items(&client.call(PIPELINE, 0, 0, &post_auth)?.body)?;
    assert_eq!(post_items.len(), 4);
    assert_eq!(
        post_items.first().map(|(s, _)| s),
        Some(&bin("noperm")),
        "PING is outside +@flow: {post_items:?}"
    );
    assert_eq!(
        post_items.get(1).map(|(s, _)| s),
        Some(&bin("ok")),
        "FLOW.GET is allowed: {post_items:?}"
    );
    assert_eq!(
        post_items.get(2).map(|(s, _)| s),
        Some(&bin("noperm")),
        "FLOW.POLICY.SET is denied: {post_items:?}"
    );
    assert_eq!(
        post_items.get(3).map(|(s, _)| s),
        Some(&bin("ok")),
        "FLOW.CLAIM_DUE is allowed: {post_items:?}"
    );
    Ok(())
}
