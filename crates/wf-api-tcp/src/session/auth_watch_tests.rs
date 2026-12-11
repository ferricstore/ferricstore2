use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use wf_application::authorization::{
    AccessService, Credential, KeyRules, Refusal, Session, User, Users, parse_rule,
};
use wf_application::commands::flow::{FlowCommand, FlowService, Term};
use wf_application::commands::queue::{
    ClaimFlows, ClaimedFlow, CompleteFlow, CreateFlows, ItemOutcome, QueueService, Reply,
};

use super::{ClientRules, Connections, InFlight, Server, ServerInfo};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

struct WatchedAuthService {
    users: Users,
}

impl WatchedAuthService {
    fn new() -> TestResult<Arc<Self>> {
        let svc = Arc::new(Self {
            users: Users::default(),
        });
        svc.set_alice(&["on", "#pbkdf2-sha256$1$AA$AA", "+@all", "~*"])?;
        Ok(svc)
    }

    fn set_alice(&self, specs: &[&str]) -> TestResult {
        let rules = specs
            .iter()
            .map(|spec| parse_rule(spec.as_bytes()))
            .collect::<Result<Vec<_>, _>>()?;
        let mut alice = self.users.get(b"alice").unwrap_or_default();
        alice.apply(&rules)?;
        self.users.put(b"alice", Some(alice));
        Ok(())
    }
}

impl QueueService for WatchedAuthService {
    fn create(&self, _: CreateFlows, reply: Reply<Vec<ItemOutcome>>) {
        reply(Ok(Vec::new()));
    }

    fn claim(&self, _: ClaimFlows, reply: Reply<Vec<ClaimedFlow>>) {
        reply(Ok(Vec::new()));
    }

    fn complete(&self, _: Vec<CompleteFlow>, reply: Reply<Vec<ItemOutcome>>) {
        reply(Ok(Vec::new()));
    }
}

impl FlowService for WatchedAuthService {
    fn execute(&self, _: FlowCommand, reply: Reply<Term>) {
        reply(Ok(Term::Nil));
    }
}

impl AccessService for WatchedAuthService {
    fn session(&self) -> Session {
        self.users.open()
    }

    fn current(&self, session: &mut Session) -> bool {
        self.users.current(session)
    }

    fn auth_generation(&self) -> Option<u64> {
        Some(self.users.generation())
    }

    fn user(&self, name: &[u8]) -> Option<User> {
        self.users.get(name)
    }

    fn check(&self, session: &Session, command: &str) -> Result<(), Refusal> {
        self.users.check(session, command, 0)
    }

    fn key_rules(&self, session: &Session) -> KeyRules {
        self.users.key_rules(session)
    }

    fn authenticate(&self, name: &[u8], password: Vec<u8>, reply: Reply<Option<Session>>) {
        reply(Ok(match self.users.credential(name, 0) {
            Credential::Refused => None,
            Credential::Open(session) => Some(session),
            Credential::Hash(_, session) => (password == b"secret").then_some(session),
        }));
    }
}

fn encode_auth_frame() -> TestResult<Vec<u8>> {
    // Typed map (tag 6, u32 count, raw u32-prefixed keys, tag-4 binary values).
    let mut body = Vec::new();
    body.push(6);
    body.extend_from_slice(&2_u32.to_be_bytes());
    for (k, v) in [("username", "alice"), ("password", "secret")] {
        body.extend_from_slice(&u32::try_from(k.len())?.to_be_bytes());
        body.extend_from_slice(k.as_bytes());
        body.push(4);
        body.extend_from_slice(&u32::try_from(v.len())?.to_be_bytes());
        body.extend_from_slice(v.as_bytes());
    }
    let mut frame = Vec::with_capacity(24_usize.saturating_add(body.len()));
    frame.extend_from_slice(b"FSNP");
    frame.extend_from_slice(&[0x01, 0]);
    frame.extend_from_slice(&0_u32.to_be_bytes());
    frame.extend_from_slice(&0x0002_u16.to_be_bytes());
    frame.extend_from_slice(&1_u64.to_be_bytes());
    frame.extend_from_slice(&u32::try_from(body.len())?.to_be_bytes());
    frame.extend_from_slice(&body);
    Ok(frame)
}

#[test]
fn shared_auth_watcher_closes_idle_tcp_connection_fast_and_drains_cleanly() -> TestResult {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_io()
        .enable_time()
        .build()?;
    runtime.block_on(async {
        let service = WatchedAuthService::new()?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let info = Arc::new(ServerInfo {
            node: "watch-test".into(),
            host: "127.0.0.1".into(),
            port: addr.port(),
            shard_count: 1,
            client_clock: false,
            in_flight: InFlight::default(),
            members: BTreeMap::new(),
            connections: Connections {
                idle_timeout: Duration::from_secs(60),
                ..Connections::default()
            },
            health: false,
            tls_port: None,
            clients: ClientRules::default(),
        });
        let server = Server::start(listener, None, Arc::clone(&service) as Arc<_>, info);
        let mut stream = TcpStream::connect(addr).await?;
        stream.write_all(&encode_auth_frame()?).await?;
        let mut hdr = [0_u8; 24];
        stream.read_exact(&mut hdr).await?;
        let body_len = usize::try_from(u32::from_be_bytes(
            hdr.get(20..24).ok_or("short header")?.try_into()?,
        ))?;
        let mut reply_body = vec![0_u8; body_len];
        stream.read_exact(&mut reply_body).await?;
        // Status 0 (OK) is the first two bytes of reply body.
        assert_eq!(reply_body.get(..2), Some([0_u8, 0_u8].as_slice()));

        // Revoke alice while the connection sits completely idle; the single
        // server-wide 200ms watcher must close it well before 1s SESSION_CHECK.
        let started = Instant::now();
        service.set_alice(&["#pbkdf2-sha256$1$AQ$AQ"])?;
        let mut eof_buf = [0_u8; 16];
        let read = tokio::time::timeout(Duration::from_millis(750), stream.read(&mut eof_buf))
            .await
            .map_err(|_| "idle connection did not close within 750ms")??;
        assert_eq!(read, 0, "expected clean EOF on auth revocation");
        assert!(
            started.elapsed() < Duration::from_millis(750),
            "revocation took {:?}",
            started.elapsed()
        );
        drop(stream);
        assert_eq!(server.drain(Duration::from_secs(2)).await, 0);
        Ok(())
    })
}
