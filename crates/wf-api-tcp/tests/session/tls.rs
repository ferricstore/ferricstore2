//! TLS on the native port (ADR-028), as Elixir's `TlsListener`: a second
//! listener with the node's certificate, TLS 1.3 and 1.2; with a CA file,
//! only clients holding a certificate it signed; with TLS required, a
//! plaintext connection is told so and closed; and the slot table names
//! the TLS port. Certificates are the test-only `fixtures/tls`.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};
use wf_api_tcp::session::{ClientRules, Connections, InFlight, ServerInfo, Tls, serve_listeners};

use super::connection_guards::closed;
use super::typed::{Typed, at, reply};
use super::{Scripted, TestResult};

const PING: u16 = 0x0003;
const SHARDS: u16 = 0x0007;

fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/session/fixtures/tls")
        .join(name)
}

/// A node serving a plain and a TLS port; dropping it stops the runtime.
struct Secured {
    _runtime: tokio::runtime::Runtime,
    plain: SocketAddr,
    tls: SocketAddr,
}

fn secured(require_tls: bool, client_ca: bool) -> TestResult<Secured> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_io()
        .enable_time()
        .build()?;
    let plain = runtime.block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))?;
    let secured = runtime.block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))?;
    let (plain_address, tls_address) = (plain.local_addr()?, secured.local_addr()?);
    let ca = client_ca.then(|| fixture("ca.crt"));
    let tls = Tls::from_files(
        &fixture("server.crt"),
        &fixture("server.key"),
        ca.as_deref(),
    )?;
    let info = ServerInfo {
        node: "test-node".into(),
        host: "127.0.0.1".into(),
        port: plain_address.port(),
        shard_count: 4,
        client_clock: false,
        in_flight: InFlight::default(),
        members: std::collections::BTreeMap::new(),
        connections: Connections::default(),
        health: false,
        tls_port: Some(tls_address.port()),
        clients: ClientRules {
            require_tls,
            protected_mode: false,
        },
    };
    runtime.spawn(serve_listeners(
        plain,
        Some((secured, Arc::new(tls))),
        Arc::new(Scripted),
        Arc::new(info),
    ));
    Ok(Secured {
        _runtime: runtime,
        plain: plain_address,
        tls: tls_address,
    })
}

/// A client trusting the test CA, with the test client certificate or none.
fn client_config(with_certificate: bool) -> TestResult<Arc<ClientConfig>> {
    let mut roots = RootCertStore::empty();
    for certificate in CertificateDer::pem_file_iter(fixture("ca.crt"))? {
        roots.add(certificate?)?;
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots);
    let config = if with_certificate {
        let chain =
            CertificateDer::pem_file_iter(fixture("client.crt"))?.collect::<Result<Vec<_>, _>>()?;
        builder
            .with_client_auth_cert(chain, PrivateKeyDer::from_pem_file(fixture("client.key"))?)?
    } else {
        builder.with_no_client_auth()
    };
    Ok(Arc::new(config))
}

fn connect_tls(
    address: SocketAddr,
    config: Arc<ClientConfig>,
) -> TestResult<StreamOwned<ClientConnection, TcpStream>> {
    let socket = TcpStream::connect(address)?;
    socket.set_read_timeout(Some(Duration::from_secs(5)))?;
    let connection = ClientConnection::new(config, ServerName::try_from("localhost")?)?;
    Ok(StreamOwned::new(connection, socket))
}

/// Sends `opcode` with an empty body and returns its reply: status and
/// value.
fn call(stream: &mut impl ReadWrite, opcode: u16) -> TestResult<(u16, Typed)> {
    let mut frame = b"FSNP\x01\x00".to_vec();
    frame.extend_from_slice(&1_u32.to_be_bytes());
    frame.extend_from_slice(&opcode.to_be_bytes());
    frame.extend_from_slice(&7_u64.to_be_bytes());
    frame.extend_from_slice(&0_u32.to_be_bytes());
    stream.write_all(&frame)?;
    let (header, body) = receive(stream)?;
    assert_eq!(header.get(12..20), Some(&7_u64.to_be_bytes()[..]));
    reply(&body)
}

/// Reads one reply frame: its header and body.
fn receive(stream: &mut impl ReadWrite) -> TestResult<([u8; 24], Vec<u8>)> {
    let mut header = [0_u8; 24];
    stream.read_exact(&mut header)?;
    assert_eq!(header.get(..5), Some(b"FSNP\x81".as_slice()));
    let length: [u8; 4] = header.get(20..24).ok_or("short header")?.try_into()?;
    let mut body = vec![0; usize::try_from(u32::from_be_bytes(length))?];
    stream.read_exact(&mut body)?;
    Ok((header, body))
}

/// A stream to send frames on and read replies from.
trait ReadWrite: Read + Write {}

impl<T: Read + Write> ReadWrite for T {}

#[test]
fn a_client_speaks_the_protocol_over_tls() -> TestResult {
    let node = secured(false, false)?;
    let mut stream = connect_tls(node.tls, client_config(false)?)?;
    assert_eq!(call(&mut stream, PING)?.0, 0);
    assert_eq!(
        stream.conn.protocol_version(),
        Some(rustls::ProtocolVersion::TLSv1_3)
    );
    // The plain port still serves when TLS is not required.
    let mut plain = TcpStream::connect(node.plain)?;
    plain.set_read_timeout(Some(Duration::from_secs(5)))?;
    assert_eq!(call(&mut plain, PING)?.0, 0);
    Ok(())
}

#[test]
fn with_a_ca_only_a_client_holding_a_certificate_it_signed_is_served() -> TestResult {
    // Elixir: `cacertfile` with `verify: :verify_peer` and
    // `fail_if_no_peer_cert: true`.
    let node = secured(false, true)?;
    let mut refused = connect_tls(node.tls, client_config(false)?)?;
    assert!(
        call(&mut refused, PING).is_err(),
        "served without a certificate"
    );
    let mut served = connect_tls(node.tls, client_config(true)?)?;
    assert_eq!(call(&mut served, PING)?.0, 0);
    Ok(())
}

#[test]
fn with_tls_required_a_plaintext_connection_is_told_and_closed() -> TestResult {
    // Elixir: an error frame on lane 0, opcode 0 and request 0, then the
    // close, before anything is read.
    let node = secured(true, false)?;
    let mut plain = TcpStream::connect(node.plain)?;
    plain.set_read_timeout(Some(Duration::from_secs(5)))?;
    let (header, body) = receive(&mut plain)?;
    assert_eq!(header.get(6..20), Some(&[0_u8; 14][..]));
    assert_eq!(
        body,
        wf_api_tcp::response::error(
            wf_api_tcp::response::STATUS_ERROR,
            "ERR TLS required: plaintext connections are not permitted"
        )?
    );
    assert!(closed(&mut plain)?, "the plaintext connection stayed open");
    let mut stream = connect_tls(node.tls, client_config(false)?)?;
    assert_eq!(call(&mut stream, PING)?.0, 0);
    Ok(())
}

#[test]
fn the_slot_table_names_the_tls_port() -> TestResult {
    // Elixir's route metadata puts `native_tls_port` in each endpoint.
    let node = secured(false, false)?;
    let mut stream = connect_tls(node.tls, client_config(false)?)?;
    let (status, table) = call(&mut stream, SHARDS)?;
    assert_eq!(status, 0);
    let Typed::List(ranges) = at(&table, &["ranges"])? else {
        return Err("no ranges".into());
    };
    let first = ranges.first().ok_or("no range")?;
    assert_eq!(
        at(first, &["endpoint", "native_tls_port"])?,
        &Typed::Int(i64::from(node.tls.port()))
    );
    Ok(())
}

#[test]
fn tls_backpressure_flushes_pending_ciphertext_when_client_resumes_reading() -> TestResult {
    // Send enough pipelined PING requests with large echoed payloads while not
    // reading so the kernel TCP send buffer fills and `TcpStream::poll_write`
    // hits WouldBlock while ciphertext remains buffered inside rustls. Once
    // the client starts draining, every single reply must still arrive without
    // stalling until idle timeout.
    let node = secured(false, false)?;
    let mut stream = connect_tls(node.tls, client_config(false)?)?;
    stream.sock.set_read_timeout(Some(Duration::from_secs(3)))?;
    let payload = super::typed::encode(&super::typed::map(&[(
        "message",
        super::typed::bin(&"x".repeat(32 * 1024)),
    )]))?;
    let count: u64 = 96;
    let mut batch = Vec::new();
    for id in 1..=count {
        batch.extend_from_slice(b"FSNP\x01\x00");
        batch.extend_from_slice(&0_u32.to_be_bytes());
        batch.extend_from_slice(&PING.to_be_bytes());
        batch.extend_from_slice(&id.to_be_bytes());
        batch.extend_from_slice(&u32::try_from(payload.len())?.to_be_bytes());
        batch.extend_from_slice(&payload);
    }
    let first_half = usize::try_from(64)? * (24 + payload.len());
    stream.write_all(&batch[..first_half])?;
    stream.flush()?;
    std::thread::sleep(Duration::from_millis(80));
    for id in 1..=64_u64 {
        let (header, body) = receive(&mut stream)?;
        assert_eq!(header.get(12..20), Some(&id.to_be_bytes()[..]));
        assert_eq!(reply(&body)?.0, 0);
    }
    Ok(())
}

#[test]
fn tls_session_resumption_uses_stateless_tickets() -> TestResult {
    let node = secured(false, false)?;
    let cfg = client_config(false)?;
    // Connection 1 completes a full TLS 1.3 handshake and receives session tickets
    // when reading the PING reply.
    let mut first = connect_tls(node.tls, Arc::clone(&cfg))?;
    assert_eq!(call(&mut first, PING)?.0, 0);
    assert_eq!(
        first.conn.handshake_kind(),
        Some(rustls::HandshakeKind::Full)
    );
    drop(first);

    // Connection 2 resumes via the stateless server ticket.
    let mut resumed = connect_tls(node.tls, cfg)?;
    assert_eq!(call(&mut resumed, PING)?.0, 0);
    assert_eq!(
        resumed.conn.handshake_kind(),
        Some(rustls::HandshakeKind::Resumed)
    );
    Ok(())
}
