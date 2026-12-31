//! `object_store`'s requests over the node's own HTTP and TLS: HTTP/1.1
//! through hyper, a few open connections kept for the next request.

use std::collections::HashMap;
use std::fmt;
use std::future::poll_fn;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use hyper::body::{Body, Bytes, Incoming};
use hyper::client::conn::http1::{SendRequest, handshake};
use hyper::header::{HOST, HeaderValue};
use hyper::http::uri::{PathAndQuery, Scheme};
use hyper::{Request, Response, Uri};
use hyper_util::rt::TokioIo;
use object_store::ClientConfigKey;
use object_store::client::{
    ClientOptions, HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest,
    HttpRequestBody, HttpResponse, HttpService,
};
use rustls::ClientConfig;
use rustls_pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_rustls::TlsConnector;

use super::tls;

/// How long a connection may take to open.
const OPEN: Duration = Duration::from_secs(10);
/// How long a request may take: 64 MiB at 250 KB/s.
const ANSWER: Duration = Duration::from_secs(270);
/// Connections kept to one place.
const KEPT: usize = 32;
/// How long one waits for a request at most: what is between the node and the
/// store forgets it at some point, and does not say so.
const IDLE: Duration = Duration::from_secs(30);

/// Makes the clients `object_store` asks for: one for the bucket, and one for
/// where an instance's credentials are.
#[derive(Debug)]
pub(super) struct Connector {
    /// The file with the certificate authorities, if one was named.
    pub(super) authorities: Option<String>,
}

impl HttpConnector for Connector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        let plain = options.get_config_value(&ClientConfigKey::AllowHttp);
        Ok(HttpClient::new(Http {
            plain: may_be_plain(plain.as_deref()),
            // Only a connection that needs them says that there are none.
            tls: tls::config(self.authorities.as_deref()),
            open: Mutex::default(),
        }))
    }
}

/// Whether `word`, the value of `AWS_ALLOW_HTTP`, lets it ask without TLS.
pub(super) fn may_be_plain(word: Option<&str>) -> bool {
    let word = word.map(str::to_ascii_lowercase);
    matches!(word.as_deref(), Some("1" | "true" | "on" | "yes" | "y"))
}

/// The host of `uri` as it is signed: without who asks, and without the port
/// that its scheme has anyway.
pub(super) fn host_of(uri: &Uri) -> Option<String> {
    let host = uri.host()?;
    let own = match uri.scheme_str() {
        Some("https") => 443,
        _ => 80,
    };
    let port = uri.port_u16().filter(|port| *port != own);
    Some(port.map_or_else(|| host.to_owned(), |port| format!("{host}:{port}")))
}

type Sender = SendRequest<HttpRequestBody>;

/// A client.
struct Http {
    /// Whether it may ask without TLS.
    plain: bool,
    tls: Result<Arc<ClientConfig>, String>,
    /// Open connections that wait for a request, by scheme and authority, and
    /// since when.
    open: Mutex<HashMap<String, Vec<(Instant, Sender)>>>,
}

impl fmt::Debug for Http {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Http")
    }
}

fn error(kind: HttpErrorKind, why: impl Into<String>) -> HttpError {
    HttpError::new(kind, io::Error::other(why.into()))
}

/// What a failed exchange means for whether it is tried again.
fn broken(source: hyper::Error) -> HttpError {
    let kind = if source.is_timeout() {
        HttpErrorKind::Timeout
    } else if source.is_canceled() || source.is_closed() {
        HttpErrorKind::Request
    } else {
        HttpErrorKind::Interrupted
    };
    HttpError::new(kind, source)
}

/// All of an answer.
async fn whole(mut body: Incoming) -> Result<Bytes, HttpError> {
    let mut all = Vec::new();
    while let Some(frame) = poll_fn(|context| Pin::new(&mut body).poll_frame(context)).await {
        // However it broke off, the request had been sent.
        let cut = |source| HttpError::new(HttpErrorKind::Interrupted, source);
        if let Ok(data) = frame.map_err(cut)?.into_data() {
            all.extend_from_slice(&data);
        }
    }
    Ok(all.into())
}

/// Speaks HTTP over `stream` until either side is done.
async fn over<S>(stream: S) -> Result<Sender, HttpError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (sender, connection) = handshake(TokioIo::new(stream)).await.map_err(broken)?;
    // How it ends is told to whoever waits for an answer.
    tokio::spawn(async move { drop(connection.await) });
    Ok(sender)
}

impl Http {
    /// The last connection that was put away.
    fn taken(&self, place: &str) -> Option<Sender> {
        let mut open = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        let kept = open.get_mut(place)?;
        kept.retain(|(since, _)| since.elapsed() < IDLE);
        kept.pop().map(|(_, sender)| sender)
    }

    /// A connection that is open and done with the last request, if there is
    /// one.
    async fn kept(&self, place: &str) -> Option<Sender> {
        loop {
            let mut sender = self.taken(place)?;
            if sender.ready().await.is_ok() {
                return Some(sender);
            }
        }
    }

    fn keep(&self, place: String, sender: Sender) {
        let mut open = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        let kept = open.entry(place).or_default();
        if kept.len() < KEPT && !sender.is_closed() {
            kept.push((Instant::now(), sender));
        }
    }

    async fn connect(&self, uri: &Uri, secure: bool) -> Result<Sender, HttpError> {
        let refused = |why: String| error(HttpErrorKind::Connect, why);
        let host = uri.host().unwrap_or_default();
        let host = host.trim_start_matches('[').trim_end_matches(']');
        let port = uri.port_u16().unwrap_or(if secure { 443 } else { 80 });
        let socket = TcpStream::connect((host, port)).await;
        let socket = socket.map_err(|why| refused(format!("{host}:{port}: {why}")))?;
        socket
            .set_nodelay(true)
            .map_err(|why| refused(why.to_string()))?;
        if !secure {
            return over(socket).await;
        }
        let tls = self.tls.clone().map_err(refused)?;
        let name = ServerName::try_from(host.to_owned());
        let name = name.map_err(|why| refused(format!("{host}: {why}")))?;
        let stream = TlsConnector::from(tls).connect(name, socket).await;
        over(stream.map_err(|why| refused(format!("{host}: {why}")))?).await
    }

    async fn exchange(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let (mut parts, body) = request.into_parts();
        let invalid = |why: &str| error(HttpErrorKind::InvalidRequest, why);
        let secure = parts.uri.scheme() == Some(&Scheme::HTTPS);
        if !secure && !self.plain {
            return Err(invalid(
                "the store is not asked without TLS: set AWS_ALLOW_HTTP=true",
            ));
        }
        let host = host_of(&parts.uri).ok_or_else(|| invalid("no host"))?;
        let place = format!("{secure}/{host}");
        let host = HeaderValue::from_str(&host).map_err(|_| invalid("no host"))?;
        let mut sender = match self.kept(&place).await {
            Some(sender) => sender,
            None => timeout(OPEN, self.connect(&parts.uri, secure))
                .await
                .map_err(|_| error(HttpErrorKind::Connect, "no connection in time"))??,
        };
        parts.headers.entry(HOST).or_insert(host);
        // A server is asked for a path, not for an address.
        let path = parts.uri.path_and_query().cloned();
        parts.uri = path.unwrap_or(PathAndQuery::from_static("/")).into();
        let answer = sender.send_request(Request::from_parts(parts, body)).await;
        let (parts, body) = answer.map_err(broken)?.into_parts();
        let body = whole(body).await?;
        self.keep(place, sender);
        Ok(Response::from_parts(parts, body.into()))
    }
}

type Answer<'a> = Pin<Box<dyn Future<Output = Result<HttpResponse, HttpError>> + Send + 'a>>;

impl HttpService for Http {
    fn call<'life0, 'async_trait>(&'life0 self, request: HttpRequest) -> Answer<'async_trait>
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            let late = |_| error(HttpErrorKind::Timeout, "no answer in time");
            timeout(ANSWER, self.exchange(request))
                .await
                .map_err(late)?
        })
    }
}
