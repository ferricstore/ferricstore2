//! Health probes over HTTP (ADR-019), as the Elixir server answers them:
//! `GET /health/live` is 200 while the process runs, `GET /health/ready` is
//! 200 while the node is ready for clients and 503 otherwise, any other
//! path is 404. A probe sends one request per connection; only its first
//! line is read. `GET /metrics` is the node's metrics page (ADR-051), made
//! one at a time.

use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;
use tokio::time::timeout;

use crate::metrics::MEDIA_TYPE;

/// How long a request may take to arrive, as much of it as is read.
const READ_TIMEOUT: Duration = Duration::from_secs(2);

/// How long the page waits for the pages asked for before it, and how long
/// an answer may take to be read.
const PAGE_WAIT: Duration = Duration::from_secs(10);
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);

/// The longest request line; one that is longer names no path here.
const LINE_BYTES: usize = 1_024;

/// Whether the node is ready.
pub type Ready = Arc<dyn Fn() -> bool + Send + Sync>;

/// Makes the metrics page; it may wait and read files.
pub type MakePage = Arc<dyn Fn() -> String + Send + Sync>;

/// What the port answers from.
struct Answers {
    ready: Ready,
    page: MakePage,
    /// Held while a page is made, so that asking often costs no more than
    /// one page at a time.
    making: Arc<Mutex<()>>,
}

/// An answer: its status line, its media type and its body.
type Reply = (&'static str, &'static str, String);

/// How long the listener waits after a probe it could not take before it
/// tries again, and the least time between two warnings of it.
const ACCEPT_PAUSE: Duration = Duration::from_millis(100);
const WARN_EVERY: Duration = Duration::from_secs(10);

/// Answers probes on `listener` for as long as its task runs. A probe it
/// cannot take, as while the node may open no more files, is waited out:
/// the listener used to end there, and the node then failed every probe
/// until it was restarted (ADR-039).
pub async fn serve(listener: TcpListener, ready: Ready, page: MakePage) {
    let answers = Arc::new(Answers {
        ready,
        page,
        making: Arc::default(),
    });
    let mut warned: Option<Instant> = None;
    loop {
        match listener.accept().await {
            Ok((stream, _peer)) => {
                tokio::spawn(answer(stream, Arc::clone(&answers)));
            }
            Err(error) => {
                if warned.is_none_or(|warned| warned.elapsed() >= WARN_EVERY) {
                    warned = Some(Instant::now());
                    tracing::warn!("cannot take a health probe: {error}; trying again");
                }
                tokio::time::sleep(ACCEPT_PAUSE).await;
            }
        }
    }
}

/// Whether a request line asks for the metrics page.
fn asks_page(request: &[u8]) -> bool {
    let mut parts = request.split(|byte| matches!(byte, b' ' | b'?' | b'\r' | b'\n'));
    parts.next() == Some(b"GET") && parts.next() == Some(b"/metrics")
}

/// The status line and body for a probe's request line.
fn reply(request: &[u8], ready: &dyn Fn() -> bool) -> (&'static str, &'static str) {
    let line = request
        .split(|byte| *byte == b'\r' || *byte == b'\n')
        .next();
    let mut parts = line.unwrap_or_default().split(|byte| *byte == b' ');
    match (parts.next(), parts.next()) {
        (Some(b"GET"), Some(b"/health/live")) => ("200 OK", "live"),
        (Some(b"GET"), Some(b"/health/ready")) if ready() => ("200 OK", "ready"),
        (Some(b"GET"), Some(b"/health/ready")) => ("503 Service Unavailable", "not ready"),
        _ => ("404 Not Found", "not found"),
    }
}

impl Answers {
    /// The metrics page, once those asked for before it are made.
    async fn page(&self) -> Reply {
        let Ok(turn) = timeout(PAGE_WAIT, Arc::clone(&self.making).lock_owned()).await else {
            return plain(("503 Service Unavailable", "other pages are being made"));
        };
        let page = Arc::clone(&self.page);
        // The turn ends with the page, though its reader may be gone by then.
        let made = tokio::task::spawn_blocking(move || {
            let page = page();
            drop(turn);
            page
        });
        match made.await {
            Ok(page) => ("200 OK", MEDIA_TYPE, page),
            Err(_failed) => plain(("500 Internal Server Error", "the page could not be made")),
        }
    }
}

/// An answer of a few words.
fn plain((status, body): (&'static str, &'static str)) -> Reply {
    (status, "text/plain", body.to_owned())
}

/// Reads the request's first line into `line`, or as much of it as fits:
/// what was read, `None` once the connection failed.
async fn first_line(stream: &mut TcpStream, line: &mut [u8]) -> Option<usize> {
    let mut read = 0_usize;
    while let Some(free) = line.get_mut(read..).filter(|free| !free.is_empty()) {
        let more = stream.read(free).await.ok()?;
        let taken = read..read.saturating_add(more);
        read = taken.end;
        if more == 0 || line.get(taken)?.contains(&b'\n') {
            break;
        }
    }
    Some(read)
}

/// Reads the rest of a request that began with `start` to its blank line: a
/// socket closed with bytes unread is reset, which cuts the answer short.
async fn to_blank_line(stream: &mut TcpStream, start: &[u8]) -> Option<()> {
    let mut piece = [0_u8; LINE_BYTES];
    let (mut newline, mut ended) = (false, false);
    let mut look = |bytes: &[u8]| {
        for byte in bytes {
            match byte {
                b'\n' if newline => ended = true,
                b'\n' => newline = true,
                b'\r' => {}
                _ => newline = false,
            }
        }
        ended
    };
    let mut done = look(start);
    while !done {
        let read = stream.read(&mut piece).await.ok()?;
        done = read == 0 || look(piece.get(..read)?);
    }
    Some(())
}

/// Reads one request and answers it.
async fn answer(mut stream: TcpStream, answers: Arc<Answers>) {
    let mut line = [0_u8; LINE_BYTES];
    let request = timeout(READ_TIMEOUT, async {
        let read = first_line(&mut stream, &mut line).await?;
        let line = line.get(..read)?;
        if asks_page(line) {
            to_blank_line(&mut stream, line).await?;
        }
        Some(line)
    });
    let Ok(Some(line)) = request.await else {
        return;
    };
    let (status, media_type, body) = if asks_page(line) {
        answers.page().await
    } else {
        plain(reply(line, &*answers.ready))
    };
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {media_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    // One who went away needs no answer.
    let _written = timeout(WRITE_TIMEOUT, stream.write_all(response.as_bytes())).await;
}

#[cfg(test)]
mod tests {
    use super::reply;

    #[test]
    fn probes_get_elixir_s_answers() {
        let up = || true;
        let down = || false;
        assert_eq!(reply(b"GET /health/live HTTP/1.1\r\n", &down).0, "200 OK");
        assert_eq!(reply(b"GET /health/ready HTTP/1.1\r\n", &up).0, "200 OK");
        assert_eq!(
            reply(b"GET /health/ready HTTP/1.1\r\n", &down).0,
            "503 Service Unavailable"
        );
        assert_eq!(reply(b"GET /other HTTP/1.1\r\n", &up).0, "404 Not Found");
        assert_eq!(
            reply(b"POST /health/live HTTP/1.1\r\n", &up).0,
            "404 Not Found"
        );
    }
}
