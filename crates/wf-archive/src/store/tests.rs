//! The store against a small server that speaks as S3 does and says what it
//! was asked.

use std::net::{SocketAddr, TcpListener};
use std::sync::Arc;
use std::time::Instant;

use super::*;
use server::{bucket, held};

mod connections;
mod tls;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const SECRET: &str = "a-secret-that-no-error-tells";
/// Longer than any answer takes here.
const SOON: Duration = Duration::from_secs(20);

/// A small server that speaks as S3 does.
#[cfg(test)]
mod server {
    use std::collections::BTreeMap;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::{SocketAddr, TcpListener, TcpStream};
    use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

    use super::TestResult;

    /// A request as the server got it.
    #[derive(Clone, Debug, Default)]
    pub(super) struct Asked {
        pub(super) line: String,
        pub(super) headers: BTreeMap<String, String>,
        pub(super) body: Vec<u8>,
    }

    /// What the server has and does.
    #[derive(Default)]
    pub(super) struct Bucket {
        pub(super) objects: BTreeMap<String, Vec<u8>>,
        pub(super) asked: Vec<Asked>,
        /// Answers given before any other: a status and a body.
        pub(super) failing: Vec<(u16, String)>,
        /// Requests of an object that ends so are not answered.
        pub(super) silent: Option<&'static str>,
        /// How many requests are answered by the end of their connection.
        pub(super) hang_up: usize,
        /// Connections taken.
        pub(super) connections: usize,
    }

    pub(super) type Shared = Arc<Mutex<Bucket>>;

    pub(super) fn held(bucket: &Shared) -> MutexGuard<'_, Bucket> {
        bucket.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The next request of a connection; none when it is over.
    pub(super) fn next(reader: &mut impl BufRead) -> std::io::Result<Option<Asked>> {
        let mut asked = Asked::default();
        if reader.read_line(&mut asked.line)? == 0 {
            return Ok(None);
        }
        loop {
            let mut line = String::new();
            reader.read_line(&mut line)?;
            let Some((name, value)) = line.trim_end().split_once(": ") else {
                break;
            };
            asked
                .headers
                .insert(name.to_ascii_lowercase(), value.to_owned());
        }
        let length = asked.headers.get("content-length");
        let length = length.and_then(|length| length.parse().ok()).unwrap_or(0);
        asked.body.resize(length, 0);
        reader.read_exact(&mut asked.body)?;
        Ok(Some(asked))
    }

    /// The bytes `from-to` a `Range` header asks for.
    pub(super) fn part_of(object: &[u8], range: &str) -> Option<(Vec<u8>, String)> {
        let (from, to) = range.strip_prefix("bytes=")?.split_once('-')?;
        let (from, to): (usize, usize) = (from.parse().ok()?, to.parse().ok()?);
        let part = object.get(from..=to.min(object.len().checked_sub(1)?))?;
        let told = format!("bytes {from}-{}/{}", from + part.len() - 1, object.len());
        Some((part.to_vec(), told))
    }

    /// The status, headers and body of the answer to `asked`.
    pub(super) fn answer(bucket: &mut Bucket, asked: &Asked) -> (u16, String, Vec<u8>) {
        if let Some((status, body)) = bucket.failing.pop() {
            return (status, String::new(), body.into_bytes());
        }
        let mut words = asked.line.split(' ');
        let (method, path) = (words.next(), words.next().unwrap_or_default());
        match (method, bucket.objects.get(path)) {
            (Some("PUT"), _) => {
                bucket.objects.insert(path.to_owned(), asked.body.clone());
                (200, "ETag: \"1\"\r\n".to_owned(), Vec::new())
            }
            (Some("DELETE"), _) => {
                bucket.objects.remove(path);
                (204, String::new(), Vec::new())
            }
            (Some("GET"), Some(object)) => {
                let date = "ETag: \"1\"\r\nLast-Modified: Thu, 31 Dec 2026 00:00:00 GMT\r\n";
                let range = asked.headers.get("range");
                match range.and_then(|range| part_of(object, range)) {
                    Some((part, told)) => (206, format!("{date}Content-Range: {told}\r\n"), part),
                    None => (200, date.to_owned(), object.clone()),
                }
            }
            _ => (404, String::new(), b"<Code>NoSuchKey</Code>".to_vec()),
        }
    }

    /// Whether the next request is answered by the end of its connection.
    fn hangs_up(bucket: &mut Bucket) -> bool {
        let left = bucket.hang_up.checked_sub(1);
        bucket.hang_up = left.unwrap_or(0);
        left.is_some()
    }

    /// Answers what comes over `stream` until it ends.
    pub(super) fn serve(stream: impl Read + Write, bucket: &Shared) -> std::io::Result<()> {
        let mut reader = BufReader::new(stream);
        while let Some(asked) = next(&mut reader)? {
            let path = asked.line.split(' ').nth(1).unwrap_or_default();
            if held(bucket).silent.is_some_and(|end| path.ends_with(end)) {
                continue;
            }
            if hangs_up(&mut held(bucket)) {
                return Ok(());
            }
            let (status, headers, body) = answer(&mut held(bucket), &asked);
            held(bucket).asked.push(asked);
            let length = body.len();
            let head = format!("HTTP/1.1 {status} X\r\n{headers}Content-Length: {length}\r\n\r\n");
            reader.get_mut().write_all(head.as_bytes())?;
            reader.get_mut().write_all(&body)?;
            reader.get_mut().flush()?;
        }
        Ok(())
    }

    /// A server on a port of its own, and what it has.
    pub(super) fn bucket() -> TestResult<(SocketAddr, Shared)> {
        bucket_over(|stream| stream)
    }

    /// The same, over what `open` makes of each connection.
    pub(super) fn bucket_over<S: Read + Write>(
        open: impl Fn(TcpStream) -> S + Clone + Send + 'static,
    ) -> TestResult<(SocketAddr, Shared)> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let address = listener.local_addr()?;
        let bucket = Shared::default();
        let shared = Arc::clone(&bucket);
        std::thread::spawn(move || {
            for stream in listener.incoming().map_while(Result::ok) {
                held(&shared).connections += 1;
                let (shared, open) = (Arc::clone(&shared), open.clone());
                std::thread::spawn(move || drop(serve(open(stream), &shared)));
            }
        });
        Ok((address, bucket))
    }
}

fn settings(address: SocketAddr) -> AmazonS3Builder {
    AmazonS3Builder::new()
        .with_bucket_name("flows")
        .with_region("eu-west-1")
        .with_access_key_id("a-key")
        .with_secret_access_key(SECRET)
        .with_endpoint(format!("http://{address}"))
}

/// A connector that trusts whom the machine trusts.
const PLAIN: Connector = Connector { authorities: None };

fn store(address: SocketAddr) -> TestResult<S3> {
    let settings = settings(address).with_allow_http(true);
    Ok(S3::open(settings, PLAIN, Duration::from_secs(3))?)
}

fn whole(name: &str) -> Part {
    Part {
        name: name.to_owned(),
        range: None,
    }
}

#[test]
fn an_object_is_written_read_in_parts_and_deleted() -> TestResult {
    let (address, bucket) = bucket()?;
    let store = store(address)?;
    let name = "prod/audit/2026/12/31/a.fpk";
    store.put(name, b"0123456789".to_vec())?;
    let part = |range| Part {
        name: name.to_owned(),
        range: Some(range),
    };
    let read = store.read(
        &[part(2..5), whole(name), whole("prod/none"), part(9..10)],
        SOON,
    );
    let expected = [
        Ok(b"234".to_vec()),
        Ok(b"0123456789".to_vec()),
        Err(StoreError::Missing),
        Ok(b"9".to_vec()),
    ];
    assert_eq!(read, expected);
    store.delete(name)?;
    store.delete(name)?;
    assert_eq!(store.read(&[whole(name)], SOON), [Err(StoreError::Missing)]);
    assert!(held(&bucket).objects.is_empty());
    Ok(())
}

/// S3 refuses a body that is not the one that was signed, so an object that
/// was damaged on its way is not taken.
#[test]
fn what_is_written_is_signed_with_its_checksum() -> TestResult {
    let (address, bucket) = bucket()?;
    store(address)?.put("a", b"the bytes".to_vec())?;
    let asked = held(&bucket).asked.pop().ok_or("nothing asked")?;
    assert_eq!(asked.line, "PUT /flows/a HTTP/1.1\r\n");
    let header = |name: &str| asked.headers.get(name).cloned().unwrap_or_default();
    // `printf 'the bytes' | shasum -a 256`
    let sum = "ed589341c9fd5da96aaff4c5efa008226282a716186608d5a032ac75895a9c2f";
    assert_eq!(header("x-amz-content-sha256"), sum);
    assert!(header("authorization").contains("SignedHeaders="));
    assert_eq!(header("host"), address.to_string());
    Ok(())
}

#[test]
fn a_store_that_is_busy_is_asked_again() -> TestResult {
    let (address, bucket) = bucket()?;
    held(&bucket).failing = vec![(503, String::new()), (500, String::new())];
    store(address)?.put("a", b"1".to_vec())?;
    assert_eq!(held(&bucket).asked.len(), 3);
    Ok(())
}

/// S3 repeats what was signed, and by which key, when it refuses a signature.
#[test]
fn a_refusal_tells_its_code_and_nothing_of_the_keys() -> TestResult {
    let (address, bucket) = bucket()?;
    let store = store(address)?;
    let body = format!(
        "<Error><Code>SignatureDoesNotMatch</Code><AWSAccessKeyId>a-key</AWSAccessKeyId>\
         <StringToSign>{SECRET}</StringToSign></Error>"
    );
    held(&bucket).failing = vec![(403, body)];
    assert_eq!(
        store.put("a", Vec::new()),
        Err(StoreError::Failed(
            "the store answered 403 SignatureDoesNotMatch".to_owned()
        ))
    );
    assert_eq!(format!("{store:?}"), "S3");
    let frozen = "<Error><Code>InvalidObjectState</Code></Error>".to_owned();
    held(&bucket).failing = vec![(403, frozen)];
    assert_eq!(store.read(&[whole("a")], SOON), [Err(StoreError::Frozen)]);
    Ok(())
}

/// A bucket that is not there is no missing object: nothing in it was deleted,
/// and no Flow is said to be in no pack.
#[test]
fn a_bucket_that_is_not_there_is_a_failure() -> TestResult {
    let (address, bucket) = bucket()?;
    let store = store(address)?;
    let body = "<Error><Code>NoSuchBucket</Code></Error>".to_owned();
    held(&bucket).failing = vec![(404, body); 3];
    let failed = StoreError::Failed("the store answered 404 NoSuchBucket".to_owned());
    assert_eq!(store.put("a", Vec::new()), Err(failed.clone()));
    assert_eq!(store.read(&[whole("a")], SOON), [Err(failed.clone())]);
    assert_eq!(store.delete("a"), Err(failed));
    Ok(())
}

/// Each object is deleted by its own request, which every store that speaks
/// as S3 does knows.
#[test]
fn an_object_is_deleted_by_its_name() -> TestResult {
    let (address, bucket) = bucket()?;
    store(address)?.delete("prod/a.fpk")?;
    let asked = held(&bucket).asked.pop().ok_or("nothing asked")?;
    assert_eq!(asked.line, "DELETE /flows/prod/a.fpk HTTP/1.1\r\n");
    Ok(())
}

#[test]
fn a_store_that_is_not_there_is_told_in_time() -> TestResult {
    let gone = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
    let store = store(gone)?;
    let started = Instant::now();
    let why = match store.put("a", Vec::new()) {
        Err(StoreError::Failed(why)) => why,
        other => format!("{other:?}"),
    };
    assert!(why.contains(&gone.to_string()), "{why}");
    assert!(started.elapsed() < Duration::from_secs(30));
    Ok(())
}

/// A server that takes the request and says nothing.
#[test]
fn a_call_that_waits_ends_when_the_store_is_closed() -> TestResult {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let store = Arc::new(store(listener.local_addr()?)?);
    let putting = Arc::clone(&store);
    let put = std::thread::spawn(move || putting.put("a", vec![1; 1_000]));
    let (connection, _) = listener.accept()?;
    let closing = Instant::now();
    store.close();
    let closed = Err(StoreError::Failed("the archive is closed".to_owned()));
    let answer = put.join().map_err(|_| "the call panicked")?;
    assert_eq!(answer, closed);
    // And so does every later one.
    assert_eq!(store.put("b", Vec::new()), closed);
    assert_eq!(store.delete("a"), closed);
    assert_eq!(
        store.read(&[whole("a")], SOON),
        [closed.map(|()| Vec::new())]
    );
    let took = closing.elapsed();
    assert!(took < Duration::from_secs(5), "after {took:?}");
    drop(connection);
    Ok(())
}

/// The time to read is the caller's; what came within it is told.
#[test]
fn a_part_that_takes_too_long_does_not_cost_the_others() -> TestResult {
    let (address, bucket) = bucket()?;
    let store = store(address)?;
    store.put("a", b"1".to_vec())?;
    held(&bucket).silent = Some("/b");
    let started = Instant::now();
    let read = store.read(&[whole("b"), whole("a")], Duration::from_millis(500));
    let late = StoreError::Failed("the store did not answer in time".to_owned());
    assert_eq!(read, [Err(late), Ok(b"1".to_vec())]);
    let took = started.elapsed();
    assert!(took < Duration::from_secs(3), "after {took:?}");
    Ok(())
}

#[test]
fn a_store_is_not_asked_in_the_clear_unless_it_is_said() -> TestResult {
    let (address, bucket) = bucket()?;
    let store = S3::open(settings(address), PLAIN, Duration::from_secs(1))?;
    let why = match store.put("a", Vec::new()) {
        Err(StoreError::Failed(why)) => why,
        other => format!("{other:?}"),
    };
    assert!(why.contains("AWS_ALLOW_HTTP"), "{why}");
    assert!(held(&bucket).asked.is_empty());
    Ok(())
}

/// Many parts are read at once, and the next requests take the same
/// connections.
#[test]
fn connections_are_kept_for_the_next_request() -> TestResult {
    let (address, bucket) = bucket()?;
    let store = store(address)?;
    store.put("a", b"1".to_vec())?;
    let parts: Vec<Part> = (0..200).map(|_| whole("a")).collect();
    for _ in 0..3 {
        let read = store.read(&parts, SOON);
        assert_eq!(read.len(), 200);
        assert!(read.iter().all(|read| *read == Ok(b"1".to_vec())));
    }
    let connections = held(&bucket).connections;
    assert!(connections <= AT_ONCE + 1, "{connections}");
    assert_eq!(held(&bucket).asked.len(), 601);
    Ok(())
}
