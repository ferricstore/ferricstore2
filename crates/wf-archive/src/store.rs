//! Packs in S3, or in a store that speaks as it does (ADR-068, decision 20).
//!
//! `object_store` signs, retries and gets credentials; the connections are the
//! crate's own (`http`), so no second HTTP client comes with it. The
//! store has a small runtime of its own, and its calls wait: they are for the
//! archive's threads and none that serves requests.

mod http;
#[cfg(test)]
mod tests;
mod tls;

use std::error::Error;
use std::fmt;
use std::future::poll_fn;
use std::task::Poll;
use std::time::Duration;

use object_store::aws::{AmazonS3, AmazonS3Builder};
use object_store::path::Path;
use object_store::{ObjectStoreExt, RetryConfig, RetryError};
use tokio::runtime::{Builder, Runtime};
use tokio::sync::watch;
use tokio::task::JoinSet;
use wf_ports::archive::{PackStore, Part, StoreError};

use http::Connector;

/// How long a write or a delete may take, retries and all.
const DEADLINE: Duration = Duration::from_secs(600);
/// How long a call that fails is tried again.
const RETRY: Duration = Duration::from_secs(60);
const RETRIES: usize = 5;
/// How many parts are read at once.
const AT_ONCE: usize = 32;

/// Why a store cannot be used.
#[derive(Debug)]
pub struct OpenError(String);

impl fmt::Display for OpenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Error for OpenError {}

/// The bucket and the prefix of `s3://bucket/prefix`.
///
/// ```
/// use wf_archive::store::address;
///
/// assert_eq!(address("s3://flows/prod/a")?, ("flows", "prod/a"));
/// assert_eq!(address("s3://flows")?, ("flows", ""));
/// assert!(address("https://flows").is_err());
/// # Ok::<(), wf_archive::store::OpenError>(())
/// ```
///
/// # Errors
/// What is not such an address.
pub fn address(url: &str) -> Result<(&str, &str), OpenError> {
    // What it is instead is not said: a key may be in it.
    let wrong = || OpenError("the address is not s3://<bucket>/<prefix>".to_owned());
    let rest = url.strip_prefix("s3://").ok_or_else(wrong)?;
    let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
    let prefix = prefix.trim_end_matches('/');
    let plain = |byte: u8| byte.is_ascii_alphanumeric() || b"-._".contains(&byte);
    let name = |part: &str| !matches!(part, "" | "." | "..") && part.bytes().all(plain);
    let parts = prefix.is_empty() || prefix.split('/').all(name);
    (name(bucket) && parts)
        .then_some((bucket, prefix))
        .ok_or_else(wrong)
}

/// A bucket.
pub struct S3 {
    store: AmazonS3,
    /// Taken as it is dropped.
    runtime: Option<Runtime>,
    /// Whether it was closed.
    closed: watch::Sender<bool>,
}

impl fmt::Debug for S3 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The builder's own form has the settings in it.
        f.write_str("S3")
    }
}

impl Drop for S3 {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

impl S3 {
    /// The bucket named `bucket`, with region, credentials and endpoint from the
    /// `AWS_*` variables, and the certificate authorities it trusts from
    /// `SSL_CERT_FILE` or the machine's. Nothing is asked of it yet.
    ///
    /// # Errors
    /// Settings that do not fit together, or no thread.
    pub fn from_env(bucket: &str) -> Result<Self, OpenError> {
        let settings = AmazonS3Builder::from_env().with_bucket_name(bucket);
        let authorities = std::env::var("SSL_CERT_FILE").ok();
        let connector = Connector {
            authorities: authorities.filter(|file| !file.is_empty()),
        };
        Self::open(settings, connector, RETRY)
    }

    fn open(
        settings: AmazonS3Builder,
        connector: Connector,
        retry_timeout: Duration,
    ) -> Result<Self, OpenError> {
        let runtime = Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("wf-archive")
            .enable_all()
            .build()
            .map_err(|error| OpenError(format!("the archive has no thread: {error}")))?;
        let retry = RetryConfig {
            max_retries: RETRIES,
            retry_timeout,
            ..RetryConfig::default()
        };
        let store = settings
            // S3 compares the SHA-256 a request is signed with to what it got.
            .with_unsigned_payload(false)
            // Not every store knows how to delete many at once.
            .with_disable_bulk_delete(true)
            .with_retry(retry)
            .with_http_connector(connector)
            .build()
            .map_err(|error| OpenError(format!("the archive's store: {error}")))?;
        Ok(Self {
            store,
            runtime: Some(runtime),
            closed: watch::Sender::new(false),
        })
    }

    /// Waits for `call`, up to `limit` and until the store is closed.
    fn wait<T>(
        &self,
        limit: Duration,
        call: impl Future<Output = Result<T, StoreError>>,
    ) -> Result<T, StoreError> {
        let over = || Err(StoreError::Failed("the archive is closed".to_owned()));
        let Some(runtime) = &self.runtime else {
            return over();
        };
        let mut told = self.closed.subscribe();
        runtime.block_on(async {
            let mut closed = Box::pin(told.wait_for(|closed| *closed));
            let mut call = Box::pin(tokio::time::timeout(limit, call));
            let late = |_| StoreError::Failed("the store did not answer in time".to_owned());
            poll_fn(|cx| match closed.as_mut().poll(cx) {
                Poll::Ready(_) => Poll::Ready(over()),
                Poll::Pending => call.as_mut().poll(cx).map(|done| done.map_err(late)?),
            })
            .await
        })
    }
}

/// The words of S3's error code in an answer's body.
fn code(body: &str) -> Option<&str> {
    let (_, rest) = body.split_once("<Code>")?;
    let (code, _) = rest.split_once("</Code>")?;
    let plain = code.len() <= 64 && code.bytes().all(|byte| byte.is_ascii_alphanumeric());
    plain.then_some(code)
}

/// The answer of the store that `error` is about, if there was one.
fn answer(error: &object_store::Error) -> Option<&RetryError> {
    let mut source: Option<&(dyn Error + 'static)> = Some(error);
    while let Some(error) = source {
        if let Some(retried) = error.downcast_ref::<RetryError>()
            && retried.status().is_some()
        {
            return Some(retried);
        }
        source = error.source();
    }
    None
}

/// What went wrong, without what was signed and with what key: S3 repeats both
/// in some answers.
fn failed(error: &object_store::Error) -> StoreError {
    let retried = answer(error);
    let status = retried
        .and_then(RetryError::status)
        .map(|status| status.as_u16());
    let code = retried.and_then(RetryError::body).and_then(code);
    match (status, code) {
        (_, Some("InvalidObjectState")) => StoreError::Frozen,
        // Where there is no bucket, no role for the instance or no store at all,
        // the status is the same.
        (Some(404), Some("NoSuchKey")) => StoreError::Missing,
        (Some(416), _) => StoreError::Short,
        (Some(status), code) => {
            let code = code.map_or_else(String::new, |code| format!(" {code}"));
            StoreError::Failed(format!("the store answered {status}{code}"))
        }
        (None, _) => {
            let mut last: &(dyn Error + 'static) = error;
            while let Some(source) = last.source() {
                last = source;
            }
            StoreError::Failed(format!("the store cannot be reached: {last}"))
        }
    }
}

/// The object named `name`. Without a name it would be the bucket.
fn object(name: &str) -> Result<Path, StoreError> {
    let path = Path::from(name);
    let named = !path.as_ref().is_empty();
    let nameless = || StoreError::Failed("an object needs a name".to_owned());
    named.then_some(path).ok_or_else(nameless)
}

async fn part(store: AmazonS3, part: Part) -> Result<Vec<u8>, StoreError> {
    let path = object(&part.name)?;
    let read = match part.range {
        Some(range) => store.get_range(&path, range).await,
        None => match store.get(&path).await {
            Ok(object) => object.bytes().await,
            Err(error) => Err(error),
        },
    };
    read.map(Vec::from).map_err(|error| failed(&error))
}

/// Reads `parts` into `found`, [`AT_ONCE`] at once.
async fn all(store: &AmazonS3, parts: &[Part], found: &mut [Result<Vec<u8>, StoreError>]) {
    let mut waiting = parts.iter().cloned().enumerate();
    let mut reading = JoinSet::new();
    loop {
        while reading.len() < AT_ONCE
            && let Some((index, next)) = waiting.next()
        {
            let read = part(store.clone(), next);
            reading.spawn(async move { (index, read.await) });
        }
        let Some(done) = reading.join_next().await else {
            return;
        };
        if let Ok((index, read)) = done
            && let Some(slot) = found.get_mut(index)
        {
            *slot = read;
        }
    }
}

impl PackStore for S3 {
    fn put(&self, name: &str, bytes: Vec<u8>) -> Result<(), StoreError> {
        let path = object(name)?;
        self.wait(DEADLINE, async {
            let put = self.store.put(&path, bytes.into()).await;
            put.map(drop).map_err(|error| failed(&error))
        })
    }

    fn read(&self, parts: &[Part], limit: Duration) -> Vec<Result<Vec<u8>, StoreError>> {
        let unread = || Err(StoreError::Failed("the read was given up".to_owned()));
        let mut found: Vec<_> = parts.iter().map(|_| unread()).collect();
        let read = self.wait(limit, async {
            all(&self.store, parts, &mut found).await;
            Ok(())
        });
        // What came in time is there.
        if let Err(error) = read {
            let given_up = found.iter_mut().filter(|part| **part == unread());
            given_up.for_each(|part| *part = Err(error.clone()));
        }
        found
    }

    fn delete(&self, name: &str) -> Result<(), StoreError> {
        let path = object(name)?;
        self.wait(DEADLINE, async {
            let mut deleted = self.store.delete(&path).await;
            // The library does not ask again when a connection ends before its
            // answer. To delete twice is to delete.
            if deleted.as_ref().is_err_and(|error| answer(error).is_none()) {
                deleted = self.store.delete(&path).await;
            }
            match deleted.map_err(|error| failed(&error)) {
                Err(StoreError::Missing) => Ok(()),
                deleted => deleted,
            }
        })
    }

    fn close(&self) {
        self.closed.send_replace(true);
    }
}
