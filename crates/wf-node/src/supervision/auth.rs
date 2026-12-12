//! Password worker pool and serialized ACL file I/O thread (ADR-030): hashes
//! and checks passwords with PBKDF2-SHA256, 100,000 rounds, in Elixir's format
//! (`pbkdf2-sha256$<rounds>$<salt>$<digest>`, unpadded base64url) across a
//! bounded worker pool off the shards and async runtime, while `ACL SAVE`,
//! `ACL LOAD`, and auto-save run serialized on a dedicated I/O thread so file
//! writes never race and never queue behind PBKDF2 storms. Auto-saves queued
//! together write once, after the I/O jobs queued with them.

use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError, mpsc};

use ring::pbkdf2;
use ring::rand::{SecureRandom, SystemRandom};
use wf_application::authorization::base64url::{decode, encode};
use wf_application::authorization::{Users, file};
use wf_storage::acl_file;

/// Rounds a new hash takes, as Elixir's.
const ROUNDS: u32 = 100_000;
/// The most rounds a stored hash may ask for, so a hash cannot stall the
/// worker.
const MAX_ROUNDS: u32 = 10_000_000;
/// Minimum PBKDF2 worker threads.
const MIN_WORKERS: usize = 2;
/// Maximum PBKDF2 worker threads so auth bursts cannot starve shard or I/O
/// cores.
const MAX_WORKERS: usize = 4;
/// A hash of a password no one knows, checked when a sign-in has no hash
/// of its own to check, so it takes as long as one that has (Elixir's
/// `verify_dummy_password`).
pub(crate) const STAND_IN: &str =
    "pbkdf2-sha256$100000$cpGVdTNT-nWd6GJx7sm_Gg$bDf4QhZYOM8ME3eAiDzF51dtMn48mUNTHxD97UILLog";
const SALT_BYTES: usize = 16;
const DIGEST_BYTES: usize = 32;

/// A save's answer: the error in Elixir's words when not saved.
type Saved = Box<dyn FnOnce(Result<(), String>) + Send>;
/// A read's answer: the file, or why not in Elixir's words.
type Loaded = Box<dyn FnOnce(Result<Vec<u8>, String>) + Send>;

/// A CPU-bound password job for the PBKDF2 worker pool.
pub(crate) enum CryptoJob {
    /// Checks `password` against `hash`.
    Check {
        hash: String,
        password: Vec<u8>,
        done: Box<dyn FnOnce(bool) + Send>,
    },
    /// Hashes `password` with a fresh salt; `None` if the system gave no
    /// random bytes.
    Hash {
        password: Vec<u8>,
        done: Box<dyn FnOnce(Option<String>) + Send>,
    },
}

/// A serialized `acl.conf` file job for the auth I/O thread.
pub(crate) enum IoJob {
    /// Writes `contents` as the users' file in `directory` (`ACL SAVE`).
    Save {
        directory: PathBuf,
        contents: Vec<u8>,
        done: Saved,
    },
    /// Reads the users' file in `directory` (`ACL LOAD`).
    Load { directory: PathBuf, done: Loaded },
    /// Writes `users` as they are by then (auto-save).
    AutoSave {
        directory: PathBuf,
        users: Arc<Users>,
    },
}

/// An auto-save waiting for the I/O jobs queued with it.
type Pending = Option<(PathBuf, Arc<Users>)>;

impl CryptoJob {
    /// Answers the job as failed: a check does not match, a hash is not made.
    pub(crate) fn fail(self) {
        match self {
            Self::Check { done, .. } => done(false),
            Self::Hash { done, .. } => done(None),
        }
    }
}

impl IoJob {
    /// Answers the job as failed when the auth I/O thread is gone.
    pub(crate) fn fail(self) {
        let gone = || "ERR ACL thread unavailable".to_owned();
        match self {
            Self::Save { done, .. } => done(Err(gone())),
            Self::Load { done, .. } => done(Err(gone())),
            Self::AutoSave { .. } => {}
        }
    }
}

/// Handle to the parallel PBKDF2 worker pool and the serialized ACL file I/O
/// thread. Dropping all clones ends every worker cleanly.
pub(crate) struct AuthPool {
    crypto: Mutex<mpsc::Sender<CryptoJob>>,
    io: Mutex<mpsc::Sender<IoJob>>,
}

impl AuthPool {
    /// Submits a CPU-bound password job; fails immediately if the pool stopped.
    pub(crate) fn send_crypto(&self, job: CryptoJob) {
        let sent = self
            .crypto
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .send(job);
        if let Err(returned) = sent {
            returned.0.fail();
        }
    }

    /// Submits a serialized `acl.conf` I/O job; fails immediately if stopped.
    pub(crate) fn send_io(&self, job: IoJob) {
        let sent = self
            .io
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .send(job);
        if let Err(returned) = sent {
            returned.0.fail();
        }
    }

    /// Clones the serialized I/O sender for auto-save hooks.
    pub(crate) fn clone_io(&self) -> mpsc::Sender<IoJob> {
        self.io
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

fn default_workers() -> usize {
    std::thread::available_parallelism().map_or(MIN_WORKERS, |cores| {
        cores.get().clamp(MIN_WORKERS, MAX_WORKERS)
    })
}

/// Starts the PBKDF2 worker pool and the serialized ACL I/O thread; every
/// thread ends once all senders are dropped.
pub(crate) fn start() -> Option<AuthPool> {
    start_with_workers(default_workers())
}

fn start_with_workers(workers: usize) -> Option<AuthPool> {
    let workers = workers.max(1);
    let (crypto_tx, crypto_rx) = mpsc::channel::<CryptoJob>();
    let crypto_rx = Arc::new(Mutex::new(crypto_rx));
    for index in 0..workers {
        let jobs = Arc::clone(&crypto_rx);
        // Each worker exits once all `crypto_tx` senders drop.
        let _detached = super::spawn(format!("wf-auth-{index}"), move || {
            let random = SystemRandom::new();
            while let Some(job) = next_crypto(&jobs) {
                run_crypto(job, &random);
            }
        })?;
    }

    let (io_tx, io_rx) = mpsc::channel::<IoJob>();
    // The I/O thread exits once all `io_tx` senders drop.
    let _detached = super::spawn("wf-auth-io".into(), move || {
        while let Ok(job) = io_rx.recv() {
            let mut pending = None;
            run_io(job, &mut pending);
            while let Ok(next) = io_rx.try_recv() {
                run_io(next, &mut pending);
            }
            if let Some((directory, users)) = pending {
                auto_save(&directory, &users);
            }
        }
    })?;

    Some(AuthPool {
        crypto: Mutex::new(crypto_tx),
        io: Mutex::new(io_tx),
    })
}

/// Receives one crypto job and drops the receiver lock immediately before
/// running PBKDF2.
fn next_crypto(jobs: &Mutex<mpsc::Receiver<CryptoJob>>) -> Option<CryptoJob> {
    jobs.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .recv()
        .ok()
}

fn run_crypto(job: CryptoJob, random: &SystemRandom) {
    match job {
        CryptoJob::Check {
            hash,
            password,
            done,
        } => done(check(&hash, &password)),
        CryptoJob::Hash { password, done } => done(hash(random, &password)),
    }
}

fn run_io(job: IoJob, pending: &mut Pending) {
    match job {
        IoJob::Save {
            directory,
            contents,
            done,
        } => done(
            acl_file::save(&directory, &contents)
                .map_err(|error| format!("ERR ACL save failed: {error}")),
        ),
        IoJob::Load { directory, done } => {
            done(acl_file::read(&directory).map_err(|error| error.to_string()));
        }
        IoJob::AutoSave { directory, users } => *pending = Some((directory, users)),
    }
}

/// Writes the users as they are now.
fn auto_save(directory: &Path, users: &Users) {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        });
    let contents = file::render(&users.all(), &file::timestamp(now));
    // A failed auto-save leaves the last file, and the next change tries
    // again. Elixir's warning.
    if let Err(error) = acl_file::save(directory, contents.as_bytes()) {
        tracing::warn!("ACL auto-save failed: {error}");
    }
}

/// Whether `password` is the one `stored` was made from.
pub(crate) fn check(stored: &str, password: &[u8]) -> bool {
    let mut parts = stored.split('$');
    let (Some("pbkdf2-sha256"), Some(rounds), Some(salt), Some(digest), None) = (
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
    ) else {
        return false;
    };
    let Some(rounds) = rounds
        .parse::<u32>()
        .ok()
        .filter(|rounds| *rounds <= MAX_ROUNDS)
        .and_then(NonZeroU32::new)
    else {
        return false;
    };
    let (Some(salt), Some(digest)) = (decode(salt), decode(digest)) else {
        return false;
    };
    pbkdf2::verify(pbkdf2::PBKDF2_HMAC_SHA256, rounds, &salt, password, &digest).is_ok()
}

/// `password` hashed with a fresh salt.
fn hash(random: &SystemRandom, password: &[u8]) -> Option<String> {
    let mut salt = [0_u8; SALT_BYTES];
    random.fill(&mut salt).ok()?;
    let mut digest = [0_u8; DIGEST_BYTES];
    pbkdf2::derive(
        pbkdf2::PBKDF2_HMAC_SHA256,
        NonZeroU32::new(ROUNDS)?,
        &salt,
        password,
        &mut digest,
    );
    Some(format!(
        "pbkdf2-sha256${ROUNDS}${}${}",
        encode(&salt),
        encode(&digest)
    ))
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Barrier, mpsc};
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use super::{CryptoJob, IoJob, check, hash, start_with_workers};

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    #[test]
    fn a_hash_checks_its_password_only() {
        let random = ring::rand::SystemRandom::new();
        let stored = hash(&random, b"secret").unwrap_or_default();
        assert!(stored.starts_with("pbkdf2-sha256$100000$"), "{stored}");
        assert!(check(&stored, b"secret"));
        assert!(!check(&stored, b"Secret"));
        assert!(!check("pbkdf2-sha256$0$AA$AA", b"secret"));
        assert!(!check("sha256$1$AA$AA", b"secret"));
    }

    #[test]
    fn parallel_crypto_pool_runs_concurrently_without_blocking_io() -> TestResult {
        let pool = start_with_workers(2).ok_or("failed to start auth pool")?;
        let random = ring::rand::SystemRandom::new();
        let stored = hash(&random, b"secret").ok_or("failed to hash password")?;

        // Two crypto workers must both enter `done` at the same time to pass
        // `entered`, and stay parked on `release` while IO jobs run.
        let entered = Arc::new(Barrier::new(3));
        let release = Arc::new(Barrier::new(3));
        let (done_tx, done_rx) = mpsc::channel();
        for password in [b"secret".as_slice(), b"wrong".as_slice()] {
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            let done_tx = done_tx.clone();
            let stored = stored.clone();
            pool.send_crypto(CryptoJob::Check {
                hash: stored,
                password: password.to_vec(),
                done: Box::new(move |matched| {
                    entered.wait();
                    release.wait();
                    let _sent = done_tx.send(matched);
                }),
            });
        }
        // Wait until BOTH crypto workers are concurrently busy inside `done`.
        entered.wait();

        // While all 2 crypto workers are occupied, ACL SAVE + LOAD must still
        // finish promptly on the dedicated `wf-auth-io` thread.
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |since| since.as_nanos());
        let dir =
            std::env::temp_dir().join(format!("wf-auth-pool-test-{}-{stamp}", std::process::id()));
        std::fs::create_dir_all(&dir)?;

        let (save_tx, save_rx) = mpsc::channel();
        pool.send_io(IoJob::Save {
            directory: dir.clone(),
            contents: b"user default on nopass ~* +@all\n".to_vec(),
            done: Box::new(move |result| {
                let _sent = save_tx.send(result);
            }),
        });
        let saved = save_rx.recv_timeout(Duration::from_secs(5))?;
        assert!(saved.is_ok(), "save failed: {saved:?}");

        let (load_tx, load_rx) = mpsc::channel();
        pool.send_io(IoJob::Load {
            directory: dir.clone(),
            done: Box::new(move |result| {
                let _sent = load_tx.send(result);
            }),
        });
        let loaded = load_rx.recv_timeout(Duration::from_secs(5))??;
        assert_eq!(loaded, b"user default on nopass ~* +@all\n");

        // Release both crypto workers and verify both results arrived.
        release.wait();
        let mut results = vec![
            done_rx.recv_timeout(Duration::from_secs(5))?,
            done_rx.recv_timeout(Duration::from_secs(5))?,
        ];
        results.sort_unstable();
        assert_eq!(results, vec![false, true]);

        let _removed = std::fs::remove_dir_all(&dir);
        Ok(())
    }
}
