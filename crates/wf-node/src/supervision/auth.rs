//! The password thread (ADR-030): hashes and checks passwords with
//! PBKDF2-SHA256, 100,000 rounds, in Elixir's format
//! (`pbkdf2-sha256$<rounds>$<salt>$<digest>`, unpadded base64url), one job
//! at a time, off the shards and the async runtime: each check takes tens
//! of milliseconds by design.

use std::num::NonZeroU32;
use std::sync::mpsc;

use ring::pbkdf2;
use ring::rand::{SecureRandom, SystemRandom};

/// Rounds a new hash takes, as Elixir's.
const ROUNDS: u32 = 100_000;
/// The most rounds a stored hash may ask for, so a hash cannot stall the
/// thread.
const MAX_ROUNDS: u32 = 10_000_000;
/// A hash of a password no one knows, checked when a sign-in has no hash
/// of its own to check, so it takes as long as one that has (Elixir's
/// `verify_dummy_password`).
pub(crate) const STAND_IN: &str =
    "pbkdf2-sha256$100000$cpGVdTNT-nWd6GJx7sm_Gg$bDf4QhZYOM8ME3eAiDzF51dtMn48mUNTHxD97UILLog";
const SALT_BYTES: usize = 16;
const DIGEST_BYTES: usize = 32;
const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

/// A job for the password thread.
pub(crate) enum Job {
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

impl Job {
    /// Answers the job as failed: a check does not match, a hash is not
    /// made.
    pub(crate) fn fail(self) {
        match self {
            Self::Check { done, .. } => done(false),
            Self::Hash { done, .. } => done(None),
        }
    }
}

/// Starts the password thread; it ends once every sender is gone.
pub(crate) fn start() -> Option<mpsc::Sender<Job>> {
    let (sender, jobs) = mpsc::channel::<Job>();
    // The thread ends with its channel; nothing waits for it.
    let _detached = super::spawn("wf-auth".into(), move || {
        let random = SystemRandom::new();
        while let Ok(job) = jobs.recv() {
            match job {
                Job::Check {
                    hash,
                    password,
                    done,
                } => done(check(&hash, &password)),
                Job::Hash { password, done } => done(hash(&random, &password)),
            }
        }
    })?;
    Some(sender)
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

/// Unpadded base64url.
fn encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().saturating_mul(4).div_ceil(3));
    for chunk in bytes.chunks(3) {
        let [a, b, c] = [0, 1, 2].map(|at| chunk.get(at).copied().unwrap_or(0));
        let bits = u32::from(a) << 16 | u32::from(b) << 8 | u32::from(c);
        for (index, shift) in [18_u32, 12, 6, 0].into_iter().enumerate() {
            if index <= chunk.len() {
                let six = usize::try_from(bits >> shift & 0x3F).unwrap_or(0);
                out.push(char::from(ALPHABET.get(six).copied().unwrap_or(b'A')));
            }
        }
    }
    out
}

/// Unpadded base64url read back; `None` for any other character.
fn decode(text: &str) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(text.len().saturating_mul(3) / 4);
    let mut bits: u32 = 0;
    let mut held: u32 = 0;
    for byte in text.bytes() {
        let six = u32::try_from(ALPHABET.iter().position(|letter| *letter == byte)?).ok()?;
        bits = bits << 6 | six;
        held = held.saturating_add(6);
        if held >= 8 {
            held = held.saturating_sub(8);
            out.push(u8::try_from(bits >> held & 0xFF).ok()?);
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::{check, decode, encode, hash};

    #[test]
    fn base64url_reads_back_as_written() {
        for bytes in [
            &b""[..],
            b"f",
            b"fo",
            b"foo",
            b"foob",
            b"fooba",
            b"foobar",
            &[0xFB, 0xFF, 0xFE],
        ] {
            assert_eq!(decode(&encode(bytes)).as_deref(), Some(bytes));
        }
        assert_eq!(encode(&[0xFB, 0xFF]), "-_8");
    }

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
}
