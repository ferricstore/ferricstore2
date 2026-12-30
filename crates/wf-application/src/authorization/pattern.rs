//! Key patterns (ADR-030 step 3), read as Elixir's `Acl.Patterns` reads
//! them: a glob becomes a match on a key's bytes, `*` any run, `?` one
//! byte, `[...]` one byte of a class (`^` negates, `a-z` is a range), and
//! every other byte itself; a glob Elixir could not compile is matched as
//! it is written. `~` grants reads and writes, `%R~` reads, `%W~` writes.
//! Unlike Elixir's regular expression, `*` and `?` also match a newline,
//! as a Redis glob does.

use std::sync::Arc;

use super::KeyVisit;
use super::base64url;
use super::keys::{self, Access};
use super::users::Refusal;

mod glob;
#[cfg(test)]
mod tests;

use glob::{Inner, Matcher, Work};

/// The most key patterns one user may hold, as Elixir's.
pub const MAX_PATTERNS: usize = 4_096;
/// The longest key pattern, in bytes, as Elixir's.
pub const MAX_PATTERN_BYTES: usize = 4_096;

/// Elixir's refusal of a key outside the user's patterns.
const KEYS_REFUSED: &str =
    "NOPERM this user has no permissions to access one of the keys mentioned in the command";
/// Elixir's refusal of a schedule whose target names no partition.
const SCHEDULE_REFUSED: &str =
    "NOPERM generated schedule targets require an authorized partition_key for scoped users";

/// What a key pattern grants.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Grant {
    /// `~`.
    ReadWrite,
    /// `%R~`.
    Read,
    /// `%W~`.
    Write,
}

impl Grant {
    const fn prefix(self) -> &'static str {
        match self {
            Self::ReadWrite => "~",
            Self::Read => "%R~",
            Self::Write => "%W~",
        }
    }

    /// The mode an encoded file token names, as Elixir's formatter writes it.
    const fn mode(self) -> &'static str {
        match self {
            Self::ReadWrite => "rw",
            Self::Read => "read",
            Self::Write => "write",
        }
    }

    const fn reads(self) -> bool {
        matches!(self, Self::ReadWrite | Self::Read)
    }

    const fn writes(self) -> bool {
        matches!(self, Self::ReadWrite | Self::Write)
    }

    /// Whether the patterns of `theirs` that `take` a glob grant this
    /// together: one may read it and another write it.
    fn given_by(self, theirs: &[KeyPattern], mut take: impl FnMut(&KeyPattern) -> bool) -> bool {
        let (mut reads, mut writes) = (self.reads(), self.writes());
        theirs.iter().any(|theirs| {
            let grant = theirs.grant;
            if (reads && grant.reads() || writes && grant.writes()) && take(theirs) {
                reads &= !grant.reads();
                writes &= !grant.writes();
            }
            !reads && !writes
        })
    }
}

/// One key pattern.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyPattern {
    glob: String,
    grant: Grant,
    matcher: Matcher,
}

impl KeyPattern {
    /// `glob` granting `grant`.
    #[must_use]
    pub fn new(glob: String, grant: Grant) -> Self {
        let matcher = Matcher::compile(glob.as_bytes());
        Self {
            glob,
            grant,
            matcher,
        }
    }

    pub(super) const fn is_any(&self) -> bool {
        self.matcher.is_any()
    }

    /// Whether the pattern takes `key`.
    #[must_use]
    pub fn matches(&self, key: &[u8]) -> bool {
        self.matcher.matches(key)
    }

    /// The rule that gives it, as Elixir's formatter writes it: a glob
    /// that is not one plain word is encoded.
    #[must_use]
    pub fn token(&self) -> String {
        let plain = self
            .glob
            .chars()
            .all(|char| !char.is_whitespace() && !char.is_control());
        if plain {
            format!("{}{}", self.grant.prefix(), self.glob)
        } else {
            format!(
                "key64:{}:b{}",
                self.grant.mode(),
                base64url::encode(self.glob.as_bytes())
            )
        }
    }
}

/// The rule an encoded file token (`key64:<mode>:b<glob>`) stands for;
/// `None` for a token that is not one, `Some(Err)` for one that does not
/// decode.
pub(super) fn decode(token: &str) -> Option<Result<String, String>> {
    let rest = token.strip_prefix("key64:")?;
    let invalid = || format!("ERR invalid encoded key pattern '{token}'");
    let decoded = [Grant::ReadWrite, Grant::Read, Grant::Write]
        .into_iter()
        .find_map(|grant| {
            let encoded = rest.strip_prefix(grant.mode())?.strip_prefix(":b")?;
            Some((grant, encoded))
        })
        .and_then(|(grant, encoded)| {
            let glob = String::from_utf8(base64url::decode(encoded)?).ok()?;
            Some(format!("{}{glob}", grant.prefix()))
        });
    Some(decoded.ok_or_else(invalid))
}

/// A rule on keys that was not found to lie within another user's.
pub(super) enum Beyond {
    /// It takes a key they do not.
    Outside(String),
    /// There was too much to compare.
    Unknown(String),
}

/// The keys a user may touch: every one, or those its patterns take.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KeyRules {
    /// `allkeys` or `~*`.
    All,
    /// The patterns, in the order given; none after `resetkeys`.
    Patterns(Arc<Vec<KeyPattern>>),
}

impl KeyRules {
    /// No keys: a user `ACL SETUSER` makes.
    #[must_use]
    pub fn none() -> Self {
        Self::Patterns(Arc::new(Vec::new()))
    }

    /// The patterns, in the order given; none for every key.
    #[must_use]
    pub fn patterns(&self) -> &[KeyPattern] {
        match self {
            Self::All => &[],
            Self::Patterns(patterns) => patterns,
        }
    }

    /// Whether these keys all lie within `outer`, for reads and for writes
    /// (ADR-062).
    ///
    /// # Errors
    /// The first rule that takes a key `outer` does not, or that is not told
    /// from one in reasonable time.
    pub(super) fn lie_within(&self, outer: &Self) -> Result<(), Beyond> {
        let Self::Patterns(theirs) = outer else {
            return Ok(());
        };
        let mut work = Work::of_a_login();
        let mut within = |glob: &str, grant: Grant| {
            let inner = Inner::of(glob.as_bytes());
            // One it has word for word needs no comparing.
            grant.given_by(theirs, |theirs| theirs.glob == glob)
                || grant.given_by(theirs, |theirs| inner.within(&theirs.matcher, &mut work))
        };
        let beyond = match self {
            Self::All => (!within("*", Grant::ReadWrite)).then(|| "~*".to_owned()),
            Self::Patterns(own) => own
                .iter()
                .find(|pattern| !within(&pattern.glob, pattern.grant))
                .map(KeyPattern::token),
        };
        match beyond {
            None => Ok(()),
            Some(rule) if work.is_spent() => Err(Beyond::Unknown(rule)),
            Some(rule) => Err(Beyond::Outside(rule)),
        }
    }

    /// Whether any pattern grants unrestricted read or write access (`*`).
    pub(super) fn wildcard_flags(&self) -> (bool, bool) {
        let Self::Patterns(patterns) = self else {
            return (true, true);
        };
        let (mut read_all, mut write_all) = (false, false);
        for pattern in patterns.iter() {
            if pattern.is_any() {
                read_all |= pattern.grant.reads();
                write_all |= pattern.grant.writes();
            }
        }
        (read_all, write_all)
    }

    /// Whether `command` may touch every one of `keys`, as Elixir's
    /// `check_all_keys`: a read needs a pattern granting reads, a write one
    /// granting writes.
    ///
    /// # Errors
    /// `NOPERM` naming the keys.
    pub fn check(&self, command: &str, keys: &[&[u8]]) -> Result<(), Refusal> {
        if matches!(self, Self::Patterns(_))
            && command == "FLOW.SCHEDULE.CREATE"
            && keys.contains(&keys::GLOBAL)
        {
            return Err(Refusal::NoPerm(SCHEDULE_REFUSED.to_owned()));
        }
        let flags = self.wildcard_flags();
        self.check_visit_with_flags(command, flags, &mut |emit| {
            for key in keys {
                emit(key)?;
            }
            Ok(())
        })
    }

    /// Zero-allocation streaming check over visited keys.
    ///
    /// # Errors
    /// `NOPERM` naming the keys.
    pub fn check_visit(&self, command: &str, visit: KeyVisit<'_>) -> Result<(), Refusal> {
        self.check_visit_with_flags(command, self.wildcard_flags(), visit)
    }

    pub(super) fn check_visit_with_flags(
        &self,
        command: &str,
        (read_all, write_all): (bool, bool),
        visit: KeyVisit<'_>,
    ) -> Result<(), Refusal> {
        let Self::Patterns(patterns) = self else {
            return Ok(());
        };
        let is_schedule_create = command == "FLOW.SCHEDULE.CREATE";
        let access = keys::access(command);
        let need_read = access != Access::Write && !read_all;
        let need_write = access != Access::Read && !write_all;
        if !is_schedule_create && !need_read && !need_write {
            return Ok(());
        }
        let mut last = [0_u8; 64];
        let mut last_len: Option<usize> = None;
        visit(&mut |key| {
            if is_schedule_create && key == keys::GLOBAL {
                return Err(Refusal::NoPerm(SCHEDULE_REFUSED.to_owned()));
            }
            if !need_read && !need_write {
                return Ok(());
            }
            // Every key: no pattern but `*` takes it, whatever its bytes.
            if key == keys::GLOBAL {
                return Err(Refusal::NoPerm(KEYS_REFUSED.to_owned()));
            }
            if let Some(len) = last_len
                && last.get(..len) == Some(key)
            {
                return Ok(());
            }
            let read_ok = !need_read || patterns.iter().any(|p| p.grant.reads() && p.matches(key));
            let write_ok =
                !need_write || patterns.iter().any(|p| p.grant.writes() && p.matches(key));
            if !read_ok || !write_ok {
                return Err(Refusal::NoPerm(KEYS_REFUSED.to_owned()));
            }
            if let Some(dst) = last.get_mut(..key.len()) {
                dst.copy_from_slice(key);
                last_len = Some(key.len());
            } else {
                last_len = None;
            }
            Ok(())
        })
    }

    /// `ACL GETUSER`'s keys, as Elixir's `format_keys`.
    #[must_use]
    pub fn describe(&self) -> String {
        match self {
            Self::All => "~*".to_owned(),
            Self::Patterns(patterns) => patterns
                .iter()
                .map(KeyPattern::token)
                .collect::<Vec<_>>()
                .join(" "),
        }
    }
}
