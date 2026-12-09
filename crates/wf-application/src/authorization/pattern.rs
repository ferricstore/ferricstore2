//! Key patterns (ADR-030 step 3), read as Elixir's `Acl.Patterns` reads
//! them: a glob becomes a match on a key's bytes, `*` any run, `?` one
//! byte, `[...]` one byte of a class (`^` negates, `a-z` is a range), and
//! every other byte itself; a glob Elixir could not compile is matched as
//! it is written. `~` grants reads and writes, `%R~` reads, `%W~` writes.
//! Unlike Elixir's regular expression, `*` and `?` also match a newline,
//! as a Redis glob does.

use std::sync::Arc;

use super::base64url;
use super::keys::{self, Access};
use super::users::Refusal;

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
}

/// One byte of a glob.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Piece {
    /// `*`.
    Run,
    /// `?`.
    One,
    /// A byte as written.
    Byte(u8),
    /// `[...]`: inclusive ranges, negated with `^`.
    Class {
        negated: bool,
        ranges: Vec<(u8, u8)>,
    },
}

impl Piece {
    fn takes(&self, byte: u8) -> bool {
        match self {
            Self::Run | Self::One => true,
            Self::Byte(own) => *own == byte,
            Self::Class { negated, ranges } => {
                ranges
                    .iter()
                    .any(|(low, high)| (*low..=*high).contains(&byte))
                    != *negated
            }
        }
    }
}

/// A class's contents as a regular expression reads them; `None` for one
/// Elixir's regular expression would not compile.
fn class(contents: &[u8]) -> Option<Piece> {
    let (negated, mut rest) = match contents.split_first() {
        Some((b'^', [])) => return None,
        Some((b'^', rest)) => (true, rest),
        _ => (false, contents),
    };
    let mut ranges = Vec::new();
    while let Some((&first, after)) = rest.split_first() {
        let (low, after) = escaped(first, after)?;
        match after.split_first() {
            Some((b'-', tail)) if !tail.is_empty() => {
                let (&next, tail) = tail.split_first()?;
                let (high, tail) = escaped(next, tail)?;
                if high < low {
                    return None;
                }
                ranges.push((low, high));
                rest = tail;
            }
            _ => {
                ranges.push((low, low));
                rest = after;
            }
        }
    }
    Some(Piece::Class { negated, ranges })
}

/// A class byte, `\` taking the next as written.
fn escaped(byte: u8, rest: &[u8]) -> Option<(u8, &[u8])> {
    if byte == b'\\' {
        rest.split_first().map(|(next, tail)| (*next, tail))
    } else {
        Some((byte, rest))
    }
}

/// A glob's pieces as Elixir's `compile_glob` makes them; `None` when it
/// would not compile, and the glob is matched as written.
fn compile(glob: &[u8]) -> Option<Vec<Piece>> {
    let mut pieces = Vec::with_capacity(glob.len());
    let mut rest = glob;
    while let Some((&byte, after)) = rest.split_first() {
        rest = after;
        match byte {
            b'*' if pieces.last() == Some(&Piece::Run) => {}
            b'*' => pieces.push(Piece::Run),
            b'?' => pieces.push(Piece::One),
            b'[' => match after.iter().position(|byte| *byte == b']') {
                // An unclosed class is the rest of the glob as written.
                None => {
                    pieces.push(Piece::Byte(b'['));
                    pieces.extend(after.iter().copied().map(Piece::Byte));
                    rest = &[];
                }
                Some(0) => {
                    pieces.extend([Piece::Byte(b'['), Piece::Byte(b']')]);
                    rest = after.get(1..)?;
                }
                Some(end) => {
                    pieces.push(class(after.get(..end)?)?);
                    rest = after.get(end.saturating_add(1)..)?;
                }
            },
            other => pieces.push(Piece::Byte(other)),
        }
    }
    Some(pieces)
}

/// Whether `pieces` take all of `key`: the glob walk that returns to the
/// last `*` on a mismatch.
fn takes_all(pieces: &[Piece], key: &[u8]) -> bool {
    let (mut piece, mut at) = (0_usize, 0_usize);
    // The piece after the last `*`, and where that `*`'s run ends.
    let mut back: Option<(usize, usize)> = None;
    while let Some(&byte) = key.get(at) {
        match pieces.get(piece) {
            Some(Piece::Run) => {
                piece = piece.saturating_add(1);
                back = Some((piece, at));
                continue;
            }
            Some(own) if own.takes(byte) => {
                piece = piece.saturating_add(1);
                at = at.saturating_add(1);
                continue;
            }
            _ => {}
        }
        let Some((after, end)) = back else {
            return false;
        };
        let end = end.saturating_add(1);
        back = Some((after, end));
        piece = after;
        at = end;
    }
    pieces
        .get(piece..)
        .is_some_and(|left| left.iter().all(|piece| *piece == Piece::Run))
}

/// One key pattern.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyPattern {
    glob: String,
    grant: Grant,
    pieces: Option<Vec<Piece>>,
}

impl KeyPattern {
    /// `glob` granting `grant`.
    #[must_use]
    pub fn new(glob: String, grant: Grant) -> Self {
        let pieces = compile(glob.as_bytes());
        Self {
            glob,
            grant,
            pieces,
        }
    }

    /// Whether the pattern takes `key`.
    #[must_use]
    pub fn matches(&self, key: &[u8]) -> bool {
        self.pieces.as_ref().map_or_else(
            || key == self.glob.as_bytes(),
            |pieces| takes_all(pieces, key),
        )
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

    /// Whether `command` may touch every one of `keys`, as Elixir's
    /// `check_all_keys`: a read needs a pattern granting reads, a write one
    /// granting writes.
    ///
    /// # Errors
    /// `NOPERM` naming the keys.
    pub fn check(&self, command: &str, keys: &[&[u8]]) -> Result<(), Refusal> {
        if let Self::Patterns(_) = self
            && command == "FLOW.SCHEDULE.CREATE"
            && keys.contains(&keys::GLOBAL)
        {
            return Err(Refusal::NoPerm(SCHEDULE_REFUSED.to_owned()));
        }
        self.check_access(keys::access(command), keys)
    }

    /// Whether a command doing `access` may touch every one of `keys`.
    ///
    /// # Errors
    /// `NOPERM` naming the keys.
    pub fn check_access(&self, access: Access, keys: &[&[u8]]) -> Result<(), Refusal> {
        let Self::Patterns(patterns) = self else {
            return Ok(());
        };
        let taken = |key: &[u8], wanted: fn(Grant) -> bool| {
            patterns
                .iter()
                .any(|pattern| wanted(pattern.grant) && pattern.matches(key))
        };
        let allowed = keys.iter().all(|key| {
            (access == Access::Write || taken(key, Grant::reads))
                && (access == Access::Read || taken(key, Grant::writes))
        });
        if allowed {
            Ok(())
        } else {
            Err(Refusal::NoPerm(KEYS_REFUSED.to_owned()))
        }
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

#[cfg(test)]
mod tests;
