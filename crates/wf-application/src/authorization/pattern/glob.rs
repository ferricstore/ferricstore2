//! Compiled glob matcher for ACL key patterns (ADR-030 step 3): fast-paths
//! `*`, exact literals, `prefix*`, `*suffix`, and `prefix*suffix` before
//! falling back to the general backtracking glob walker.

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

impl Piece {
    /// Whether this piece, no `*`, takes every byte `inner` does.
    fn covers(&self, inner: &Self) -> bool {
        *inner != Self::Run && (0..=u8::MAX).all(|byte| self.takes(byte) || !inner.takes(byte))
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
fn compile_pieces(glob: &[u8]) -> Option<Vec<Piece>> {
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

/// Whether `pieces` take all of `key`.
fn takes_all(pieces: &[Piece], key: &[u8]) -> bool {
    walk(pieces, key, |piece, byte| piece.takes(*byte))
}

/// Whether every key glob `inner` takes, `outer` takes too. It may say no
/// where the answer is yes, as for `?*` in `*?`, never the other way: a `*`
/// of `outer` takes any piece of `inner`, and every other piece one that
/// takes no byte it does not.
pub(super) fn within(inner: &[u8], outer: &[u8]) -> bool {
    walk(&pieces(outer), &pieces(inner), Piece::covers)
}

/// A glob's pieces, a glob that would not compile as it is written.
fn pieces(glob: &[u8]) -> Vec<Piece> {
    compile_pieces(glob).unwrap_or_else(|| glob.iter().copied().map(Piece::Byte).collect())
}

/// Whether `pieces` take all of `items`, a piece that is no `*` one each:
/// the glob walk that returns to the last `*` on a mismatch.
fn walk<T>(pieces: &[Piece], items: &[T], takes: impl Fn(&Piece, &T) -> bool) -> bool {
    let (mut piece, mut at) = (0_usize, 0_usize);
    let mut back: Option<(usize, usize)> = None;
    while let Some(item) = items.get(at) {
        match pieces.get(piece) {
            Some(Piece::Run) => {
                piece = piece.saturating_add(1);
                back = Some((piece, at));
                continue;
            }
            Some(own) if takes(own, item) => {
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

fn literal_bytes(pieces: &[Piece]) -> Option<Box<[u8]>> {
    let mut out = Vec::with_capacity(pieces.len());
    for piece in pieces {
        let Piece::Byte(byte) = *piece else {
            return None;
        };
        out.push(byte);
    }
    Some(out.into_boxed_slice())
}

/// Precompiled fast matcher for one key pattern.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Matcher(Kind);

#[derive(Clone, Debug, PartialEq, Eq)]
enum Kind {
    Any,
    Exact(Box<[u8]>),
    Prefix(Box<[u8]>),
    Suffix(Box<[u8]>),
    PrefixSuffix(Box<[u8]>, Box<[u8]>),
    Glob(Vec<Piece>),
}

impl Matcher {
    pub(super) fn compile(glob: &[u8]) -> Self {
        let Some(pieces) = compile_pieces(glob) else {
            return Self(Kind::Exact(glob.into()));
        };
        if pieces.as_slice() == [Piece::Run] {
            return Self(Kind::Any);
        }
        if let Some(exact) = literal_bytes(&pieces) {
            return Self(Kind::Exact(exact));
        }
        if let Some((Piece::Run, head)) = pieces.split_last()
            && let Some(prefix) = literal_bytes(head)
        {
            return Self(Kind::Prefix(prefix));
        }
        if let Some((Piece::Run, tail)) = pieces.split_first()
            && let Some(suffix) = literal_bytes(tail)
        {
            return Self(Kind::Suffix(suffix));
        }
        if let Some(star) = pieces.iter().position(|piece| *piece == Piece::Run)
            && let (Some(head), Some(tail)) =
                (pieces.get(..star), pieces.get(star.saturating_add(1)..))
            && let (Some(prefix), Some(suffix)) = (literal_bytes(head), literal_bytes(tail))
        {
            return Self(Kind::PrefixSuffix(prefix, suffix));
        }
        Self(Kind::Glob(pieces))
    }

    pub(super) const fn is_any(&self) -> bool {
        matches!(self.0, Kind::Any)
    }

    pub(super) fn matches(&self, key: &[u8]) -> bool {
        match &self.0 {
            Kind::Any => true,
            Kind::Exact(lit) => key == lit.as_ref(),
            Kind::Prefix(pre) => key.starts_with(pre),
            Kind::Suffix(suf) => key.ends_with(suf),
            Kind::PrefixSuffix(pre, suf) => {
                key.len() >= pre.len().saturating_add(suf.len())
                    && key.starts_with(pre)
                    && key.ends_with(suf)
            }
            Kind::Glob(pieces) => takes_all(pieces, key),
        }
    }
}

#[cfg(test)]
mod tests;
