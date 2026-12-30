//! Compiled glob matcher for ACL key patterns (ADR-030 step 3): fast-paths
//! `*`, exact literals, `prefix*`, `*suffix`, and `prefix*suffix` before
//! falling back to the general backtracking glob walker.

/// The bytes a class takes, a bit each.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Bytes([u64; 4]);

impl Bytes {
    fn bit(byte: u8) -> (usize, u64) {
        (usize::from(byte >> 6), 1 << (byte & 63))
    }

    fn insert(&mut self, byte: u8) {
        let (word, bit) = Self::bit(byte);
        if let Some(word) = self.0.get_mut(word) {
            *word |= bit;
        }
    }

    fn has(self, byte: u8) -> bool {
        let (word, bit) = Self::bit(byte);
        self.0.get(word).is_some_and(|word| word & bit != 0)
    }

    /// Whether every byte `inner` has is one of these.
    fn cover(self, inner: Self) -> bool {
        self.0
            .iter()
            .zip(inner.0)
            .all(|(own, inner)| inner & !own == 0)
    }

    fn negated(self) -> Self {
        Self(self.0.map(|word| !word))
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
    /// `[...]`.
    Class(Bytes),
}

impl Piece {
    fn takes(&self, byte: u8) -> bool {
        match self {
            Self::Run | Self::One => true,
            Self::Byte(own) => *own == byte,
            Self::Class(bytes) => bytes.has(byte),
        }
    }

    /// The bytes this piece, no `*`, takes.
    fn bytes(&self) -> Bytes {
        match self {
            Self::Run | Self::One => Bytes::default().negated(),
            Self::Byte(own) => {
                let mut bytes = Bytes::default();
                bytes.insert(*own);
                bytes
            }
            Self::Class(bytes) => *bytes,
        }
    }

    /// Whether this piece, no `*`, takes every byte `inner` does.
    fn covers(&self, inner: &Self) -> bool {
        match (self, inner) {
            (_, Self::Run) => false,
            (Self::Run | Self::One, _) => true,
            (Self::Byte(own), Self::Byte(byte)) => own == byte,
            (own, inner) => own.bytes().cover(inner.bytes()),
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
    let mut bytes = Bytes::default();
    while let Some((&first, after)) = rest.split_first() {
        let (low, after) = escaped(first, after)?;
        match after.split_first() {
            Some((b'-', tail)) if !tail.is_empty() => {
                let (&next, tail) = tail.split_first()?;
                let (high, tail) = escaped(next, tail)?;
                if high < low {
                    return None;
                }
                (low..=high).for_each(|byte| bytes.insert(byte));
                rest = tail;
            }
            _ => {
                bytes.insert(low);
                rest = after;
            }
        }
    }
    Some(Piece::Class(if negated { bytes.negated() } else { bytes }))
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
    walk(pieces, key, |piece, byte| piece.takes(*byte), || true)
}

/// How many pieces may still be compared.
pub(super) struct Work(usize);

impl Work {
    /// What the keys of one temporary login may take, a few milliseconds at
    /// most: tens of patterns with a few `*` each against a thousand such.
    pub(super) const fn of_a_login() -> Self {
        Self(1 << 21)
    }

    /// Takes one of what is left, if there is.
    fn spend(&mut self) -> bool {
        let left = self.0.checked_sub(1);
        self.0 = left.unwrap_or(0);
        left.is_some()
    }

    /// Whether all of it was spent, so that an answer no may be wrong.
    pub(super) const fn is_spent(&self) -> bool {
        self.0 == 0
    }
}

/// The pieces of one glob, to ask whether it lies within others.
pub(super) struct Inner {
    pieces: Vec<Piece>,
    /// The bytes it starts with, up to the first piece that is no byte.
    head: Vec<u8>,
}

impl Inner {
    /// `glob`; one that would not compile as it is written.
    pub(super) fn of(glob: &[u8]) -> Self {
        let written = || glob.iter().copied().map(Piece::Byte).collect();
        let pieces: Vec<Piece> = compile_pieces(glob).unwrap_or_else(written);
        let head = pieces.iter().map_while(|piece| match piece {
            Piece::Byte(byte) => Some(*byte),
            _ => None,
        });
        Self {
            head: head.collect(),
            pieces,
        }
    }

    fn starts(&self, with: &[u8], work: &mut Work) -> bool {
        if let Some(head) = self.head.get(..with.len()) {
            return head == with;
        }
        with.len() <= self.pieces.len() && Self::same(self.pieces.iter().zip(with), work)
    }

    fn ends(&self, with: &[u8], work: &mut Work) -> bool {
        let pieces = self.pieces.iter().rev().zip(with.iter().rev());
        with.len() <= self.pieces.len() && Self::same(pieces, work)
    }

    fn same<'a>(pairs: impl Iterator<Item = (&'a Piece, &'a u8)>, work: &mut Work) -> bool {
        let mut pairs = pairs;
        pairs.all(|(piece, byte)| work.spend() && Piece::Byte(*byte).covers(piece))
    }

    /// Whether `outer` takes every key this glob takes. It may say no where
    /// the answer is yes, as for `?*` in `*?` or once `work` is spent, never
    /// the other way: a `*` of `outer` takes any piece of this, and every
    /// other piece one that takes no byte it does not.
    pub(super) fn within(&self, outer: &Matcher, work: &mut Work) -> bool {
        if !work.spend() {
            return false;
        }
        match &outer.0 {
            Kind::Any => true,
            Kind::Exact(all) => self.pieces.len() == all.len() && self.starts(all, work),
            Kind::Prefix(head) => self.starts(head, work),
            Kind::Suffix(tail) => self.ends(tail, work),
            Kind::PrefixSuffix(head, tail) => {
                self.pieces.len() >= head.len().saturating_add(tail.len())
                    && self.starts(head, work)
                    && self.ends(tail, work)
            }
            Kind::Glob(pieces) => walk(pieces, &self.pieces, Piece::covers, || work.spend()),
        }
    }
}

/// Whether `pieces` take all of `items`, a piece that is no `*` one each:
/// the glob walk that returns to the last `*` on a mismatch. It says no once
/// `goes_on` does.
fn walk<T>(
    pieces: &[Piece],
    items: &[T],
    takes: impl Fn(&Piece, &T) -> bool,
    mut goes_on: impl FnMut() -> bool,
) -> bool {
    let (mut piece, mut at) = (0_usize, 0_usize);
    let mut back: Option<(usize, usize)> = None;
    while let Some(item) = items.get(at) {
        if !goes_on() {
            return false;
        }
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
