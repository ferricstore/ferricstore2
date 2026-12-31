//! A pack of finished Flows as the registry has it (ADR-068, decision 10): a
//! record of its own on shard 0, named by the pack's UUID.
//!
//! ```
//! use wf_application::commands::flow::archive::pack::Pack;
//!
//! let begun = Pack::begin("audit", 1_000);
//! assert_eq!(Pack::decode(&begun.encode()), Some(begun));
//! ```

/// Most types a record names. One with more says none, and is looked into
/// whichever type is asked for.
pub const NAMED_TYPES: usize = 16;

/// Most bytes of those names.
const NAMED_BYTES: usize = 1_024;

/// The form of a record. An older release leaves one it does not know out.
const FORM: u8 = 1;

/// How a pack stands, as its record says it.
const BEGUN: u8 = 0;
const STORED: u8 = 1;
const GIVEN_UP: u8 = 2;

/// A pack.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pack {
    /// The class it is kept in.
    pub class: String,
    /// When it was begun, before its first byte was sent.
    pub begun_at_ms: u64,
    /// What it has, once the store has it.
    pub stored: Option<Stored>,
    /// Whether it will never be stored: what there is of it is being deleted.
    pub given_up: bool,
}

/// What a stored pack has.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Stored {
    /// How many Flows.
    pub flows: u64,
    /// How long they are when they are not compressed.
    pub raw_bytes: u64,
    /// How long the object with the Flows is.
    pub data_bytes: u64,
    /// How long the object with the index is.
    pub index_bytes: u64,
    /// How much of that the filter of the keys is, at its start.
    pub filter_bytes: u64,
    /// When the first of them finished and when the last did.
    pub finished_ms: (u64, u64),
    /// Their types; `None` when there are more than [`NAMED_TYPES`].
    pub types: Option<Vec<Vec<u8>>>,
}

/// Packs summed up.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Totals {
    /// How many are stored.
    pub packs: u64,
    /// How many are begun: one being written, and those that failed until
    /// what there may be of them is deleted.
    pub begun: u64,
    /// How many Flows the stored ones have.
    pub flows: u64,
    /// How long those are when they are not compressed.
    pub raw_bytes: u64,
    /// What the stored ones take in the store.
    pub bytes: u64,
    /// When the first of their Flows finished and when the last did.
    pub finished_ms: Option<(u64, u64)>,
}

/// What is left to read of a record.
struct Read<'a>(&'a [u8]);

impl<'a> Read<'a> {
    fn take(&mut self, length: usize) -> Option<&'a [u8]> {
        let (taken, rest) = self.0.split_at_checked(length)?;
        self.0 = rest;
        Some(taken)
    }

    fn array<const N: usize>(&mut self) -> Option<[u8; N]> {
        self.take(N)?.try_into().ok()
    }

    fn byte(&mut self) -> Option<u8> {
        self.array().map(|[byte]| byte)
    }

    fn number(&mut self) -> Option<u64> {
        self.array().map(u64::from_be_bytes)
    }

    fn stored(&mut self) -> Option<Stored> {
        let stored = Stored {
            flows: self.number()?,
            raw_bytes: self.number()?,
            data_bytes: self.number()?,
            index_bytes: self.number()?,
            filter_bytes: self.number()?,
            finished_ms: (self.number()?, self.number()?),
            types: None,
        };
        let Some(count) = self.byte()?.checked_sub(1) else {
            return Some(stored);
        };
        let types = Some(self.types(count)?);
        Some(Stored { types, ..stored })
    }

    fn types(&mut self, count: u8) -> Option<Vec<Vec<u8>>> {
        let mut types = Vec::with_capacity(usize::from(count));
        for _ in 0..count {
            let length = usize::from(u16::from_be_bytes(self.array()?));
            types.push(self.take(length)?.to_vec());
        }
        Some(types)
    }
}

impl Pack {
    /// A pack of `class` whose first byte is about to be sent.
    #[must_use]
    pub fn begin(class: &str, now: u64) -> Self {
        Self {
            class: class.to_owned(),
            begun_at_ms: now,
            stored: None,
            given_up: false,
        }
    }

    /// Its stored form.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let class = self.class.as_bytes();
        let mut out = vec![FORM, u8::try_from(class.len()).unwrap_or(u8::MAX)];
        out.extend_from_slice(class);
        out.extend_from_slice(&self.begun_at_ms.to_be_bytes());
        let Some(stored) = &self.stored else {
            out.push(if self.given_up { GIVEN_UP } else { BEGUN });
            return out;
        };
        out.push(STORED);
        let (first, last) = stored.finished_ms;
        for number in [
            stored.flows,
            stored.raw_bytes,
            stored.data_bytes,
            stored.index_bytes,
            stored.filter_bytes,
            first,
            last,
        ] {
            out.extend_from_slice(&number.to_be_bytes());
        }
        // One more than there are, and none for more than are named.
        let types = stored.types.as_deref();
        let count = types.map_or(0, |types| types.len().saturating_add(1));
        out.push(u8::try_from(count).unwrap_or(0));
        for name in types.unwrap_or_default() {
            out.extend_from_slice(&u16::try_from(name.len()).unwrap_or(0).to_be_bytes());
            out.extend_from_slice(name);
        }
        out
    }

    /// The pack stored as `bytes`; `None` for a form this release does not
    /// know.
    #[must_use]
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let mut read = Read(bytes);
        if read.byte()? != FORM {
            return None;
        }
        let length = usize::from(read.byte()?);
        let class = String::from_utf8(read.take(length)?.to_vec()).ok()?;
        let begun_at_ms = read.number()?;
        let state = read.byte()?;
        let stored = match state {
            BEGUN | GIVEN_UP => None,
            STORED => Some(read.stored()?),
            _ => return None,
        };
        read.0.is_empty().then_some(Self {
            class,
            begun_at_ms,
            stored,
            given_up: state == GIVEN_UP,
        })
    }
}

impl Stored {
    /// `self` with the types of its Flows, unless they are too many or too long
    /// for a record.
    #[must_use]
    pub fn naming(self, types: Vec<Vec<u8>>) -> Self {
        let bytes = types.iter().map(Vec::len).fold(0, usize::saturating_add);
        let few = types.len() <= NAMED_TYPES && bytes <= NAMED_BYTES;
        Self {
            types: few.then_some(types),
            ..self
        }
    }
}

impl Totals {
    /// Adds `pack`.
    pub fn add(&mut self, pack: &Pack) {
        let Some(stored) = &pack.stored else {
            self.begun = self.begun.saturating_add(1);
            return;
        };
        self.packs = self.packs.saturating_add(1);
        self.flows = self.flows.saturating_add(stored.flows);
        self.raw_bytes = self.raw_bytes.saturating_add(stored.raw_bytes);
        let bytes = stored.data_bytes.saturating_add(stored.index_bytes);
        self.bytes = self.bytes.saturating_add(bytes);
        let (first, last) = stored.finished_ms;
        self.finished_ms = Some(match self.finished_ms {
            Some((from, to)) => (from.min(first), to.max(last)),
            None => (first, last),
        });
    }
}
