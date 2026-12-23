//! `MessagePack`, as the `ferricstore-msgpack-v1` envelope carries values
//! (ADR-038): nil, booleans, integers that fit 64 signed bits, floats,
//! strings and binaries (both a term's binary), lists, and maps whose keys
//! are strings or binaries. Extension types are refused. Written as
//! Elixir's Msgpax writes them: every integer in its smallest form, a
//! binary that is UTF-8 as a string.

#[cfg(test)]
mod tests;

use wf_application::commands::flow::Term;

/// Deepest nesting read.
pub(crate) const MAX_DEPTH: usize = 64;
/// Values any `MessagePack` document may hold in total. One whose values
/// take [`MIN_VALUE_BYTES`] each on average may hold more: the limit is for
/// a small body that would take many times its size once read.
pub(crate) const MAX_ITEMS: usize = 100_000;
/// Below what the values of a batch take: a Flow named by six characters,
/// in a list of its own with no payload, is three values in nine bytes.
const MIN_VALUE_BYTES: usize = 3;

/// Appends a length or count under the tag of its smallest form: `fix`
/// with the count in its low bits when it is below `fix_limit`, else the
/// 8-bit tag (when the kind has one), the 16-bit or the 32-bit.
fn head(out: &mut Vec<u8>, count: usize, fix: (u8, usize), wide: [Option<u8>; 3]) -> Option<()> {
    let [tag8, tag16, tag32] = wide;
    if count < fix.1 {
        out.push(fix.0 | u8::try_from(count).ok()?);
    } else if let (Some(tag), Ok(count)) = (tag8, u8::try_from(count)) {
        out.extend_from_slice(&[tag, count]);
    } else if let (Some(tag), Ok(count)) = (tag16, u16::try_from(count)) {
        out.push(tag);
        out.extend_from_slice(&count.to_be_bytes());
    } else {
        out.push(tag32?);
        out.extend_from_slice(&u32::try_from(count).ok()?.to_be_bytes());
    }
    Some(())
}

/// Appends a string's head: `text` holds that many bytes.
pub(crate) fn text_head(out: &mut Vec<u8>, length: usize) -> Option<()> {
    head(
        out,
        length,
        (0xa0, 32),
        [Some(0xd9), Some(0xda), Some(0xdb)],
    )
}

/// Appends a list's head: that many values follow.
pub(crate) fn list_head(out: &mut Vec<u8>, count: usize) -> Option<()> {
    head(out, count, (0x90, 16), [None, Some(0xdc), Some(0xdd)])
}

/// Appends a map's head: that many keys, each with its value, follow.
pub(crate) fn map_head(out: &mut Vec<u8>, count: usize) -> Option<()> {
    head(out, count, (0x80, 16), [None, Some(0xde), Some(0xdf)])
}

/// Appends `text` as a string.
pub(crate) fn text(out: &mut Vec<u8>, text: &str) -> Option<()> {
    text_head(out, text.len())?;
    out.extend_from_slice(text.as_bytes());
    Some(())
}

/// Appends `bytes`: a string when they are UTF-8, a binary otherwise.
fn binary(out: &mut Vec<u8>, bytes: &[u8]) -> Option<()> {
    if std::str::from_utf8(bytes).is_ok() {
        text_head(out, bytes.len())?;
    } else {
        head(
            out,
            bytes.len(),
            (0, 0),
            [Some(0xc4), Some(0xc5), Some(0xc6)],
        )?;
    }
    out.extend_from_slice(bytes);
    Some(())
}

/// Appends `value` in its smallest form.
fn integer(out: &mut Vec<u8>, value: i64) {
    if let Ok(value) = u64::try_from(value) {
        if let Ok(small) = u8::try_from(value) {
            if small >= 0x80 {
                out.push(0xcc);
            }
            out.push(small);
        } else if let Ok(value) = u16::try_from(value) {
            out.push(0xcd);
            out.extend_from_slice(&value.to_be_bytes());
        } else if let Ok(value) = u32::try_from(value) {
            out.push(0xce);
            out.extend_from_slice(&value.to_be_bytes());
        } else {
            out.push(0xcf);
            out.extend_from_slice(&value.to_be_bytes());
        }
    } else if let Ok(small) = i8::try_from(value) {
        if small < -32 {
            out.push(0xd0);
        }
        out.extend_from_slice(&small.to_be_bytes());
    } else if let Ok(value) = i16::try_from(value) {
        out.push(0xd1);
        out.extend_from_slice(&value.to_be_bytes());
    } else if let Ok(value) = i32::try_from(value) {
        out.push(0xd2);
        out.extend_from_slice(&value.to_be_bytes());
    } else {
        out.push(0xd3);
        out.extend_from_slice(&value.to_be_bytes());
    }
}

/// Appends `value`; `None` when a length does not fit 32 bits.
pub(crate) fn write(out: &mut Vec<u8>, value: &Term) -> Option<()> {
    match value {
        Term::Nil => out.push(0xc0),
        Term::Bool(false) => out.push(0xc2),
        Term::Bool(true) => out.push(0xc3),
        Term::Int(value) => integer(out, *value),
        Term::Float(value) => {
            out.push(0xcb);
            out.extend_from_slice(&value.to_bits().to_be_bytes());
        }
        Term::Bin(bytes) => binary(out, bytes)?,
        Term::List(items) => {
            list_head(out, items.len())?;
            for item in items {
                write(out, item)?;
            }
        }
        Term::Map(entries) => {
            map_head(out, entries.len())?;
            for (key, entry) in entries {
                binary(out, key)?;
                write(out, entry)?;
            }
        }
    }
    Some(())
}

/// The most values room is made for before any of them is read.
const MADE_AHEAD: usize = 256;

/// Room for the first of the `count` values a list or a map says it
/// holds; it grows as they are read. A count may be as large as the bytes
/// left, at each depth, so room for all of it at once would be many times
/// the document, for values that never come.
fn room<T>(count: usize) -> Vec<T> {
    Vec::with_capacity(count.min(MADE_AHEAD))
}

/// What is left to read.
struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, length: usize) -> Option<&'a [u8]> {
        let (head, rest) = self.0.split_at_checked(length)?;
        self.0 = rest;
        Some(head)
    }

    fn array<const N: usize>(&mut self) -> Option<[u8; N]> {
        self.take(N)?.try_into().ok()
    }

    /// A length or count of `width` bytes.
    fn count(&mut self, width: usize) -> Option<usize> {
        let count = match width {
            1 => u32::from(u8::from_be_bytes(self.array()?)),
            2 => u32::from(u16::from_be_bytes(self.array()?)),
            _ => u32::from_be_bytes(self.array()?),
        };
        usize::try_from(count).ok()
    }

    fn bytes(&mut self, length: usize) -> Option<Vec<u8>> {
        self.take(length).map(<[u8]>::to_vec)
    }

    /// A map's key: a string or a binary.
    fn key(&mut self) -> Option<Vec<u8>> {
        let tag = *self.take(1)?.first()?;
        let length = match tag {
            0xa0..=0xbf => usize::from(tag & 0x1f),
            0xd9 | 0xc4 => self.count(1)?,
            0xda | 0xc5 => self.count(2)?,
            0xdb | 0xc6 => self.count(4)?,
            _ => return None,
        };
        self.bytes(length)
    }

    fn list(&mut self, count: usize, depth: usize, remaining: &mut usize) -> Option<Term> {
        // Every value takes a byte at least, so a count past what is left or
        // past the total item budget is refused before any of it is read.
        if count > self.0.len() || count > *remaining {
            return None;
        }
        let mut items = room(count);
        for _ in 0..count {
            items.push(self.value(depth, remaining)?);
        }
        Some(Term::List(items))
    }

    fn map(&mut self, count: usize, depth: usize, remaining: &mut usize) -> Option<Term> {
        if count > self.0.len() / 2 || count > *remaining {
            return None;
        }
        let mut entries = room(count);
        for _ in 0..count {
            let key = self.key()?;
            entries.push((key, self.value(depth, remaining)?));
        }
        Some(Term::Map(entries))
    }

    fn value(&mut self, depth: usize, remaining: &mut usize) -> Option<Term> {
        *remaining = remaining.checked_sub(1)?;
        let depth = depth.checked_sub(1)?;
        let tag = *self.take(1)?.first()?;
        Some(match tag {
            0x00..=0x7f => Term::Int(i64::from(tag)),
            0xe0..=0xff => Term::Int(i64::from(i8::from_be_bytes([tag]))),
            0xc0 => Term::Nil,
            0xc2 => Term::Bool(false),
            0xc3 => Term::Bool(true),
            0xcc => Term::Int(i64::from(u8::from_be_bytes(self.array()?))),
            0xcd => Term::Int(i64::from(u16::from_be_bytes(self.array()?))),
            0xce => Term::Int(i64::from(u32::from_be_bytes(self.array()?))),
            0xcf => Term::Int(i64::try_from(u64::from_be_bytes(self.array()?)).ok()?),
            0xd0 => Term::Int(i64::from(i8::from_be_bytes(self.array()?))),
            0xd1 => Term::Int(i64::from(i16::from_be_bytes(self.array()?))),
            0xd2 => Term::Int(i64::from(i32::from_be_bytes(self.array()?))),
            0xd3 => Term::Int(i64::from_be_bytes(self.array()?)),
            0xca => Term::Float(f64::from(f32::from_be_bytes(self.array()?))),
            0xcb => Term::Float(f64::from_be_bytes(self.array()?)),
            0xa0..=0xbf => Term::Bin(self.bytes(usize::from(tag & 0x1f))?),
            0xd9 | 0xc4 => {
                let length = self.count(1)?;
                Term::Bin(self.bytes(length)?)
            }
            0xda | 0xc5 => {
                let length = self.count(2)?;
                Term::Bin(self.bytes(length)?)
            }
            0xdb | 0xc6 => {
                let length = self.count(4)?;
                Term::Bin(self.bytes(length)?)
            }
            0x90..=0x9f => self.list(usize::from(tag & 0x0f), depth, remaining)?,
            0xdc => {
                let count = self.count(2)?;
                self.list(count, depth, remaining)?
            }
            0xdd => {
                let count = self.count(4)?;
                self.list(count, depth, remaining)?
            }
            0x80..=0x8f => self.map(usize::from(tag & 0x0f), depth, remaining)?,
            0xde => {
                let count = self.count(2)?;
                self.map(count, depth, remaining)?
            }
            0xdf => {
                let count = self.count(4)?;
                self.map(count, depth, remaining)?
            }
            // 0xc1 is unused; the rest are extension types.
            _ => return None,
        })
    }
}

/// The one value `bytes` hold; `None` when they are not exactly one value
/// of the kinds the envelope uses, nested no deeper than [`MAX_DEPTH`], or
/// holding more than [`MAX_ITEMS`] values in total that take less than
/// [`MIN_VALUE_BYTES`] each.
pub(crate) fn decode(bytes: &[u8]) -> Option<Term> {
    let mut reader = Reader(bytes);
    let mut remaining = MAX_ITEMS.max(bytes.len() / MIN_VALUE_BYTES);
    let value = reader.value(MAX_DEPTH, &mut remaining)?;
    reader.0.is_empty().then_some(value)
}

#[cfg(test)]
mod budget_tests {
    use super::{MAX_ITEMS, decode, list_head, map_head};

    #[test]
    fn item_budget_rejects_flat_and_nested_oversized_documents() {
        // Exact budget: 1 outer list + (MAX_ITEMS - 1) nil elements = MAX_ITEMS.
        let mut at_limit = Vec::with_capacity(MAX_ITEMS.saturating_add(5));
        assert!(list_head(&mut at_limit, MAX_ITEMS.saturating_sub(1)).is_some());
        at_limit.resize(
            at_limit.len().saturating_add(MAX_ITEMS.saturating_sub(1)),
            0xc0,
        );
        assert!(decode(&at_limit).is_some());

        // One over budget: 1 outer list + MAX_ITEMS nil elements.
        let mut over_flat = Vec::with_capacity(MAX_ITEMS.saturating_add(5));
        assert!(list_head(&mut over_flat, MAX_ITEMS).is_some());
        over_flat.resize(over_flat.len().saturating_add(MAX_ITEMS), 0xc0);
        assert_eq!(decode(&over_flat), None);

        // Nested lists exceeding total budget: 100 * 1_000 = 100_000 + 101 > MAX_ITEMS.
        let mut over_nested = Vec::new();
        assert!(list_head(&mut over_nested, 100).is_some());
        for _ in 0..100 {
            assert!(list_head(&mut over_nested, 1_000).is_some());
            over_nested.resize(over_nested.len().saturating_add(1_000), 0xc0);
        }
        assert_eq!(decode(&over_nested), None);

        // Map exceeding total budget: 1 outer map + MAX_ITEMS entries.
        let mut over_map = Vec::with_capacity(MAX_ITEMS.saturating_mul(2).saturating_add(5));
        assert!(map_head(&mut over_map, MAX_ITEMS).is_some());
        for _ in 0..MAX_ITEMS {
            over_map.extend_from_slice(&[0xa0, 0xc0]);
        }
        assert_eq!(decode(&over_map), None);
    }
}
