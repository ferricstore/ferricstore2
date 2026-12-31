//! The references in the lists of values that events carry, read where they
//! stand. A history may have many thousand of them, each almost the one after
//! it, so of the next one only what is another is read.

use std::borrow::Cow;
use std::ops::Range;

use super::super::term::Term;

/// Where the values of a list stand: the `value_refs` of a history event.
///
/// ```
/// use wf_application::commands::flow::json::Listed;
/// let new = br#"{"a":{"ref":"v:1","version":1},"b":{"ref":"v:5","version":5}}"#;
/// let mut seen = Vec::new();
/// let mut listed = Listed::read(new, |of| seen.push(of.to_vec())).unwrap();
/// assert_eq!(seen, [b"v:1", b"v:5"]);
/// // The list before it had another `b`: 16 bytes of the new one were others.
/// let old = br#"{"a":{"ref":"v:1","version":1},"b":{"ref":"v:4","version":4}}"#;
/// seen.clear();
/// listed.reread(old, 43..59, 16, |of| seen.push(of.to_vec())).unwrap();
/// assert_eq!(seen, [b"v:4"]);
/// ```
#[derive(Debug)]
pub struct Listed {
    /// Where each value's name begins, in order.
    names: Vec<usize>,
    /// How long the list is.
    length: usize,
    /// Those of the values read last, kept to need no new room for the next.
    read: Vec<usize>,
}

/// A value in a list: the text of its reference, if it has one, in its quotes,
/// and where the value ends.
struct Entry<'a> {
    reference: Option<&'a [u8]>,
    end: usize,
}

impl Listed {
    /// Reads `list` and gives `visit` the reference of each value: that of a
    /// named value of the Flow, or one it attached. `None` when it is no such
    /// list: not all of it was read.
    pub fn read(list: &[u8], mut visit: impl FnMut(&[u8])) -> Option<Self> {
        let mut listed = Self {
            names: Vec::new(),
            length: list.len(),
            read: Vec::new(),
        };
        let mut at = first(list)?;
        while at < list.len() {
            listed.names.push(at);
            at = pass(list, at, &mut visit)?;
        }
        Some(listed)
    }

    /// Reads `list`, which is the last one with other bytes at `changed`, in
    /// place of `had` bytes there. Gives `visit` the references of the values
    /// these are in, and may give some around them. `None` as [`Self::read`].
    pub fn reread(
        &mut self,
        list: &[u8],
        changed: Range<usize>,
        had: usize,
        mut visit: impl FnMut(&[u8]),
    ) -> Option<()> {
        let before = |at: usize| {
            at.checked_sub(changed.end)?
                .checked_add(changed.start)?
                .checked_add(had)
        };
        let whole = before(list.len()) == Some(self.length);
        // Up to the change the lists are the same, so what begins before it
        // begins there in both.
        let begun = self.names.partition_point(|name| *name < changed.start);
        let from = begun.saturating_sub(1);
        let mut at = if begun == 0 {
            first(list)?
        } else {
            self.names.get(from).copied()?
        };
        self.read.clear();
        let mut to = self.names.len();
        while at < list.len() {
            // Behind the change they are the same again, from a value both have.
            if whole
                && let Some(there) = before(at)
                && let Ok(found) = self.names.binary_search(&there)
            {
                to = found;
                break;
            }
            self.read.push(at);
            at = pass(list, at, &mut visit)?;
        }
        if list.len() != self.length {
            for name in self.names.get_mut(to..)? {
                let past = name.checked_sub(changed.start.checked_add(had)?)?;
                *name = past.checked_add(changed.end)?;
            }
        }
        if self.names.get(from..to)? != self.read {
            self.names.splice(from..to, self.read.drain(..));
        }
        self.length = list.len();
        Some(())
    }
}

/// Where the first value of a list begins: at the list's end when it has none.
fn first(list: &[u8]) -> Option<usize> {
    match list {
        [] | b"{}" => Some(list.len()),
        [b'{', b'"', ..] => Some(1),
        _ => None,
    }
}

/// Reads the value whose name begins at `name`; where the next one does, as
/// [`first`] says it.
fn pass(list: &[u8], name: usize, visit: &mut impl FnMut(&[u8])) -> Option<usize> {
    let Entry { reference, end } = entry(list, name)?;
    if let Some(reference) = reference {
        visit(&plain(reference)?);
    }
    match list.get(end..)? {
        b"}" => Some(list.len()),
        [b',', b'"', ..] => end.checked_add(1),
        _ => None,
    }
}

/// The value whose name begins at `name`.
fn entry(list: &[u8], name: usize) -> Option<Entry<'_>> {
    let mut at = name.checked_add(text(list.get(name..)?)?.len())?;
    let mut reference = None;
    // Each field follows this: the first a brace, the others a comma.
    let mut opens: &[u8] = b":{";
    loop {
        at = at.checked_add(opens.len())?;
        let field = list
            .get(at.checked_sub(opens.len())?..)?
            .strip_prefix(opens)?;
        let key = text(field)?;
        let value = field.get(key.len()..)?.strip_prefix(b":")?;
        at = at.checked_add(key.len())?.checked_add(1)?;
        let length = if value.first() == Some(&b'"') {
            let said = text(value)?;
            if key == b"\"ref\"" {
                reference = Some(said);
            }
            said.len()
        } else {
            // A number, or null.
            value.iter().position(|byte| matches!(byte, b',' | b'}'))?
        };
        at = at.checked_add(length)?;
        if list.get(at) == Some(&b'}') {
            let end = at.checked_add(1)?;
            return Some(Entry { reference, end });
        }
        opens = b",";
    }
}

/// The text `rest` begins with, in its quotes.
fn text(rest: &[u8]) -> Option<&[u8]> {
    let mut at = usize::from(rest.first() == Some(&b'"'));
    if at == 0 {
        return None;
    }
    loop {
        let ahead = rest.get(at..)?;
        let next = ahead.iter().position(|byte| matches!(byte, b'"' | b'\\'))?;
        at = at.checked_add(next)?.checked_add(1)?;
        if ahead.get(next) == Some(&b'"') {
            return rest.get(..at);
        }
        // The character after a backslash ends no text.
        at = at.checked_add(1)?;
    }
}

/// What a text in its quotes says.
fn plain(text: &[u8]) -> Option<Cow<'_, [u8]>> {
    if !text.contains(&b'\\') {
        let inner = text.strip_prefix(b"\"")?.strip_suffix(b"\"")?;
        return Some(Cow::Borrowed(inner));
    }
    match super::decode(text)? {
        Term::Bin(text) => Some(Cow::Owned(text)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::Listed;
    use crate::commands::flow::pages::Pages;
    use crate::commands::flow::record::NamedValue;
    use crate::commands::flow::{json, keys};
    use crate::commands::queue::Partition;

    /// Names that have in them what a list is made of.
    const NAMES: [&[u8]; 9] = [
        b"ref",
        b"a\"ref\":\"b",
        b"back\\",
        b"\\\"",
        b"{\"ref\":\"x\"}",
        b"},",
        b"",
        b"\xff\x00",
        "\u{fc}".as_bytes(),
    ];
    /// References that are not the Flow's own.
    const OTHERS: [&[u8]; 5] = [b"f:{t}:v:s:1", b"\"},", b"},", b"tail\\", b"\"ref\":\""];

    fn partition() -> Partition {
        Partition::parse(b"p")
    }

    fn all(list: &[u8]) -> Option<Vec<Vec<u8>>> {
        let mut seen = Vec::new();
        Listed::read(list, |reference| seen.push(reference.to_vec()))?;
        Some(seen)
    }

    /// What a Flow carries: named values by their versions, and references.
    #[derive(Clone, Default)]
    struct Carried {
        values: Pages<Vec<u8>, NamedValue>,
        refs: Pages<Vec<u8>, Vec<u8>>,
    }

    impl Carried {
        fn list(&self) -> Vec<u8> {
            if self.values.is_empty() && self.refs.is_empty() {
                return Vec::new();
            }
            json::encode_value_refs(&self.values, &self.refs, &partition(), b"flow")
        }

        fn references(&self) -> Vec<Vec<u8>> {
            let own = self.values.iter().map(|(name, value)| {
                keys::named_value_ref(&partition(), b"flow", name, value.version)
            });
            own.chain(self.refs.values().cloned()).collect()
        }
    }

    #[test]
    fn every_reference_of_a_list_is_given_whatever_its_names_are() {
        let mut carried = Carried::default();
        for name in NAMES {
            let value = NamedValue::new(7, b"v".to_vec());
            carried.values.insert(name.to_vec(), value);
        }
        for (n, reference) in OTHERS.into_iter().enumerate() {
            let name = format!("z{n}").into_bytes();
            carried.refs.insert(name, reference.to_vec());
        }
        let list = carried.list();
        assert_eq!(all(&list), Some(carried.references()));
        // Cut anywhere, it says it is no list.
        for length in 1..list.len() {
            assert_eq!(all(&list[..length]), None, "{length} bytes");
        }
    }

    #[test]
    fn a_list_with_nothing_gives_nothing_and_a_broken_one_says_so() {
        for nothing in ["", "{}"] {
            assert_eq!(all(nothing.as_bytes()), Some(Vec::new()));
        }
        for broken in [
            "x",
            "{\"a\":1}",
            "{\"a\":{}}",
            "{\"a\":{\"ref\":\"b\"}",
            "{\"a\":{\"ref\":\"\\x\"}}",
            "{\"a\":{\"ref\":\"b\"}}}",
            "{\"a\":{\"ref\":\"b\"},}",
        ] {
            assert_eq!(all(broken.as_bytes()), None, "{broken}");
        }
    }

    /// The bytes of `new` that are not those of `old`, as an event has it: what
    /// they have in common at the start, then at the end.
    fn change(old: &[u8], new: &[u8]) -> (std::ops::Range<usize>, usize) {
        let same = |pairs: &mut dyn Iterator<Item = (&u8, &u8)>| {
            pairs.take_while(|(one, two)| one == two).count()
        };
        let start = same(&mut old.iter().zip(new));
        let end = same(&mut old[start..].iter().rev().zip(new[start..].iter().rev()));
        (start..new.len() - end, old.len() - end - start)
    }

    /// Numbers that follow no pattern.
    struct Dice(u64);

    impl Dice {
        fn roll(&mut self, sides: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            usize::try_from(self.0 % 1_000).unwrap_or(0) % sides
        }
    }

    impl Carried {
        /// Sets one value or takes one away.
        fn vary(&mut self, dice: &mut Dice) {
            let name = NAMES[dice.roll(NAMES.len())].to_vec();
            let one = dice.roll(5);
            if one != 1 {
                self.values.remove(&name);
            }
            if one != 0 {
                self.refs.remove(&name);
            }
            if one == 2 {
                let other = OTHERS[dice.roll(OTHERS.len())].to_vec();
                self.refs.insert(name, other);
            } else if one > 2 {
                let version = u64::try_from(dice.roll(200)).unwrap_or(0);
                let value = NamedValue::new(version, vec![0; dice.roll(3)]);
                self.values.insert(name, value);
            }
        }
    }

    #[test]
    fn a_list_read_by_what_changed_gives_what_it_has_and_the_last_had_not() {
        let mut dice = Dice(7);
        let mut carried = Carried::default();
        let mut old = Vec::new();
        let mut listed = Listed::read(&old, |_| {});
        for step in 0..20_000 {
            let had = carried.references();
            for _ in 0..=dice.roll(3) {
                carried.vary(&mut dice);
            }
            let new = carried.list();
            let (changed, before) = change(&old, &new);
            let mut seen = Vec::new();
            let read = listed.as_mut().and_then(|listed| {
                listed.reread(&new, changed, before, |of| seen.push(of.to_vec()))
            });
            assert_eq!(read, Some(()), "step {step}");
            let has = carried.references();
            for reference in &has {
                let known = had.contains(reference) || seen.contains(reference);
                assert!(known, "step {step}: {reference:?} was not given");
            }
            assert!(seen.iter().all(|given| has.contains(given)), "step {step}");
            // What it knows of the list is what reading all of it gives.
            let whole = Listed::read(&new, |_| {});
            let names = |listed: &Option<Listed>| listed.as_ref().map(|all| all.names.clone());
            assert_eq!(names(&listed), names(&whole), "step {step}");
            old = new;
        }
    }
}
