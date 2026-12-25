//! The named values a read brings: those it asks for, and for each one over
//! its limit the size in place of the bytes.

use super::super::super::term::Term;
use super::super::super::value_codec;
use super::super::{FlowMeta, Include, NamedValue, Values};

/// A Flow's own named values that a read asks for, in name order.
#[derive(Default)]
pub(super) struct Named<'a> {
    /// Names and stored bytes of those it brings.
    pub(super) brought: Vec<(&'a [u8], &'a [u8])>,
    /// Names and sizes of those over its limit.
    pub(super) omitted: Vec<(&'a [u8], u64)>,
}

/// The values `include` asks for, split at its limit.
pub(super) fn named<'a>(meta: &'a FlowMeta, include: &Include) -> Named<'a> {
    let mut split = Named::default();
    let limit = include.value_max_bytes.unwrap_or(u64::MAX);
    match &include.values {
        Values::None => {}
        Values::All => {
            for (name, value) in &meta.values {
                split.push(name, value, limit);
            }
        }
        Values::Names(names) => {
            for (name, value) in names
                .iter()
                .filter_map(|name| meta.values.get_key_value(name))
            {
                split.push(name, value, limit);
            }
            split.brought.sort_unstable();
            split.brought.dedup();
            split.omitted.sort_unstable();
            split.omitted.dedup();
        }
    }
    split
}

/// The `value_omitted` and `value_sizes` maps of the values left out.
#[must_use]
pub fn omitted_values(omitted: Vec<(Vec<u8>, u64)>) -> [(&'static str, Term); 2] {
    let flags = omitted
        .iter()
        .map(|(name, _)| (name.clone(), Term::Bool(true)))
        .collect();
    let sizes = omitted
        .into_iter()
        .map(|(name, size)| (name, Term::int(size)))
        .collect();
    [
        ("value_omitted", Term::Map(flags)),
        ("value_sizes", Term::Map(sizes)),
    ]
}

impl<'a> Named<'a> {
    fn push(&mut self, name: &'a [u8], value: &'a NamedValue, limit: u64) {
        let size = u64::try_from(value.bytes.len()).unwrap_or(u64::MAX);
        if size > limit {
            self.omitted.push((name, size));
        } else {
            self.brought.push((name, &value.bytes));
        }
    }

    /// The reply entries of these values; none for a Flow without any.
    pub(super) fn terms(&self) -> Vec<(&'static str, Term)> {
        let mut entries = Vec::new();
        if !self.brought.is_empty() {
            let values = self
                .brought
                .iter()
                .map(|(name, bytes)| (name.to_vec(), value_codec::load(bytes)))
                .collect();
            entries.push(("values", Term::Map(values)));
        }
        if !self.omitted.is_empty() {
            let omitted = self.omitted.iter();
            entries.extend(omitted_values(
                omitted.map(|(name, size)| (name.to_vec(), *size)).collect(),
            ));
        }
        entries
    }
}
