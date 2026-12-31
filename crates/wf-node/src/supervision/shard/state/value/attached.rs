//! References a Flow attaches by name but does not own (audit gap G9).

use std::collections::BTreeMap;

use wf_application::commands::flow::record::{
    FlowMeta, Include, RETAINED_NAMED, Values, omitted_values,
};
use wf_application::commands::flow::term::Term;
use wf_application::commands::flow::value_codec;
use wf_application::commands::queue::{Partition, ServiceError};

use super::super::ShardState;
use super::read::ReadOutcome;

/// The attached references a read asks for by name (audit gap G9).
pub(in crate::supervision::shard::state) fn requested_refs(
    meta: Option<&FlowMeta>,
    values: &Values,
) -> Vec<(Vec<u8>, Vec<u8>)> {
    let Some(meta) = meta else {
        return Vec::new();
    };
    meta.value_refs
        .iter()
        .filter(|(name, _)| match values {
            Values::None => false,
            Values::All => true,
            Values::Names(names) => names.contains(name),
        })
        .map(|(name, reference)| (name.clone(), reference.clone()))
        .collect()
}

/// Attaches references by name (audit gap G9); one replaces the Flow's own
/// value of that name, which stays readable by version.
///
/// # Errors
/// `CROSSSLOT` for a reference outside the Flow's slot (audit gap G11).
pub(in crate::supervision::shard::state) fn attach(
    meta: &mut FlowMeta,
    refs: &BTreeMap<Vec<u8>, Vec<u8>>,
    partition: &Partition,
) -> Result<(), ServiceError> {
    for reference in refs.values() {
        super::held::check_slot(partition, reference)?;
    }
    for (name, reference) in refs {
        if let Some(value) = meta.values.remove(name) {
            meta.retain((RETAINED_NAMED, name, value.version), &value.bytes);
        }
        meta.value_refs.insert(name.clone(), reference.clone());
    }
    Ok(())
}

/// A read's `values` with the attached references it asked for that `read`
/// gives (audit gap G9), or the sizes of those over its limit; others are left
/// out, as Elixir leaves out references it cannot read.
pub(in crate::supervision::shard::state) fn attached_with(
    term: Term,
    attached: Vec<(Vec<u8>, Vec<u8>)>,
    include: &Include,
    mut read: impl FnMut(&[u8], u64) -> ReadOutcome,
) -> Term {
    let Term::Map(mut fields) = term else {
        return term;
    };
    let limit = include.value_max_bytes.unwrap_or(u64::MAX);
    let (mut brought, mut omitted) = (Vec::new(), Vec::new());
    for (name, reference) in attached {
        match read(&reference, limit) {
            ReadOutcome::Bytes(bytes) => brought.push((name, value_codec::load(&bytes))),
            ReadOutcome::Omitted(size) => omitted.push((name, size)),
            ReadOutcome::Missing | ReadOutcome::Unread => {}
        }
    }
    add_to(&mut fields, "values", Term::Map(brought));
    for (field, entries) in omitted_values(omitted) {
        add_to(&mut fields, field, entries);
    }
    Term::Map(fields)
}

impl ShardState {
    /// [`attached_with`] what this shard has of the references.
    pub(in crate::supervision::shard::state) fn with_attached(
        &mut self,
        term: Term,
        now: u64,
        attached: Vec<(Vec<u8>, Vec<u8>)>,
        include: &Include,
    ) -> Term {
        attached_with(term, attached, include, |reference, limit| {
            self.read_one(now, reference, limit)
        })
    }
}

/// Adds the entries of `more` to the map under `field`, if there are any.
fn add_to(fields: &mut Vec<(Vec<u8>, Term)>, field: &str, more: Term) {
    let Term::Map(more) = more else {
        return;
    };
    if more.is_empty() {
        return;
    }
    match fields.iter_mut().find(|(key, _)| key == field.as_bytes()) {
        Some((_, Term::Map(entries))) => entries.extend(more),
        _ => fields.push((field.as_bytes().to_vec(), Term::Map(more))),
    }
}
