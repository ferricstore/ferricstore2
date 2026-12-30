//! The stored values a command attaches to a Flow by their references
//! (audit gaps G9, G16), which the Flow's readers then read with it.

use std::collections::BTreeMap;

use super::FlowError;
use super::create::CreateFlow;
use super::mutate::Mutation;
use super::opts::Opts;
use super::signal::Signal;
use super::term::Term;

const MAX_REF_BYTES: usize = 256;

/// The `payload_ref` option: a stored value as the payload (audit gap
/// G16).
///
/// # Errors
/// Anything but a non-empty reference of at most 256 bytes.
pub fn payload_ref(opts: &Opts<'_>) -> Result<Option<Vec<u8>>, FlowError> {
    match opts.get("payload_ref") {
        None | Some(Term::Nil) => Ok(None),
        Some(Term::Bin(bytes)) if !bytes.is_empty() && bytes.len() <= MAX_REF_BYTES => {
            Ok(Some(bytes.clone()))
        }
        Some(_) => Err(FlowError::rejected(format!(
            "ERR flow payload_ref must be a reference of 1 to {MAX_REF_BYTES} bytes"
        ))),
    }
}

/// The `value_refs` option: names to references this Flow attaches but
/// does not own (audit gap G9).
///
/// # Errors
/// A name that is empty, or a reference that is not a non-empty binary up
/// to 256 bytes.
pub fn value_refs(opts: &Opts<'_>) -> Result<BTreeMap<Vec<u8>, Vec<u8>>, FlowError> {
    match opts.get("value_refs") {
        None | Some(Term::Nil) => Ok(BTreeMap::new()),
        Some(Term::Map(entries)) => entries
            .iter()
            .map(|(name, reference)| match reference {
                Term::Bin(bytes)
                    if !name.is_empty() && !bytes.is_empty() && bytes.len() <= MAX_REF_BYTES =>
                {
                    Ok((name.clone(), bytes.clone()))
                }
                _ => Err(FlowError::rejected(
                    "ERR flow value_refs must map names to references".to_owned(),
                )),
            })
            .collect(),
        Some(_) => Err(FlowError::rejected(
            "ERR flow value_refs must be a map".to_owned(),
        )),
    }
}

type Named = BTreeMap<Vec<u8>, Vec<u8>>;

fn all<'a>(payload: Option<&'a Vec<u8>>, named: &'a Named) -> impl Iterator<Item = &'a Vec<u8>> {
    payload.into_iter().chain(named.values())
}

impl CreateFlow {
    /// The references the new Flow attaches.
    pub fn attached(&self) -> impl Iterator<Item = &Vec<u8>> {
        all(self.payload_ref.as_ref(), &self.value_refs)
    }
}

impl Mutation {
    /// The references the change attaches.
    pub fn attached(&self) -> impl Iterator<Item = &Vec<u8>> {
        all(self.payload_ref.as_ref(), &self.value_refs)
    }
}

impl Signal {
    /// The references the signal attaches.
    pub fn attached(&self) -> impl Iterator<Item = &Vec<u8>> {
        all(None, &self.value_refs)
    }
}
