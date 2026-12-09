//! What the source's shard reads for a fork, carried to the node as a term.

use std::collections::BTreeMap;

use super::super::meta::{self, Attributes};
use super::super::term::{Term, map};

/// The source Flow as it stood at the forked event: its type, the event's
/// state, priority, payload, named values, attributes and the state's
/// metadata, in their stored form, and the source type's policy when the
/// fork type does not run under it yet.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Seed {
    /// The source's type.
    pub flow_type: Vec<u8>,
    /// The event's state.
    pub state: Vec<u8>,
    /// The event's claim priority.
    pub priority: u8,
    /// The event's payload, stored.
    pub payload: Option<Vec<u8>>,
    /// The event's named values, stored; attached references are read.
    pub values: BTreeMap<Vec<u8>, Vec<u8>>,
    /// The event's attributes.
    pub attributes: Attributes,
    /// The metadata of the event's state.
    pub state_meta: BTreeMap<String, Term>,
    /// The source type's policy in its stored form, to copy.
    pub policy: Option<Term>,
}

impl Seed {
    /// The seed as a term.
    #[must_use]
    pub fn term(&self) -> Term {
        let mut fields = vec![
            ("type", Term::Bin(self.flow_type.clone())),
            ("state", Term::Bin(self.state.clone())),
            ("priority", Term::int(u64::from(self.priority))),
            ("payload", Term::optional_bin(self.payload.as_deref())),
            (
                "values",
                Term::Map(
                    self.values
                        .iter()
                        .map(|(name, bytes)| (name.clone(), Term::Bin(bytes.clone())))
                        .collect(),
                ),
            ),
            ("attributes", meta::attributes_term(&self.attributes)),
            (
                "state_meta",
                Term::Map(
                    self.state_meta
                        .iter()
                        .map(|(name, value)| (name.as_bytes().to_vec(), value.clone()))
                        .collect(),
                ),
            ),
        ];
        if let Some(policy) = &self.policy {
            fields.push(("policy", policy.clone()));
        }
        map(fields)
    }

    /// Reads a seed back from [`Seed::term`].
    #[must_use]
    pub fn from_term(term: &Term) -> Option<Self> {
        let bin = |key: &[u8]| match term.get(key) {
            Some(Term::Bin(bytes)) => Some(bytes.clone()),
            _ => None,
        };
        let values = match term.get(b"values")? {
            Term::Map(entries) => entries
                .iter()
                .map(|(name, value)| match value {
                    Term::Bin(bytes) => Some((name.clone(), bytes.clone())),
                    _ => None,
                })
                .collect::<Option<_>>()?,
            _ => return None,
        };
        let priority = match term.get(b"priority")? {
            Term::Int(priority) => u8::try_from(*priority).ok()?,
            _ => return None,
        };
        Some(Self {
            flow_type: bin(b"type")?,
            state: bin(b"state")?,
            priority,
            payload: bin(b"payload"),
            values,
            attributes: meta::attributes(term.get(b"attributes")).ok()?,
            state_meta: meta::state_meta_update(term.get(b"state_meta")).ok()?,
            policy: term.get(b"policy").cloned(),
        })
    }
}
