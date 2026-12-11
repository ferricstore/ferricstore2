//! `FLOW.STATS`, scalar encoding, and `FLOW.QUERY` candidate narrowing backed
//! by [`super::AttrIndex`].

use wf_application::commands::flow::info::{Kind, Read, Scope, StateFilter, Tally};
use wf_application::commands::flow::query::Query;
use wf_application::commands::flow::query::field::Field;
use wf_application::commands::flow::query::fql::{Literal, Predicate, Value};
use wf_application::commands::flow::term::Term;

use super::super::ShardState;
use super::super::catalog::Members;
use super::super::cold::names::is_terminal_id;
use super::super::records::Placed;

const TAG_BIN: u8 = 1;
const TAG_INT: u8 = 2;
const TAG_BOOL: u8 = 3;
const TAG_FLOAT: u8 = 4;

/// A bound equality or `IN` predicate on `Field::Attribute(name)` encoded into
/// deduplicated canonical posting value bytes.
pub(super) struct AttrFilter<'a> {
    pub(super) name: &'a str,
    pub(super) values: Vec<Vec<u8>>,
}

fn encode_bin(bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(bytes.len().saturating_add(1));
    out.push(TAG_BIN);
    out.extend_from_slice(bytes);
    out
}

fn encode_int(n: i64) -> Vec<u8> {
    let mut out = Vec::with_capacity(9);
    out.push(TAG_INT);
    out.extend_from_slice(&n.to_be_bytes());
    out
}

fn encode_float(val: f64) -> Option<Vec<u8>> {
    if val.is_nan() {
        return None;
    }
    let normalized = if val == 0.0 { 0.0_f64 } else { val };
    let mut out = Vec::with_capacity(9);
    out.push(TAG_FLOAT);
    out.extend_from_slice(&normalized.to_bits().to_be_bytes());
    Some(out)
}

pub(super) fn encode_term_scalar(term: &Term) -> Option<Vec<u8>> {
    match term {
        Term::Bin(bytes) => Some(encode_bin(bytes)),
        Term::Int(n) => Some(encode_int(*n)),
        Term::Bool(flag) => Some(vec![TAG_BOOL, u8::from(*flag)]),
        Term::Float(val) => encode_float(*val),
        Term::Nil | Term::List(_) | Term::Map(_) => None,
    }
}

pub(super) fn encode_literal_scalar(lit: &Literal) -> Option<Vec<u8>> {
    match lit {
        Literal::Keyword(bytes) => Some(encode_bin(bytes)),
        Literal::Integer(n) => Some(encode_int(*n)),
        Literal::Boolean(flag) => Some(vec![TAG_BOOL, u8::from(*flag)]),
        Literal::Float(val) => encode_float(*val),
    }
}

pub(super) fn is_catalog_predicate(predicate: &Predicate) -> bool {
    match predicate {
        Predicate::Eq(
            Field::PartitionKey | Field::Type | Field::State,
            Value::Literal(Literal::Keyword(_)),
        ) => true,
        Predicate::In(Field::Type | Field::State, values) => values
            .iter()
            .all(|value| matches!(value, Value::Literal(Literal::Keyword(_)))),
        _ => false,
    }
}

/// Extracts an `Eq` or `In` attribute filter with deduplicated canonical scalar
/// values. Returns `None` for non-attribute predicates or non-literal values.
pub(super) fn extract_attr_filter(predicate: &Predicate) -> Option<AttrFilter<'_>> {
    match predicate {
        Predicate::Eq(Field::Attribute(name), Value::Literal(lit)) => {
            let values = encode_literal_scalar(lit).into_iter().collect();
            Some(AttrFilter {
                name: name.as_str(),
                values,
            })
        }
        Predicate::In(Field::Attribute(name), raw_values) => {
            let mut values: Vec<Vec<u8>> = Vec::with_capacity(raw_values.len());
            for raw in raw_values {
                let Value::Literal(lit) = raw else {
                    return None;
                };
                if let Some(encoded) = encode_literal_scalar(lit)
                    && !values.contains(&encoded)
                {
                    values.push(encoded);
                }
            }
            Some(AttrFilter {
                name: name.as_str(),
                values,
            })
        }
        _ => None,
    }
}

impl ShardState {
    fn count_non_expired(&self, state_id: u32, members: &Members, now: u64) -> u64 {
        if !is_terminal_id(state_id) {
            return u64::try_from(members.len()).unwrap_or(u64::MAX);
        }
        let any_expired = self
            .expiries
            .first_key_value()
            .is_some_and(|((until, _), _)| *until <= now);
        if !any_expired {
            return u64::try_from(members.len()).unwrap_or(u64::MAX);
        }
        let mut count = 0_u64;
        for (_, key) in members.iter() {
            let expired = match self.records.get(key) {
                Some(Placed::Hot(entry) | Placed::Warm(entry, _)) => self
                    .removal_slot(entry)
                    .is_some_and(|(until, _)| until <= now),
                Some(Placed::Cold(stub)) => stub.removal <= now,
                None => true,
            };
            if !expired {
                count = count.saturating_add(1);
            }
        }
        count
    }

    fn sum_partition_any_state(
        &self,
        (type_id, part_id, attr_id): (u32, u32, u32),
        val_wire: &[u8],
        now: u64,
    ) -> u64 {
        let mut total = 0_u64;
        for &(state_id, pid) in self.attr_index.value_buckets(type_id, attr_id, val_wire) {
            if pid != part_id {
                continue;
            }
            if let Some(members) = self
                .attr_index
                .get((type_id, state_id, part_id, attr_id), val_wire)
            {
                total = total.saturating_add(self.count_non_expired(state_id, members, now));
            }
        }
        total
    }

    fn sum_auto_stats(
        &self,
        read: &Read,
        (type_id, attr_id, wanted): (u32, u32, Option<u32>),
        val_wire: &[u8],
        now: u64,
    ) -> u64 {
        let mut total = 0_u64;
        for &(state_id, part_id) in self.attr_index.value_buckets(type_id, attr_id, val_wire) {
            if wanted.is_some_and(|w| w != state_id) {
                continue;
            }
            let Some(partition) = self.partitions.get(part_id) else {
                continue;
            };
            if !read.covers(partition) {
                continue;
            }
            if let Some(members) = self
                .attr_index
                .get((type_id, state_id, part_id, attr_id), val_wire)
            {
                total = total.saturating_add(self.count_non_expired(state_id, members, now));
            }
        }
        total
    }

    /// Fast `O(states)` `FLOW.STATS` for a single scalar attribute filter when
    /// [`AttrIndex`] is authoritative for the requested state filter.
    pub(in super::super) fn tally_indexed_stats(
        &self,
        read: &Read,
        type_id: u32,
        now: u64,
    ) -> Option<Tally> {
        let Kind::Stats { state, filters } = &read.kind else {
            return None;
        };
        if filters.len() != 1 {
            return None;
        }
        let (name, expected) = filters.iter().next()?;
        if matches!(expected, Term::List(_)) {
            return None;
        }
        let val_wire = encode_term_scalar(expected)?;
        let wanted_state_id = match state {
            StateFilter::Any => {
                if self.attr_index.is_type_restored_cold(type_id) {
                    return None;
                }
                None
            }
            StateFilter::Only(state_bytes) => {
                if !self.attr_index.is_complete(type_id, name) {
                    return None;
                }
                match self.names.lookup(state_bytes) {
                    Some(id) => Some(id),
                    None => return Some(Tally::Candidates(vec![(0, 0)])),
                }
            }
        };
        let Some(attr_id) = self.attr_index.attr_id(name) else {
            return Some(Tally::Candidates(vec![(0, 0)]));
        };
        let total = match (&read.scope, wanted_state_id) {
            (Scope::Partition(partition), Some(state_id)) => self
                .partitions
                .lookup(partition)
                .and_then(|part_id| {
                    self.attr_index
                        .get((type_id, state_id, part_id, attr_id), &val_wire)
                })
                .map_or(0, |members| self.count_non_expired(state_id, members, now)),
            (Scope::Partition(partition), None) => {
                self.partitions.lookup(partition).map_or(0, |p| {
                    self.sum_partition_any_state((type_id, p, attr_id), &val_wire, now)
                })
            }
            (Scope::Auto, wanted) => {
                self.sum_auto_stats(read, (type_id, attr_id, wanted), &val_wire, now)
            }
        };
        Some(Tally::Candidates(vec![(total, total)]))
    }

    pub(super) fn candidate_type_ids(&self, query: &Query, target_part: u32) -> Vec<u32> {
        if let Some(wanted_types) = query.only(&Field::Type) {
            return wanted_types
                .into_iter()
                .filter_map(|flow_type| self.names.lookup(flow_type))
                .collect();
        }
        let mut type_ids: Vec<u32> = Vec::new();
        for &(type_id, _) in self.catalog.part_buckets(target_part) {
            if !type_ids.contains(&type_id) {
                type_ids.push(type_id);
            }
        }
        type_ids
    }

    pub(super) fn push_type_sets<'a>(
        &'a self,
        (type_id, target_part, attr_id): (u32, u32, u32),
        state_ids: Option<&[u32]>,
        val_wire: &[u8],
        out: &mut Vec<&'a Members>,
    ) {
        if let Some(ids) = state_ids {
            out.extend(ids.iter().filter_map(|&state_id| {
                self.attr_index
                    .get((type_id, state_id, target_part, attr_id), val_wire)
                    .filter(|m| !m.is_empty())
            }));
            return;
        }
        for &(state_id, part_id) in self.attr_index.value_buckets(type_id, attr_id, val_wire) {
            if part_id != target_part {
                continue;
            }
            if let Some(members) = self
                .attr_index
                .get((type_id, state_id, target_part, attr_id), val_wire)
                .filter(|m| !m.is_empty())
            {
                out.push(members);
            }
        }
    }

    pub(super) fn indexed_sets_for(
        &self,
        query: &Query,
        target_part: u32,
        attr_name: &str,
        val_wire: &[u8],
    ) -> Option<Vec<&Members>> {
        if self.attr_index.is_disabled() {
            return None;
        }
        let type_ids = self.candidate_type_ids(query, target_part);
        if type_ids.is_empty() {
            return Some(Vec::new());
        }
        if !type_ids
            .iter()
            .all(|&type_id| self.attr_index.is_complete(type_id, attr_name))
        {
            return None;
        }
        let Some(attr_id) = self.attr_index.attr_id(attr_name) else {
            return Some(Vec::new());
        };
        let state_ids: Option<Vec<u32>> = query.only(&Field::State).map(|states| {
            states
                .into_iter()
                .filter_map(|state| self.names.lookup(state))
                .collect()
        });
        let mut sets: Vec<&Members> = Vec::new();
        for type_id in type_ids {
            self.push_type_sets(
                (type_id, target_part, attr_id),
                state_ids.as_deref(),
                val_wire,
                &mut sets,
            );
        }
        Some(sets)
    }

    fn is_empty_attr_complete(&self, query: &Query, target_part: u32, name: &str) -> bool {
        self.candidate_type_ids(query, target_part)
            .iter()
            .all(|&tid| self.attr_index.is_complete(tid, name))
    }

    /// Narrows `query_sets` to the smallest complete policy-indexed attribute
    /// posting list(s) matching an `Eq` or single-value `In` attribute filter.
    pub(in super::super) fn attr_query_sets(
        &self,
        query: &Query,
        target_part: u32,
    ) -> Option<Vec<&Members>> {
        if self.attr_index.is_disabled() {
            return None;
        }
        let mut best: Option<(usize, Vec<&Members>)> = None;
        for predicate in &query.predicates {
            let Some(filter) = extract_attr_filter(predicate) else {
                continue;
            };
            if filter.values.is_empty()
                && self.is_empty_attr_complete(query, target_part, filter.name)
            {
                return Some(Vec::new());
            }
            let [val_wire] = filter.values.as_slice() else {
                continue;
            };
            let Some(sets) = self.indexed_sets_for(query, target_part, filter.name, val_wire)
            else {
                continue;
            };
            let total: usize = sets
                .iter()
                .fold(0_usize, |acc, m| acc.saturating_add(m.len()));
            if total == 0 {
                return Some(Vec::new());
            }
            if best.as_ref().is_none_or(|(prior, _)| total < *prior) {
                best = Some((total, sets));
            }
        }
        best.map(|(_, sets)| sets)
    }
}
