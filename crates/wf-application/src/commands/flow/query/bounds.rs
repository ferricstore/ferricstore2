//! Catalog and `updated_at_ms` range analysis for a bound [`Query`].

use super::Query;
use super::field::Field;
use super::fql::{Literal, Predicate, Value};

fn keyword_values<'a>(predicate: &'a Predicate, field: &Field) -> Option<Vec<&'a [u8]>> {
    match predicate {
        Predicate::Eq(found, Value::Literal(Literal::Keyword(text))) if found == field => {
            Some(vec![text.as_slice()])
        }
        Predicate::In(found, values) if found == field => Some(
            values
                .iter()
                .filter_map(|value| match value {
                    Value::Literal(Literal::Keyword(text)) => Some(text.as_slice()),
                    _ => None,
                })
                .collect(),
        ),
        _ => None,
    }
}

fn is_catalog_predicate(predicate: &Predicate) -> bool {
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

fn non_neg_u64(value: i64) -> Option<u64> {
    u64::try_from(value).ok()
}

fn clamped_low(lower: i64) -> Option<u64> {
    u64::try_from(lower.max(0)).ok()
}

fn tighten_in(values: &[Value], lo: &mut u64, hi: &mut u64) -> bool {
    let mut min = u64::MAX;
    let mut max = 0_u64;
    let mut any = false;
    for value in values {
        if let Value::Literal(Literal::Integer(raw)) = value
            && let Some(ts) = non_neg_u64(*raw)
        {
            min = min.min(ts);
            max = max.max(ts);
            any = true;
        }
    }
    if !any {
        return false;
    }
    *lo = (*lo).max(min);
    *hi = (*hi).min(max);
    *lo <= *hi
}

fn tighten_updated_at(predicate: &Predicate, lo: &mut u64, hi: &mut u64) -> bool {
    match predicate {
        Predicate::Eq(_, Value::Literal(Literal::Integer(value))) => {
            let Some(ts) = non_neg_u64(*value) else {
                return false;
            };
            *lo = (*lo).max(ts);
            *hi = (*hi).min(ts);
        }
        Predicate::Range(
            _,
            Value::Literal(Literal::Integer(lower)),
            Value::Literal(Literal::Integer(upper)),
        ) => {
            if *lower > *upper || *upper < 0 {
                return false;
            }
            let (Some(low), Some(high)) = (clamped_low(*lower), non_neg_u64(*upper)) else {
                return false;
            };
            *lo = (*lo).max(low);
            *hi = (*hi).min(high);
        }
        Predicate::TimeWindow(
            _,
            Value::Literal(Literal::Integer(lower)),
            Value::Literal(Literal::Integer(upper)),
        ) => {
            if *lower >= *upper || *upper <= 0 {
                return false;
            }
            let (Some(low), Some(high)) =
                (clamped_low(*lower), non_neg_u64(upper.saturating_sub(1)))
            else {
                return false;
            };
            *lo = (*lo).max(low);
            *hi = (*hi).min(high);
        }
        Predicate::In(_, values) => return tighten_in(values, lo, hi),
        _ => return false,
    }
    *lo <= *hi
}

fn dedup_slices(values: Vec<&[u8]>) -> Vec<&[u8]> {
    let mut deduped = Vec::with_capacity(values.len());
    for value in values {
        if !deduped.contains(&value) {
            deduped.push(value);
        }
    }
    deduped
}

impl Query {
    /// The values `field` must take, intersected across every equality or `IN`
    /// predicate on `field`; `None` when unconstrained.
    #[must_use]
    pub fn only(&self, field: &Field) -> Option<Vec<&[u8]>> {
        let mut allowed: Option<Vec<&[u8]>> = None;
        for predicate in &self.predicates {
            let Some(values) = keyword_values(predicate, field) else {
                continue;
            };
            match &mut allowed {
                None => allowed = Some(dedup_slices(values)),
                Some(current) => current.retain(|value| values.contains(value)),
            }
        }
        allowed
    }

    /// Whether every predicate is enforced purely by catalog bucket selection
    /// (`partition_key`, `type`, `state`).
    #[must_use]
    pub fn is_catalog_only(&self) -> bool {
        self.predicates.iter().all(is_catalog_predicate)
            && self
                .only(&Field::PartitionKey)
                .is_some_and(|keys| keys.len() == 1)
    }

    /// Whether every predicate is enforced by catalog buckets plus
    /// `updated_at_ms` timestamp checks (so `COUNT` needs no record lookups).
    #[must_use]
    pub fn is_catalog_and_updated_at_only(&self) -> bool {
        self.predicates
            .iter()
            .all(|p| is_catalog_predicate(p) || p.field() == &Field::UpdatedAtMs)
            && self
                .only(&Field::PartitionKey)
                .is_some_and(|keys| keys.len() == 1)
    }

    /// Tight inclusive `[lo, hi]` bounds on `updated_at_ms` from all
    /// `updated_at_ms` predicates, or `None` when contradictory/empty.
    #[must_use]
    pub fn updated_at_range(&self) -> Option<(u64, u64)> {
        let mut lo = 0_u64;
        let mut hi = u64::MAX;
        for predicate in &self.predicates {
            if predicate.field() == &Field::UpdatedAtMs
                && !tighten_updated_at(predicate, &mut lo, &mut hi)
            {
                return None;
            }
        }
        (lo <= hi).then_some((lo, hi))
    }

    /// Whether `updated_at` satisfies every `updated_at_ms` predicate.
    #[must_use]
    pub fn matches_updated_at(&self, updated_at: u64) -> bool {
        let value = i64::try_from(updated_at).unwrap_or(i64::MAX);
        self.predicates.iter().all(|predicate| {
            if predicate.field() != &Field::UpdatedAtMs {
                return true;
            }
            match predicate {
                Predicate::Eq(_, Value::Literal(Literal::Integer(wanted))) => value == *wanted,
                Predicate::In(_, values) => values.iter().any(|candidate| {
                    matches!(candidate, Value::Literal(Literal::Integer(w)) if value == *w)
                }),
                Predicate::Range(
                    _,
                    Value::Literal(Literal::Integer(lower)),
                    Value::Literal(Literal::Integer(upper)),
                ) => value >= *lower && value <= *upper,
                Predicate::TimeWindow(
                    _,
                    Value::Literal(Literal::Integer(lower)),
                    Value::Literal(Literal::Integer(upper)),
                ) => value >= *lower && value < *upper,
                _ => false,
            }
        })
    }
}
