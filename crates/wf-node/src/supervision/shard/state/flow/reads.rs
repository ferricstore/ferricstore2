//! Direct Flow point reads (`FLOW.GET` and `FLOW.HISTORY`), serving cold Flows
//! through [`ColdCache`](super::super::cold::cache::ColdCache) and
//! [`ColdReader`](wf_storage::cold::ColdReader) without `warm()` slot churn.

use std::sync::Arc;

use wf_application::commands::flow::Term;
use wf_application::commands::flow::get::GetFlow;
use wf_application::commands::flow::history::{self, HistoryQuery};
use wf_application::commands::flow::record::{Include, Values};
use wf_application::commands::queue::{Partition, ServiceError};

use super::super::ShardState;
use super::super::key::KeyRef;
use super::super::records::Placed;
use super::super::value;

impl ShardState {
    /// `FLOW.HISTORY`: the selected events, or none for a missing Flow.
    pub(super) fn history_term(
        &self,
        query: &HistoryQuery,
        partition: &Partition,
    ) -> Result<Term, ServiceError> {
        let lookup = KeyRef::new(partition, &query.id);
        let defaults = self.defaults();
        let Some((key, entry)) = self.load_seen_kv(&lookup)? else {
            return Ok(Term::List(Vec::new()));
        };
        let meta = entry.meta.as_deref().unwrap_or(&defaults);
        let events = entry.history.events();
        let mut cache = value::ValueCache::default();
        Ok(Term::List(
            query
                .select(&events)
                .into_iter()
                .map(|event| {
                    let term = history::event_term(event, &entry.record, &key.0, meta);
                    if query.values {
                        value::with_values(
                            term,
                            (&entry.record, meta),
                            self.cold_store(),
                            (event.refs, query.max_bytes),
                            &mut cache,
                        )
                    } else {
                        term
                    }
                })
                .collect(),
        ))
    }

    pub(super) fn get_flow(
        &mut self,
        now: u64,
        get: &GetFlow,
        partition: &Partition,
    ) -> Result<Term, ServiceError> {
        self.get_flow_parts(now, &get.id, &get.include, partition)
    }

    fn get_flow_parts(
        &mut self,
        now: u64,
        id: &[u8],
        include: &Include,
        partition: &Partition,
    ) -> Result<Term, ServiceError> {
        let (term, attached, payload_ref) = {
            let defaults = self.defaults();
            let Some((stored, entry)) = self.load_seen_kv(&KeyRef::new(partition, id))? else {
                return Ok(Term::Nil);
            };
            (
                self.view(stored, &entry, &defaults).term(include),
                value::requested_refs(&entry, &include.values),
                value::payload_ref_of(&entry, include),
            )
        };
        let term = self.with_attached(term, now, attached);
        Ok(self.with_payload_ref(term, now, payload_ref, include))
    }

    /// Direct `FLOW.GET` into FSNP typed-map wire bytes (Wave 10C): hits the
    /// shard's pre-encoded [`ColdCache`] wire entry in O(1) with zero
    /// allocations on repeated cold reads, and otherwise encodes straight from
    /// [`View::encode_term_into`] without building an intermediate `Term::Map`.
    pub(crate) fn get_flow_encoded(
        &mut self,
        now: u64,
        id: &[u8],
        include: &Include,
        partition: &Partition,
    ) -> Result<Option<Arc<[u8]>>, ServiceError> {
        const DEFAULT_MAX_BYTES: u64 = 65_536;
        let lookup = KeyRef::new(partition, id);
        let cacheable_shape =
            include.values == Values::None && include.max_bytes == DEFAULT_MAX_BYTES;
        let cold_loc = match self.records.get(&lookup) {
            Some(Placed::Cold(stub)) => Some(stub.location()),
            Some(Placed::Hot(_) | Placed::Warm(_, _)) => None,
            None => return Ok(None),
        };
        if cacheable_shape
            && let Some(loc) = cold_loc
            && let Some(bytes) =
                self.cold
                    .cache
                    .borrow()
                    .get_encoded(&loc, self.cold.policy_epoch, include.payload)
        {
            return Ok(Some(bytes));
        }
        let direct = {
            let defaults = self.defaults();
            let Some((stored, entry)) = self.load_seen_kv(&lookup)? else {
                return Ok(None);
            };
            let attached = value::requested_refs(&entry, &include.values);
            let payload_ref = value::payload_ref_of(&entry, include);
            if attached.is_empty() && payload_ref.is_none() {
                let mut out = Vec::new();
                self.view(stored, &entry, &defaults)
                    .encode_term_into(include, &mut out)
                    .ok_or(ServiceError::Unavailable)?;
                Some(Arc::<[u8]>::from(out))
            } else {
                None
            }
        };
        if let Some(bytes) = direct {
            if cacheable_shape && let Some(loc) = cold_loc {
                self.cold.cache.borrow_mut().put_encoded(
                    loc,
                    self.cold.policy_epoch,
                    include.payload,
                    Arc::clone(&bytes),
                );
            }
            return Ok(Some(bytes));
        }
        let term = self.get_flow_parts(now, id, include, partition)?;
        if term == Term::Nil {
            return Ok(None);
        }
        let mut out = Vec::with_capacity(term.encoded_len());
        term.encode(&mut out).ok_or(ServiceError::Unavailable)?;
        Ok(Some(Arc::from(out)))
    }
}
