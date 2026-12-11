//! Direct Flow point reads (`FLOW.GET` and `FLOW.HISTORY`), serving cold Flows
//! through [`ColdCache`](super::super::cold::cache::ColdCache) and
//! [`ColdReader`](wf_storage::cold::ColdReader) without `warm()` slot churn.

use wf_application::commands::flow::Term;
use wf_application::commands::flow::get::GetFlow;
use wf_application::commands::flow::history::{self, HistoryQuery};
use wf_application::commands::queue::{Partition, ServiceError};

use super::super::ShardState;
use super::super::key::KeyRef;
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
        let (term, attached, payload_ref) = {
            let defaults = self.defaults();
            let Some((stored, entry)) = self.load_seen_kv(&KeyRef::new(partition, &get.id))? else {
                return Ok(Term::Nil);
            };
            (
                self.view(stored, &entry, &defaults).term(&get.include),
                value::requested_refs(&entry, &get.include.values),
                value::payload_ref_of(&entry, &get.include),
            )
        };
        let term = self.with_attached(term, now, attached);
        Ok(self.with_payload_ref(term, now, payload_ref, &get.include))
    }
}
