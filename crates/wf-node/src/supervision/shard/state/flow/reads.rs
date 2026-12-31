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

    /// Direct `FLOW.HISTORY` into FSNP typed-list wire bytes (Wave 11F): skips
    /// decoding older LEB128 events when unfiltered and writes `[event_id, map]`
    /// directly without building intermediate `Term` trees.
    pub(crate) fn history_encoded(
        &self,
        query: &HistoryQuery,
        partition: &Partition,
    ) -> Result<Arc<[u8]>, ServiceError> {
        const EMPTY_LIST: [u8; 5] = [5, 0, 0, 0, 0];
        let lookup = KeyRef::new(partition, &query.id);
        let defaults = self.defaults();
        let Some((key, entry)) = self.load_seen_kv(&lookup)? else {
            return Ok(Arc::from(EMPTY_LIST));
        };
        let meta = entry.meta.as_deref().unwrap_or(&defaults);
        let decoded = if query.is_unfiltered() {
            let mut tail = entry.history.last_n(query.count);
            if query.rev {
                tail.reverse();
            }
            tail
        } else {
            entry.history.events()
        };
        let selected: Vec<&history::HistoryEvent> = if query.is_unfiltered() {
            decoded.iter().collect()
        } else {
            query.select(&decoded)
        };
        if selected.is_empty() {
            return Ok(Arc::from(EMPTY_LIST));
        }
        let mut cache = value::EncodedValueCache::default();
        let store = self.cold_store();
        let want_values = query.values;
        let max_bytes = query.max_bytes;
        let mut out = Vec::new();
        history::encode_history_into(
            &selected,
            &entry.record,
            &key.0,
            meta,
            |refs, pairs| {
                if want_values {
                    value::hydrate_encoded_values(
                        (&entry.record, meta),
                        store,
                        (refs, max_bytes),
                        &mut cache,
                        pairs,
                    );
                }
            },
            &mut out,
        )
        .ok_or(ServiceError::Unavailable)?;
        Ok(Arc::from(out))
    }

    pub(super) fn get_flow(
        &mut self,
        now: u64,
        get: &GetFlow,
        partition: &Partition,
    ) -> Result<Term, ServiceError> {
        self.check_flow_type(get.reader.as_ref(), &get.id, partition)?;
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
                value::requested_refs(entry.meta.as_deref(), &include.values),
                value::payload_ref_of(entry.meta.as_deref(), include),
            )
        };
        let term = self.with_attached(term, now, attached, include);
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
            Some(Placed::Hot(_) | Placed::Warm(_)) => None,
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
            let attached = value::requested_refs(entry.meta.as_deref(), &include.values);
            let payload_ref = value::payload_ref_of(entry.meta.as_deref(), include);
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

#[cfg(test)]
mod history_encoded_tests {
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use wf_application::commands::flow::history::HistoryQuery;
    use wf_application::commands::flow::record::DEFAULT_PAYLOAD_MAX_BYTES;
    use wf_application::commands::flow::{self, Term};
    use wf_application::commands::queue::Partition;
    use wf_storage::cold::{ColdQueue, ColdStore};

    use crate::supervision::shard::state::ShardState;

    static NEXT: AtomicU64 = AtomicU64::new(0);

    struct TempDir(PathBuf);
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _removed = std::fs::remove_dir_all(&self.0);
        }
    }

    fn term_map(entries: Vec<(&str, Term)>) -> Term {
        Term::Map(
            entries
                .into_iter()
                .map(|(k, v)| (k.as_bytes().to_vec(), v))
                .collect(),
        )
    }

    fn seed_flow(state: &mut ShardState, part: &Partition) -> Result<(), String> {
        let start = flow::parse(
            "FLOW.START_AND_CLAIM",
            &term_map(vec![
                ("id", Term::text("hist-1")),
                ("type", Term::text("jobs")),
                ("initial_state", Term::text("queued")),
                ("partition_key", Term::text("p1")),
                ("worker", Term::text("w1")),
                ("payload", Term::text("payload-body")),
            ]),
        )
        .map_err(|e| e.to_string())?;
        let (started, _) = state.execute(1_000, start, part.clone());
        let started = started.map_err(|e| e.to_string())?;
        let lease_token = started
            .get(b"lease_token")
            .cloned()
            .ok_or("missing lease_token")?;
        let fence = started
            .get(b"fencing_token")
            .cloned()
            .ok_or("missing fencing_token")?;

        let complete = flow::parse(
            "FLOW.COMPLETE",
            &term_map(vec![
                ("id", Term::text("hist-1")),
                ("partition_key", Term::text("p1")),
                ("lease_token", lease_token),
                ("fencing_token", fence),
                ("result", Term::text("done-result")),
            ]),
        )
        .map_err(|e| e.to_string())?;
        let (res, _) = state.execute(3_000, complete, part.clone());
        res.map_err(|e| e.to_string())?;
        Ok(())
    }

    #[test]
    fn history_encoded_matches_history_term_across_unfiltered_rev_filtered_and_values()
    -> Result<(), String> {
        let dir = TempDir(std::env::temp_dir().join(format!(
            "wf-hist-enc-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        )));
        let store = ColdStore::open(&dir.0).map_err(|e| format!("{e:?}"))?;
        let queue = Arc::new(ColdQueue::spawn(&store).map_err(|e| format!("{e:?}"))?);
        let mut state = ShardState::new(60_000, (store, queue, (16 * 1024, Duration::ZERO)));
        state.go_live();
        let part = Partition::Named(b"p1".to_vec());
        seed_flow(&mut state, &part)?;

        let cases = [
            HistoryQuery {
                id: b"hist-1".to_vec(),
                partition_key: Some(b"p1".to_vec()),
                count: 10,
                max_bytes: DEFAULT_PAYLOAD_MAX_BYTES,
                ..HistoryQuery::default()
            },
            HistoryQuery {
                id: b"hist-1".to_vec(),
                partition_key: Some(b"p1".to_vec()),
                count: 2,
                rev: true,
                values: true,
                max_bytes: DEFAULT_PAYLOAD_MAX_BYTES,
                ..HistoryQuery::default()
            },
            HistoryQuery {
                id: b"hist-1".to_vec(),
                partition_key: Some(b"p1".to_vec()),
                count: 2,
                values: true,
                max_bytes: 4,
                ..HistoryQuery::default()
            },
            HistoryQuery {
                id: b"hist-1".to_vec(),
                partition_key: Some(b"p1".to_vec()),
                count: 10,
                from_ms: Some(2_000),
                event: Some(b"completed".to_vec()),
                values: true,
                max_bytes: DEFAULT_PAYLOAD_MAX_BYTES,
                ..HistoryQuery::default()
            },
            HistoryQuery {
                id: b"missing".to_vec(),
                partition_key: Some(b"p1".to_vec()),
                count: 10,
                max_bytes: DEFAULT_PAYLOAD_MAX_BYTES,
                ..HistoryQuery::default()
            },
        ];
        for query in cases {
            let term = state
                .history_term(&query, &part)
                .map_err(|e| e.to_string())?;
            let mut expected = Vec::new();
            term.encode(&mut expected).ok_or("term encode failed")?;
            let encoded = state
                .history_encoded(&query, &part)
                .map_err(|e| e.to_string())?;
            assert_eq!(encoded.as_ref(), expected.as_slice(), "query={query:?}");
            assert_eq!(
                Term::decode(&encoded).map(|(t, rest)| (t, rest.is_empty())),
                Some((term, true))
            );
        }
        Ok(())
    }
}
