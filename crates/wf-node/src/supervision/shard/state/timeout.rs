//! Active-time limits and `FLOW.RETENTION_CLEANUP` (ADR-014 step 9).
//!
//! A live Flow with `max_active_ms` must finish by its creation time plus
//! that limit. Past it, a timeout fails the Flow as Elixir's
//! `flow_active_timeout_record/4` does: state `failed`, lease and due time
//! cleared, run state kept, the error the term `{reason, max_active_ms}`, a
//! `failed` event naming both, and the terminal retention started. The
//! shard times Flows out as Elixir's sweeper does (first ten minutes after
//! start, then every ten minutes), and on `FLOW.RETENTION_CLEANUP`, which
//! also removes terminal Flows whose retention ended, both counted against
//! one limit.

use wf_application::commands::flow::cleanup::Cleaned;
use wf_application::commands::flow::create::MaxActive;
use wf_application::commands::flow::history::HistoryEvent;
use wf_application::commands::flow::record::RETAINED_ERROR;
use wf_application::commands::flow::term::{Term, map};
use wf_application::commands::flow::value_codec;
use wf_domain::history::EventKind;
use wf_domain::workflow::FlowValue;
use wf_domain::workflow::admission::{AdmissionLimits, MAX_INLINE_BYTES};
use wf_domain::workflow::restoration::{WorkflowRecordData, restore_record};
use wf_types::version::TimestampMillis;

use super::cold::values;
use super::key::KeyHash;
use super::records::Placed;
use super::{Entry, Key, Logged, ShardState};

/// Elixir's `flow_retention_sweeper_interval_ms` and initial delay.
const SWEEP_EVERY_MS: u64 = 600_000;

fn terminal(state: &[u8]) -> bool {
    matches!(state, b"completed" | b"failed" | b"cancelled")
}

impl ShardState {
    /// The deadline slot of a live Flow with an active-time limit.
    pub(super) fn deadline_slot(entry: &Entry) -> Option<(u64, u64)> {
        let Some(MaxActive::Ms(limit)) = entry.meta.as_ref()?.max_active_ms else {
            return None;
        };
        (!terminal(entry.record.state())).then(|| {
            (
                entry.record.created_at().get().saturating_add(limit),
                entry.sequence,
            )
        })
    }

    pub(super) fn schedule_deadline(&mut self, key: &Key, entry: &Entry) {
        if let Some(slot) = Self::deadline_slot(entry) {
            self.deadlines.insert(slot, key.clone());
        }
    }

    pub(super) fn unschedule_deadline(&mut self, entry: &Entry) {
        if let Some(slot) = Self::deadline_slot(entry) {
            self.deadlines.remove(&slot);
        }
    }

    /// The periodic timeout sweep, at Elixir's sweeper interval.
    pub(crate) fn sweep_timeouts(&mut self, now: u64, max: usize) -> Vec<Logged> {
        if self.timeouts_due == 0 {
            self.timeouts_due = now.saturating_add(SWEEP_EVERY_MS);
        }
        if now < self.timeouts_due {
            return Vec::new();
        }
        let logged = self.time_out(now, now, max);
        if logged.len() < max {
            self.timeouts_due = now.saturating_add(SWEEP_EVERY_MS);
        }
        logged
    }

    /// Fails up to `max` Flows whose active time ended by `now`.
    fn time_out(&mut self, wall: u64, now: u64, max: usize) -> Vec<Logged> {
        let keys: Vec<Key> = self
            .deadlines
            .range(..=(now, u64::MAX))
            .take(max)
            .map(|(_, key)| key.clone())
            .collect();
        keys.iter()
            .filter_map(|key| self.time_out_one(wall, now, key))
            .collect()
    }

    /// Whether any live Flow here is past its active-time deadline at
    /// `now`: one look at the earliest deadline, so commands on shards with
    /// none pay nothing more.
    pub(super) fn any_overdue(&self, now: u64) -> bool {
        self.deadlines
            .first_key_value()
            .is_some_and(|((deadline, _), _)| *deadline <= now)
    }

    /// Whether the live Flow under `key` is past its active-time deadline
    /// at `now`.
    ///
    /// Checking only `hot_key` (skipping `Warm` and `Cold` slots) relies on two
    /// invariants: [`Self::deadline_slot`] returns `None` for every terminal
    /// state, and only terminal Flows are cooled to a stub or warmed beside
    /// one. Any Flow with an active-time deadline therefore lives in `hot`.
    pub(super) fn overdue(&self, key: &Key, now: u64) -> bool {
        self.any_overdue(now)
            && self
                .records
                .hot_key(key)
                .and_then(Self::deadline_slot)
                .is_some_and(|(deadline, _)| deadline <= now)
    }

    /// Fails the Flow under `key` for its active-time limit; the change to
    /// log, or `None` when it has no limit.
    pub(super) fn time_out_one(&mut self, wall: u64, now: u64, key: &Key) -> Option<Logged> {
        let entry = self.hot(key)?;
        let mut meta = entry.meta.as_deref()?.clone();
        let Some(MaxActive::Ms(limit)) = meta.max_active_ms else {
            return None;
        };
        let record = &entry.record;
        let version = record.version().checked_add(1)?;
        // A term error, in the value codec's stored form (audit gap G5).
        let error = value_codec::store(&map(vec![
            ("max_active_ms", Term::int(limit)),
            ("reason", Term::text("max_active_ms")),
        ]))?;
        let data = WorkflowRecordData {
            id: record.id().clone(),
            workflow_type: record.workflow_type().to_vec(),
            state: b"failed".to_vec(),
            version,
            fence: record.fence(),
            attempts: record.attempts(),
            created_at: record.created_at(),
            updated_at: TimestampMillis::new(now.max(record.updated_at().get())),
            next_run_at: None,
            run_state: record.run_state().map(<[u8]>::to_vec),
            lease: None,
            payload: record.payload().cloned(),
            result: record.result().cloned(),
            error: Some(FlowValue::Bytes(error)),
            latest_kind: EventKind::Failed,
            latest_version: version,
            latest_fence: record.fence(),
        };
        let limits = AdmissionLimits::new(MAX_INLINE_BYTES, usize::MAX, 1).ok()?;
        let failed = restore_record(data, limits).ok()?;
        if let Some(old) = record.error() {
            meta.retain_value((RETAINED_ERROR, &b""[..], meta.error_version), old);
        }
        meta.error_version = version;
        meta.ttl_ms = None;
        meta.terminal_until = Some(now.max(wall).saturating_add(meta.retention_ttl_ms));
        let priority = entry.priority;
        let mut event = HistoryEvent::of(&failed, priority, &meta, (&key.0, &self.lists));
        event.extras[4] = Some(b"max_active_ms".to_vec().into());
        event.extras[5] = Some(limit.to_string().into_bytes().into());
        let was = self.put(
            key.clone(),
            (failed, priority, Some(Box::new(meta))),
            Some(&event),
        );
        self.after_image_with_events(key, std::slice::from_ref(&event), was)
            .ok()
    }

    /// `FLOW.RETENTION_CLEANUP` on this shard: timeouts first, then
    /// removals, up to `limit` together.
    pub(crate) fn cleanup(&mut self, wall: u64, now: u64, limit: u64) -> (Cleaned, Vec<Logged>) {
        if self.on_hold() {
            return (Cleaned::default(), Vec::new());
        }
        let max = usize::try_from(limit).unwrap_or(usize::MAX);
        let mut logged = self.time_out(wall, now, max);
        let timeouts = logged.len();
        let remaining = max.saturating_sub(timeouts);
        let (keys, hashes, history, values_count) = self.collect_expired(now, remaining);
        let flows = keys.len();
        if !keys.is_empty() {
            // A request's `now` may run ahead of the clock: what expiry
            // prunes goes by the smaller of the two (the record logs the
            // request's).
            self.expire_verified_hashed(&keys, &hashes, Some(now.min(wall)));
            logged.push(Logged::Expire { now, keys });
        }
        let count = |value: usize| u64::try_from(value).unwrap_or(u64::MAX);
        // Whether this shard still has work due, so the reply's
        // continuation is exact (audit gap G8).
        let more = self
            .expiries
            .first_key_value()
            .is_some_and(|((until, _), _)| *until <= now)
            || self.any_overdue(now);
        let cleaned = Cleaned {
            flows: count(flows),
            history,
            values: values_count,
            active_timeouts: count(timeouts),
            more,
        };
        (cleaned, logged)
    }

    /// Single-pass scan over due removals returning keys, their cached hashes,
    /// and aggregate `(history, values)` counts from memory/stubs (ADR-016).
    fn collect_expired(
        &self,
        now: u64,
        remaining: usize,
    ) -> (Vec<super::Parts>, Vec<KeyHash>, u64, u64) {
        let mut keys = Vec::new();
        let mut hashes = Vec::new();
        let mut history = 0_u64;
        let mut values_count = 0_u64;
        if remaining == 0
            || self
                .expiries
                .first_key_value()
                .is_none_or(|((until, _), _)| *until > now)
        {
            return (keys, hashes, history, values_count);
        }
        for (_, key) in self.expiries.range(..=(now, u64::MAX)).take(remaining) {
            match self.records.get_key(key) {
                Some(Placed::Hot(entry) | Placed::Warm(entry))
                    if terminal(entry.record.state()) =>
                {
                    history = history.saturating_add(u64::from(entry.history.len()));
                    values_count = values_count.saturating_add(u64::from(values(entry)));
                    keys.push(key.to_parts());
                    hashes.push(key.cached_hash());
                }
                Some(Placed::Cold(stub)) => {
                    history = history.saturating_add(u64::from(stub.history));
                    values_count = values_count.saturating_add(u64::from(stub.values));
                    keys.push(key.to_parts());
                    hashes.push(key.cached_hash());
                }
                _ => {}
            }
        }
        (keys, hashes, history, values_count)
    }
}
