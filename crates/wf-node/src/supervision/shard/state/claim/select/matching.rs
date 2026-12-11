//! Queue matching for [`super`]: O(1) direct `QueueKey` probes when request
//! states are explicit (or `Mode::Expired`), with full-scan fallback for
//! unfiltered multi-state claims.

use wf_application::commands::queue::ClaimFlows;

use super::super::super::cold::names::STATE_RUNNING;
use super::super::super::{Map, QueueKey, ShardState};
use super::super::{Due, Mode};
use super::allows_state;

/// Maximum explicit states probed directly in `ShardState::queues` without
/// scanning every queue on the shard (up to 4 states × 3 priorities).
const DIRECT_STATE_CAP: usize = 4;
const DIRECT_KEY_CAP: usize = DIRECT_STATE_CAP * 3;

enum MatchingQueues<'a> {
    Empty,
    Direct {
        queues: &'a Map<QueueKey, Due>,
        keys: [QueueKey; DIRECT_KEY_CAP],
        len: usize,
        index: usize,
    },
    Scan {
        state: &'a ShardState,
        request: &'a ClaimFlows,
        mode: Mode,
        type_id: u32,
        iter: std::collections::hash_map::Iter<'a, QueueKey, Due>,
    },
}

fn next_direct<'a>(
    queues: &'a Map<QueueKey, Due>,
    keys: &[QueueKey; DIRECT_KEY_CAP],
    len: usize,
    index: &mut usize,
) -> Option<(QueueKey, &'a Due)> {
    while *index < len {
        let key = *keys.get(*index)?;
        *index = index.saturating_add(1);
        if let Some(due) = queues.get(&key)
            && !due.is_empty()
        {
            return Some((key, due));
        }
    }
    None
}

fn next_scan<'a>(
    state: &'a ShardState,
    request: &'a ClaimFlows,
    mode: Mode,
    type_id: u32,
    iter: &mut std::collections::hash_map::Iter<'a, QueueKey, Due>,
) -> Option<(QueueKey, &'a Due)> {
    for (&queue, due) in iter {
        if queue.type_id == type_id
            && !due.is_empty()
            && state.state_matches(request, mode, queue.state_id)
            && request
                .priority
                .is_none_or(|priority| priority == queue.priority)
        {
            return Some((queue, due));
        }
    }
    None
}

impl<'a> Iterator for MatchingQueues<'a> {
    type Item = (QueueKey, &'a Due);

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Empty => None,
            Self::Direct {
                queues,
                keys,
                len,
                index,
            } => next_direct(queues, keys, *len, index),
            Self::Scan {
                state,
                request,
                mode,
                type_id,
                iter,
            } => next_scan(state, request, *mode, *type_id, iter),
        }
    }
}

impl ShardState {
    fn state_matches(&self, request: &ClaimFlows, mode: Mode, state_id: u32) -> bool {
        let running = state_id == STATE_RUNNING;
        match mode {
            Mode::Expired => running,
            Mode::Due => {
                !running
                    && (request.states.is_empty()
                        || self
                            .names
                            .name(state_id)
                            .is_some_and(|name| allows_state(request, name)))
            }
        }
    }

    fn direct_due_states(
        &self,
        request: &ClaimFlows,
        out: &mut [u32; DIRECT_STATE_CAP],
    ) -> Option<usize> {
        if request.states.is_empty() || request.states.len() > DIRECT_STATE_CAP {
            return None;
        }
        let known = self
            .ready_by_priority
            .iter()
            .copied()
            .fold(0_u64, u64::saturating_add);
        if known != self.ready {
            return None;
        }
        let mut count = 0_usize;
        for wanted in &request.states {
            let Some(id) = self.names.lookup(wanted).filter(|id| *id != STATE_RUNNING) else {
                continue;
            };
            if out.get(..count).is_some_and(|seen| seen.contains(&id)) {
                continue;
            }
            if let Some(slot) = out.get_mut(count) {
                *slot = id;
                count = count.saturating_add(1);
            }
        }
        Some(count)
    }

    fn push_state_keys(
        &self,
        type_id: u32,
        state_id: u32,
        chosen: &[u8],
        check_ready_priority: bool,
        keys: &mut [QueueKey; DIRECT_KEY_CAP],
        len: &mut usize,
    ) {
        for &priority in chosen {
            if check_ready_priority
                && self
                    .ready_by_priority
                    .get(usize::from(priority))
                    .copied()
                    .unwrap_or(0)
                    == 0
            {
                continue;
            }
            if let Some(slot) = keys.get_mut(*len) {
                *slot = QueueKey {
                    type_id,
                    state_id,
                    priority,
                };
                *len = len.saturating_add(1);
            }
        }
    }

    fn direct_matching(
        &self,
        type_id: u32,
        states: &[u32],
        priority_filter: Option<u8>,
        check_ready_priority: bool,
    ) -> MatchingQueues<'_> {
        let mut keys = [QueueKey {
            type_id: 0,
            state_id: 0,
            priority: 0,
        }; DIRECT_KEY_CAP];
        let mut len = 0_usize;
        let single = [priority_filter.unwrap_or(0)];
        let chosen: &[u8] = if priority_filter.is_some() {
            &single
        } else {
            &[2, 1, 0]
        };
        for &state_id in states {
            self.push_state_keys(
                type_id,
                state_id,
                chosen,
                check_ready_priority,
                &mut keys,
                &mut len,
            );
        }
        if len == 0 {
            MatchingQueues::Empty
        } else {
            MatchingQueues::Direct {
                queues: &self.queues,
                keys,
                len,
                index: 0,
            }
        }
    }

    fn matching_due<'a>(&'a self, type_id: u32, request: &'a ClaimFlows) -> MatchingQueues<'a> {
        let mut states = [0_u32; DIRECT_STATE_CAP];
        if let Some(count) = self.direct_due_states(request, &mut states) {
            return match states.get(..count) {
                Some(slice) => self.direct_matching(type_id, slice, request.priority, true),
                None => MatchingQueues::Empty,
            };
        }
        MatchingQueues::Scan {
            state: self,
            request,
            mode: Mode::Due,
            type_id,
            iter: self.queues.iter(),
        }
    }

    /// Queues of `mode` whose type, state and priority match the request,
    /// using O(1) direct `QueueKey` probes whenever states are known.
    pub(in super::super) fn matching<'a>(
        &'a self,
        request: &'a ClaimFlows,
        mode: Mode,
    ) -> impl Iterator<Item = (QueueKey, &'a Due)> {
        let Some(type_id) = self.names.lookup(&request.flow_type) else {
            return MatchingQueues::Empty;
        };
        match mode {
            Mode::Expired if self.leased == 0 => MatchingQueues::Empty,
            Mode::Expired => {
                self.direct_matching(type_id, &[STATE_RUNNING], request.priority, false)
            }
            Mode::Due if self.ready == 0 => MatchingQueues::Empty,
            Mode::Due => self.matching_due(type_id, request),
        }
    }
}

#[cfg(test)]
mod tests;
