//! A fork's plan: from what the source's shard read, the policy to copy
//! and the runs the group's shard creates.

use std::collections::BTreeMap;

use super::super::create::{self, CreateFlow, MaxActive};
use super::super::meta::{self, Attributes};
use super::super::policy::PolicySet;
use super::super::term::Term;
use super::super::{FlowError, MAX_FLOW_ID_BYTES};
use super::{ARM, Create, EVENT, Fork, SOURCE, Seed, fork_type, rejected};

impl Fork {
    /// The policy to copy to the fork type and the runs to create, from
    /// what the source's shard read.
    ///
    /// # Errors
    /// A fork type or id over its limit, or attributes over theirs.
    pub fn plan(self, seed: Seed) -> Result<(Option<PolicySet>, Create), FlowError> {
        let flow_type = fork_type(&seed.flow_type, &self.group.name, &self.arm);
        create::bounded("type", Some(&flow_type), create::MAX_TYPE_BYTES)?;
        let ids: Vec<Vec<u8>> = (0..self.count)
            .map(|index| {
                let index = index.to_string();
                let parts: [&[u8]; 4] = [&self.id, &self.group.name, &self.arm, index.as_bytes()];
                parts.join(&b'~')
            })
            .collect();
        if ids.iter().any(|id| id.len() > MAX_FLOW_ID_BYTES) {
            return Err(FlowError::flow(
                "id",
                &format!("is longer than {MAX_FLOW_ID_BYTES} bytes"),
            ));
        }
        let mut attributes = seed.attributes;
        for name in [SOURCE, EVENT, ARM] {
            attributes.remove(name);
        }
        attributes.extend(self.attributes);
        for (name, value) in [
            (SOURCE, &self.id),
            (EVENT, &self.to_event),
            (ARM, &self.arm),
        ] {
            attributes.insert(name.to_owned(), Term::Bin(value.clone()));
        }
        let attributes = meta::attributes(Some(&meta::attributes_term(&attributes)))?;
        let policy = seed.policy.map(|policy| PolicySet {
            flow_type: flow_type.clone(),
            patch: match policy {
                Term::Map(entries) => entries,
                _ => Vec::new(),
            },
            replace: true,
            expected_generation: None,
            state: None,
        });
        let run = CreateFlow {
            id: Vec::new(),
            flow_type,
            state: seed.state,
            partition_key: Some(self.group.partition.clone()),
            payload: seed.payload,
            parent_flow_id: None,
            root_flow_id: None,
            correlation_id: Some(self.group.name.clone()),
            idempotent: true,
            now_ms: self.now_ms,
            run_at_ms: self.run_at_ms.or(self.now_ms),
            priority: seed.priority,
            retention_ttl_ms: Some(self.ttl_ms),
            max_active_ms: Some(MaxActive::Ms(self.ttl_ms)),
            history_hot_max_events: None,
            history_max_events: None,
            attributes,
            state_meta: seed.state_meta,
            values: seed.values,
            value_refs: BTreeMap::new(),
            payload_ref: None,
            reader: None,
        };
        let create = Create {
            group: self.group,
            arm: self.arm,
            source_id: self.id,
            event_id: self.to_event,
            ids,
            run,
        };
        Ok((policy, create))
    }
}

impl Create {
    /// Whether an existing run of `flow_type` with `attributes` is a run of
    /// this fork: one made from the same source event.
    #[must_use]
    pub fn owns(&self, flow_type: &[u8], attributes: &Attributes) -> bool {
        let is = |name: &str, value: &[u8]| matches!(attributes.get(name), Some(Term::Bin(held)) if held.as_slice() == value);
        flow_type == self.run.flow_type.as_slice()
            && is(SOURCE, &self.source_id)
            && is(EVENT, &self.event_id)
    }

    /// The run under `id`.
    #[must_use]
    pub fn run(&self, id: Vec<u8>) -> CreateFlow {
        CreateFlow {
            id,
            ..self.run.clone()
        }
    }
}

/// The refusal for fork ids another fork made, or a create that found them.
#[must_use]
pub fn taken() -> FlowError {
    rejected("ERR flow fork ids exist from another fork; use another group or arm")
}
