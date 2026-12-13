//! Zero-`Term` fast-path typed-map decoder for `FLOW.SPAWN_CHILDREN` (Wave 10B):
//! reads standard child-group fan-out requests directly without building
//! intermediate `Term::Map` / `Opts` trees, falling back to generic parsing on
//! any metadata, values, deadline, or invalid field.

mod child;

use std::collections::{BTreeMap, HashSet};

use wf_application::commands::flow::children::{self, ChildGroup, SpawnChildren, Wait};
use wf_application::commands::flow::create::MAX_STATE_BYTES;
use wf_application::commands::flow::{FlowCommand, schedule};

use crate::codec::Reader;

use super::typed_fast::read_opt_bin;
use super::typed_fast_mutate::{
    read_bin_strict, read_bool_strict, read_now_ms, read_pos_u64_exact, read_priority_strict,
    read_u64_exact,
};
use child::{ChildDefaults, RawChild, build_child, read_children};

const MAX_FAST_ENTRIES: usize = 24;
const MAX_GROUP_ID_BYTES: usize = 128;

fn read_exhaust_to<'a>(reader: &mut Reader<'a>) -> Option<(&'a [u8], &'a [u8])> {
    if reader.u8()? != 6 {
        return None;
    }
    let count = reader.count(5)?;
    if count > 4 {
        return None;
    }
    let mut success: Option<&'a [u8]> = None;
    let mut failure: Option<&'a [u8]> = None;
    let mut seen: u8 = 0;
    for _ in 0..count {
        let bit = match reader.bin()? {
            b"success" => {
                success = Some(read_bin_strict(reader)?);
                1 << 0
            }
            b"failure" => {
                failure = Some(read_bin_strict(reader)?);
                1 << 1
            }
            _ => return None,
        };
        if seen & bit != 0 {
            return None;
        }
        seen |= bit;
    }
    let success = success.filter(|s| !s.is_empty() && s.len() <= MAX_STATE_BYTES)?;
    let failure = failure.filter(|s| !s.is_empty() && s.len() <= MAX_STATE_BYTES)?;
    Some((success, failure))
}

#[derive(Default)]
struct SpawnFields<'a> {
    parent_id: Option<&'a [u8]>,
    partition_key: Option<&'a [u8]>,
    group_id: Option<&'a [u8]>,
    wait: Option<&'a [u8]>,
    on_child_failed: Option<&'a [u8]>,
    on_parent_closed: Option<&'a [u8]>,
    exhaust_to: Option<(&'a [u8], &'a [u8])>,
    success: Option<&'a [u8]>,
    failure: Option<&'a [u8]>,
    from_state: Option<&'a [u8]>,
    wait_state: Option<&'a [u8]>,
    lease_token: Option<&'a [u8]>,
    fence: Option<u64>,
    now_ms: Option<u64>,
    defaults: ChildDefaults<'a>,
    children: Option<Vec<RawChild<'a>>>,
    seen: u32,
}

impl<'a> SpawnFields<'a> {
    fn read_entry(&mut self, client_clock: bool, reader: &mut Reader<'a>) -> Option<()> {
        let bit: u32 = match reader.bin()? {
            b"id" => {
                self.parent_id = Some(read_bin_strict(reader)?);
                1 << 0
            }
            b"partition_key" => {
                self.partition_key = Some(read_bin_strict(reader)?);
                1 << 1
            }
            b"group_id" => {
                self.group_id = Some(read_bin_strict(reader)?);
                1 << 2
            }
            b"wait" => {
                self.wait = Some(read_bin_strict(reader)?);
                1 << 3
            }
            b"on_child_failed" => {
                self.on_child_failed = Some(read_bin_strict(reader)?);
                1 << 4
            }
            b"on_parent_closed" => {
                self.on_parent_closed = Some(read_bin_strict(reader)?);
                1 << 5
            }
            b"exhaust_to" => {
                self.exhaust_to = Some(read_exhaust_to(reader)?);
                1 << 6
            }
            b"success" => {
                self.success = Some(read_bin_strict(reader)?);
                1 << 7
            }
            b"failure" => {
                self.failure = Some(read_bin_strict(reader)?);
                1 << 8
            }
            b"from_state" => {
                self.from_state = read_opt_bin(reader).ok()?;
                1 << 9
            }
            b"wait_state" => {
                self.wait_state = read_opt_bin(reader).ok()?;
                1 << 10
            }
            b"lease_token" => {
                self.lease_token = read_opt_bin(reader).ok()?;
                1 << 11
            }
            b"fencing_token" => {
                self.fence = Some(read_u64_exact(reader)?);
                1 << 12
            }
            b"now_ms" => {
                self.now_ms = read_now_ms(reader, client_clock).ok()?;
                1 << 13
            }
            b"type" => {
                self.defaults.flow_type = Some(read_bin_strict(reader)?);
                1 << 14
            }
            b"state" => {
                self.defaults.state = Some(read_bin_strict(reader)?);
                1 << 15
            }
            b"payload" => {
                self.defaults.payload = read_opt_bin(reader).ok()?;
                1 << 16
            }
            b"correlation_id" => {
                self.defaults.correlation_id = read_opt_bin(reader).ok()?;
                1 << 17
            }
            b"run_at_ms" => {
                self.defaults.run_at_ms = Some(read_u64_exact(reader)?);
                1 << 18
            }
            b"priority" => {
                self.defaults.priority = Some(read_priority_strict(reader)?);
                1 << 19
            }
            b"idempotent" => {
                self.defaults.idempotent = Some(read_bool_strict(reader)?);
                1 << 20
            }
            b"retention_ttl_ms" => {
                self.defaults.retention_ttl_ms = Some(read_pos_u64_exact(reader)?);
                1 << 21
            }
            b"children" => {
                self.children = Some(read_children(reader)?);
                1 << 22
            }
            _ => return None,
        };
        if self.seen & bit != 0 {
            return None;
        }
        self.seen |= bit;
        Some(())
    }
}

fn parse_wait(raw: Option<&[u8]>) -> Option<Wait> {
    match raw {
        None | Some(b"all") => Some(Wait::All),
        Some(b"any") => Some(Wait::Any),
        Some(b"none") => Some(Wait::None),
        _ => None,
    }
}

/// Decodes a standard typed-map `FLOW.SPAWN_CHILDREN` directly into a
/// [`FlowCommand`].
pub(super) fn fast_spawn_children(body: &[u8], client_clock: bool) -> Option<FlowCommand> {
    let mut reader = Reader::new(body);
    if reader.u8()? != 6 {
        return None;
    }
    let count = reader.count(5)?;
    if count > MAX_FAST_ENTRIES {
        return None;
    }
    let mut f = SpawnFields::default();
    for _ in 0..count {
        f.read_entry(client_clock, &mut reader)?;
    }
    if !reader.is_empty() {
        return None;
    }
    let parent_id = f.parent_id.filter(|b| !b.is_empty())?;
    if parent_id.starts_with(schedule::FLOW_ID_PREFIX.as_bytes()) {
        return None;
    }
    let partition_key = f.partition_key.filter(|b| !b.is_empty())?;
    let group_id = f
        .group_id
        .filter(|b| !b.is_empty() && b.len() <= MAX_GROUP_ID_BYTES && !b.starts_with(b"__"))?;
    let wait = parse_wait(f.wait)?;
    let fail_parent = match f.on_child_failed {
        None | Some(b"fail_parent") => true,
        Some(b"ignore") => false,
        _ => return None,
    };
    let cancel_children = match f.on_parent_closed {
        None | Some(b"cancel_children") => true,
        Some(b"abandon_children") => false,
        _ => return None,
    };
    let (success, failure) = match f.exhaust_to {
        Some(pair) => pair,
        None => (
            f.success
                .filter(|s| !s.is_empty() && s.len() <= MAX_STATE_BYTES)?,
            f.failure
                .filter(|s| !s.is_empty() && s.len() <= MAX_STATE_BYTES)?,
        ),
    };
    let wait_state = f.wait_state.filter(|s| !s.is_empty());
    if wait_state.is_some_and(|s| s.len() > MAX_STATE_BYTES) {
        return None;
    }
    if f.lease_token.is_some_and(<[u8]>::is_empty) {
        return None;
    }
    let fence = f.fence?;
    let now_ms = f.now_ms;
    let raw_children = f.children.take()?;
    let mut parsed_children = Vec::with_capacity(raw_children.len());
    let mut seen_ids = HashSet::with_capacity(raw_children.len());
    for raw in raw_children {
        if raw.id == parent_id || !seen_ids.insert(raw.id) {
            return None;
        }
        parsed_children.push(build_child(raw, f.defaults, partition_key, now_ms)?);
    }
    let mut group = ChildGroup {
        wait,
        fail_parent,
        cancel_children,
        success: success.to_vec(),
        failure: failure.to_vec(),
        request_hash: Vec::new(),
        children: BTreeMap::new(),
        child_partitions: BTreeMap::new(),
        results: BTreeMap::new(),
        resolved: (wait == Wait::None).then(|| b"success".to_vec()),
    };
    group.request_hash = children::request_hash((group_id, wait_state), &group, &parsed_children);
    for child in &parsed_children {
        group.children.insert(child.id.clone(), b"running".to_vec());
        group.child_partitions.insert(
            child.id.clone(),
            child
                .partition_key
                .clone()
                .unwrap_or_else(|| partition_key.to_vec()),
        );
    }
    Some(FlowCommand::SpawnChildren(Box::new(SpawnChildren {
        parent_id: parent_id.to_vec(),
        partition_key: partition_key.to_vec(),
        group_id: group_id.to_vec(),
        group,
        from_state: f.from_state.map(<[u8]>::to_vec),
        wait_state: wait_state.map(<[u8]>::to_vec),
        lease_token: f.lease_token.map(<[u8]>::to_vec),
        fence,
        now_ms,
        children: parsed_children,
    })))
}
