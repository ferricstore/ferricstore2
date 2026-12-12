//! Zero-`Term` fast-path typed-map decoder for `FLOW.RUN_STEPS_MANY` (Wave 10B).

use wf_application::commands::flow::start::RunSteps;
use wf_application::commands::flow::{FlowCommand, MAX_EXACT, value_codec};

use crate::codec::Reader;

use super::typed_fast::{read_opt_bin, read_opt_u64};

const MAX_FAST_ENTRIES: usize = 16;
const DEFAULT_LEASE_MS: u64 = 30_000;
const MAX_BATCH_ITEMS: usize = 100_000;

type StepItem = (Vec<u8>, Option<Vec<u8>>);

fn read_step_states(reader: &mut Reader<'_>) -> Option<Vec<Vec<u8>>> {
    if reader.u8()? != 5 {
        return None;
    }
    let count = reader.count(5)?;
    if count == 0 {
        return None;
    }
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        if reader.u8()? != 4 {
            return None;
        }
        let state = reader.bin()?;
        if state.is_empty() || state == b"running" {
            return None;
        }
        out.push(state.to_vec());
    }
    Some(out)
}

fn read_step_items(reader: &mut Reader<'_>) -> Option<Vec<StepItem>> {
    if reader.u8()? != 5 {
        return None;
    }
    let count = reader.count(5)?;
    if count == 0 || count > MAX_BATCH_ITEMS {
        return None;
    }
    let mut items = Vec::with_capacity(count);
    for _ in 0..count {
        if reader.u8()? != 6 {
            return None;
        }
        let entries = reader.count(5)?;
        if entries > 8 {
            return None;
        }
        let mut id: Option<&[u8]> = None;
        let mut partition: Option<&[u8]> = None;
        let mut seen: u8 = 0;
        for _ in 0..entries {
            let bit = match reader.bin()? {
                b"id" => {
                    id = read_opt_bin(reader).ok()?;
                    1 << 0
                }
                b"partition_key" => {
                    partition = read_opt_bin(reader).ok()?;
                    1 << 1
                }
                _ => return None,
            };
            if seen & bit != 0 {
                return None;
            }
            seen |= bit;
        }
        let id = id.filter(|bytes| !bytes.is_empty())?;
        if partition.is_some_and(<[u8]>::is_empty) {
            return None;
        }
        items.push((id.to_vec(), partition.map(<[u8]>::to_vec)));
    }
    Some(items)
}

#[derive(Default)]
struct StepsFields<'a> {
    flow_type: Option<&'a [u8]>,
    states: Option<Vec<Vec<u8>>>,
    steps: Option<u64>,
    worker: Option<&'a [u8]>,
    lease_ms: Option<u64>,
    now_ms: Option<u64>,
    payload: Option<&'a [u8]>,
    result: Option<&'a [u8]>,
    retention_ttl_ms: Option<u64>,
    items: Option<Vec<StepItem>>,
    seen: u16,
}

impl<'a> StepsFields<'a> {
    fn read_entry(&mut self, reader: &mut Reader<'a>) -> Option<()> {
        let bit: u16 = match reader.bin()? {
            b"type" => {
                self.flow_type = read_opt_bin(reader).ok()?;
                1 << 0
            }
            b"states" => {
                self.states = Some(read_step_states(reader)?);
                1 << 1
            }
            b"steps" => {
                self.steps = read_opt_u64(reader).ok()?;
                1 << 2
            }
            b"worker" => {
                self.worker = read_opt_bin(reader).ok()?;
                1 << 3
            }
            b"lease_ms" => {
                self.lease_ms = read_opt_u64(reader).ok()?;
                1 << 4
            }
            b"now_ms" => {
                self.now_ms = read_opt_u64(reader).ok()?;
                1 << 5
            }
            b"payload" => {
                self.payload = read_opt_bin(reader).ok()?;
                1 << 6
            }
            b"result" => {
                self.result = read_opt_bin(reader).ok()?;
                1 << 7
            }
            b"retention_ttl_ms" => {
                self.retention_ttl_ms = read_opt_u64(reader).ok()?;
                1 << 8
            }
            b"items" => {
                self.items = Some(read_step_items(reader)?);
                1 << 9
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

/// Decodes a standard typed-map `FLOW.RUN_STEPS_MANY` directly into a
/// [`FlowCommand`].
pub(super) fn fast_run_steps_many(body: &[u8], client_clock: bool) -> Option<FlowCommand> {
    let mut reader = Reader::new(body);
    if reader.u8()? != 6 {
        return None;
    }
    let count = reader.count(5)?;
    if count > MAX_FAST_ENTRIES {
        return None;
    }
    let mut f = StepsFields::default();
    for _ in 0..count {
        f.read_entry(&mut reader)?;
    }
    if !reader.is_empty() {
        return None;
    }
    let flow_type = f.flow_type.filter(|bytes| !bytes.is_empty())?;
    let worker = f
        .worker
        .filter(|bytes| !bytes.is_empty() && bytes.len() <= 256)?;
    let states = match (f.states, f.steps) {
        (Some(list), None) => list,
        (None, Some(n)) if (1..=1_000).contains(&n) => (1..=n)
            .map(|step| format!("step_{step}").into_bytes())
            .collect(),
        _ => return None,
    };
    let items = f.items?;
    if items.len() > MAX_BATCH_ITEMS.checked_div(states.len()).unwrap_or(0) {
        return None;
    }
    let lease_ms = f.lease_ms.unwrap_or(DEFAULT_LEASE_MS);
    if lease_ms == 0 || lease_ms > MAX_EXACT {
        return None;
    }
    if f.retention_ttl_ms
        .is_some_and(|ttl| ttl == 0 || ttl > MAX_EXACT)
    {
        return None;
    }
    let now_ms = client_clock.then_some(f.now_ms).flatten();
    if now_ms.is_some_and(|ms| ms > MAX_EXACT) {
        return None;
    }
    Some(FlowCommand::RunSteps(Box::new(RunSteps {
        flow_type: flow_type.to_vec(),
        states,
        worker: worker.to_vec(),
        lease_ms,
        now_ms,
        payload: f.payload.map(|bytes| value_codec::escape(bytes.to_vec())),
        result: f.result.map(|bytes| value_codec::escape(bytes.to_vec())),
        retention_ttl_ms: f.retention_ttl_ms,
        items,
    })))
}
