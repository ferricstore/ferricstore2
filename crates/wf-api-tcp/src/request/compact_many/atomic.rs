//! Direct zero-`Term` decoder for compact atomic (`independent = false`) batch
//! mutations (`FLOW.{COMPLETE,TRANSITION,RETRY,FAIL,CANCEL}_MANY`): builds
//! `FlowCommand::Many(ManyMutation)` in one pass without intermediate
//! `Term::Map` trees or per-item shared-option cloning.

use std::collections::{BTreeMap, HashSet};

use wf_application::commands::flow::many::ManyMutation;
use wf_application::commands::flow::meta::Attributes;
use wf_application::commands::flow::mutate::{Change, Mutation};
use wf_application::commands::flow::{FlowCommand, MAX_EXACT, schedule};
use wf_domain::policy::RetryOverride;

use crate::codec::Reader;

use super::super::RequestError;
use super::{Lease, MIN_ITEM_BYTES, layout};

const MAX_BATCH_ITEMS: usize = 100_000;

struct SharedHeader<'a> {
    name: &'a str,
    lease: Lease,
    states: Option<(&'a [u8], &'a [u8])>,
    partition: Option<&'a [u8]>,
    now_ms: Option<u64>,
    run_at_ms: Option<u64>,
}

fn bounded_non_neg(raw: i64) -> Option<u64> {
    u64::try_from(raw).ok().filter(|&v| v <= MAX_EXACT)
}

fn build_change(header: &SharedHeader<'_>) -> Option<Change> {
    Some(match header.name {
        "FLOW.COMPLETE_MANY" => Change::Complete {
            payload: None,
            result: None,
            ttl_ms: None,
        },
        "FLOW.FAIL_MANY" => Change::Fail {
            payload: None,
            error: None,
            ttl_ms: None,
        },
        "FLOW.RETRY_MANY" => Change::Retry {
            run_at_ms: header.run_at_ms,
            payload: None,
            error: None,
            policy: RetryOverride::default(),
        },
        "FLOW.CANCEL_MANY" => Change::Cancel {
            expected_version: None,
            expect_state: None,
            reason: None,
            ttl_ms: None,
        },
        "FLOW.TRANSITION_MANY" => {
            let (from, to) = header.states?;
            Change::Transition {
                from: from.to_vec(),
                to: to.to_vec(),
                run_at_ms: header.run_at_ms,
                priority: None,
                payload: None,
            }
        }
        _ => return None,
    })
}

fn read_atomic_items(
    reader: &mut Reader<'_>,
    header: &SharedHeader<'_>,
    count: usize,
    fallback: &mut bool,
    invalid: &impl Fn() -> RequestError,
) -> Result<Vec<Mutation>, RequestError> {
    let mut items = if *fallback {
        Vec::new()
    } else {
        Vec::with_capacity(count)
    };
    let mut seen: HashSet<(Vec<u8>, Option<Vec<u8>>)> = if *fallback {
        HashSet::new()
    } else {
        HashSet::with_capacity(count)
    };
    for _ in 0..count {
        let id = reader.bin().ok_or_else(invalid)?;
        let item_part = reader.optional_bin().map_err(|_| invalid())?;
        let (token, raw_fence) = match header.lease {
            Lease::Required => (
                Some(reader.bin().ok_or_else(invalid)?),
                reader.i64().ok_or_else(invalid)?,
            ),
            Lease::Optional => {
                let fence = reader.i64().ok_or_else(invalid)?;
                (reader.optional_bin().map_err(|_| invalid())?, fence)
            }
            Lease::None => (None, reader.i64().ok_or_else(invalid)?),
        };
        let Some(fence) = bounded_non_neg(raw_fence) else {
            *fallback = true;
            continue;
        };
        if id.is_empty()
            || id.starts_with(schedule::FLOW_ID_PREFIX.as_bytes())
            || item_part.is_some_and(<[u8]>::is_empty)
            || token.is_some_and(<[u8]>::is_empty)
        {
            *fallback = true;
            continue;
        }
        if *fallback {
            continue;
        }
        let effective_part = item_part.or(header.partition).map(<[u8]>::to_vec);
        let id_vec = id.to_vec();
        if !seen.insert((id_vec.clone(), effective_part.clone())) {
            *fallback = true;
            continue;
        }
        let Some(change) = build_change(header) else {
            *fallback = true;
            continue;
        };
        items.push(Mutation {
            id: id_vec,
            partition_key: effective_part,
            now_ms: header.now_ms,
            fence,
            lease_token: token.map(<[u8]>::to_vec),
            attributes_merge: Attributes::new(),
            attributes_delete: Vec::new(),
            state_meta: BTreeMap::new(),
            values: BTreeMap::new(),
            value_refs: BTreeMap::new(),
            drop_values: Vec::new(),
            override_values: Vec::new(),
            payload_ref: None,
            change,
            reader: None,
        });
    }
    Ok(items)
}

/// Decodes a compact atomic (`independent = false`) batch mutation straight
/// into [`FlowCommand::Many`]. Returns `Ok(None)` for independent batches,
/// empty batches, duplicate IDs, or any validation edge case so the caller
/// falls back to `many_options` + `flow::parse` for exact error parity.
///
/// # Errors
/// Refuses syntactically malformed compact frames (bad tag, truncated body,
/// invalid independence byte, or trailing bytes).
pub(crate) fn compact_many_atomic_command(
    name: &str,
    body: &[u8],
    client_clock: bool,
) -> Result<Option<FlowCommand>, RequestError> {
    let invalid = || RequestError::new(format!("ERR native compact {name} payload is invalid"));
    let mut reader = Reader::new(body);
    let tag = reader.u8().ok_or_else(invalid)?;
    let (ok_on_success, has_run_at, lease, has_states) = layout(name, tag).ok_or_else(invalid)?;
    let mut fallback = false;
    let states = if has_states {
        let from = reader.bin().ok_or_else(invalid)?;
        let to = reader.bin().ok_or_else(invalid)?;
        if from.is_empty() || to.is_empty() || to == b"running" || to.len() > 64 {
            fallback = true;
        }
        Some((from, to))
    } else {
        None
    };
    let partition = reader.optional_bin().map_err(|_| invalid())?;
    if partition.is_some_and(<[u8]>::is_empty) {
        fallback = true;
    }
    let raw_now = reader.i64().ok_or_else(invalid)?;
    let now_ms = if client_clock {
        if let Some(ms) = bounded_non_neg(raw_now) {
            Some(ms)
        } else {
            fallback = true;
            None
        }
    } else {
        None
    };
    let run_at_ms = if has_run_at {
        if let Some(ms) = bounded_non_neg(reader.i64().ok_or_else(invalid)?) {
            Some(ms)
        } else {
            fallback = true;
            None
        }
    } else {
        None
    };
    let independent = match reader.u8().ok_or_else(invalid)? {
        0 | 1 | 4 => false,
        2 | 3 => true,
        _ => return Err(invalid()),
    };
    if independent {
        fallback = true;
    }
    let count = reader.count(MIN_ITEM_BYTES).ok_or_else(invalid)?;
    if count == 0 || count > MAX_BATCH_ITEMS {
        fallback = true;
    }
    let header = SharedHeader {
        name,
        lease,
        states,
        partition,
        now_ms,
        run_at_ms,
    };
    let items = read_atomic_items(&mut reader, &header, count, &mut fallback, &invalid)?;
    if !reader.is_empty() {
        return Err(invalid());
    }
    if fallback {
        return Ok(None);
    }
    Ok(Some(FlowCommand::Many(Box::new(ManyMutation {
        partition_key: partition.map(<[u8]>::to_vec),
        independent: false,
        ok_on_success,
        items,
    }))))
}

#[cfg(test)]
mod tests {
    use wf_application::commands::flow;

    use super::compact_many_atomic_command;
    use crate::request::many_options;

    const NONE: [u8; 4] = u32::MAX.to_be_bytes();

    fn bin(s: &str) -> Vec<u8> {
        let mut out = u32::try_from(s.len()).unwrap_or(0).to_be_bytes().to_vec();
        out.extend_from_slice(s.as_bytes());
        out
    }

    fn join(parts: &[&[u8]]) -> Vec<u8> {
        parts.iter().copied().flatten().copied().collect()
    }

    fn strip_now_ms(mut args: flow::Term, keep: bool) -> flow::Term {
        if !keep && let flow::Term::Map(ref mut entries) = args {
            entries.retain(|(k, _)| k.as_slice() != b"now_ms");
        }
        args
    }

    #[test]
    fn atomic_compact_decoder_matches_many_options_for_all_batch_kinds() -> Result<(), String> {
        let tr = join(&[
            &[0x9C],
            &bin("running"),
            &bin("next"),
            &bin("p0"),
            &100_i64.to_be_bytes(),
            &250_i64.to_be_bytes(),
            &[1],
            &2_u32.to_be_bytes(),
            &bin("f1"),
            &NONE,
            &7_i64.to_be_bytes(),
            &bin("tok-1"),
            &bin("f2"),
            &bin("p2"),
            &8_i64.to_be_bytes(),
            &NONE,
        ]);
        let retry = join(&[
            &[0x98],
            &bin("p0"),
            &100_i64.to_be_bytes(),
            &300_i64.to_be_bytes(),
            &[0],
            &1_u32.to_be_bytes(),
            &bin("f1"),
            &NONE,
            &bin("tok-1"),
            &2_i64.to_be_bytes(),
        ]);
        let fail = join(&[
            &[0x92],
            &NONE,
            &100_i64.to_be_bytes(),
            &[1],
            &1_u32.to_be_bytes(),
            &bin("f1"),
            &bin("p1"),
            &bin("tok-1"),
            &3_i64.to_be_bytes(),
        ]);
        let cancel = join(&[
            &[0x99],
            &bin("p0"),
            &100_i64.to_be_bytes(),
            &[1],
            &1_u32.to_be_bytes(),
            &bin("f1"),
            &NONE,
            &4_i64.to_be_bytes(),
        ]);
        let complete = join(&[
            &[0x93],
            &bin("p0"),
            &100_i64.to_be_bytes(),
            &[1],
            &1_u32.to_be_bytes(),
            &bin("f1"),
            &NONE,
            &bin("tok-1"),
            &5_i64.to_be_bytes(),
        ]);

        for (name, bytes) in [
            ("FLOW.TRANSITION_MANY", tr),
            ("FLOW.RETRY_MANY", retry),
            ("FLOW.FAIL_MANY", fail),
            ("FLOW.CANCEL_MANY", cancel),
            ("FLOW.COMPLETE_MANY", complete),
        ] {
            for client_clock in [false, true] {
                let fast = compact_many_atomic_command(name, &bytes, client_clock)
                    .map_err(|e| e.message().to_owned())?
                    .ok_or_else(|| format!("expected fast atomic decode for {name}"))?;
                let args = strip_now_ms(
                    many_options(name, &bytes).map_err(|e| e.message().to_owned())?,
                    client_clock,
                );
                let generic = flow::parse(name, &args).map_err(|e| e.to_string())?;
                assert_eq!(fast, generic, "mismatch for {name} clock={client_clock}");
            }
        }
        Ok(())
    }

    #[test]
    fn atomic_compact_decoder_falls_back_on_duplicates_and_reserved_ids() -> Result<(), String> {
        // Duplicate id falls back (Ok(None)) for exact many::parse refusal.
        let dup = join(&[
            &[0x99],
            &bin("p0"),
            &100_i64.to_be_bytes(),
            &[1],
            &2_u32.to_be_bytes(),
            &bin("f1"),
            &NONE,
            &1_i64.to_be_bytes(),
            &bin("f1"),
            &NONE,
            &2_i64.to_be_bytes(),
        ]);
        assert!(
            compact_many_atomic_command("FLOW.CANCEL_MANY", &dup, false)
                .map_err(|e| e.message().to_owned())?
                .is_none()
        );

        // Reserved schedule id falls back (Ok(None)) for exact public_ids refusal.
        let reserved = join(&[
            &[0x99],
            &bin("p0"),
            &100_i64.to_be_bytes(),
            &[1],
            &1_u32.to_be_bytes(),
            &bin("__ferricstore_schedule__:s1"),
            &NONE,
            &1_i64.to_be_bytes(),
        ]);
        assert!(
            compact_many_atomic_command("FLOW.CANCEL_MANY", &reserved, false)
                .map_err(|e| e.message().to_owned())?
                .is_none()
        );
        Ok(())
    }
}
