//! Zero-`Term` fast-path typed-map decoder for `FLOW.GET` (Wave 10C).
//!
//! Validates every allowed scalar option with the exact same rules as
//! `wf_application::commands::flow::get::parse` and `flow::public_ids`,
//! returning `None` on `"values"`, unknown or duplicate keys, invalid types,
//! reserved schedule ids, `payload_max_bytes > 65_536`, or trailing bytes so
//! callers fall back to the exact generic parser and error texts.

use wf_application::commands::flow::get::GetFlow;
use wf_application::commands::flow::record::{Include, Values};
use wf_application::commands::flow::{FlowCommand, MAX_EXACT, schedule};

use crate::codec::Reader;

use super::typed_fast::read_opt_bin;

const MAX_FAST_ENTRIES: usize = 9;
const PAYLOAD_MAX_BYTES: u64 = 65_536;

fn read_strict_bool(reader: &mut Reader<'_>) -> Option<bool> {
    match reader.u8()? {
        1 => Some(true),
        2 => Some(false),
        _ => None,
    }
}

fn read_strict_non_neg_int(reader: &mut Reader<'_>) -> Option<u64> {
    let value = match reader.u8()? {
        3 => u64::try_from(reader.i64()?).ok()?,
        8 => {
            let value = reader.u64()?;
            i64::try_from(value).ok()?;
            value
        }
        _ => return None,
    };
    (value <= MAX_EXACT).then_some(value)
}

#[derive(Default)]
struct GetFields<'a> {
    id: Option<&'a [u8]>,
    partition_key: Option<&'a [u8]>,
    full: bool,
    payload: Option<bool>,
    payload_max_bytes: Option<u64>,
    value_max_bytes: Option<u64>,
    seen: u16,
}

impl<'a> GetFields<'a> {
    fn read_entry(&mut self, reader: &mut Reader<'a>) -> Option<()> {
        let bit: u16 = match reader.bin()? {
            b"id" => {
                if reader.u8()? != 4 {
                    return None;
                }
                self.id = Some(reader.bin()?);
                1 << 0
            }
            b"partition_key" => {
                self.partition_key = read_opt_bin(reader).ok()?;
                1 << 1
            }
            b"full" => {
                self.full = read_strict_bool(reader)?;
                1 << 2
            }
            b"payload" => {
                self.payload = Some(read_strict_bool(reader)?);
                1 << 3
            }
            b"payload_max_bytes" => {
                self.payload_max_bytes = Some(read_strict_non_neg_int(reader)?);
                1 << 4
            }
            b"value_max_bytes" => {
                self.value_max_bytes = Some(read_strict_non_neg_int(reader)?);
                1 << 5
            }
            b"include_cold" => {
                let _ = read_strict_bool(reader)?;
                1 << 6
            }
            b"consistent_projection" => {
                let _ = read_strict_bool(reader)?;
                1 << 7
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

/// Decodes a standard typed-map `FLOW.GET` directly into a [`FlowCommand::Get`]
/// without constructing `Term::Map` or `Opts`.
pub(super) fn fast_get(body: &[u8]) -> Option<FlowCommand> {
    let mut reader = Reader::new(body);
    if reader.u8()? != 6 {
        return None;
    }
    let count = reader.count(5)?;
    if count > MAX_FAST_ENTRIES {
        return None;
    }
    let mut fields = GetFields::default();
    for _ in 0..count {
        fields.read_entry(&mut reader)?;
    }
    if !reader.is_empty() {
        return None;
    }
    let id = fields.id.filter(|bytes| !bytes.is_empty())?;
    if id.starts_with(schedule::FLOW_ID_PREFIX.as_bytes()) {
        return None;
    }
    if fields.partition_key.is_some_and(<[u8]>::is_empty) {
        return None;
    }
    let max_bytes = fields.payload_max_bytes.unwrap_or(PAYLOAD_MAX_BYTES);
    if max_bytes > PAYLOAD_MAX_BYTES {
        return None;
    }
    let payload = fields.payload.unwrap_or(fields.full);
    Some(FlowCommand::Get(GetFlow {
        reader: None,
        id: id.to_vec(),
        partition_key: fields.partition_key.map(<[u8]>::to_vec),
        include: Include {
            payload,
            max_bytes,
            values: Values::None,
            value_max_bytes: fields.value_max_bytes,
        },
    }))
}

#[cfg(test)]
mod tests {
    use wf_application::commands::flow;

    use crate::codec::Value;
    use crate::request;

    use super::fast_get;

    fn encode_map(entries: Vec<(&str, Value)>) -> Result<Vec<u8>, String> {
        let map = Value::Map(
            entries
                .into_iter()
                .map(|(k, v)| (k.as_bytes().to_vec(), v))
                .collect(),
        );
        let mut out = Vec::new();
        map.encode(&mut out)
            .map_err(|_| "encode failed".to_owned())?;
        Ok(out)
    }

    #[test]
    fn fast_get_matches_generic_flow_parse() -> Result<(), String> {
        let cases = [
            vec![("id", Value::Bin(b"f1".to_vec()))],
            vec![
                ("id", Value::Bin(b"f2".to_vec())),
                ("partition_key", Value::Bin(b"p1".to_vec())),
                ("full", Value::Bool(true)),
                ("payload_max_bytes", Value::Int(1024)),
                ("value_max_bytes", Value::Unsigned(4096)),
                ("include_cold", Value::Bool(true)),
                ("consistent_projection", Value::Bool(false)),
            ],
            vec![
                ("id", Value::Bin(b"f3".to_vec())),
                ("partition_key", Value::Nil),
                ("full", Value::Bool(true)),
                ("payload", Value::Bool(false)),
            ],
        ];
        for entries in cases {
            let body = encode_map(entries)?;
            let fast = fast_get(&body).ok_or("expected fast get")?;
            let args = request::options("FLOW.GET", &body).map_err(|e| e.to_string())?;
            let generic = flow::parse("FLOW.GET", &args).map_err(|e| e.to_string())?;
            assert_eq!(fast, generic);
        }
        Ok(())
    }

    #[test]
    fn fast_get_falls_back_on_invalid_or_special_inputs() -> Result<(), String> {
        let fallbacks = [
            vec![("id", Value::Bin(b"".to_vec()))],
            vec![("id", Value::Bin(b"__ferricstore_schedule__:1".to_vec()))],
            vec![
                ("id", Value::Bin(b"f1".to_vec())),
                ("partition_key", Value::Bin(Vec::new())),
            ],
            vec![("id", Value::Bin(b"f1".to_vec())), ("full", Value::Nil)],
            vec![
                ("id", Value::Bin(b"f1".to_vec())),
                ("payload_max_bytes", Value::Int(65_537)),
            ],
            vec![
                ("id", Value::Bin(b"f1".to_vec())),
                ("payload_max_bytes", Value::Nil),
            ],
            vec![
                ("id", Value::Bin(b"f1".to_vec())),
                ("values", Value::Bool(true)),
            ],
            vec![
                ("id", Value::Bin(b"f1".to_vec())),
                ("deadline_ms", Value::Int(1000)),
            ],
            vec![
                ("id", Value::Bin(b"f1".to_vec())),
                ("id", Value::Bin(b"f2".to_vec())),
            ],
        ];
        for entries in fallbacks {
            let body = encode_map(entries)?;
            assert!(fast_get(&body).is_none());
        }
        Ok(())
    }
}
