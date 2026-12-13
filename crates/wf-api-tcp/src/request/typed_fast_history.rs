//! Zero-`Term` fast-path typed-map decoder for `FLOW.HISTORY` (Wave 11F):
//! decodes standard FSNP typed-map frames straight into [`HistoryQuery`]
//! without building intermediate `Term::Map` / `Opts` trees, falling back to
//! the generic parser on any uncommon, deadline, duplicate, or invalid option.

use wf_application::commands::flow::FlowCommand;
use wf_application::commands::flow::history::HistoryQuery;
use wf_application::commands::flow::record::DEFAULT_PAYLOAD_MAX_BYTES;

use crate::codec::Reader;

use super::typed_fast::read_opt_bin;
use super::typed_fast_mutate::{
    read_bin_strict, read_bool_strict, read_pos_u64_exact, read_u64_exact,
};

const MAX_FAST_ENTRIES: usize = 16;
const MAX_COUNT: u64 = 10_000;

fn parse_event_id(bytes: &[u8]) -> Option<(u64, u64)> {
    let text = std::str::from_utf8(bytes).ok()?;
    let (ms, version) = text.split_once('-')?;
    let canonical = |part: &str| {
        (!part.is_empty()
            && (part == "0" || !part.starts_with('0'))
            && part.bytes().all(|b| b.is_ascii_digit()))
        .then(|| part.parse::<u64>().ok())
        .flatten()
    };
    Some((canonical(ms)?, canonical(version)?))
}

fn read_opt_event_id(reader: &mut Reader<'_>) -> Result<Option<(u64, u64)>, ()> {
    match read_opt_bin(reader)? {
        None => Ok(None),
        Some(bytes) => parse_event_id(bytes).map(Some).ok_or(()),
    }
}

#[derive(Default)]
struct HistoryFields<'a> {
    id: Option<&'a [u8]>,
    partition_key: Option<&'a [u8]>,
    count: Option<u64>,
    from_event: Option<(u64, u64)>,
    to_event: Option<(u64, u64)>,
    from_ms: Option<u64>,
    to_ms: Option<u64>,
    from_version: Option<u64>,
    to_version: Option<u64>,
    rev: bool,
    values: bool,
    max_bytes: Option<u64>,
    event: Option<&'a [u8]>,
    worker: Option<&'a [u8]>,
    seen: u16,
}

impl<'a> HistoryFields<'a> {
    fn read_entry(&mut self, reader: &mut Reader<'a>) -> Option<()> {
        let bit: u16 = match reader.bin()? {
            b"id" => {
                self.id = Some(read_bin_strict(reader)?);
                1 << 0
            }
            b"partition_key" => {
                self.partition_key = read_opt_bin(reader).ok()?;
                1 << 1
            }
            b"count" => {
                let count = read_pos_u64_exact(reader)?;
                if count > MAX_COUNT {
                    return None;
                }
                self.count = Some(count);
                1 << 2
            }
            b"from_event" => {
                self.from_event = read_opt_event_id(reader).ok()?;
                1 << 3
            }
            b"to_event" => {
                self.to_event = read_opt_event_id(reader).ok()?;
                1 << 4
            }
            b"from_ms" => {
                self.from_ms = Some(read_u64_exact(reader)?);
                1 << 5
            }
            b"to_ms" => {
                self.to_ms = Some(read_u64_exact(reader)?);
                1 << 6
            }
            b"from_version" => {
                self.from_version = Some(read_u64_exact(reader)?);
                1 << 7
            }
            b"to_version" => {
                self.to_version = Some(read_u64_exact(reader)?);
                1 << 8
            }
            b"rev" => {
                self.rev = read_bool_strict(reader)?;
                1 << 9
            }
            b"values" => {
                self.values = read_bool_strict(reader)?;
                1 << 10
            }
            b"payload_max_bytes" => {
                let max_bytes = read_u64_exact(reader)?;
                if max_bytes > DEFAULT_PAYLOAD_MAX_BYTES {
                    return None;
                }
                self.max_bytes = Some(max_bytes);
                1 << 11
            }
            b"event" => {
                self.event = read_opt_bin(reader).ok()?;
                1 << 12
            }
            b"worker" => {
                self.worker = read_opt_bin(reader).ok()?;
                1 << 13
            }
            b"include_cold" => {
                let _ignored = read_bool_strict(reader)?;
                1 << 14
            }
            b"consistent_projection" => {
                let _ignored = read_bool_strict(reader)?;
                1 << 15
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

/// Decodes a standard typed-map `FLOW.HISTORY` directly into
/// [`FlowCommand::History`] without constructing `Term::Map` or `Opts`.
pub(crate) fn fast_history(body: &[u8]) -> Option<FlowCommand> {
    let mut reader = Reader::new(body);
    if reader.u8()? != 6 {
        return None;
    }
    let count = reader.count(5)?;
    if count > MAX_FAST_ENTRIES {
        return None;
    }
    let mut fields = HistoryFields::default();
    for _ in 0..count {
        fields.read_entry(&mut reader)?;
    }
    if !reader.is_empty() {
        return None;
    }
    let id = fields.id.filter(|bytes| !bytes.is_empty())?;
    if fields.partition_key.is_some_and(<[u8]>::is_empty) {
        return None;
    }
    let ordered = |low: Option<u64>, high: Option<u64>| low.zip(high).is_none_or(|(l, h)| l <= h);
    if !ordered(fields.from_ms, fields.to_ms) || !ordered(fields.from_version, fields.to_version) {
        return None;
    }
    if fields
        .from_event
        .zip(fields.to_event)
        .is_some_and(|(from, to)| from > to)
    {
        return None;
    }
    let count = usize::try_from(fields.count.unwrap_or(MAX_COUNT)).ok()?;
    Some(FlowCommand::History(HistoryQuery {
        id: id.to_vec(),
        partition_key: fields.partition_key.map(<[u8]>::to_vec),
        count,
        from_event: fields.from_event,
        to_event: fields.to_event,
        from_ms: fields.from_ms,
        to_ms: fields.to_ms,
        from_version: fields.from_version,
        to_version: fields.to_version,
        rev: fields.rev,
        event: fields.event.map(<[u8]>::to_vec),
        worker: fields.worker.map(<[u8]>::to_vec),
        values: fields.values,
        max_bytes: fields.max_bytes.unwrap_or(DEFAULT_PAYLOAD_MAX_BYTES),
    }))
}

#[cfg(test)]
mod tests {
    use wf_application::commands::flow;

    use crate::codec::Value;
    use crate::request;

    use super::fast_history;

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
    fn fast_history_matches_generic_parse_and_falls_back_cleanly() -> Result<(), String> {
        let body = encode_map(vec![
            ("id", Value::Bin(b"__ferricstore_schedule__:1".to_vec())),
            ("partition_key", Value::Bin(b"p1".to_vec())),
            ("count", Value::Int(25)),
            ("from_event", Value::Bin(b"0-0".to_vec())),
            ("to_event", Value::Bin(b"1000-5".to_vec())),
            ("from_ms", Value::Int(0)),
            ("to_ms", Value::Int(5000)),
            ("from_version", Value::Int(1)),
            ("to_version", Value::Int(10)),
            ("rev", Value::Bool(true)),
            ("values", Value::Bool(true)),
            ("payload_max_bytes", Value::Int(4096)),
            ("event", Value::Bin(b"".to_vec())),
            ("worker", Value::Bin(b"".to_vec())),
            ("include_cold", Value::Bool(false)),
            ("consistent_projection", Value::Bool(true)),
        ])?;
        let fast = fast_history(&body).ok_or("expected fast_history")?;
        let args = request::options("FLOW.HISTORY", &body).map_err(|e| e.to_string())?;
        let generic = flow::parse("FLOW.HISTORY", &args).map_err(|e| e.to_string())?;
        assert_eq!(fast, generic);

        // Reversed bounds, non-canonical event id, and deadline_ms fall back.
        for bad in [
            vec![
                ("id", Value::Bin(b"f1".to_vec())),
                ("from_event", Value::Bin(b"01-1".to_vec())),
            ],
            vec![
                ("id", Value::Bin(b"f1".to_vec())),
                ("from_ms", Value::Int(10)),
                ("to_ms", Value::Int(5)),
            ],
            vec![
                ("id", Value::Bin(b"f1".to_vec())),
                ("deadline_ms", Value::Int(999)),
            ],
        ] {
            let encoded = encode_map(bad)?;
            assert!(fast_history(&encoded).is_none());
        }
        Ok(())
    }
}
