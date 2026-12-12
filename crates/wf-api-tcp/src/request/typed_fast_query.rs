//! Zero-`Term` fast-path typed-map decoder for `FLOW.QUERY` (Wave 10F):
//! decodes `{version, query, params?}` directly from FSNP wire bytes into
//! `query::parse_borrowed` without allocating an outer `Term::Map` or owned
//! parameter `Vec<u8>`s, falling back cleanly on any uncommon, deadline, or
//! invalid input so the generic parser produces exact error messages.

use wf_application::commands::flow::FlowCommand;
use wf_application::commands::flow::query::{self, ParamRef};

use crate::codec::Reader;

const MAX_PARAMS: usize = 64;

fn read_param<'a>(reader: &mut Reader<'a>) -> Option<ParamRef<'a>> {
    match reader.u8()? {
        1 => Some(ParamRef::Bool(true)),
        2 => Some(ParamRef::Bool(false)),
        3 => Some(ParamRef::Int(reader.i64()?)),
        4 => Some(ParamRef::Bin(reader.bin()?)),
        7 => Some(ParamRef::Float(f64::from_bits(reader.u64()?))),
        8 => Some(ParamRef::Int(i64::try_from(reader.u64()?).ok()?)),
        _ => None,
    }
}

fn read_params_map<'a>(
    reader: &mut Reader<'a>,
    out: &mut Vec<(&'a [u8], ParamRef<'a>)>,
) -> Option<()> {
    if reader.u8()? != 6 {
        return None;
    }
    let count = reader.count(5)?;
    if count > MAX_PARAMS {
        return None;
    }
    out.reserve(count);
    for _ in 0..count {
        let key = reader.bin()?;
        let val = read_param(reader)?;
        out.push((key, val));
    }
    Some(())
}

/// Decodes a standard typed-map `FLOW.QUERY` directly into [`FlowCommand::Query`]
/// without constructing `Term::Map` or owned parameter keys.
pub(crate) fn fast_query(body: &[u8]) -> Option<FlowCommand> {
    let mut reader = Reader::new(body);
    if reader.u8()? != 6 {
        return None;
    }
    let count = reader.count(5)?;
    if count > 3 {
        return None;
    }
    let mut version: Option<&[u8]> = None;
    let mut text: Option<&[u8]> = None;
    let mut params: Vec<(&[u8], ParamRef<'_>)> = Vec::new();
    let mut seen: u8 = 0;
    for _ in 0..count {
        let bit: u8 = match reader.bin()? {
            b"version" => {
                if reader.u8()? != 4 {
                    return None;
                }
                version = Some(reader.bin()?);
                1 << 0
            }
            b"query" => {
                if reader.u8()? != 4 {
                    return None;
                }
                text = Some(reader.bin()?);
                1 << 1
            }
            b"params" => {
                read_params_map(&mut reader, &mut params)?;
                1 << 2
            }
            _ => return None,
        };
        if seen & bit != 0 {
            return None;
        }
        seen |= bit;
    }
    if !reader.is_empty() {
        return None;
    }
    let parsed = query::parse_borrowed(version?, text?, &params).ok()?;
    Some(FlowCommand::Query(Box::new(parsed)))
}

#[cfg(test)]
mod tests {
    use wf_application::commands::flow;

    use crate::codec::Value;
    use crate::request;

    use super::fast_query;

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
    fn fast_query_matches_generic_parse_and_falls_back_on_edge_cases() -> Result<(), String> {
        let params = Value::Map(vec![
            (b"p".to_vec(), Value::Bin(b"tenant-a".to_vec())),
            (b"pr".to_vec(), Value::Int(2)),
            (b"score".to_vec(), Value::Float(1.5)),
            (b"flag".to_vec(), Value::Bool(true)),
        ]);
        let body = encode_map(vec![
            ("version", Value::Bin(b"FQL1".to_vec())),
            (
                "query",
                Value::Bin(
                    b"FROM runs WHERE partition_key = @p AND priority = @pr AND attribute.score = @score AND attribute.flag = @flag ORDER BY updated_at_ms DESC LIMIT 20 RETURN RECORDS".to_vec(),
                ),
            ),
            ("params", params),
        ])?;
        let fast = fast_query(&body).ok_or("expected fast_query")?;
        let args = request::options("FLOW.QUERY", &body).map_err(|e| e.to_string())?;
        let generic = flow::parse("FLOW.QUERY", &args).map_err(|e| e.to_string())?;
        assert_eq!(fast, generic);

        // deadline_ms, unknown field, invalid query, or non-map params fall back cleanly.
        let with_deadline = encode_map(vec![
            ("version", Value::Bin(b"FQL1".to_vec())),
            (
                "query",
                Value::Bin(b"FROM runs WHERE partition_key = 'p' RETURN COUNT".to_vec()),
            ),
            ("deadline_ms", Value::Int(999)),
        ])?;
        assert!(fast_query(&with_deadline).is_none());

        let nil_params = encode_map(vec![
            ("version", Value::Bin(b"FQL1".to_vec())),
            (
                "query",
                Value::Bin(b"FROM runs WHERE partition_key = 'p' RETURN COUNT".to_vec()),
            ),
            ("params", Value::Nil),
        ])?;
        assert!(fast_query(&nil_params).is_none());
        Ok(())
    }
}
