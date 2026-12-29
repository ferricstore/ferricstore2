//! Zero-`Term` fast-path typed-map decoder for `FLOW.VALUE.PUT`.

use wf_application::commands::flow::value::ValuePut;
use wf_application::commands::flow::{FlowCommand, value_codec};

use crate::codec::Reader;

use super::super::typed_fast::read_opt_bin;
use super::{MAX_FAST_ENTRIES, read_bool_strict, read_now_ms, read_pos_u64_exact};

const MAX_VALUE_IDENTITY_BYTES: usize = 256;

#[derive(Default)]
struct ValuePutFields<'a> {
    value: Option<&'a [u8]>,
    partition_key: Option<&'a [u8]>,
    owner_flow_id: Option<&'a [u8]>,
    name: Option<&'a [u8]>,
    override_value: bool,
    now_ms: Option<u64>,
    ttl_ms: Option<u64>,
    seen: u8,
}

impl<'a> ValuePutFields<'a> {
    fn read_entry(&mut self, client_clock: bool, reader: &mut Reader<'a>) -> Option<()> {
        let bit: u8 = match reader.bin()? {
            b"value" => {
                if reader.u8()? != 4 {
                    return None;
                }
                self.value = Some(reader.bin()?);
                1 << 0
            }
            b"partition_key" => {
                self.partition_key = read_opt_bin(reader).ok()?;
                1 << 1
            }
            b"owner_flow_id" => {
                self.owner_flow_id = read_opt_bin(reader).ok()?;
                1 << 2
            }
            b"name" => {
                self.name = read_opt_bin(reader).ok()?;
                1 << 3
            }
            b"override" => {
                self.override_value = read_bool_strict(reader)?;
                1 << 4
            }
            b"now_ms" => {
                self.now_ms = read_now_ms(reader, client_clock).ok()?;
                1 << 5
            }
            b"ttl_ms" => {
                self.ttl_ms = Some(read_pos_u64_exact(reader)?);
                1 << 6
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

/// Decodes a standard typed-map `FLOW.VALUE.PUT` (binary `value`) directly
/// into [`FlowCommand::ValuePut`] without constructing `Term::Map` or `Opts`.
pub(in super::super) fn fast_value_put(body: &[u8], client_clock: bool) -> Option<FlowCommand> {
    let mut reader = Reader::new(body);
    if reader.u8()? != 6 {
        return None;
    }
    let count = reader.count(5)?;
    if count > MAX_FAST_ENTRIES {
        return None;
    }
    let mut fields = ValuePutFields::default();
    for _ in 0..count {
        fields.read_entry(client_clock, &mut reader)?;
    }
    if !reader.is_empty() {
        return None;
    }
    let value = value_codec::escape(fields.value?.to_vec());
    if fields.partition_key.is_some_and(<[u8]>::is_empty) {
        return None;
    }
    for identity in [fields.owner_flow_id, fields.name] {
        if identity.is_some_and(|v| v.is_empty() || v.len() > MAX_VALUE_IDENTITY_BYTES) {
            return None;
        }
    }
    let shared_owner = if fields.name.is_none() {
        fields.owner_flow_id.map(<[u8]>::to_vec)
    } else {
        None
    };
    let named = fields
        .owner_flow_id
        .zip(fields.name)
        .map(|(owner, name)| (owner.to_vec(), name.to_vec()));
    if named.is_some() && fields.ttl_ms.is_some() {
        return None;
    }
    Some(FlowCommand::ValuePut(Box::new(ValuePut {
        value,
        partition_key: fields.partition_key.map(<[u8]>::to_vec),
        named,
        override_value: fields.override_value,
        now_ms: fields.now_ms,
        ttl_ms: fields.ttl_ms,
        shared_ref: None,
        shared_owner,
        reader: None,
    })))
}
