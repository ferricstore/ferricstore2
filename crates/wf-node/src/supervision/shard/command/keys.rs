//! Key-value change records (ADR-036): `KEY_SET` (key, term flag, value,
//! optional expiry time), `KEY_REMOVE` (key) and `KEY_EXPIRY` (key,
//! optional expiry time).

use wf_application::commands::kv::{Change, Value};

use super::{KEY_EXPIRY, KEY_REMOVE, KEY_SET, Malformed, Out, Reader, bin, optional_u64};

/// Writes a key change's record.
pub(super) fn encode(change: &Change, out: &mut impl Out) -> Option<()> {
    match change {
        Change::Set {
            key,
            value,
            expires_at,
        } => {
            out.byte(KEY_SET);
            bin(out, key)?;
            out.byte(u8::from(value.term));
            bin(out, &value.bytes)?;
            optional_u64(out, *expires_at);
        }
        Change::Remove { key } => {
            out.byte(KEY_REMOVE);
            bin(out, key)?;
        }
        Change::Expiry { key, expires_at } => {
            out.byte(KEY_EXPIRY);
            bin(out, key)?;
            optional_u64(out, *expires_at);
        }
    }
    Some(())
}

/// Reads a key change after its tag; `None` for any other tag.
pub(super) fn decode(tag: u8, reader: &mut Reader<'_>) -> Result<Option<Change>, Malformed> {
    let change = match tag {
        KEY_SET => {
            let key = reader.bin()?.to_vec();
            let term = match reader.u8()? {
                0 => false,
                1 => true,
                _ => return Err(Malformed),
            };
            Change::Set {
                key,
                value: Value {
                    bytes: reader.bin()?.to_vec(),
                    term,
                },
                expires_at: reader.optional_u64()?,
            }
        }
        KEY_REMOVE => Change::Remove {
            key: reader.bin()?.to_vec(),
        },
        KEY_EXPIRY => Change::Expiry {
            key: reader.bin()?.to_vec(),
            expires_at: reader.optional_u64()?,
        },
        _ => return Ok(None),
    };
    if change.key().is_empty() || !reader.0.is_empty() {
        return Err(Malformed);
    }
    Ok(Some(change))
}
