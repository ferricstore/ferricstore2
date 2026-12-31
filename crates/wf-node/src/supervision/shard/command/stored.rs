//! Encoding and decoding the records that store state as logged instead of
//! deciding it.

use wf_application::commands::flow::record::RetainedKey;
use wf_application::commands::queue::Partition;

use super::raw::raw_is_create;
use super::{
    GOVERNANCE, GROUP, LEVEL, Logged, Malformed, Out, POLICY, PUT, RESTORED, RUN, Reader, SHARED,
    UNNAMED, bin, decode, optional_bin, optional_u64, restored, shared,
};

/// Whether `change` creates or puts a Flow; a group does when one of its
/// changes does (a spawn logs its parent and children as one group).
pub(super) fn creates(change: &Logged) -> bool {
    match change {
        Logged::Create { .. } | Logged::Put { .. } => true,
        Logged::Raw(bytes) => raw_is_create(bytes),
        Logged::Group(changes) => changes.iter().any(creates),
        _ => false,
    }
}

/// Records that store state as logged: a group, a shared value, an
/// after-image, a run of after-images sharing a payload, a policy or a
/// governance record; `None` for any other tag.
pub(super) fn decode_stored(tag: u8, reader: &mut Reader<'_>) -> Result<Option<Logged>, Malformed> {
    let logged = match tag {
        GROUP => {
            let count = u32::from_be_bytes(reader.array()?);
            let mut changes = Vec::new();
            for _ in 0..count {
                changes.push(decode(reader.bin()?)?);
            }
            if changes.is_empty() {
                return Err(Malformed);
            }
            Logged::Group(changes)
        }
        SHARED => Logged::Shared {
            partition: Partition::parse(reader.bin()?),
            reference: reader.bin()?.to_vec(),
            bytes: reader.bin()?.to_vec(),
            expires_at: reader.optional_u64()?,
        },
        RUN => shared::decode(reader)?,
        PUT => Logged::Put {
            partition: Partition::parse(reader.bin()?),
            image: reader.bin()?.to_vec(),
        },
        POLICY => Logged::Policy {
            flow_type: reader.bin()?.to_vec(),
            generation: reader.u64()?,
            policy: reader.bin()?.to_vec(),
        },
        LEVEL => Logged::Level(u16::from_be_bytes(reader.array()?)),
        RESTORED => Logged::Restored(Box::new(restored::decode(reader)?)),
        UNNAMED => Logged::Unnamed {
            partition: Partition::parse(reader.bin()?),
            id: reader.bin()?.to_vec(),
            versions: decode_versions(reader)?,
        },
        GOVERNANCE => Logged::Governance {
            partition: Partition::parse(reader.bin()?),
            kind: reader.u8()?,
            name: reader.bin()?.to_vec(),
            value: reader.optional_bin()?,
        },
        _ => return Ok(None),
    };
    if reader.0.is_empty() {
        Ok(Some(logged))
    } else {
        Err(Malformed)
    }
}

fn decode_versions(reader: &mut Reader<'_>) -> Result<Vec<RetainedKey>, Malformed> {
    let mut versions = Vec::new();
    for _ in 0..u32::from_be_bytes(reader.array()?) {
        versions.push((reader.u8()?, reader.bin()?.to_vec(), reader.u64()?));
    }
    Ok(versions)
}

/// Writes a record that stores state as logged; nothing for any other.
pub(super) fn encode(logged: &Logged, out: &mut impl Out) -> Option<()> {
    match logged {
        Logged::Put { partition, image } => {
            out.byte(PUT);
            bin(out, partition.name())?;
            bin(out, image)?;
        }
        Logged::Group(changes) => {
            out.byte(GROUP);
            out.put(&u32::try_from(changes.len()).ok()?.to_be_bytes());
            // Each change written in place, after its length.
            for change in changes {
                out.put(&u32::try_from(change.encoded_len()?).ok()?.to_be_bytes());
                change.write(out)?;
            }
        }
        Logged::Shared {
            partition,
            reference,
            bytes,
            expires_at,
        } => {
            out.byte(SHARED);
            bin(out, partition.name())?;
            bin(out, reference)?;
            bin(out, bytes)?;
            optional_u64(out, *expires_at);
        }
        Logged::Policy {
            flow_type,
            generation,
            policy,
        } => {
            out.byte(POLICY);
            bin(out, flow_type)?;
            out.put(&generation.to_be_bytes());
            bin(out, policy)?;
        }
        Logged::Restored(restored) => {
            out.byte(RESTORED);
            restored::encode(restored, out)?;
        }
        Logged::Unnamed {
            partition,
            id,
            versions,
        } => {
            out.byte(UNNAMED);
            bin(out, partition.name())?;
            bin(out, id)?;
            out.put(&u32::try_from(versions.len()).ok()?.to_be_bytes());
            for (kind, name, version) in versions {
                out.byte(*kind);
                bin(out, name)?;
                out.put(&version.to_be_bytes());
            }
        }
        Logged::Level(level) => {
            out.byte(LEVEL);
            out.put(&level.to_be_bytes());
        }
        Logged::Governance {
            partition,
            kind,
            name,
            value,
        } => {
            out.byte(GOVERNANCE);
            bin(out, partition.name())?;
            out.byte(*kind);
            bin(out, name)?;
            optional_bin(out, value.as_deref())?;
        }
        _ => {}
    }
    Some(())
}
