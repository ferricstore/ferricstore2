//! Zero-allocation validator for [`super::super::meta::decode`].

use wf_application::commands::flow::Term;
use wf_application::commands::flow::children::ChildGroup;
use wf_application::commands::flow::effect::Governance;

use super::super::super::command::{Malformed, Reader};
use super::optional_bin_slice;

/// Matches `wf_application::commands::flow::term::MAX_DEPTH`.
const TERM_MAX_DEPTH: usize = 32;

/// Encoded empty `Term::Map(Vec::new())`.
const EMPTY_MAP: [u8; 5] = [6, 0, 0, 0, 0];

fn validate_term(reader: &mut Reader<'_>, depth: usize) -> Result<(), Malformed> {
    let depth = depth.checked_sub(1).ok_or(Malformed)?;
    match reader.u8()? {
        0..=2 => Ok(()),
        3 | 7 => {
            reader.take(8)?;
            Ok(())
        }
        4 => {
            reader.bin()?;
            Ok(())
        }
        5 => {
            let count = u32::from_be_bytes(reader.array()?);
            for _ in 0..count {
                validate_term(reader, depth)?;
            }
            Ok(())
        }
        6 => {
            let count = u32::from_be_bytes(reader.array()?);
            for _ in 0..count {
                reader.bin()?;
                validate_term(reader, depth)?;
            }
            Ok(())
        }
        _ => Err(Malformed),
    }
}

fn validate_text_map(reader: &mut Reader<'_>, depth: usize) -> Result<(), Malformed> {
    let depth = depth.checked_sub(1).ok_or(Malformed)?;
    if reader.u8()? != 6 {
        return Err(Malformed);
    }
    let count = u32::from_be_bytes(reader.array()?);
    for _ in 0..count {
        std::str::from_utf8(reader.bin()?).map_err(|_| Malformed)?;
        validate_term(reader, depth)?;
    }
    Ok(())
}

fn validate_state_meta(reader: &mut Reader<'_>) -> Result<(), Malformed> {
    let depth = TERM_MAX_DEPTH.checked_sub(1).ok_or(Malformed)?;
    if reader.u8()? != 6 {
        return Err(Malformed);
    }
    let count = u32::from_be_bytes(reader.array()?);
    for _ in 0..count {
        std::str::from_utf8(reader.bin()?).map_err(|_| Malformed)?;
        validate_text_map(reader, depth)?;
    }
    Ok(())
}

fn validate_child_groups(reader: &mut Reader<'_>) -> Result<(), Malformed> {
    if reader.0.starts_with(&EMPTY_MAP) {
        reader.take(EMPTY_MAP.len())?;
        return Ok(());
    }
    let (term, rest) = Term::decode(reader.0).ok_or(Malformed)?;
    reader.0 = rest;
    let Term::Map(entries) = term else {
        return Err(Malformed);
    };
    for (_, group) in entries {
        ChildGroup::from_term(&group).ok_or(Malformed)?;
    }
    Ok(())
}

pub(super) fn validate(reader: &mut Reader<'_>) -> Result<(), Malformed> {
    for _ in 0..4 {
        optional_bin_slice(reader)?;
    }
    // `retention_ttl_ms`.
    reader.take(8)?;
    match reader.u8()? {
        0 | 2 => {}
        1 => {
            reader.take(8)?;
        }
        _ => return Err(Malformed),
    }
    // `history_hot_max_events` and `history_max_events`.
    reader.take(16)?;
    validate_text_map(reader, TERM_MAX_DEPTH)?;
    validate_state_meta(reader)?;
    let values_count = u32::from_be_bytes(reader.array()?);
    for _ in 0..values_count {
        reader.bin()?;
        reader.take(8)?;
        reader.bin()?;
    }
    // `payload_version`, `result_version`, `error_version`.
    reader.take(24)?;
    reader.optional_u64()?;
    reader.optional_u64()?;
    let signal_count = u32::from_be_bytes(reader.array()?);
    for _ in 0..signal_count {
        reader.bin()?;
        reader.bin()?;
    }
    validate_child_groups(reader)?;
    optional_bin_slice(reader)?;
    let indexed_count = u32::from_be_bytes(reader.array()?);
    for _ in 0..indexed_count {
        std::str::from_utf8(reader.bin()?).map_err(|_| Malformed)?;
    }
    if let Some(key) = optional_bin_slice(reader)? {
        std::str::from_utf8(key).map_err(|_| Malformed)?;
    }
    if let Some(bytes) = optional_bin_slice(reader)? {
        Governance::decode(bytes).ok_or(Malformed)?;
    }
    let refs_count = u32::from_be_bytes(reader.array()?);
    for _ in 0..refs_count {
        reader.bin()?;
        reader.bin()?;
    }
    let retained_count = u32::from_be_bytes(reader.array()?);
    for _ in 0..retained_count {
        reader.u8()?;
        reader.bin()?;
        reader.take(8)?;
        reader.bin()?;
    }
    // The payload reference, then the count of releases (ADR-048).
    let tail = reader.u8()?;
    if tail > 3 {
        return Err(Malformed);
    }
    if tail & 1 == 1 {
        reader.bin()?;
    }
    if tail & 2 == 2 {
        reader.take(8)?;
    }
    Ok(())
}
