//! A round in parts (ADR-055): the log takes so many bytes at once, and a
//! round may have more. Its records go in order in as many parts as they
//! need. A group of changes is one record; one larger than a part goes as
//! several groups, each as it stands, in order: only what no client asked for
//! is that large (the children a closed parent cancels), and the change that
//! says it is done comes last.

use super::Logged;

/// A group's tag and count.
const GROUP_HEAD: usize = 5;

/// `logged` with every group larger than `max_bytes` in several.
pub(super) fn split_groups(logged: Vec<Logged>, max_bytes: usize) -> Option<Vec<Logged>> {
    let large = |change: &Logged| {
        matches!(change, Logged::Group(_))
            && change.encoded_len().is_none_or(|length| length > max_bytes)
    };
    if !logged.iter().any(large) {
        return Some(logged);
    }
    let mut out = Vec::with_capacity(logged.len());
    for change in logged {
        match change {
            Logged::Group(changes) => split_group(changes, max_bytes, &mut out)?,
            other => out.push(other),
        }
    }
    Some(out)
}

fn split_group(changes: Vec<Logged>, max_bytes: usize, out: &mut Vec<Logged>) -> Option<()> {
    let mut part = Vec::new();
    let mut bytes = GROUP_HEAD;
    for change in changes {
        let size = change.encoded_len()?.checked_add(4)?;
        if !part.is_empty() && bytes.saturating_add(size) > max_bytes {
            out.push(Logged::Group(std::mem::take(&mut part)));
            bytes = GROUP_HEAD;
        }
        bytes = bytes.saturating_add(size);
        part.push(change);
    }
    out.push(Logged::Group(part));
    Some(())
}

/// Where `framed` records, each a `u32` length and its bytes, end their parts
/// of at most `max_bytes`; a larger record is a part alone. `None` when they
/// are not whole records.
pub(crate) fn part_ends(framed: &[u8], max_bytes: usize) -> Option<Vec<usize>> {
    let mut ends = Vec::new();
    let mut rest = framed;
    let (mut start, mut end) = (0_usize, 0_usize);
    while let Some((prefix, tail)) = rest.split_first_chunk::<4>() {
        let length = usize::try_from(u32::from_be_bytes(*prefix)).ok()?;
        let (_, after) = tail.split_at_checked(length)?;
        let next = end.checked_add(length.checked_add(4)?)?;
        if end > start && next.saturating_sub(start) > max_bytes {
            ends.push(end);
            start = end;
        }
        end = next;
        rest = after;
    }
    if !rest.is_empty() {
        return None;
    }
    if end > start {
        ends.push(end);
    }
    Some(ends)
}

/// `records` framed, in parts of at most `max_bytes`, each after `prefix`.
pub(crate) fn framed_parts(
    prefix: &[u8],
    records: &[Vec<u8>],
    max_bytes: usize,
) -> Option<Vec<Vec<u8>>> {
    let mut parts = Vec::new();
    let mut rest = records;
    while !rest.is_empty() {
        let mut bytes = prefix.len();
        let mut count = 0_usize;
        for record in rest {
            let next = bytes.checked_add(record.len())?.checked_add(4)?;
            if count > 0 && next > max_bytes {
                break;
            }
            bytes = next;
            count = count.saturating_add(1);
        }
        let (taken, after) = rest.split_at_checked(count)?;
        let mut part = Vec::with_capacity(bytes);
        part.extend_from_slice(prefix);
        for record in taken {
            part.extend_from_slice(&u32::try_from(record.len()).ok()?.to_be_bytes());
            part.extend_from_slice(record);
        }
        parts.push(part);
        rest = after;
    }
    Some(parts)
}

#[cfg(test)]
mod tests;
