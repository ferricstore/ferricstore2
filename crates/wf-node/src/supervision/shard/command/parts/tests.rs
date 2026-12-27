//! Parts hold every record once, in order, and take no more than they may
//! unless one record does; a group in several is what it was, in order.

use wf_application::commands::queue::Partition;

use super::super::Logged;
use super::{framed_parts, part_ends, split_groups};

fn record(n: u8, length: usize) -> Vec<u8> {
    vec![n; length]
}

/// Records of these lengths, framed one after another.
fn framed(records: &[Vec<u8>]) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    for record in records {
        out.extend_from_slice(&u32::try_from(record.len()).ok()?.to_be_bytes());
        out.extend_from_slice(record);
    }
    Some(out)
}

fn varied() -> Vec<Vec<u8>> {
    let lengths = [0, 10, 96, 97, 3, 500, 1, 50, 50, 46, 0, 0, 200];
    (0_u8..)
        .zip(lengths)
        .map(|(n, length)| record(n, length))
        .collect()
}

#[test]
fn a_round_is_cut_between_records_into_parts_of_at_most_so_many_bytes() -> Result<(), String> {
    let records = varied();
    let whole = framed(&records).ok_or("not framed")?;
    let ends = part_ends(&whole, 100).ok_or("not records")?;
    assert_eq!(ends.last(), Some(&whole.len()));
    let mut start = 0;
    let mut parts = Vec::new();
    for end in ends {
        let part = whole.get(start..end).ok_or("ends out of order")?;
        parts.push(part.to_vec());
        start = end;
    }
    assert_eq!(parts.concat(), whole);
    // The same records after a prefix, encoded one by one.
    let same = framed_parts(b"", &records, 100).ok_or("not framed")?;
    assert_eq!(parts, same);
    for part in &parts {
        let alone = part_ends(part, usize::MAX).map(|ends| ends.len()) == Some(1);
        assert!(alone && (part.len() <= 100 || single(part)), "{part:?}");
    }
    // Two neighbours that fit together are never in two parts.
    for pair in parts.windows(2) {
        assert!(pair.concat().len() > 100, "{pair:?}");
    }
    Ok(())
}

/// Whether `part` holds one record.
fn single(part: &[u8]) -> bool {
    part.split_first_chunk::<4>().is_some_and(|(length, rest)| {
        usize::try_from(u32::from_be_bytes(*length)) == Ok(rest.len())
    })
}

#[test]
fn every_part_starts_with_the_prefix_and_counts_it() -> Result<(), String> {
    let records = vec![record(1, 40); 5];
    let parts = framed_parts(b"123456789", &records, 97).ok_or("not framed")?;
    let lengths: Vec<usize> = parts.iter().map(Vec::len).collect();
    assert_eq!(lengths, [97, 97, 53]);
    assert!(parts.iter().all(|part| part.starts_with(b"123456789")));
    Ok(())
}

#[test]
fn what_is_not_whole_records_has_no_parts() -> Result<(), String> {
    let whole = framed(&varied()).ok_or("not framed")?;
    let cut = whole.len().checked_sub(1).ok_or("nothing framed")?;
    assert_eq!(part_ends(whole.get(..cut).unwrap_or(&[]), 100), None);
    assert_eq!(part_ends(&[0, 0], 100), None);
    assert_eq!(part_ends(&[], 100), Some(Vec::new()));
    Ok(())
}

fn put(n: u8, length: usize) -> Logged {
    Logged::Put {
        partition: Partition::parse(b"tenant"),
        image: record(n, length),
    }
}

#[test]
fn only_a_group_too_large_for_one_record_goes_in_several() -> Result<(), String> {
    let small = Logged::Group(vec![put(1, 100), put(2, 100)]);
    let large: Vec<Logged> = (3..13).map(|n| put(n, 200)).collect();
    let logged = vec![
        put(0, 5_000),
        small.clone(),
        Logged::Group(large.clone()),
        put(20, 1),
    ];
    let split = split_groups(logged.clone(), 1_000).ok_or("not split")?;
    let (first, rest) = split.split_at_checked(2).ok_or("too few")?;
    assert_eq!(first, [put(0, 5_000), small]);
    let (last, groups) = rest.split_last().ok_or("too few")?;
    assert_eq!(*last, put(20, 1));
    assert!(groups.len() > 1);
    let mut changes = Vec::new();
    for group in groups {
        assert!(group.encoded_len().is_some_and(|length| length <= 1_000));
        let Logged::Group(part) = group else {
            return Err("not a group".into());
        };
        changes.extend(part.clone());
    }
    assert_eq!(changes, large);
    // One that fits stays as it is.
    assert_eq!(split_groups(logged.clone(), 10_000), Some(logged));
    Ok(())
}
