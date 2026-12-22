//! The level a body names: none while every shard stored the oldest forms
//! only, and the newest any of them stored otherwise.

use wf_consensus::group::{NEWEST, OLDEST, RELEASES};

use super::{Captured, LEVELLED, VERSION, encode_header, parse};

/// The body of a snapshot whose shards stored forms of `levels`.
fn body(levels: &[u16]) -> Option<Vec<u8>> {
    let captured: Vec<Captured> = levels
        .iter()
        .map(|&level| Captured {
            image: vec![7; 3],
            chunks: Vec::new(),
            low_hour: 0,
            level,
        })
        .collect();
    let (mut body, lengths) = encode_header(5, &[(1, 2)], &captured).ok()?;
    for (length, part) in lengths.iter().zip(&captured) {
        body.extend_from_slice(length);
        body.extend_from_slice(&part.image);
    }
    Some(body)
}

/// The level `body` names, read back with everything else in place.
fn level(body: &[u8]) -> Option<u16> {
    let read = parse(body)?;
    let whole = read.base == 5 && read.named == [(1, 2)] && read.images == [[7; 3]; 2];
    whole.then_some(read.level)
}

#[test]
fn a_body_names_the_newest_level_a_shard_stored() {
    for (levels, version, newest) in [
        ([OLDEST, OLDEST], VERSION, OLDEST),
        ([OLDEST, RELEASES], LEVELLED, RELEASES),
        ([RELEASES, OLDEST], LEVELLED, RELEASES),
    ] {
        let body = body(&levels).unwrap_or_default();
        assert_eq!(body.first(), Some(&version), "{levels:?}");
        assert_eq!(level(&body), Some(newest), "{levels:?}");
    }
}

#[test]
fn a_body_of_a_level_or_version_this_release_does_not_read_is_refused() {
    let newer = body(&[NEWEST.saturating_add(1); 2]).unwrap_or_default();
    assert_eq!(newer.first(), Some(&LEVELLED));
    assert!(parse(&newer).is_none());
    let mut unknown = body(&[RELEASES; 2]).unwrap_or_default();
    if let Some(version) = unknown.first_mut() {
        *version = LEVELLED.saturating_add(1);
    }
    assert!(parse(&unknown).is_none());
}
