//! The bytes that end a Flow's fields (ADR-048, ADR-068).

use wf_application::commands::flow::record::{FlowMeta, FromPack};

use super::super::super::command::Reader;
use super::Kept;

/// A Flow that was never released is written as before ADR-048; one that was
/// says so where an earlier release reads only 0 or 1.
#[test]
fn a_count_of_releases_is_written_only_when_there_is_one() -> Result<(), String> {
    let encoded = |meta: &FlowMeta| -> Result<Vec<u8>, String> {
        let mut out = Vec::new();
        super::encode(&mut out, meta, Kept::Resident, true).ok_or("encode")?;
        Ok(out)
    };
    let plain = FlowMeta::default();
    let named = FlowMeta {
        payload_ref: Some(b"ref:p".to_vec()),
        ..FlowMeta::default()
    };
    let count = 7_u64.to_be_bytes();
    for (meta, last, counted) in [
        (plain, vec![0_u8], 2_u8),
        (named, [&[1, 0, 0, 0, 5][..], b"ref:p"].concat(), 3),
    ] {
        let without = encoded(&meta)?;
        let shared = without
            .strip_suffix(last.as_slice())
            .ok_or("the reference is not last")?;
        let with = encoded(&FlowMeta {
            releases: 7,
            ..meta.clone()
        })?;
        let tail = last.get(1..).unwrap_or_default();
        assert_eq!(with, [shared, &[counted], tail, &count].concat());
        for (bytes, releases) in [(&without, 0), (&with, 7)] {
            let mut reader = Reader(bytes);
            let decoded = super::decode(&mut reader).map_err(|_| "decode")?;
            assert_eq!(decoded.releases, releases);
            assert_eq!(decoded.payload_ref, meta.payload_ref);
            assert_eq!(reader.0, b"");
        }
    }
    Ok(())
}

/// One that was restored says from which pack, after the rest, where a release
/// before it reads no more than 3.
#[test]
fn the_pack_of_a_restored_flow_is_written_last() -> Result<(), String> {
    for (payload_ref, releases, tail) in [
        (None, 0, 4_u8),
        (Some(b"ref:p".to_vec()), 0, 5),
        (None, 7, 6),
        (Some(b"ref:p".to_vec()), 7, 7),
    ] {
        let meta = FlowMeta {
            payload_ref: payload_ref.clone(),
            releases,
            from_pack: Some(Box::new(FromPack {
                pack: b"01a2".to_vec(),
                version: 9,
            })),
            ..FlowMeta::default()
        };
        let mut bytes = Vec::new();
        super::encode(&mut bytes, &meta, Kept::Resident, true).ok_or("encode")?;
        let reference = payload_ref.map_or(Vec::new(), |name| {
            [&[0, 0, 0, 5][..], name.as_slice()].concat()
        });
        let count = if releases > 0 {
            releases.to_be_bytes().to_vec()
        } else {
            Vec::new()
        };
        let pack = [&[0, 0, 0, 4][..], b"01a2", &9_u64.to_be_bytes()].concat();
        let end = [vec![tail], reference, count, pack].concat();
        assert!(bytes.ends_with(&end), "{tail}: {bytes:?}");
        let mut reader = Reader(&bytes);
        let decoded = super::decode(&mut reader).map_err(|_| "decode")?;
        assert_eq!((decoded, reader.0), (meta, &b""[..]));
    }
    Ok(())
}
