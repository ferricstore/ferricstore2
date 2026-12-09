use wf_domain::workflow::MAX_EXACT_MILLIS;
use wf_domain::workflow::admission::MAX_INLINE_BYTES;
use wf_types::bounds::MAX_RECORD_ID_BYTES;

use super::{append_empty_sections, check_image_parity};

fn put_bin(out: &mut Vec<u8>, bytes: &[u8]) {
    let len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(bytes);
}

struct RawRecord<'a> {
    id: &'a [u8],
    wf_type: &'a [u8],
    state: &'a [u8],
    version: u64,
    fence: u64,
    created_at: u64,
    updated_at: u64,
    next_run_at: Option<u64>,
    run_state: Option<&'a [u8]>,
    lease: Option<(&'a [u8], &'a [u8], u64)>,
    payload_tag: u8,
    payload_ondisk_len: u32,
    latest_kind: u8,
    latest_version: u64,
    latest_fence: u64,
    meta_bytes: &'a [u8],
    history_bytes: &'a [u8],
}

impl Default for RawRecord<'_> {
    fn default() -> Self {
        Self {
            id: b"f1",
            wf_type: b"job",
            state: b"queued",
            version: 1,
            fence: 0,
            created_at: 1_000,
            updated_at: 1_000,
            next_run_at: Some(1_000),
            run_state: None,
            lease: None,
            payload_tag: 0,
            payload_ondisk_len: 0,
            latest_kind: 0,
            latest_version: 1,
            latest_fence: 0,
            meta_bytes: &[0],
            history_bytes: &[0],
        }
    }
}

fn encode_raw_image(raw: &RawRecord<'_>) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&1_u64.to_be_bytes());
    put_bin(&mut out, b"__flow_auto__:0");
    put_bin(&mut out, raw.id);
    out.push(1);
    put_bin(&mut out, raw.wf_type);
    put_bin(&mut out, raw.state);
    for n in [raw.version, raw.fence, 0, raw.created_at, raw.updated_at] {
        out.extend_from_slice(&n.to_be_bytes());
    }
    match raw.next_run_at {
        None => out.push(0),
        Some(t) => {
            out.push(1);
            out.extend_from_slice(&t.to_be_bytes());
        }
    }
    match raw.run_state {
        None => out.push(0),
        Some(rs) => {
            out.push(1);
            put_bin(&mut out, rs);
        }
    }
    match raw.lease {
        None => out.push(0),
        Some((w, t, d)) => {
            out.push(1);
            put_bin(&mut out, w);
            put_bin(&mut out, t);
            out.extend_from_slice(&d.to_be_bytes());
        }
    }
    out.push(raw.payload_tag);
    if raw.payload_tag == 1 {
        put_bin(&mut out, b"p");
    } else if raw.payload_tag == 3 {
        out.extend_from_slice(&1_u64.to_be_bytes());
        out.extend_from_slice(&0_u64.to_be_bytes());
        out.extend_from_slice(&raw.payload_ondisk_len.to_be_bytes());
    }
    out.extend_from_slice(&[0, 0]);
    out.push(raw.latest_kind);
    out.extend_from_slice(&raw.latest_version.to_be_bytes());
    out.extend_from_slice(&raw.latest_fence.to_be_bytes());
    out.extend_from_slice(raw.meta_bytes);
    out.extend_from_slice(raw.history_bytes);
    append_empty_sections(&mut out);
    out
}

#[test]
fn core_domain_corruptions_match_decode_parity() -> Result<(), String> {
    let base = RawRecord::default();
    check_image_parity(&encode_raw_image(&base), true, "raw-base")?;

    let huge_id = vec![b'a'; MAX_RECORD_ID_BYTES + 1];
    let cases: [(&str, RawRecord<'_>, bool); 12] = [
        ("empty-id", RawRecord { id: b"", ..base }, false),
        (
            "huge-id",
            RawRecord {
                id: &huge_id,
                ..base
            },
            false,
        ),
        (
            "empty-type",
            RawRecord {
                wf_type: b"",
                ..base
            },
            false,
        ),
        ("empty-state", RawRecord { state: b"", ..base }, false),
        (
            "version-0",
            RawRecord {
                version: 0,
                latest_version: 0,
                ..base
            },
            false,
        ),
        (
            "latest-version-mismatch",
            RawRecord {
                latest_version: 2,
                ..base
            },
            false,
        ),
        (
            "latest-fence-mismatch",
            RawRecord {
                latest_fence: 1,
                ..base
            },
            false,
        ),
        (
            "created-too-large",
            RawRecord {
                created_at: MAX_EXACT_MILLIS + 1,
                ..base
            },
            false,
        ),
        (
            "updated-too-large",
            RawRecord {
                updated_at: MAX_EXACT_MILLIS + 1,
                ..base
            },
            false,
        ),
        (
            "empty-run-state",
            RawRecord {
                run_state: Some(b""),
                ..base
            },
            false,
        ),
        (
            "terminal-next-run-completed",
            RawRecord {
                state: b"completed",
                latest_kind: 4,
                next_run_at: Some(1_000),
                ..base
            },
            false,
        ),
        (
            "terminal-next-run-created-ok",
            RawRecord {
                state: b"completed",
                latest_kind: 0,
                next_run_at: Some(1_000),
                ..base
            },
            true,
        ),
    ];
    for (label, spec, expected) in cases {
        check_image_parity(&encode_raw_image(&spec), expected, label)?;
    }
    Ok(())
}

#[test]
fn lease_corruptions_match_decode_parity() -> Result<(), String> {
    let base = RawRecord::default();
    let cases: [(&str, RawRecord<'_>, bool); 5] = [
        (
            "lease-non-running",
            RawRecord {
                lease: Some((b"w", b"t", 1_000)),
                ..base
            },
            false,
        ),
        (
            "lease-empty-worker",
            RawRecord {
                state: b"running",
                lease: Some((b"", b"t", 1_000)),
                ..base
            },
            false,
        ),
        (
            "lease-empty-token",
            RawRecord {
                state: b"running",
                lease: Some((b"w", b"", 1_000)),
                ..base
            },
            false,
        ),
        (
            "lease-deadline-too-large",
            RawRecord {
                state: b"running",
                next_run_at: Some(MAX_EXACT_MILLIS + 1),
                lease: Some((b"w", b"t", MAX_EXACT_MILLIS + 1)),
                ..base
            },
            false,
        ),
        (
            "lease-deadline-mismatch",
            RawRecord {
                state: b"running",
                next_run_at: Some(2_000),
                lease: Some((b"w", b"t", 1_000)),
                ..base
            },
            false,
        ),
    ];
    for (label, spec, expected) in cases {
        check_image_parity(&encode_raw_image(&spec), expected, label)?;
    }
    Ok(())
}

#[test]
fn tag_corruptions_match_decode_parity() -> Result<(), String> {
    let base = RawRecord::default();
    let oversize = u32::try_from(MAX_INLINE_BYTES + 1).unwrap_or(u32::MAX);
    let cases: [(&str, RawRecord<'_>, bool); 6] = [
        (
            "payload-shared-tag",
            RawRecord {
                payload_tag: 2,
                ..base
            },
            false,
        ),
        (
            "payload-the-flows-tag",
            RawRecord {
                payload_tag: 4,
                ..base
            },
            false,
        ),
        (
            "payload-ondisk-oversize",
            RawRecord {
                payload_tag: 3,
                payload_ondisk_len: oversize,
                ..base
            },
            false,
        ),
        (
            "invalid-latest-kind",
            RawRecord {
                latest_kind: 14,
                ..base
            },
            false,
        ),
        (
            "invalid-meta-tag",
            RawRecord {
                meta_bytes: &[2],
                ..base
            },
            false,
        ),
        (
            "invalid-history-tag",
            RawRecord {
                history_bytes: &[2],
                ..base
            },
            false,
        ),
    ];
    for (label, spec, expected) in cases {
        check_image_parity(&encode_raw_image(&spec), expected, label)?;
    }
    Ok(())
}

#[test]
fn meta_and_history_corruptions_match_decode_parity() -> Result<(), String> {
    let base = RawRecord::default();
    let mut bad_hist = vec![1_u8, 0, 0, 0, 1, 17];
    bad_hist.extend_from_slice(&[0_u8; 40]);
    check_image_parity(
        &encode_raw_image(&RawRecord {
            history_bytes: &bad_hist,
            ..base
        }),
        false,
        "history-bad-kind",
    )?;

    let mut bad_utf8_meta = vec![1_u8, 0, 0, 0, 0];
    bad_utf8_meta.extend_from_slice(&0_u64.to_be_bytes());
    bad_utf8_meta.push(0);
    bad_utf8_meta.extend_from_slice(&0_u64.to_be_bytes());
    bad_utf8_meta.extend_from_slice(&0_u64.to_be_bytes());
    bad_utf8_meta.extend_from_slice(&[6, 0, 0, 0, 1, 0, 0, 0, 1, 0xFF, 0]);
    check_image_parity(
        &encode_raw_image(&RawRecord {
            meta_bytes: &bad_utf8_meta,
            ..base
        }),
        false,
        "meta-bad-utf8-attr-key",
    )?;

    let mut deep_meta = vec![1_u8, 0, 0, 0, 0];
    deep_meta.extend_from_slice(&0_u64.to_be_bytes());
    deep_meta.push(0);
    deep_meta.extend_from_slice(&0_u64.to_be_bytes());
    deep_meta.extend_from_slice(&0_u64.to_be_bytes());
    deep_meta.extend_from_slice(&[6, 0, 0, 0, 1, 0, 0, 0, 1, b'k']);
    for _ in 0..32 {
        deep_meta.extend_from_slice(&[5, 0, 0, 0, 1]);
    }
    deep_meta.push(0);
    check_image_parity(
        &encode_raw_image(&RawRecord {
            meta_bytes: &deep_meta,
            ..base
        }),
        false,
        "meta-term-too-deep",
    )
}
