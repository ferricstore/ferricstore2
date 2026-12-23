use super::{
    DirectCreateMany, MAX_FAST_ITEMS, MAX_PARTITION_KEY_BYTES, MAX_STATE_BYTES, MAX_TYPE_BYTES,
    compact_create_many_direct,
};

fn put_bin(out: &mut Vec<u8>, bytes: &[u8]) {
    let len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(bytes);
}

fn encode_header(tag: u8, flow_type: &[u8], state: &[u8], batch_pk: Option<&[u8]>) -> Vec<u8> {
    let mut out = vec![tag];
    put_bin(&mut out, flow_type);
    put_bin(&mut out, state);
    if tag == 0x96 {
        match batch_pk {
            Some(pk) => put_bin(&mut out, pk),
            None => out.extend_from_slice(&u32::MAX.to_be_bytes()),
        }
    }
    out.extend_from_slice(&1_000_i64.to_be_bytes());
    out.extend_from_slice(&2_000_i64.to_be_bytes());
    out.extend_from_slice(&[2, 0]);
    out
}

type CompactItem<'a> = (&'a [u8], Option<&'a [u8]>, &'a [u8]);

fn encode_compact(
    tag: u8,
    flow_type: &[u8],
    state: &[u8],
    batch_pk: Option<&[u8]>,
    items: &[CompactItem<'_>],
) -> Vec<u8> {
    let mut out = encode_header(tag, flow_type, state, batch_pk);
    let count = u32::try_from(items.len()).unwrap_or(u32::MAX);
    out.extend_from_slice(&count.to_be_bytes());
    for (id, pk, payload) in items {
        put_bin(&mut out, id);
        if tag == 0x9E {
            put_bin(&mut out, pk.unwrap_or_default());
        }
        put_bin(&mut out, payload);
    }
    out
}

#[test]
fn independent_compact_direct_falls_back_on_validation_limits_and_client_clock()
-> Result<(), String> {
    let (ok_type, ok_state, ok_pk) = (
        vec![b't'; MAX_TYPE_BYTES],
        vec![b's'; MAX_STATE_BYTES],
        vec![b'p'; MAX_PARTITION_KEY_BYTES],
    );
    let one = [(b"id1".as_slice(), Some(ok_pk.as_slice()), b"p".as_slice())];

    let fast = encode_compact(0x96, &ok_type, &ok_state, Some(&ok_pk), &one);
    assert!(matches!(
        compact_create_many_direct(&fast, false).map_err(|e| e.to_string())?,
        DirectCreateMany::Fast { .. }
    ));
    let fast_item_pk = encode_compact(0x9E, &ok_type, &ok_state, None, &one);
    assert!(matches!(
        compact_create_many_direct(&fast_item_pk, false).map_err(|e| e.to_string())?,
        DirectCreateMany::Fast { .. }
    ));

    let DirectCreateMany::Generic { batch } =
        compact_create_many_direct(&fast, true).map_err(|e| e.to_string())?
    else {
        return Err("expected Generic when client_clock is enabled".to_owned());
    };
    assert!(batch.independent && batch.now_ms == Some(1_000));

    let (over_type, over_state, over_pk) = (
        vec![b't'; MAX_TYPE_BYTES + 1],
        vec![b's'; MAX_STATE_BYTES + 1],
        vec![b'p'; MAX_PARTITION_KEY_BYTES + 1],
    );
    let bad_item = [(b"id1".as_slice(), Some(over_pk.as_slice()), b"p".as_slice())];
    let over_count = MAX_FAST_ITEMS + 1;
    let mut many = encode_header(0x90, b"jobs", b"queued", None);
    many.extend_from_slice(&u32::try_from(over_count).unwrap_or(u32::MAX).to_be_bytes());
    many.resize(many.len().saturating_add(over_count.saturating_mul(8)), 0);
    for body in [
        encode_compact(0x90, b"jobs", b"queued", None, &[]),
        encode_compact(0x90, &over_type, b"queued", None, &one),
        encode_compact(0x90, b"jobs", &over_state, None, &one),
        encode_compact(0x96, b"jobs", b"queued", Some(&over_pk), &one),
        encode_compact(0x9E, b"jobs", b"queued", None, &bad_item),
        many,
    ] {
        let DirectCreateMany::Generic { batch } =
            compact_create_many_direct(&body, false).map_err(|e| e.to_string())?
        else {
            return Err("expected Generic fallback".to_owned());
        };
        assert!(batch.independent);
    }
    Ok(())
}

#[test]
fn independent_compact_direct_falls_back_on_empty_type_state_or_partition_keys()
-> Result<(), String> {
    let one = [(b"id1".as_slice(), Some(b"p1".as_slice()), b"p".as_slice())];
    let empty_item_pk = [(b"id1".as_slice(), Some(b"".as_slice()), b"p".as_slice())];
    for (label, body) in [
        (
            "empty flow_type",
            encode_compact(0x90, b"", b"queued", None, &one),
        ),
        (
            "empty state",
            encode_compact(0x90, b"jobs", b"", None, &one),
        ),
        (
            "empty batch partition_key (0x96)",
            encode_compact(0x96, b"jobs", b"queued", Some(b""), &one),
        ),
        (
            "empty item partition_key (0x9E)",
            encode_compact(0x9E, b"jobs", b"queued", None, &empty_item_pk),
        ),
    ] {
        let DirectCreateMany::Generic { batch } =
            compact_create_many_direct(&body, false).map_err(|e| e.to_string())?
        else {
            return Err(format!("expected Generic fallback for {label}"));
        };
        assert!(batch.independent, "{label}");
        assert!(
            wf_application::commands::flow::create_many::from_compact(batch).is_err(),
            "from_compact should reject {label}"
        );
    }
    Ok(())
}
