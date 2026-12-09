//! Private routing helpers against Python zlib and base64 vectors.

use super::{Partition, base64url_nopad, crc32, slot_for_tag};

#[test]
fn crc32_matches_zlib() {
    assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
    assert_eq!(crc32(b""), 0);
}

#[test]
fn base64url_has_no_padding_and_the_url_alphabet() {
    for (input, expected) in [
        (&b""[..], ""),
        (b"f", "Zg"),
        (b"fo", "Zm8"),
        (b"foo", "Zm9v"),
        (b"\xff\xfe\xfd\xfc", "__79_A"),
    ] {
        assert_eq!(base64url_nopad(input), expected);
    }
}

/// An auto bucket's name is built once (ADR-015): two reads give the same
/// bytes in memory, so encoding a record or a reply copies and formats no
/// name; its slot is the one its tag routes to.
#[test]
fn an_auto_bucket_s_name_and_slot_are_built_once() {
    let partition = Partition::Auto(7);
    let (first, second) = (partition.name(), partition.name());
    assert_eq!(first, b"__flow_auto__:7");
    assert!(std::ptr::eq(first.as_ptr(), second.as_ptr()));
    for bucket in 0..=u8::MAX {
        let tag = format!("fa:{bucket}");
        assert_eq!(
            Partition::Auto(bucket).slot(),
            slot_for_tag(tag.as_bytes()),
            "{bucket}"
        );
        let name = format!("__flow_auto__:{bucket}");
        assert_eq!(Partition::Auto(bucket).name(), name.as_bytes(), "{bucket}");
    }
}

/// A key routes by its hash tag when it has a non-empty one, else by all of
/// it, as Redis Cluster and the Elixir server route keys (ADR-036).
#[test]
fn a_key_routes_by_its_hash_tag() {
    use super::slot_for_key;
    assert_eq!(slot_for_key(b"user:{42}:name"), slot_for_tag(b"42"));
    assert_eq!(slot_for_key(b"{42}"), slot_for_tag(b"42"));
    assert_eq!(slot_for_key(b"a{b}{c}"), slot_for_tag(b"b"));
    assert_eq!(slot_for_key(b"{}x"), slot_for_tag(b"{}x"));
    assert_eq!(slot_for_key(b"{x"), slot_for_tag(b"{x"));
    assert_eq!(slot_for_key(b"plain"), slot_for_tag(b"plain"));
    assert_eq!(slot_for_key(b"{a}b"), slot_for_key(b"{a}c"));
}
