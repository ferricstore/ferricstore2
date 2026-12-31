//! Private routing helpers against Python zlib and base64 vectors.

use super::{Partition, base64url_decode, base64url_nopad, base64url_valid, crc32, slot_for_tag};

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

#[test]
fn base64url_reads_only_the_form_it_writes() {
    let read = |text: &[u8]| {
        let bytes = base64url_decode(text);
        assert_eq!(bytes.is_some(), base64url_valid(text), "{text:?}");
        bytes
    };
    for bytes in [&b""[..], b"f", b"fo", b"foo", b"\xff\xfe\xfd\xfc"] {
        assert_eq!(
            read(base64url_nopad(bytes).as_bytes()),
            Some(bytes.to_vec())
        );
    }
    // The same bytes with bits behind the last one; a character too few; and
    // characters of another alphabet.
    for other in ["Zh", "Zm9", "__79_B", "Z", "Zm8=", "//79_A"] {
        assert_eq!(read(other.as_bytes()), None, "{other}");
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
