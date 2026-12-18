use super::{decode, encode};

fn text(bytes: &[u8]) -> String {
    let mut out = Vec::new();
    encode(bytes, &mut out);
    String::from_utf8_lossy(&out).into_owned()
}

#[test]
fn the_rfc_4648_vectors_encode_and_decode() {
    for (bytes, encoded) in [
        (&b""[..], ""),
        (b"f", "Zg=="),
        (b"fo", "Zm8="),
        (b"foo", "Zm9v"),
        (b"foob", "Zm9vYg=="),
        (b"fooba", "Zm9vYmE="),
        (b"foobar", "Zm9vYmFy"),
        (&[0xFB, 0xFF, 0xFE], "+//+"),
    ] {
        assert_eq!(text(bytes), encoded);
        assert_eq!(decode(encoded.as_bytes()).as_deref(), Some(bytes));
    }
}

#[test]
fn every_byte_value_round_trips_at_every_length() {
    let all: Vec<u8> = (0..=255).collect();
    for length in 0..all.len() {
        let bytes = all.get(..length).unwrap_or_default();
        assert_eq!(decode(text(bytes).as_bytes()).as_deref(), Some(bytes));
    }
}

#[test]
fn what_elixir_refuses_is_refused() {
    for bad in [
        "Zg",     // no padding
        "Zg=",    // short padding
        "Zm9v\n", // a line break
        "Zm 9v",  // a space
        "Zm9-",   // the URL alphabet
        "Zm9_", "=Zm9",     // padding first
        "Zg==Zg==", // padding inside
        "Z===",     // too much padding
        "Zm=v",     // padding before a letter
    ] {
        assert_eq!(decode(bad.as_bytes()), None, "{bad:?}");
    }
}
