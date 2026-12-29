//! What a member has left (ADR-060), as bytes.

use super::*;

#[test]
fn what_a_member_has_left_is_asked_and_told() {
    for (need, byte) in [(Need::None, 0), (Need::Soon, 1), (Need::Now, 2)] {
        let asked = encode_request(RECIPIENT, &Request::Left(need)).unwrap_or_default();
        assert_eq!(asked.get(16..), Some([12, byte].as_slice()));
        let read = decode_request(&asked);
        assert!(matches!(read, Ok((RECIPIENT, Request::Left(read))) if read == need));
    }
    let short = Left {
        memory: 2,
        disk: 5,
        small: true,
        large: false,
        room: Some(0x0102),
    };
    let bytes = encode_response(&Response::Left(short)).unwrap_or_default();
    assert_eq!(bytes, [12, 2, 5, 1, 0, 1, 0, 0, 0, 0, 0, 0, 1, 2]);
    for left in [short, Left::AMPLE, Left::NONE] {
        let bytes = encode_response(&Response::Left(left)).unwrap_or_default();
        let read = decode_response(&bytes);
        assert!(matches!(read, Ok(Response::Left(read)) if read == left));
    }
    assert!(decode_response(&[12, 0, 0, 1, 2, 0]).is_err());
    assert!(decode_response(&[12, 0, 0, 1, 1, 1]).is_err());
}
