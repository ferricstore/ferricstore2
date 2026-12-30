//! A command passed on to the leader (ADR-064), as bytes.

use super::*;

#[test]
fn a_command_passed_on_is_asked_and_told() {
    let asked = encode_request(RECIPIENT, &Request::Asked(b"ab".to_vec())).unwrap_or_default();
    let bytes = [13, 0, 0, 0, 2, b'a', b'b'];
    assert_eq!(asked.get(16..), Some(bytes.as_slice()));
    let read = decode_request(&asked);
    assert!(matches!(read, Ok((RECIPIENT, Request::Asked(read))) if read == b"ab"));

    let told = encode_response(&Response::Told(b"ab".to_vec())).unwrap_or_default();
    assert_eq!(told, bytes);
    assert!(matches!(decode_response(&told), Ok(Response::Told(read)) if read == b"ab"));

    let short = asked.get(..asked.len() - 1).unwrap_or_default();
    assert!(decode_request(short).is_err());
    assert!(decode_request(&[asked.as_slice(), b"c"].concat()).is_err());
    assert!(decode_response(told.get(..told.len() - 1).unwrap_or_default()).is_err());
}
