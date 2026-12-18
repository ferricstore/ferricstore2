use super::credentials;

fn pair(user: &[u8], password: &[u8]) -> (Vec<u8>, Vec<u8>) {
    (user.to_vec(), password.to_vec())
}

#[test]
fn a_basic_header_gives_its_user_and_password() {
    // "default:" and "alice:secret".
    assert_eq!(
        credentials(b"Basic ZGVmYXVsdDo="),
        Some(pair(b"default", b""))
    );
    assert_eq!(
        credentials(b"Basic YWxpY2U6c2VjcmV0"),
        Some(pair(b"alice", b"secret"))
    );
    // The scheme in any case, and spaces around the token.
    assert_eq!(
        credentials(b"bAsIc   YWxpY2U6c2VjcmV0 "),
        Some(pair(b"alice", b"secret"))
    );
    // "u:p:q": the password keeps its colons.
    assert_eq!(credentials(b"Basic dTpwOnE="), Some(pair(b"u", b"p:q")));
    // 0xff 0xfe ":" 0x00: neither has to be text.
    assert_eq!(
        credentials(b"Basic //46AA=="),
        Some(pair(b"\xff\xfe", b"\x00"))
    );
}

#[test]
fn anything_else_gives_none() {
    for header in [
        &b""[..],
        b"Basic",
        b"Basic ",
        b"Bearer YWxpY2U6c2VjcmV0",
        b"BasicYWxpY2U6c2VjcmV0",
        // "alice": no colon.
        b"Basic YWxpY2U=",
        // ":secret": no user.
        b"Basic OnNlY3JldA==",
        // Not padded, and not base64.
        b"Basic YWxpY2U6c2VjcmV0Cg",
        b"Basic !!!!",
        // Two tokens.
        b"Basic YWxpY2U6c2VjcmV0 YWxpY2U6c2VjcmV0",
    ] {
        assert_eq!(
            credentials(header),
            None,
            "{}",
            String::from_utf8_lossy(header)
        );
    }
}
