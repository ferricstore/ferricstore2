use super::foreign;

#[test]
fn a_request_with_no_origin_is_not_from_another_site() {
    assert!(!foreign(None, Some(b"db.example.com:8080")));
    assert!(!foreign(None, None));
}

#[test]
fn the_request_s_own_host_is_not_another_site() {
    for (origin, host) in [
        (&b"http://localhost:8080"[..], &b"localhost:8080"[..]),
        (b"https://db.example.com", b"db.example.com"),
        (b"HTTPS://DB.Example.com:8443", b"db.example.COM:8443"),
        (b"http://[::1]:8080", b"[::1]:8080"),
    ] {
        assert!(
            !foreign(Some(origin), Some(host)),
            "{}",
            String::from_utf8_lossy(origin)
        );
    }
}

#[test]
fn any_other_origin_is_another_site() {
    for (origin, host) in [
        (&b"https://evil.example"[..], Some(&b"db.example.com"[..])),
        // Another port is another site.
        (b"http://localhost:3000", Some(b"localhost:8080")),
        (b"http://localhost", Some(b"localhost:8080")),
        // A page with no site of its own.
        (b"null", Some(b"localhost:8080")),
        (b"", Some(b"localhost:8080")),
        // Not an origin.
        (b"localhost:8080", Some(b"localhost:8080")),
        (b"http://localhost:8080/path", Some(b"localhost:8080")),
        (b"http://user@localhost:8080", Some(b"localhost:8080")),
        // No host to hold it against.
        (b"http://localhost:8080", None),
        (b"http://", Some(b"")),
    ] {
        assert!(
            foreign(Some(origin), host),
            "{}",
            String::from_utf8_lossy(origin)
        );
    }
}
