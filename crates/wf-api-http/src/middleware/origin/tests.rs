use super::{FOREIGN, UNKNOWN, foreign, known, turns_away};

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

#[test]
fn only_the_listener_s_host_answers_under_an_address_or_localhost() {
    for host in [
        &b"127.0.0.1"[..],
        b"127.0.0.1:8080",
        b"10.20.30.40:65535",
        b"[::1]",
        b"[::1]:8080",
        b"[2001:db8::7]:8080",
        b"localhost",
        b"LOCALHOST:8080",
    ] {
        assert!(known(host, &[]), "{}", String::from_utf8_lossy(host));
    }
}

#[test]
fn any_other_name_can_be_pointed_at_the_listener() {
    for host in [
        &b"attacker.example"[..],
        b"attacker.example:8080",
        // A name is not the address or the word it starts or ends with.
        b"127.0.0.1.attacker.example",
        b"localhost.attacker.example:8080",
        b"attacker.localhost",
        b"localhost.",
        b"notlocalhost",
        // Not addresses as a browser sends them.
        b"127.1",
        b"0x7f.0.0.1",
        b"2130706433",
        b"::1",
        b"[::1",
        b"[::1]8080",
        b"[localhost]",
        b"[127.0.0.1]",
        b"",
        b":8080",
        b"\xff\xfe",
    ] {
        assert!(!known(host, &[]), "{}", String::from_utf8_lossy(host));
    }
}

#[test]
fn a_name_the_settings_allow_is_known_whatever_its_case_and_port() {
    let allowed = ["db.example.com".to_owned(), "Console.Internal".to_owned()];
    for host in [
        &b"db.example.com"[..],
        b"DB.Example.Com:8080",
        b"console.internal:9090",
    ] {
        assert!(known(host, &allowed), "{}", String::from_utf8_lossy(host));
    }
    for host in [
        &b"db.example.com.attacker.example"[..],
        b"attacker.db.example.com",
        b"example.com",
        b"db.example.com.",
    ] {
        assert!(!known(host, &allowed), "{}", String::from_utf8_lossy(host));
    }
}

#[test]
fn a_page_is_turned_away_for_another_site_or_an_unknown_name() {
    let allowed = ["db.example.com".to_owned()];
    let plain = |origin: &'static [u8], host: &'static [u8]| {
        turns_away(Some(origin), Some(host), false, &allowed)
    };
    assert_eq!(plain(b"http://localhost:8080", b"localhost:8080"), None);
    assert_eq!(plain(b"http://db.example.com", b"db.example.com"), None);
    assert_eq!(
        plain(b"https://evil.example", b"localhost:8080"),
        Some(FOREIGN)
    );
    assert_eq!(
        plain(b"http://evil.example:8080", b"evil.example:8080"),
        Some(UNKNOWN)
    );
    // Another site is said first: a known name does not make it this one.
    assert_eq!(
        plain(b"http://evil.example", b"db.example.com"),
        Some(FOREIGN)
    );
    assert_eq!(
        turns_away(Some(b"http://a.example"), None, false, &[]),
        Some(FOREIGN)
    );
}

#[test]
fn through_tls_the_certificate_has_named_the_listener() {
    let secure = |origin: &'static [u8], host: &'static [u8]| {
        turns_away(Some(origin), Some(host), true, &[])
    };
    assert_eq!(secure(b"https://db.example.com", b"db.example.com"), None);
    // Another site is still another site.
    assert_eq!(
        secure(b"https://evil.example", b"db.example.com"),
        Some(FOREIGN)
    );
}

#[test]
fn a_request_from_no_page_is_never_turned_away() {
    for secure in [false, true] {
        assert_eq!(
            turns_away(None, Some(b"db.internal.example:8080"), secure, &[]),
            None
        );
        assert_eq!(turns_away(None, None, secure, &[]), None);
    }
}
