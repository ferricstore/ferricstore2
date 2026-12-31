//! Whom a request goes to and over which connection, and answers that are not
//! the store's.

use hyper::Uri;

use super::super::http::{host_of, may_be_plain};
use super::*;

/// S3 signs the host without a port that goes without saying, so it has to be
/// asked for it like that.
#[test]
fn a_host_is_named_as_it_is_signed() -> TestResult {
    for (uri, host) in [
        ("https://s3.example/a", "s3.example"),
        ("https://s3.example:443/a", "s3.example"),
        ("http://s3.example:80/a", "s3.example"),
        ("https://s3.example:80/a", "s3.example:80"),
        ("http://s3.example:9000/a", "s3.example:9000"),
        ("http://[::1]:9000/a", "[::1]:9000"),
        (
            "http://somebody:secret@s3.example:9000/a",
            "s3.example:9000",
        ),
    ] {
        assert_eq!(
            host_of(&uri.parse::<Uri>()?).as_deref(),
            Some(host),
            "{uri}"
        );
    }
    assert_eq!(host_of(&"/a".parse::<Uri>()?), None);
    Ok(())
}

#[test]
fn the_word_for_no_tls_is_any_that_the_library_takes() {
    for word in ["true", "TRUE", "1", "yes", "on", "y"] {
        assert!(may_be_plain(Some(word)), "{word}");
    }
    for word in [None, Some("false"), Some("0"), Some("maybe"), Some("")] {
        assert!(!may_be_plain(word), "{word:?}");
    }
}

/// A connection that was kept can be over by the time it is used, and the
/// store says so only then. Every call may be made twice.
#[test]
fn a_connection_that_ended_costs_no_call() -> TestResult {
    let (address, bucket) = bucket()?;
    let store = store(address)?;
    store.put("a", b"1".to_vec())?;
    held(&bucket).hang_up = 1;
    store.put("a", b"2".to_vec())?;
    held(&bucket).hang_up = 1;
    assert_eq!(store.read(&[whole("a")], SOON), [Ok(b"2".to_vec())]);
    held(&bucket).hang_up = 1;
    store.delete("a")?;
    assert!(held(&bucket).objects.is_empty());
    Ok(())
}

/// Where an instance has no role, or behind a wrong address, something answers
/// that there is no such thing. It does not speak of the object.
#[test]
fn only_the_store_says_that_an_object_is_missing() -> TestResult {
    let (address, bucket) = bucket()?;
    let store = store(address)?;
    let failed = StoreError::Failed("the store answered 404".to_owned());
    for body in ["", "<html>no such page</html>"] {
        held(&bucket).failing = vec![(404, body.to_owned()); 2];
        assert_eq!(store.delete("a"), Err(failed.clone()), "{body}");
        let read = store.read(&[whole("a")], SOON);
        assert_eq!(read, [Err(failed.clone())], "{body}");
    }
    Ok(())
}

/// The bucket itself would be made or deleted.
#[test]
fn an_object_has_a_name() -> TestResult {
    let (address, bucket) = bucket()?;
    let store = store(address)?;
    let failed = StoreError::Failed("an object needs a name".to_owned());
    for name in ["", "/"] {
        assert_eq!(store.put(name, Vec::new()), Err(failed.clone()));
        assert_eq!(store.delete(name), Err(failed.clone()));
        assert_eq!(store.read(&[whole(name)], SOON), [Err(failed.clone())]);
    }
    assert!(held(&bucket).asked.is_empty());
    Ok(())
}

#[test]
fn an_address_is_a_bucket_and_a_prefix() {
    let told = |url| address(url).ok();
    assert_eq!(told("s3://flows/a/b/"), Some(("flows", "a/b")));
    assert_eq!(told("s3://flows/"), Some(("flows", "")));
    for url in [
        "flows",
        "s3://",
        "s3:///a",
        "https://flows/a",
        "s3://flows/a//b",
        "s3://flows/../b",
        "s3://flows/a b",
        "s3://key:secret@flows/a",
        "s3://.",
        "s3://../a",
    ] {
        assert_eq!(told(url), None, "{url}");
    }
    // What somebody wrote there by mistake does not go to the log.
    let why = address("s3://key:secret@flows/a").map_err(|error| error.to_string());
    assert!(why.is_err_and(|why| !why.contains("secret")));
}
