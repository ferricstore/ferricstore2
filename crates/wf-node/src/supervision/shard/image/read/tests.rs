//! Items read from a source a window at a time.

use std::io::{self, Read};

use wf_application::commands::queue::Partition;

use super::super::encode_shared;
use super::{Items, PIECE, Unread};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// What it holds, a few bytes at a time.
struct Slow<'a>(&'a [u8]);

impl Read for Slow<'_> {
    fn read(&mut self, into: &mut [u8]) -> io::Result<usize> {
        let most = into.len().min(self.0.len()).min(70_001);
        let (now, rest) = self.0.split_at(most);
        into[..most].copy_from_slice(now);
        self.0 = rest;
        Ok(most)
    }
}

/// A source that breaks once it gave what it holds.
struct Broken<'a>(&'a [u8]);

impl Read for Broken<'_> {
    fn read(&mut self, into: &mut [u8]) -> io::Result<usize> {
        match Slow(self.0).read(into)? {
            0 => Err(io::Error::other("injected read failure")),
            read => {
                self.0 = &self.0[read..];
                Ok(read)
            }
        }
    }
}

/// The bytes of shared value `n`: two hundred thousand, and three million of
/// one in the middle.
fn value(n: u8) -> Vec<u8> {
    vec![n; if n == 40 { 3_000_000 } else { 200_000 }]
}

/// A section of a hundred shared values.
fn section() -> TestResult<Vec<u8>> {
    let partition = Partition::Auto(1);
    let values: Vec<Vec<u8>> = (0..100).map(value).collect();
    let entries: Vec<_> = values
        .iter()
        .map(|bytes| (&partition, b"ref".as_slice(), bytes.as_slice(), None))
        .collect();
    let mut out = Vec::new();
    encode_shared(&mut out, &entries).ok_or("not encoded")?;
    Ok(out)
}

#[test]
fn items_are_read_through_a_window() -> TestResult {
    let bytes = section()?;
    let mut source = Slow(&bytes);
    let mut items = Items::of(&mut source);
    assert_eq!(items.number(), Ok(100));
    let mut largest = 0;
    for n in 0..100 {
        let read = items.shared().map_err(|why| format!("item {n}: {why:?}"))?;
        assert!(read.bytes == value(n), "item {n} reads back changed");
        largest = largest.max(items.read.len());
    }
    assert_eq!(items.position(), u64::try_from(bytes.len())?);
    assert_eq!(items.at_end(), Ok(true));
    assert!(
        largest <= 6 * PIECE,
        "{largest} of {} bytes were in memory",
        bytes.len()
    );
    Ok(())
}

#[test]
fn an_item_cut_short_is_malformed_and_a_source_that_breaks_says_so() -> TestResult {
    let bytes = section()?;
    // Past what is read at first: five values are whole.
    let cut = &bytes[..PIECE + 100_000];
    for end in [Unread::Malformed, Unread::Unavailable] {
        let (mut short, mut broken) = (Slow(cut), Broken(cut));
        let source: &mut dyn Read = match end {
            Unread::Malformed => &mut short,
            Unread::Unavailable => &mut broken,
        };
        let mut items = Items::of(source);
        assert_eq!(items.number(), Ok(100));
        for n in 0..5 {
            assert!(items.shared().is_ok(), "value {n}");
        }
        assert_eq!(items.shared().err(), Some(end));
    }
    Ok(())
}
