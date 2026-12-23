//! Parted streams (ADR-023): a store without parts sends its snapshot as
//! inline items, which a leader's sink writes back as they were; a part
//! sent becomes one of the sink's, and a held part it no longer keeps
//! fails the fetch.

use std::io::{self, Cursor, Read, Write};
use std::sync::{Arc, Mutex};

use wf_ports::consensus::log::{ConsensusLogError, SnapshotSink, SnapshotSource, SnapshotWrite};

use super::{InlineParted, Mirror, PartedSink};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

struct Bytes(Cursor<Vec<u8>>, u64);

impl Read for Bytes {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.0.read(buffer)
    }
}

impl SnapshotSource for Bytes {
    fn length(&self) -> u64 {
        self.1
    }
}

/// What a sink was given: inline bytes, and the parts it wrote or named.
#[derive(Default)]
struct Written {
    bytes: Vec<u8>,
    parts: Vec<Vec<u8>>,
    named: Vec<u64>,
}

struct Recording(Arc<Mutex<Written>>, Vec<u64>);

impl Write for Recording {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0
            .lock()
            .map_err(|_| io::Error::other("poisoned"))?
            .bytes
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl SnapshotWrite for Recording {
    fn part(&mut self, bytes: &[u8]) -> io::Result<Option<u64>> {
        let mut written = self.0.lock().map_err(|_| io::Error::other("poisoned"))?;
        written.parts.push(bytes.to_vec());
        Ok(Some(
            u64::try_from(written.parts.len()).map_err(io::Error::other)? + 100,
        ))
    }

    fn reuse(&mut self, id: u64) -> io::Result<bool> {
        let kept = self.1.contains(&id);
        if kept {
            self.0
                .lock()
                .map_err(|_| io::Error::other("poisoned"))?
                .named
                .push(id);
        }
        Ok(kept)
    }
}

impl SnapshotSink for Recording {
    fn finish(self: Box<Self>) -> Result<u64, ConsensusLogError> {
        Ok(0)
    }
}

/// Feeds `stream` to a parted sink over a recording sink keeping `kept`,
/// holding `held`, in writes of `chunk` bytes.
fn feed(
    stream: &[u8],
    (held, kept): (Mirror, Vec<u64>),
    chunk: usize,
) -> TestResult<(Written, Mirror)> {
    let written = Arc::new(Mutex::new(Written::default()));
    let named = Arc::new(Mutex::new(Mirror::new()));
    let mut sink = Box::new(PartedSink::new(
        Box::new(Recording(Arc::clone(&written), kept)),
        held,
        Arc::clone(&named),
        u64::try_from(stream.len())?,
    ));
    for piece in stream.chunks(chunk) {
        sink.write_all(piece)?;
    }
    sink.finish()?;
    let written = std::mem::take(&mut *written.lock().map_err(|_| "poisoned")?);
    let named = std::mem::take(&mut *named.lock().map_err(|_| "poisoned")?);
    Ok((written, named))
}

#[test]
fn a_snapshot_sent_as_inline_items_is_written_back_as_it_was() -> TestResult {
    let snapshot: Vec<u8> = (0..3 * 1024 * 1024 + 7_u32)
        .map(|at| u8::try_from(at % 251).unwrap_or(0))
        .collect();
    let length = u64::try_from(snapshot.len())?;
    let mut parted = InlineParted::new(Box::new(Bytes(Cursor::new(snapshot.clone()), length)))?;
    let mut stream = Vec::new();
    parted.read_to_end(&mut stream)?;
    assert_eq!(parted.length(), u64::try_from(stream.len())?);
    for chunk in [1, 7, 64 * 1024] {
        let (written, named) = feed(&stream, (Mirror::new(), Vec::new()), chunk)?;
        assert_eq!(written.bytes, snapshot, "in writes of {chunk}");
        assert!(written.parts.is_empty() && named.is_empty());
    }
    Ok(())
}

#[test]
fn sent_parts_become_the_sink_s_and_held_ones_are_named_again() -> TestResult {
    let mut stream = vec![0, 0, 0, 0, 2];
    stream.extend_from_slice(b"hi");
    stream.push(2);
    stream.extend_from_slice(&7_u64.to_be_bytes());
    stream.extend_from_slice(&3_u64.to_be_bytes());
    stream.extend_from_slice(b"new");
    stream.push(1);
    stream.extend_from_slice(&5_u64.to_be_bytes());
    let held = Mirror::from([(5, 55)]);
    for chunk in [1, 3, 100] {
        let (written, named) = feed(&stream, (held.clone(), vec![55]), chunk)?;
        assert_eq!(written.bytes, b"hi");
        assert_eq!(written.parts, vec![b"new".to_vec()]);
        assert_eq!(written.named, vec![55]);
        assert_eq!(named, Mirror::from([(7, 101), (5, 55)]));
    }
    // A held part the sink no longer keeps fails the fetch.
    assert!(feed(&stream, (held, Vec::new()), 100).is_err());
    Ok(())
}

#[test]
fn parted_sink_rejects_oversized_part_and_inline_lengths_without_allocating() {
    // PART header claiming u64::MAX bytes in a 17-byte stream must fail before allocating.
    let mut huge_part = vec![2];
    huge_part.extend_from_slice(&1_u64.to_be_bytes());
    huge_part.extend_from_slice(&u64::MAX.to_be_bytes());
    assert!(feed(&huge_part, (Mirror::new(), Vec::new()), 100).is_err());

    // PART header exceeding MAX_PART_BYTES even when announced remaining is larger.
    let written = Arc::new(Mutex::new(Written::default()));
    let named = Arc::new(Mutex::new(Mirror::new()));
    let over_cap = super::MAX_PART_BYTES.saturating_add(1);
    let mut over_part = vec![2];
    over_part.extend_from_slice(&1_u64.to_be_bytes());
    over_part.extend_from_slice(&over_cap.to_be_bytes());
    let mut sink = Box::new(PartedSink::new(
        Box::new(Recording(written, Vec::new())),
        Mirror::new(),
        named,
        over_cap.saturating_add(17),
    ));
    let err = sink.write_all(&over_part);
    assert!(
        matches!(err, Err(ref e) if e.kind() == io::ErrorKind::InvalidData),
        "expected InvalidData for oversized part, got {err:?}"
    );

    // INLINE header claiming more bytes than remain in the stream.
    let mut over_inline = vec![0];
    over_inline.extend_from_slice(&100_u32.to_be_bytes());
    over_inline.extend_from_slice(b"short");
    assert!(feed(&over_inline, (Mirror::new(), Vec::new()), 100).is_err());
}
