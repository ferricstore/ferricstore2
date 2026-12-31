//! An index that no node wrote is refused before anything is looked up in it.

use super::super::bytes::frame;
use super::super::{Filter, PackError, ZSTD_LEVEL, zstd_read};
use super::{Entry, Index, Place};

fn entry(id: &[u8]) -> Entry {
    Entry {
        partition: b"p".to_vec(),
        id: id.to_vec(),
        flow_type: 0,
        state: 0,
        created_at_ms: 1,
        finished_at_ms: 2,
        version: 3,
        block: 0,
        offset: 0,
        length: 9,
    }
}

fn index(entries: Vec<Entry>) -> Index {
    Index {
        types: vec![b"mail".to_vec()],
        states: vec![b"completed".to_vec()],
        blocks: vec![Place {
            from: 8,
            length: 40,
        }],
        entries,
    }
}

/// `index` as an object, its entries in the order they have.
fn object(index: &Index) -> Result<Vec<u8>, PackError> {
    let mut out = Vec::new();
    Filter::of(1, [(&b"p"[..], &b"a"[..])]).write(&mut out)?;
    index.write_as_is(&mut out)?;
    Ok(out)
}

#[test]
fn what_an_index_says_fits_together() -> Result<(), PackError> {
    let whole = index(vec![entry(b"a"), entry(b"b")]);
    let bytes = object(&whole)?;
    assert_eq!(Index::read(&bytes), Ok(whole));

    let more = [bytes.as_slice(), &[0]].concat();
    let wrong = [
        ("bytes after it", more),
        ("no order", object(&index(vec![entry(b"b"), entry(b"a")]))?),
        (
            "a type that has no name",
            object(&index(vec![Entry {
                flow_type: 1,
                ..entry(b"a")
            }]))?,
        ),
        (
            "a state that has no name",
            object(&index(vec![Entry {
                state: 1,
                ..entry(b"a")
            }]))?,
        ),
        (
            "a block that is nowhere",
            object(&index(vec![Entry {
                block: 1,
                ..entry(b"a")
            }]))?,
        ),
    ];
    for (what, bytes) in wrong {
        assert_eq!(Index::read(&bytes), Err(PackError::Damaged), "{what}");
    }
    Ok(())
}

/// Names count as entries do: a pack can have one type for each Flow.
#[test]
fn an_index_weighs_its_names_too() {
    let small = index(vec![entry(b"a")]);
    let mut large = small.clone();
    large.types = (0..1_000).map(|_| vec![b'x'; 100]).collect();
    large.blocks = vec![
        Place {
            from: 8,
            length: 40
        };
        1_000
    ];
    let more = large.weight().saturating_sub(small.weight());
    assert!(more > 1_000 * (100 + 16), "{more}");
}

/// The room is taken before the bytes are read, so what a frame says of its
/// length is not believed when no pack has one that long.
#[test]
fn nothing_is_as_long_as_no_flow_can_be() -> Result<(), PackError> {
    let raw = vec![0; 1_000];
    let stored = zstd::bulk::compress(&raw, ZSTD_LEVEL).map_err(|_| PackError::Full)?;
    let mut framed = Vec::new();
    frame(&mut framed, &stored, 1_000)?;
    assert_eq!(zstd_read(&stored, 1_000), Ok(raw));
    let started = std::time::Instant::now();
    assert_eq!(zstd_read(&stored, usize::MAX), Err(PackError::Damaged));
    assert_eq!(
        zstd_read(&stored, (1 << 30) + (2 << 20)),
        Err(PackError::Damaged)
    );
    assert!(started.elapsed() < std::time::Duration::from_secs(1));
    Ok(())
}
