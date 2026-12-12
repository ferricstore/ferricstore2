//! A failed cold write or sync never leaves an answered location pointing at
//! the wrong bytes, and the writer thread keeps working afterwards.

use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, mpsc};
use std::time::Instant;

use super::super::writer::fault::{self, Fault};
use super::super::{ColdStore, Location};
use super::round::{PendingHolds, append_batch, sync_round, wall_hour};
use super::writers::Writers;
use super::{Done, MAX_FILE_BYTES, PackedColdBatch, QueuedBatch};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;
type Answers = Vec<io::Result<Vec<Location>>>;

/// A removal hour that never passes, so no writer is sealed for its hour.
const HOUR: u64 = u64::MAX;

static NEXT: AtomicU64 = AtomicU64::new(0);

/// One store and the writer thread's state, driven one round at a time.
struct Rig {
    directory: PathBuf,
    store: Arc<ColdStore>,
    writers: Writers,
    holds: PendingHolds,
}

impl Rig {
    fn new(name: &str, max_file_bytes: u64) -> TestResult<Self> {
        let directory = std::env::temp_dir().join(format!(
            "wf-cold-queue-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        drop(std::fs::remove_dir_all(&directory));
        let store = ColdStore::open(&directory)?;
        Ok(Self {
            directory,
            store,
            writers: Writers::new(max_file_bytes),
            holds: PendingHolds::default(),
        })
    }

    fn arm(&self, fault: Fault) {
        fault::arm(&self.directory, fault);
    }

    /// Runs one writer round over `batches`, each a list of images, and
    /// returns each batch's answer in order.
    fn round(&mut self, batches: &[&[&[u8]]]) -> Answers {
        let (sender, receiver) = mpsc::channel();
        let mut placed = Vec::new();
        for (index, images) in batches.iter().enumerate() {
            let sender = sender.clone();
            let done: Done = Box::new(move |answer| drop(sender.send((index, answer))));
            placed.push(append_batch(
                &self.store,
                &mut self.writers,
                &mut self.holds,
                framed(images, done),
            ));
        }
        let mut hour_cache = (wall_hour(), Instant::now());
        sync_round(
            &self.store,
            &mut self.writers,
            &mut self.holds,
            &mut placed,
            &mut hour_cache,
        );
        drop(sender);
        let mut answers: Vec<_> = receiver.iter().collect();
        answers.sort_by_key(|(index, _)| *index);
        answers.into_iter().map(|(_, answer)| answer).collect()
    }

    /// Whether the image at `location` reads back as `image`.
    fn reads(&self, location: Location, image: &[u8]) -> bool {
        self.store.read(location).ok().as_deref() == Some(image)
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        drop(std::fs::remove_dir_all(&self.directory));
    }
}

/// A batch whose records are framed as a shard frames them.
fn framed(images: &[&[u8]], done: Done) -> QueuedBatch {
    let mut bytes = Vec::new();
    let mut items = Vec::new();
    for image in images {
        let length = u32::try_from(image.len()).unwrap_or(u32::MAX);
        bytes.extend_from_slice(&length.to_be_bytes());
        bytes.extend_from_slice(&crc32fast::hash(image).to_be_bytes());
        bytes.extend_from_slice(image);
        items.push((HOUR, length));
    }
    QueuedBatch::Framed(PackedColdBatch { bytes, items, done })
}

/// The one location of a round of one single-image batch.
fn only(answers: &Answers) -> TestResult<Location> {
    match answers.as_slice() {
        [Ok(locations)] => match locations.as_slice() {
            [location] => Ok(*location),
            other => Err(format!("one location expected, got {other:?}").into()),
        },
        other => Err(format!("one answered batch expected, got {other:?}").into()),
    }
}

#[test]
fn a_partial_write_does_not_shift_later_locations() -> TestResult {
    let mut rig = Rig::new("partial", MAX_FILE_BYTES)?;
    let first = only(&rig.round(&[&[b"first image"]]))?;
    rig.arm(Fault::Write(5));
    let failed = rig.round(&[&[b"lost image"]]);
    assert!(failed.iter().all(Result::is_err), "{failed:?}");
    let later = only(&rig.round(&[&[b"later image"]]))?;
    assert!(rig.reads(later, b"later image"), "{later:?}");
    assert!(rig.reads(first, b"first image"), "{first:?}");
    Ok(())
}

#[test]
fn a_partial_direct_write_does_not_shift_later_locations() -> TestResult {
    // Records of 128 KiB and more go straight to the file, past the buffer.
    let mut rig = Rig::new("direct", MAX_FILE_BYTES)?;
    let first = only(&rig.round(&[&[b"first image"]]))?;
    let big = vec![7_u8; 256 * 1024];
    rig.arm(Fault::Write(4096));
    let failed = rig.round(&[&[&big]]);
    assert!(failed.iter().all(Result::is_err), "{failed:?}");
    let later = only(&rig.round(&[&[b"later image"]]))?;
    assert!(rig.reads(later, b"later image"), "{later:?}");
    assert!(rig.reads(first, b"first image"), "{first:?}");
    Ok(())
}

#[test]
fn a_file_filled_mid_round_is_written_before_its_round_is_answered() -> TestResult {
    // One 32-byte image fills a 40-byte file, so the second batch of the
    // round closes the file the first batch's image waits in.
    let mut rig = Rig::new("filled", 40)?;
    let (one, two) = ([1_u8; 32], [2_u8; 32]);
    rig.arm(Fault::Write(0));
    let answers = rig.round(&[&[&one], &[&two]]);
    assert!(answers.iter().any(Result::is_err), "{answers:?}");
    for (answer, image) in answers.iter().zip([one, two]) {
        for location in answer.iter().flatten() {
            assert!(rig.reads(*location, &image), "answered {location:?}");
        }
    }
    let later = only(&rig.round(&[&[&[3_u8; 32]]]))?;
    assert!(rig.reads(later, &[3_u8; 32]), "{later:?}");
    Ok(())
}

#[test]
fn a_failed_sync_retires_the_file() -> TestResult {
    // After a failed sync the kernel may have dropped written pages, so the
    // file takes no more images.
    let mut rig = Rig::new("sync", MAX_FILE_BYTES)?;
    let first = only(&rig.round(&[&[b"first image"]]))?;
    rig.arm(Fault::Sync);
    let failed = rig.round(&[&[b"unsynced image"]]);
    assert!(failed.iter().all(Result::is_err), "{failed:?}");
    let later = only(&rig.round(&[&[b"later image"]]))?;
    assert_ne!(later.file, first.file, "a file whose sync failed took more");
    assert!(rig.reads(later, b"later image"), "{later:?}");
    assert!(rig.reads(first, b"first image"), "{first:?}");
    Ok(())
}
