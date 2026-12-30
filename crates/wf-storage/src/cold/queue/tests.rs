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
use super::{ColdBatch, Done, MAX_FILE_BYTES, PackedColdBatch, QueuedBatch};

mod files;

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
    /// The most files the writers had open after a batch of a round.
    most_open: usize,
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
            most_open: 0,
        })
    }

    fn arm(&self, fault: Fault) {
        fault::arm(&self.directory, fault);
    }

    /// Runs one writer round over `batches`, each a list of images, and
    /// returns each batch's answer in order.
    fn round(&mut self, batches: &[&[&[u8]]]) -> Answers {
        self.write(batches, |images, done| framed(images, done))
    }

    /// One writer round over the batch `queued` makes of each of `batches`.
    fn write<T>(&mut self, batches: &[T], queued: impl Fn(&T, Done) -> QueuedBatch) -> Answers {
        let (sender, receiver) = mpsc::channel();
        let mut placed = Vec::new();
        for (index, images) in batches.iter().enumerate() {
            let sender = sender.clone();
            let done: Done = Box::new(move |answer| drop(sender.send((index, answer))));
            placed.push(append_batch(
                &self.store,
                &mut self.writers,
                &mut self.holds,
                queued(images, done),
            ));
            self.most_open = self.most_open.max(self.writers.open_files());
        }
        let mut hour_cache = (wall_hour(), Instant::now());
        sync_round(
            &self.store,
            &mut self.writers,
            &mut self.holds,
            &mut placed,
            &mut hour_cache,
            0,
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

/// A shard keeps a stub's file and offset in 32 bits (ADR-026), which is
/// lossless only while every framed record starts below the file cap: a
/// writer past it is retired before the next record, and a run stops once
/// it reaches the cap. Losing this stops cold demotion without an error.
#[test]
fn every_framed_location_starts_below_the_file_cap() -> TestResult {
    assert!(u32::try_from(MAX_FILE_BYTES).is_ok());
    let cap = 64;
    let mut rig = Rig::new("cap", cap)?;
    let (small, big) = ([1_u8; 20], [2_u8; 100]);
    let first: Vec<&[u8]> = (0..12).map(|_| small.as_slice()).collect();
    let second: Vec<&[u8]> = vec![&small, &big, &small, &small, &small, &small];
    let mut places: Vec<Location> = Vec::new();
    for answers in [rig.round(&[&first]), rig.round(&[&second, &first])] {
        for answer in &answers {
            places.extend(
                answer
                    .as_ref()
                    .map_err(|error| format!("{error:?}"))?
                    .iter(),
            );
        }
    }
    assert_eq!(places.len(), 12 + 6 + 12);
    assert!(places.iter().all(|place| place.offset < cap), "{places:?}");
    // A file passes the cap only through its last record.
    for place in &places {
        let end = place.offset + 8 + u64::from(place.length);
        let ends_past = end > cap;
        let last = places
            .iter()
            .filter(|other| other.file == place.file)
            .all(|other| other.offset <= place.offset);
        assert!(!ends_past || last, "{place:?}");
    }
    assert!(places.iter().any(|place| place.offset > 0));
    Ok(())
}

/// Values of 100 KiB each, handed over one by one, are written from the
/// bytes the shard shares: copying a round of them for the file held twice
/// their size again (ADR-054). Small images around them keep their order.
#[test]
fn big_shared_images_are_not_copied_for_the_file() -> TestResult {
    let mut rig = Rig::new("shared-big", MAX_FILE_BYTES)?;
    let image = |index: usize| {
        let size = if index.is_multiple_of(4) {
            50
        } else {
            100 * 1024
        };
        Arc::new(vec![u8::try_from(index % 251).unwrap_or_default(); size])
    };
    let images: Vec<(u64, Arc<Vec<u8>>)> = (0..80).map(|index| (HOUR, image(index))).collect();
    let (sender, receiver) = mpsc::channel();
    let batch = ColdBatch {
        images: images.clone(),
        done: Box::new(move |answer| drop(sender.send(answer))),
    };
    let mut placed = vec![append_batch(
        &rig.store,
        &mut rig.writers,
        &mut rig.holds,
        QueuedBatch::Shared(batch),
    )];
    let held = rig
        .writers
        .get_mut(HOUR)
        .map(|writer| writer.buffer.capacity());
    assert!(
        held.is_some_and(|held| held <= 256 * 1024),
        "the writer held {held:?} bytes"
    );
    let mut hour_cache = (wall_hour(), Instant::now());
    sync_round(
        &rig.store,
        &mut rig.writers,
        &mut rig.holds,
        &mut placed,
        &mut hour_cache,
        0,
    );
    let locations = receiver.recv()??;
    assert_eq!(locations.len(), images.len());
    for (location, (_, image)) in locations.into_iter().zip(&images) {
        assert!(rig.reads(location, image));
    }
    Ok(())
}

#[test]
fn what_was_sent_and_is_not_written_is_told() -> TestResult {
    let rig = Rig::new("waiting", MAX_FILE_BYTES)?;
    let queue = super::ColdQueue::spawn(&rig.store)?;
    let (answered, answers) = mpsc::channel();
    let (go, goes) = mpsc::channel::<()>();
    let batch = |bytes: usize, wait: Option<mpsc::Receiver<()>>| {
        let answered = answered.clone();
        PackedColdBatch {
            bytes: vec![7; bytes],
            items: vec![(HOUR, u32::try_from(bytes).unwrap_or(0))],
            done: Box::new(move |answer| {
                let _told = answered.send(answer.is_ok());
                if let Some(wait) = wait {
                    let _went = wait.recv();
                }
            }),
        }
    };
    assert_eq!(rig.store.waiting_bytes(), 0);
    // The thread stands in the first one's answer while the others come.
    queue.send_packed(batch(1_000, Some(goes)));
    queue.flush();
    assert!(answers.recv()?);
    assert_eq!(rig.store.waiting_bytes(), 0);
    queue.send_packed(batch(70_000, None));
    queue.send_packed(batch(5_000, None));
    assert_eq!(rig.store.waiting_bytes(), 75_000);
    drop(go);
    queue.flush();
    assert!(answers.recv()? && answers.recv()?);
    assert_eq!(rig.store.waiting_bytes(), 0);
    drop(queue);
    std::fs::remove_dir_all(&rig.directory)?;
    Ok(())
}
