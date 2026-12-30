//! However many removal hours finished Flows leave in, the writer thread has
//! few files open, and each hour keeps the one file it is deleted with.

use std::collections::{BTreeMap, BTreeSet};

use super::super::super::writer::fault::Fault;
use super::super::super::{Location, MAX_FILE_BYTES};
use super::super::writers::KEPT_OPEN;
use super::super::{Done, PackedColdBatch, QueuedBatch};
use super::{Rig, TestResult, wall_hour};

/// What hour `hour` is sent in round `round`.
fn image(round: usize, hour: u64) -> Vec<u8> {
    format!("round {round}, hour {hour}").into_bytes()
}

/// An image so big that it is written to its file at once, past the buffer.
fn big(round: usize, hour: u64) -> Vec<u8> {
    let mut image = image(round, hour);
    image.resize(70_000, b'x');
    image
}

type Image = fn(usize, u64) -> Vec<u8>;

/// One batch with an image for each of `hours`.
fn packed((round, image): (usize, Image), hours: &[u64], done: Done) -> QueuedBatch {
    let mut bytes = Vec::new();
    let mut items = Vec::new();
    for hour in hours {
        let image = image(round, *hour);
        items.push((*hour, u32::try_from(image.len()).unwrap_or(u32::MAX)));
        bytes.extend_from_slice(&image);
    }
    QueuedBatch::Packed(PackedColdBatch { bytes, items, done })
}

/// The hours from the next one on, as Flows kept for days leave in.
fn hours(count: u64) -> Vec<u64> {
    let next = wall_hour() + 2;
    (next..next + count).collect()
}

fn places(answers: super::Answers) -> TestResult<Vec<Location>> {
    let mut all = Vec::new();
    for answer in answers {
        all.extend(answer?);
    }
    Ok(all)
}

#[test]
fn many_removal_hours_keep_few_files_open() -> TestResult {
    let mut rig = Rig::new("hours", MAX_FILE_BYTES)?;
    let hours = hours(168);
    let mut files: BTreeMap<u64, BTreeSet<u64>> = BTreeMap::new();
    let mut written = Vec::new();
    // Three weeks' worth: every hour comes again after all the others.
    for round in 0..3 {
        for hour in &hours {
            let answers = rig.write(&[vec![*hour]], |hours, done| {
                packed((round, image), hours, done)
            });
            for place in places(answers)? {
                files.entry(*hour).or_default().insert(place.file);
                written.push((place, image(round, *hour)));
            }
            let open = rig.writers.open_files();
            assert!(open <= KEPT_OPEN, "{open} files open in round {round}");
        }
    }
    assert_eq!(written.len(), 3 * hours.len());
    assert!(
        written
            .iter()
            .all(|(place, image)| rig.reads(*place, image))
    );
    // An hour's file is deleted once that hour is over, so it stays one file.
    assert!(files.values().all(|files| files.len() == 1), "{files:?}");
    assert_eq!(rig.store.files()?.len(), hours.len());
    Ok(())
}

#[test]
fn one_round_over_many_hours_keeps_few_files_open() -> TestResult {
    for (name, image) in [("wide", image as Image), ("wide-big", big)] {
        let mut rig = Rig::new(name, MAX_FILE_BYTES)?;
        let hours = hours(100);
        for round in 0..2 {
            // Each hour twice in the round, far apart.
            let batches = [hours.clone(), hours.clone()];
            let answers = rig.write(&batches, |hours, done| packed((round, image), hours, done));
            let places = places(answers)?;
            assert_eq!(places.len(), 2 * hours.len());
            for (place, hour) in places.iter().zip(hours.iter().cycle()) {
                assert!(rig.reads(*place, &image(round, *hour)), "{place:?}");
            }
            assert!(rig.most_open <= KEPT_OPEN, "{} files open", rig.most_open);
            assert!(rig.writers.open_files() <= KEPT_OPEN);
        }
        assert_eq!(rig.store.files()?.len(), hours.len());
    }
    Ok(())
}

/// Written bytes are made durable before their file is let go in the middle
/// of a round; when that fails, no one is told that they are there.
#[test]
fn a_file_that_fails_as_it_is_let_go_fails_its_round() -> TestResult {
    let mut rig = Rig::new("let-go", MAX_FILE_BYTES)?;
    let hours = hours(2 * u64::try_from(KEPT_OPEN)?);
    let batches = [hours.clone()];
    rig.arm(Fault::Sync);
    let failed = rig.write(&batches, |hours, done| packed((0, big), hours, done));
    assert!(failed.iter().all(Result::is_err), "{failed:?}");
    let answers = rig.write(&batches, |hours, done| packed((1, big), hours, done));
    let places = places(answers)?;
    assert_eq!(places.len(), hours.len());
    for (place, hour) in places.iter().zip(&hours) {
        assert!(rig.reads(*place, &big(1, *hour)), "{place:?}");
    }
    Ok(())
}

/// An hour whose file broke has none open, so it takes no other's place.
#[test]
fn an_hour_whose_file_broke_makes_room_for_another() -> TestResult {
    let mut rig = Rig::new("broke", MAX_FILE_BYTES)?;
    let hours = hours(u64::try_from(KEPT_OPEN)? + 1);
    let (last, first) = hours.split_last().ok_or("no hours")?;
    let write = |rig: &mut Rig, hours: &[u64]| {
        let answers = rig.write(&[hours], |hours, done| packed((0, image), hours, done));
        (places(answers).is_ok(), rig.writers.open_files())
    };
    assert_eq!(write(&mut rig, first), (true, KEPT_OPEN));
    // The first hour's file is the one that breaks, and the latest used.
    let latest: Vec<u64> = first.iter().rev().copied().collect();
    rig.arm(Fault::Sync);
    assert_eq!(write(&mut rig, &latest), (false, KEPT_OPEN - 1));
    assert_eq!(write(&mut rig, &[*last]), (true, KEPT_OPEN));
    Ok(())
}

/// Once an hour is over its file is sealed, and it goes with its last Flow,
/// whether the writer had let it go or not.
#[test]
fn the_files_of_hours_that_are_over_go_with_their_flows() -> TestResult {
    let mut rig = Rig::new("over", MAX_FILE_BYTES)?;
    let hours = hours(3 * u64::try_from(KEPT_OPEN)?);
    let answers = rig.write(std::slice::from_ref(&hours), |hours, done| {
        packed((0, image), hours, done)
    });
    let places = places(answers)?;
    let over = hours.get(hours.len() - 2).copied().unwrap_or_default();
    rig.writers.seal_before(over);
    let counts: Vec<(u64, u64)> = places.iter().map(|place| (place.file, 1)).collect();
    rig.store.release_batch(&counts)?;
    // The last two hours are not over: their files stay for more Flows.
    assert_eq!(rig.store.files()?.len(), 2);
    assert_eq!(rig.writers.open_count(), 2);
    let again = rig.write(&[hours], |hours, done| packed((1, image), hours, done));
    let more = super::files::places(again)?;
    assert!(more.iter().rev().take(2).all(|place| place.offset > 0));
    Ok(())
}
