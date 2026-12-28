//! The form of format level 3 (ADR-058): a file holds a history as memory
//! does, reads as if each event had its own lists, and refuses what is not
//! whole.

use wf_application::commands::flow::history::HistoryEvent;
use wf_consensus::group::{LISTS, RELEASES};

use super::super::super::super::command::Reader;
use super::super::super::tally::Tally;
use super::super::{History, Shared};
use super::shared::{Dice, NO_CAP, event, history, misread, names};

fn written(history: &History) -> Result<Vec<u8>, String> {
    let mut file = Vec::new();
    history.encode_shared_into(&mut file).ok_or("no form")?;
    Ok(file)
}

fn read(file: &[u8]) -> Option<History> {
    let mut reader = Reader(file);
    let shared = Shared::read(&mut reader).ok()?;
    reader.0.is_empty().then(|| shared.history())
}

/// A history of `count` events, each putting one more value.
fn growing(count: u64) -> (Vec<HistoryEvent>, History) {
    let events: Vec<_> = (1..=count)
        .map(|count| event(count, [Some(names(count, 1)), None, None]))
        .collect();
    let history = history(&events, NO_CAP);
    (events, history)
}

#[test]
fn a_file_takes_what_memory_does_and_goes_on_the_same() -> Result<(), String> {
    let (mut events, history) = growing(100);
    let file = written(&history)?;
    assert!(
        file.len() < history.held() + 32,
        "{} for {}",
        file.len(),
        history.held()
    );
    let mut back = read(&file).ok_or("not read")?;
    assert_eq!(back, history);
    assert_eq!(misread(&back, &events), None);
    let next = event(200, [Some(names(3, 2)), None, None]);
    back.push(&next, Tally::default().recording(NO_CAP));
    events.push(next);
    assert_eq!(misread(&back, &events), None);
    let oldest = events.len() - 10;
    assert_eq!(misread(&back.capped(10), &events[oldest..]), None);
    Ok(())
}

#[test]
fn only_a_long_history_at_the_level_that_has_it_takes_the_form() {
    let (_, long) = growing(100);
    assert!(long.shares(LISTS));
    assert!(!long.shares(RELEASES));
    let (_, short) = growing(3);
    assert!(!short.shares(LISTS));
    let bare: Vec<_> = (0..500).map(|at| event(at, [None, None, None])).collect();
    assert!(!history(&bare, NO_CAP).shares(LISTS));
    assert!(!History::default().shares(LISTS));
}

#[test]
fn a_file_cut_short_or_with_more_is_refused() -> Result<(), String> {
    let (_, history) = growing(12);
    let file = written(&history)?;
    for cut in 0..file.len() {
        assert!(
            read(file.get(..cut).unwrap_or_default()).is_none(),
            "cut at {cut}"
        );
    }
    let longer = [file.as_slice(), &[0]].concat();
    assert!(read(&longer).is_none());
    // Neither another count nor another last event.
    for at in [3, 7] {
        let mut other = file.clone();
        if let Some(byte) = other.get_mut(at) {
            *byte ^= 1;
        }
        assert!(read(&other).is_none(), "byte {at}");
    }
    Ok(())
}

/// A changed byte is refused, or changes what an event says and nothing
/// else: every event is there, and each can be read.
#[test]
fn a_damaged_file_never_loses_events() -> Result<(), String> {
    let (events, history) = growing(12);
    let file = written(&history)?;
    let mut dice = Dice::new(7);
    let mut read_back = 0;
    for _ in 0..20_000 {
        let mut other = file.clone();
        let at = usize::try_from(dice.roll(u64::try_from(file.len()).unwrap_or(1))).unwrap_or(0);
        if let Some(byte) = other.get_mut(at) {
            *byte = u8::try_from(dice.roll(256)).unwrap_or(0);
        }
        if let Some(back) = read(&other) {
            read_back += 1;
            assert_eq!(back.events().len(), events.len(), "byte {at}");
        }
    }
    assert!(read_back > 1_000, "{read_back}");
    Ok(())
}

#[test]
fn any_mix_of_lists_comes_back_the_same() -> Result<(), String> {
    for seed in 1..=300_u64 {
        let mut dice = Dice::new(seed);
        let cap = 1 + dice.roll(12);
        let mut model: Vec<HistoryEvent> = Vec::new();
        let mut history = History::default();
        for index in 0..40 {
            let next = event(index, [dice.list(), dice.list(), dice.list()]);
            history.push(&next, Tally::default().recording(cap));
            model.push(next);
            if u64::try_from(model.len()).unwrap_or(0) > cap {
                model.remove(0);
            }
            // One that carried nothing yet has no such form.
            let file = written(&history).unwrap_or_default();
            if dice.roll(4) == 0 && !file.is_empty() {
                history = read(&file).ok_or_else(|| format!("seed {seed} at {index}"))?;
            }
            assert_eq!(history.events(), model, "seed {seed} at {index}");
        }
        assert_eq!(misread(&history, &model), None);
    }
    Ok(())
}
