//! Events that carry the same list of value names, attributes or state
//! metadata as the one before keep it once in memory (ADR-058), and read,
//! save and load as if each had its own.

use wf_application::commands::flow::history::{HistoryEvent, HistoryKind};
use wf_domain::history::EventKind;

use super::super::super::tally::Tally;
use super::super::History;
use super::packed_bytes;

pub(super) const NO_CAP: u64 = 100_000;

/// An event with `lists` as its value names, attributes and state metadata.
pub(super) fn event(index: u64, lists: [Option<Vec<u8>>; 3]) -> HistoryEvent {
    let [names, attributes, state_meta] = lists;
    HistoryEvent {
        kind: HistoryKind::Event(EventKind::LeaseExtended),
        at: 1_000 + index,
        version: index + 1,
        state: b"running".to_vec(),
        fence: 3,
        attempts: 0,
        lease: Some((b"worker-1".to_vec(), 31_000 + index)),
        next_run_at: Some(31_000 + index),
        priority: 1,
        refs: [Some(1), None, None],
        retry: None,
        extras: [names, attributes, state_meta, None, None, None, None]
            .map(|text| text.map(Into::into)),
    }
}

/// The names and versions of `count` values, about 76 bytes each.
pub(super) fn names(count: u64, version: u64) -> Vec<u8> {
    let each = |index| {
        format!(
            "\"value-{index:03}\":{{\"ref\":\"v:{{p}}:flow-1:value-{index:03}:{version}\",\"version\":{version}}}"
        )
    };
    let list: Vec<String> = (0..count).map(each).collect();
    format!("{{{}}}", list.join(",")).into_bytes()
}

pub(super) fn history(events: &[HistoryEvent], cap: u64) -> History {
    let mut tally = Tally::default();
    let mut history = History::default();
    for event in events {
        history.push(event, tally.recording(cap));
    }
    history
}

/// The first way to read `history` that does not give `expected`.
pub(super) fn misread(history: &History, expected: &[HistoryEvent]) -> Option<String> {
    let counts = [0, 1, 2, 3, 7, expected.len(), expected.len() + 1];
    let short = counts.into_iter().find(|count| {
        let from = expected.len().saturating_sub(*count);
        history.last_n(*count) != expected.get(from..).unwrap_or_default()
    });
    if history.events() != expected {
        Some("all events".to_owned())
    } else if history.last().as_ref() != expected.last() {
        Some("the last event".to_owned())
    } else if usize::try_from(history.len()) != Ok(expected.len()) {
        Some("how many events".to_owned())
    } else {
        short.map(|count| format!("the last {count} events"))
    }
}

/// `history` after a trip through its cold-file form.
fn loaded(history: &History) -> Result<History, String> {
    let file = packed_bytes(history);
    let (count, rest) = file.split_first_chunk::<4>().ok_or("count")?;
    let (last, stream) = rest.split_first_chunk::<4>().ok_or("last start")?;
    History::from_packed(
        stream.to_vec(),
        u32::from_be_bytes(*count),
        u32::from_be_bytes(*last),
    )
    .ok_or_else(|| "from_packed".to_owned())
}

#[test]
fn a_thousand_renewals_keep_the_list_of_value_names_once() {
    let list = names(10, 1);
    let events: Vec<_> = (0..1_000)
        .map(|index| event(index, [Some(list.clone()), None, None]))
        .collect();
    let history = history(&events, NO_CAP);
    assert_eq!(misread(&history, &events), None);
    // About 50 bytes an event; a list each would be 760 more.
    let held = history.held();
    assert!(held < 80 * 1_000, "{held} bytes for 1,000 renewals");
}

#[test]
fn a_hundred_values_put_one_by_one_keep_what_changed() {
    let events: Vec<_> = (1..=100)
        .map(|count| event(count, [Some(names(count, 1)), None, None]))
        .collect();
    let history = history(&events, NO_CAP);
    assert_eq!(misread(&history, &events), None);
    let last = names(100, 1).len();
    let held = history.held();
    // A list each would be 50 times the last one.
    assert!(held < 3 * last, "{held} bytes, the last list is {last}");
}

#[test]
fn a_value_set_again_keeps_what_changed() {
    let mut list = names(100, 1);
    let mut events = Vec::new();
    for version in 1_000..2_000_u64 {
        list.truncate(list.len() - 1);
        let base = list.clone();
        list.extend_from_slice(format!(",\"last\":{version}}}").as_bytes());
        events.push(event(version, [Some(list.clone()), None, None]));
        list = base;
        list.push(b'}');
    }
    let history = history(&events, NO_CAP);
    assert_eq!(misread(&history, &events), None);
    let held = history.held();
    assert!(held < 100 * 1_000, "{held} bytes for 1,000 changes");
}

#[test]
fn a_loaded_history_keeps_the_list_once_too() -> Result<(), String> {
    let list = names(10, 1);
    let events: Vec<_> = (0..1_000)
        .map(|index| event(index, [Some(list.clone()), None, None]))
        .collect();
    let history = history(&events, NO_CAP);
    let mut back = loaded(&history)?;
    assert_eq!(back, history);
    assert_eq!(misread(&back, &events), None);
    let held = back.held();
    assert!(held < 80 * 1_000, "{held} bytes for 1,000 renewals");

    // And goes on as before.
    let mut events = events;
    events.push(event(1_000, [Some(names(11, 2)), None, None]));
    let mut tally = Tally::default();
    if let Some(event) = events.last() {
        back.push(event, tally.recording(NO_CAP));
    }
    assert_eq!(misread(&back, &events), None);
    Ok(())
}

/// The cold-file form is the one released nodes read: each event with its
/// own list.
#[test]
fn the_file_form_holds_each_list_in_full() {
    let mut first = event(0, [Some(b"{\"a\":1}".to_vec()), None, Some(b"{}".to_vec())]);
    first.extras[3] = Some(b"paid".to_vec().into());
    let second = HistoryEvent {
        version: 2,
        ..first.clone()
    };
    let file = packed_bytes(&history(&[first, second], NO_CAP));
    let each = |version: u8| -> Vec<u8> {
        let mut bytes = vec![7, 0xE8, 0x07, version, 3, 0, 7];
        bytes.extend_from_slice(b"running");
        bytes.extend_from_slice(&[1, 8]);
        bytes.extend_from_slice(b"worker-1");
        bytes.extend_from_slice(&[0x98, 0xF2, 0x01, 0x99, 0xF2, 0x01, 1, 1, 0, 0, 0]);
        // Names, state metadata and the signal's name: bits 0, 2 and 3.
        bytes.extend_from_slice(&[0b1101, 7]);
        bytes.extend_from_slice(b"{\"a\":1}\x02{}\x04paid");
        bytes
    };
    let mut expected = 2_u32.to_be_bytes().to_vec();
    let length = u32::try_from(each(1).len()).unwrap_or(0);
    expected.extend_from_slice(&length.to_be_bytes());
    expected.extend_from_slice(&each(1));
    expected.extend_from_slice(&each(2));
    assert_eq!(file, expected);
}

/// A small generator, so that a failure comes back with its seed.
pub(super) struct Dice(u64);

impl Dice {
    pub(super) const fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15))
    }

    pub(super) fn roll(&mut self, sides: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % sides
    }

    pub(super) fn list(&mut self) -> Option<Vec<u8>> {
        match self.roll(6) {
            0 | 1 => None,
            2 => Some(b"{}".to_vec()),
            3 => Some(names(self.roll(5), 1)),
            _ => Some(names(4, self.roll(3))),
        }
    }
}

#[test]
fn any_mix_of_lists_reads_saves_and_loads_like_plain_events() -> Result<(), String> {
    for seed in 1..=300_u64 {
        let mut dice = Dice::new(seed);
        let cap = 1 + dice.roll(12);
        let mut tally = Tally::default();
        let mut history = History::default();
        let mut model: Vec<HistoryEvent> = Vec::new();
        for index in 0..40 {
            let mut next = event(index, [dice.list(), dice.list(), dice.list()]);
            // As often as not, like the one before.
            if let (0..=2, Some(last)) = (dice.roll(6), model.last()) {
                next.extras.clone_from(&last.extras);
            }
            next.extras[3] = (dice.roll(4) == 0).then(|| b"paid".to_vec().into());
            history.push(&next, tally.recording(cap));
            model.push(next);
            if u64::try_from(model.len()).unwrap_or(0) > cap {
                model.remove(0);
            }
            if dice.roll(8) == 0 {
                let back = loaded(&history)?;
                assert_eq!(back, history, "seed {seed}");
                history = back;
            }
            assert_eq!(history.events(), model, "seed {seed} at {index}");
            assert_eq!(history.last().as_ref(), model.last(), "seed {seed}");
        }
        assert_eq!(misread(&history, &model), None);
        assert_eq!(
            packed_bytes(&history),
            packed_bytes(&History::of(&model, cap))
        );
    }
    Ok(())
}
