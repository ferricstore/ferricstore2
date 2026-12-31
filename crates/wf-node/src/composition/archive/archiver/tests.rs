//! When a pack is due, and of which class.

use std::collections::BTreeMap;
use std::time::Duration;

use wf_application::commands::flow::archive::Waiting;

use super::super::Unread;
use super::super::job::{PACK_BYTES, PACK_FLOWS};
use super::{due, waiting};
use crate::supervision::shard::state::archive::Waiting as OnShard;

const HOUR: Duration = Duration::from_secs(3_600);
const NOW: u64 = 10_000_000;

fn waits(flows: u64, bytes: u64, minutes: u64) -> Waiting {
    Waiting {
        flows,
        bytes,
        since: Some(NOW.saturating_sub(minutes.saturating_mul(60_000))),
    }
}

fn unread(flows: u64, bytes: u64) -> Unread {
    Unread { flows, bytes }
}

#[test]
fn a_pack_is_due_when_there_is_enough_or_the_first_waited_long() {
    let none = Unread::default();
    let cases = [
        ("nothing", Waiting::default(), none, false),
        ("one, for a moment", waits(1, 500, 0), none, false),
        ("one, for an hour", waits(1, 500, 60), none, true),
        ("one, almost", waits(1, 500, 59), none, false),
        ("many", waits(PACK_FLOWS, 500, 0), none, true),
        ("much", waits(9, PACK_BYTES, 0), none, true),
        ("less", waits(9, PACK_BYTES - 1, 0), none, false),
        ("unread", waits(9, PACK_BYTES, 0), unread(1, 1), false),
        ("unread", waits(PACK_FLOWS, 1, 0), unread(1, 1), false),
    ];
    for (name, waiting, unread, expected) in cases {
        let is = due((&waiting, NOW), unread, HOUR);
        assert_eq!(is, expected, "{name}: {waiting:?}");
    }
}

/// A class counts from when it was last packed to the end: what waits longer
/// could not be read then, and is looked at again, but only once an hour. So no
/// class is always the first one either.
#[test]
fn the_class_that_waits_longest_is_first() {
    let ago = |minutes: u64| NOW.saturating_sub(minutes.saturating_mul(60_000));
    let on = |class: &str, minutes: u64| {
        let since = ago(minutes);
        let waiting = OnShard {
            flows: 1,
            bytes: 5,
            since,
        };
        (class.to_owned(), waiting)
    };
    let shards = [
        BTreeMap::from([on("a", 30), on("b", 90), on("c", 10)]),
        BTreeMap::from([on("a", 20), on("c", 50)]),
    ];
    let of = |ended: Option<u64>| {
        let ended = ended.map(|minutes| Duration::from_secs(minutes * 60));
        let ended = |class: &str| ended.filter(|_| class == "b");
        let found = waiting(&shards, NOW, ended).into_iter();
        found
            .map(|(class, waiting)| (class, waiting.flows, waiting.since))
            .collect::<Vec<_>>()
    };
    let (a, c) = (
        ("a".to_owned(), 2, Some(ago(30))),
        ("c".to_owned(), 2, Some(ago(50))),
    );
    let b = |minutes| ("b".to_owned(), 1, Some(ago(minutes)));
    assert_eq!(of(None), [b(90), c.clone(), a.clone()]);
    assert_eq!(of(Some(95)), [b(90), c.clone(), a.clone()]);
    assert_eq!(of(Some(40)), [c.clone(), b(40), a.clone()]);
    assert_eq!(of(Some(0)), [c, a, b(0)]);
}
