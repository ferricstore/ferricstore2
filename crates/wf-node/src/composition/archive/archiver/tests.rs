//! When a pack is due.

use std::time::Duration;

use wf_application::commands::flow::archive::Waiting;

use super::super::Unread;
use super::super::job::{PACK_BYTES, PACK_FLOWS};
use super::due;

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
    let minutes = |count: u64| Some(Duration::from_secs(count.saturating_mul(60)));
    let cases = [
        ("nothing", Waiting::default(), none, None, false),
        ("one, for a moment", waits(1, 500, 0), none, None, false),
        ("one, for an hour", waits(1, 500, 60), none, None, true),
        ("one, almost", waits(1, 500, 59), none, None, false),
        ("many", waits(PACK_FLOWS, 500, 0), none, None, true),
        ("much", waits(9, PACK_BYTES, 0), none, minutes(0), true),
        ("less", waits(9, PACK_BYTES - 1, 0), none, None, false),
        // What cannot be read is looked at again, but only once an hour.
        ("unread", waits(9, PACK_BYTES, 0), unread(1, 1), None, false),
        ("unread", waits(PACK_FLOWS, 1, 0), unread(1, 1), None, false),
        ("soon", waits(1, 5, 90), unread(1, 5), minutes(59), false),
        ("again", waits(1, 5, 90), unread(1, 5), minutes(60), true),
    ];
    for (name, waiting, unread, ended, expected) in cases {
        let is = due((&waiting, NOW), unread, ended, HOUR);
        assert_eq!(is, expected, "{name}: {waiting:?}");
    }
}
